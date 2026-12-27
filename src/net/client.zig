const std = @import("std");

const config_mod = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const protocol = @import("protocol.zig");
const server = @import("server.zig");
const shard_split = @import("../data/shard_split.zig");
const store = @import("../data/store.zig");
const disk = @import("../data/disk.zig");
const shard = @import("../data/shard.zig");

pub const ClientError = error{
    NotInitialized,
    InvalidFilePath,
    FileNotFound,
};

pub const UploadOptions = struct {
    /// Maximum number of simultaneous in-flight peer uploads and `/status` probes.
    /// Each remote peer uses 1 serialized connection so HTTP/1.1 keep-alive connections
    /// are reused without extra handshakes or competing congestion streams.
    /// Tunable down (e.g. 1-2) on cellular / power-constrained devices.
    max_concurrent_uploads: usize = 8,
    /// Per-peer timeout for `/status` discovery.
    status_timeout: std.Io.Duration = .fromSeconds(5),
    /// Per-shard timeout for remote shard uploads (`POST /shards/upload`).
    upload_timeout: std.Io.Duration = .fromSeconds(30),
};

pub const UploadResult = struct {
    hash: [shard.HASH_LENGTH]u8,
    key: [shard.KEY_LENGTH]u8,
    original_size: u64,
    shard_size: u64,
    shard_counts: shard.ShardCounts,
};

pub const DownloadResult = struct {
    file_path: []u8,
    size: u64,

    pub fn deinit(self: *DownloadResult, alloc: std.mem.Allocator) void {
        alloc.free(self.file_path);
        self.* = undefined;
    }
};

pub const Client = struct {
    ts_node: *const tailscale.Node,
    config: *const config_mod.Config,
    shard_store: *const store.ShardStore,
    shard_disk: *const disk.ShardDisk,
    port: u16 = protocol.DEFAULT_PORT,

    pub fn used_capacity(self: *const Client) u64 {
        var store_conn = self.shard_store.get_conn() catch return 0;
        defer store_conn.deinit();
        return store_conn.used_bytes();
    }

    pub fn upload_file(
        self: *const Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_uri: []const u8,
        opts: UploadOptions,
    ) !UploadResult {
        const node = self.ts_node;
        const cfg = self.config;
        const net: NetContext = .{
            .io = io,
            .trans = node.transport(),
            .default_port = self.port,
        };

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const peer_uris = try node.find_peers(alloc);

        const remote_nodes = try fetch_peer_statuses(
            net,
            backing_alloc,
            alloc,
            peer_uris,
            opts,
        );
        const nodes_info = try alloc.alloc(shard_split.NodeInfo, remote_nodes.len + 1);
        @memcpy(nodes_info[0..remote_nodes.len], remote_nodes);
        const local_used = self.used_capacity();
        nodes_info[remote_nodes.len] = .{
            .target = .local,
            .free_bytes = cfg.capacity_bytes -| local_used,
            .availability = cfg.availability,
        };

        const file_size: u64 = blk: {
            const file = try std.Io.Dir.openFileAbsolute(io, file_uri, .{});
            defer file.close(io);
            break :blk try file.length(io);
        };

        const shard_distribution = try shard_split.distribute_shards(
            alloc,
            nodes_info,
            cfg.fault_tolerance,
            file_size,
            shard_split.Options{},
        );

        const sharded_file = try shard.ShardedFile.init(
            io,
            alloc,
            file_uri,
            shard_distribution.shard_counts,
            shard_distribution.shard_size,
        );

        {
            var store_conn = try self.shard_store.get_conn();
            defer store_conn.deinit();
            try store_conn.store_file(&sharded_file.metadata);
        }

        try upload_shards(
            net,
            backing_alloc,
            self.shard_store,
            self.shard_disk,
            sharded_file.metadata.hash,
            shard_distribution.allocations,
            sharded_file.data_shards(),
            sharded_file.parity_shards(),
            opts,
        );

        return .{
            .hash = sharded_file.metadata.hash,
            .key = sharded_file.metadata.key,
            .original_size = sharded_file.metadata.original_size,
            .shard_size = sharded_file.metadata.shard_size,
            .shard_counts = sharded_file.metadata.shard_counts,
        };
    }

    /// Downloads/reads stored shards for `file_hash`, reconstructs the original file
    /// via Reed-Solomon decoding, verifies the keyed BLAKE3 hash, and writes the restored
    /// file to `out_path` if provided, or back to the original `file_path` stored in SQLite.
    pub fn download_file(
        self: *const Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
        out_path: ?[]const u8,
    ) !DownloadResult {
        const net: NetContext = .{
            .io = io,
            .trans = self.ts_node.transport(),
            .default_port = self.port,
        };

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const records = blk: {
            var store_conn = try self.shard_store.get_conn();
            defer store_conn.deinit();
            break :blk (try store_conn.get_file_shards(alloc, file_hash, true)) orelse return ClientError.FileNotFound;
        };
        const meta = records.metadata orelse return ClientError.FileNotFound;

        const dest_path = out_path orelse meta.file_uri;
        if (!std.fs.path.isAbsolute(dest_path)) return ClientError.InvalidFilePath;

        const data_count: usize = meta.shard_counts.data;
        const parity_count: usize = meta.shard_counts.parity;

        const data_received = try alloc.alloc(?[]const u8, data_count);
        @memset(data_received, null);
        const parity_received = try alloc.alloc(?[]const u8, parity_count);
        @memset(parity_received, null);

        // Snapshot currently online peers so known-offline peers are skipped without dial timeouts.
        const online_peers = self.ts_node.find_peers(alloc) catch &[_][]const u8{};

        var fetched_data: usize = 0;
        var fetched_total: usize = 0;
        const target: ShardTarget = .{
            .data_received = data_received,
            .parity_received = parity_received,
            .fetched_data = &fetched_data,
            .fetched_total = &fetched_total,
            .expected_shard_size = meta.shard_size,
        };

        // Pass 1: Read all locally stored shards immediately (no network I/O).
        var remote_jobs: std.ArrayList(store.ShardLocation) = .empty;
        for (records.shards) |rec| {
            if (rec.idx >= data_count + parity_count) continue;

            switch (rec.kind) {
                .local => {
                    const bytes = self.shard_disk.read_shard(alloc, rec.uri, protocol.MAX_SHARD_BODY) catch continue;
                    if (bytes.len != meta.shard_size) continue;
                    _ = target.record(rec.idx, bytes);
                },
                .remote => {
                    if (contains_ip(online_peers, rec.uri)) {
                        try remote_jobs.append(alloc, rec);
                    }
                },
            }
        }

        // Pass 2: Request only enough peers to cover `needed` shards first, bringing in
        // additional backup peers only when initial peers fail or stall.
        if (fetched_data < data_count and fetched_total < data_count and remote_jobs.items.len > 0) {
            const needed = data_count - fetched_total;
            try fetch_remote_shards(
                net,
                backing_alloc,
                alloc,
                file_hash,
                remote_jobs.items,
                target,
                needed,
                .fromSeconds(5),
                .fromMilliseconds(500),
            );
        }

        const bytes = try shard.reconstruct(
            backing_alloc,
            data_received,
            parity_received,
            &meta,
        );
        defer backing_alloc.free(bytes);

        try write_restored_file(io, dest_path, bytes);

        return .{
            .file_path = try backing_alloc.dupe(u8, dest_path),
            .size = bytes.len,
        };
    }

    pub fn delete_file(
        self: *const Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]const u8,
    ) !DeleteResult {
        const net: NetContext = .{
            .io = io,
            .trans = self.ts_node.transport(),
            .default_port = self.port,
        };

        var store_conn = self.shard_store.get_conn();
        defer store_conn.deinit();
        
        const records = try store_conn.get_file_shards(backing_alloc, file_hash, true);

        for (shard) |record.shards| {
            switch (shard.kind) {
                .local => {
                    self.shard_disk.delete_shard(shard.uri);
                    try store_conn.delete_local_shard(file_hash, shard.uri);
                },
                .remote => {
                    // TODO Send DELETE /shards/{file_hash}/{idx}
                    try store_conn.delete_remote_shard(file_hash, shard.uri);
                }
            }
        }

        try store_conn.delete_file(file_hash);
    }
};

fn run_pool(
    io: std.Io,
    count: usize,
    max_workers: usize,
    ctx: anytype,
    comptime work_fn: fn (@TypeOf(ctx), usize) std.Io.Cancelable!void,
) std.Io.Cancelable!void {
    const State = struct {
        ctx: @TypeOf(ctx),
        count: usize,
        next_idx: std.atomic.Value(usize) = .init(0),

        fn worker(self: *@This()) std.Io.Cancelable!void {
            while (true) {
                const idx = self.next_idx.fetchAdd(1, .monotonic);
                if (idx >= self.count) return;
                try work_fn(self.ctx, idx);
            }
        }
    };

    var state: State = .{ .ctx = ctx, .count = count };
    var group: std.Io.Group = .init;
    defer group.cancel(io);

    for (0..@min(count, @max(1, max_workers))) |_| {
        group.async(io, State.worker, .{&state});
    }

    try group.await(io);
}

const NetContext = struct {
    io: std.Io,
    trans: tailscale.Transport,
    default_port: u16 = protocol.DEFAULT_PORT,
};

const ShardTask = struct {
    shard_idx: u32,
    data: []const u8,
};

const PeerShardBatch = struct {
    target: shard_split.NodeTarget,
    shards: []const ShardTask,
};

fn fetch_peer_statuses(
    net: NetContext,
    backing_alloc: std.mem.Allocator,
    out_alloc: std.mem.Allocator,
    peer_uris: []const []const u8,
    opts: UploadOptions,
) ![]const shard_split.NodeInfo {
    if (peer_uris.len == 0) return &.{};

    const results = try backing_alloc.alloc(?protocol.NodeStatus, peer_uris.len);
    defer backing_alloc.free(results);
    @memset(results, null);

    const StatusCtx = struct {
        net: NetContext,
        alloc: std.mem.Allocator,
        timeout: std.Io.Duration,
        peer_uris: []const []const u8,
        results: []?protocol.NodeStatus,

        fn work(ctx: *@This(), idx: usize) std.Io.Cancelable!void {
            var pc = protocol.PeerConn.init_uri(
                ctx.net.io,
                ctx.net.trans,
                ctx.peer_uris[idx],
                ctx.net.default_port,
            ) catch return;
            defer pc.close();

            const status = pc.get_status(ctx.alloc, ctx.timeout) catch |err| {
                if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                return;
            };
            ctx.results[idx] = status;
        }
    };

    var ctx: StatusCtx = .{
        .net = net,
        .alloc = backing_alloc,
        .timeout = opts.status_timeout,
        .peer_uris = peer_uris,
        .results = results,
    };
    try run_pool(net.io, peer_uris.len, opts.max_concurrent_uploads, &ctx, StatusCtx.work);

    var nodes_info: std.ArrayList(shard_split.NodeInfo) = .empty;
    for (peer_uris, results) |uri, maybe_status| {
        const node_status = maybe_status orelse continue;
        try nodes_info.append(out_alloc, .{
            .target = .{ .remote = uri },
            .free_bytes = node_status.total_capacity -| node_status.used_capacity,
            .availability = node_status.availability,
        });
    }

    return nodes_info.toOwnedSlice(out_alloc);
}

fn upload_shards(
    net: NetContext,
    backing_alloc: std.mem.Allocator,
    shard_store: *const store.ShardStore,
    shard_disk: *const disk.ShardDisk,
    file_hash: [shard.HASH_LENGTH]u8,
    allocations: []const shard_split.NodeAllocation,
    data_shards: []const []const u8,
    parity_shards: []const []const u8,
    opts: UploadOptions,
) !void {
    const total_shards = data_shards.len + parity_shards.len;
    if (total_shards == 0) return;
    if (total_shards > std.math.maxInt(u32)) return shard.ShardError.InvalidShardIndex;
    const data_shards_len: u32 = @intCast(data_shards.len);

    const tasks = try backing_alloc.alloc(ShardTask, total_shards);
    defer backing_alloc.free(tasks);

    const batches = try backing_alloc.alloc(PeerShardBatch, allocations.len);
    defer backing_alloc.free(batches);

    var batch_idx: usize = 0;
    var task_idx: usize = 0;
    var data_shard_idx: u32 = 0;
    var parity_shard_idx: u32 = 0;
    for (allocations) |allocation| {
        const batch_start = task_idx;
        for (0..allocation.shard_counts.data) |_| {
            tasks[task_idx] = .{
                .shard_idx = data_shard_idx,
                .data = data_shards[data_shard_idx],
            };
            task_idx += 1;
            data_shard_idx += 1;
        }

        for (0..allocation.shard_counts.parity) |_| {
            // Pre-sum with data_shards length to get true storage idx
            const shard_idx: u32 = data_shards_len + parity_shard_idx;
            tasks[task_idx] = .{
                .shard_idx = shard_idx,
                .data = parity_shards[parity_shard_idx],
            };
            task_idx += 1;
            parity_shard_idx += 1;
        }

        if (task_idx > batch_start) {
            batches[batch_idx] = .{
                .target = allocation.target,
                .shards = tasks[batch_start..task_idx],
            };
            batch_idx += 1;
        }
    }

    const active_batches = batches[0..batch_idx];
    if (active_batches.len == 0) return;

    const UploadCtx = struct {
        net: NetContext,
        alloc: std.mem.Allocator,
        shard_store: *const store.ShardStore,
        shard_disk: *const disk.ShardDisk,
        file_hash: [shard.HASH_LENGTH]u8,
        batches: []const PeerShardBatch,
        upload_timeout: std.Io.Duration,
        err_code: std.atomic.Value(u16) = .init(0),

        fn work(ctx: *@This(), idx: usize) std.Io.Cancelable!void {
            upload_shard_batch(
                ctx.net,
                ctx.alloc,
                ctx.shard_store,
                ctx.shard_disk,
                ctx.file_hash,
                ctx.batches[idx],
                ctx.upload_timeout,
            ) catch |err| {
                if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                _ = ctx.err_code.cmpxchgStrong(0, @intFromError(err), .release, .monotonic);
            };
        }
    };

    var ctx: UploadCtx = .{
        .net = net,
        .alloc = backing_alloc,
        .shard_store = shard_store,
        .shard_disk = shard_disk,
        .file_hash = file_hash,
        .batches = active_batches,
        .upload_timeout = opts.upload_timeout,
    };
    try run_pool(net.io, active_batches.len, opts.max_concurrent_uploads, &ctx, UploadCtx.work);

    const code = ctx.err_code.load(.acquire);
    if (code != 0) return @errorFromInt(code);
}

fn upload_shard_batch(
    net: NetContext,
    alloc: std.mem.Allocator,
    shard_store: *const store.ShardStore,
    shard_disk: *const disk.ShardDisk,
    file_hash: [shard.HASH_LENGTH]u8,
    batch: PeerShardBatch,
    upload_timeout: std.Io.Duration,
) !void {
    // Shards targeting the same peer run sequentially so each peer uses
    // 1 connection and reuses HTTP/1.1 keep-alive without competing streams.
    var peer_conn: ?protocol.PeerConn = switch (batch.target) {
        .local => null,
        .remote => |peer_uri| protocol.PeerConn.init_uri(
            net.io,
            net.trans,
            peer_uri,
            net.default_port,
        ) catch null,
    };
    defer if (peer_conn) |*pc| pc.close();

    var store_conn = try shard_store.get_conn();
    defer store_conn.deinit();

    for (batch.shards) |task| {
        const uploaded = if (peer_conn) |*pc| blk: {
            break :blk pc.upload_shard(file_hash, task.shard_idx, task.data, upload_timeout) catch |err| {
                if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                break :blk false;
            };
        } else false;

        if (uploaded) {
            try store_conn.store_remote_shard(file_hash, task.shard_idx, batch.target.remote);
        } else {
            // Path handles the local shard that stays on device as well as
            // failed remote shards queued locally for later promotion.
            const shard_fpath = try shard_disk.write_shard(
                alloc,
                file_hash,
                task.shard_idx,
                task.data,
            );
            defer alloc.free(shard_fpath);
            errdefer shard_disk.delete_shard(shard_fpath);

            try store_conn.store_local_shard(
                file_hash,
                task.shard_idx,
                shard_fpath,
                true,
                batch.target == .remote,
                task.data.len,
            );
        }
    }
}

const ShardTarget = struct {
    data_received: []?[]const u8,
    parity_received: []?[]const u8,
    fetched_data: *usize,
    fetched_total: *usize,
    expected_shard_size: u64,

    fn record(self: *const ShardTarget, idx: u32, bytes: []const u8) bool {
        const idx_usize: usize = @intCast(idx);
        if (idx_usize < self.data_received.len) {
            if (self.data_received[idx_usize] == null) {
                self.data_received[idx_usize] = bytes;
                self.fetched_data.* += 1;
                self.fetched_total.* += 1;
                return true;
            }
        } else {
            const p_idx = idx_usize - self.data_received.len;
            if (self.parity_received[p_idx] == null) {
                self.parity_received[p_idx] = bytes;
                self.fetched_total.* += 1;
                return true;
            }
        }
        return false;
    }
};

fn fetch_one_shard(
    net: NetContext,
    alloc: std.mem.Allocator,
    file_hash: [shard.HASH_LENGTH]u8,
    expected_size: u64,
    job: store.ShardLocation,
    timeout: std.Io.Duration,
) error{Canceled}!?[]u8 {
    var conn = protocol.PeerConn.init_uri(net.io, net.trans, job.uri, net.default_port) catch return null;
    defer conn.close();

    const bytes = conn.download_shard(alloc, file_hash, job.idx, timeout) catch |err| {
        return if (@as(anyerror, err) == error.Canceled) error.Canceled else null;
    };
    if (bytes.len != expected_size) {
        alloc.free(bytes);
        return null;
    }
    return bytes;
}

fn fetch_remote_shards(
    net: NetContext,
    backing_alloc: std.mem.Allocator,
    arena_alloc: std.mem.Allocator,
    file_hash: [shard.HASH_LENGTH]u8,
    jobs: []const store.ShardLocation,
    target: ShardTarget,
    needed_remote: usize,
    total_timeout: std.Io.Duration,
    hedge_timeout: std.Io.Duration,
) !void {
    if (jobs.len == 0 or needed_remote == 0) return;

    const State = struct {
        net: NetContext,
        backing_alloc: std.mem.Allocator,
        arena_alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
        target: ShardTarget,
        deadline_ns: i64,
        mutex: std.Io.Mutex = .init,
        cond: std.Io.Condition = .init,
        in_flight: usize = 0,
        succeeded: usize = 0,

        fn work(s: *@This(), job: store.ShardLocation) std.Io.Cancelable!void {
            defer {
                s.mutex.lockUncancelable(s.net.io);
                s.in_flight -= 1;
                s.cond.signal(s.net.io);
                s.mutex.unlock(s.net.io);
            }

            const rem = if (s.deadline_ns > 0) s.deadline_ns - std.Io.Timestamp.now(s.net.io, .boot).nanoseconds else 0;
            if (s.deadline_ns > 0 and rem <= 0) return;
            const timeout: std.Io.Duration = if (s.deadline_ns > 0) .{ .nanoseconds = rem } else .zero;

            const bytes = (try fetch_one_shard(s.net, s.backing_alloc, s.file_hash, s.target.expected_shard_size, job, timeout)) orelse return;
            defer s.backing_alloc.free(bytes);

            s.mutex.lockUncancelable(s.net.io);
            defer s.mutex.unlock(s.net.io);
            const copy = s.arena_alloc.dupe(u8, bytes) catch return;
            if (s.target.record(job.idx, copy)) s.succeeded += 1;
        }
    };

    const start_ns = std.Io.Timestamp.now(net.io, .boot).nanoseconds;
    var state: State = .{
        .net = net,
        .backing_alloc = backing_alloc,
        .arena_alloc = arena_alloc,
        .file_hash = file_hash,
        .target = target,
        .deadline_ns = if (total_timeout.nanoseconds > 0) start_ns + total_timeout.nanoseconds else 0,
    };

    var group: std.Io.Group = .init;
    defer group.cancel(net.io);

    state.mutex.lockUncancelable(net.io);
    defer state.mutex.unlock(net.io);

    var next_idx: usize = 0;
    while (state.succeeded < needed_remote) {
        while (next_idx < jobs.len and state.succeeded + state.in_flight < needed_remote) : (next_idx += 1) {
            state.in_flight += 1;
            group.concurrent(net.io, State.work, .{ &state, jobs[next_idx] }) catch {
                group.async(net.io, State.work, .{ &state, jobs[next_idx] });
            };
        }

        if (state.in_flight == 0 and next_idx >= jobs.len) break;

        const rem_ns = if (state.deadline_ns > 0) state.deadline_ns - std.Io.Timestamp.now(net.io, .boot).nanoseconds else std.math.maxInt(i64);
        if (rem_ns <= 0) break;
        const wait_ns = if (next_idx < jobs.len and hedge_timeout.nanoseconds > 0) @min(rem_ns, hedge_timeout.nanoseconds) else rem_ns;

        state.cond.waitTimeout(net.io, &state.mutex, .{
            .duration = .{ .raw = .{ .nanoseconds = @intCast(wait_ns) }, .clock = .awake },
        }) catch |err| switch (err) {
            error.Timeout => if (next_idx < jobs.len and state.succeeded < needed_remote) {
                state.in_flight += 1;
                group.concurrent(net.io, State.work, .{ &state, jobs[next_idx] }) catch {
                    group.async(net.io, State.work, .{ &state, jobs[next_idx] });
                };
                next_idx += 1;
            },
            error.Canceled => return error.Canceled,
        };
    }
}

fn contains_ip(list: []const []const u8, target: []const u8) bool {
    for (list) |item| {
        if (std.mem.eql(u8, item, target)) return true;
    }
    return false;
}

fn write_restored_file(io: std.Io, dest_path: []const u8, bytes: []const u8) !void {
    if (std.fs.path.dirname(dest_path)) |parent| {
        if (parent.len > 0) {
            try std.Io.Dir.cwd().createDirPath(io, parent);
        }
    }
    const f = try std.Io.Dir.createFileAbsolute(io, dest_path, .{});
    defer f.close(io);
    if (bytes.len > 0) {
        try f.writePositionalAll(io, bytes, 0);
    }
}

// ============================================================================
// Tests
// ============================================================================

test "client: public API compiles" {
    _ = Client;
    _ = Client.upload_file;
    _ = Client.download_file;
    _ = Client.used_capacity;
}

test "client: Client borrows externally owned config, tailscale node, and shard store" {
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const data_dir = dir_buf[0..dir_len];

    var ts_node = try tailscale.Node.init(.{
        .hostname = "tailstore-client-test",
    });
    defer ts_node.disconnect() catch {};

    const cfg: config_mod.Config = .{
        .fault_tolerance = .{ .high = 2, .low = 1 },
        .availability = .high,
        .capacity_bytes = 1048576,
    };

    const s = try store.ShardStore.init(io, data_dir);
    const d = try disk.ShardDisk.init(io, data_dir);

    const c: Client = .{
        .ts_node = &ts_node,
        .config = &cfg,
        .shard_store = &s,
        .shard_disk = &d,
    };
    try std.testing.expectEqual(@as(u64, 1048576), c.config.capacity_bytes);
    try std.testing.expectEqual(@as(u64, 0), c.used_capacity());
    try std.testing.expect(c.ts_node.sd >= 0);
}

test "client: download_file restores to original file_path (creating missing parent dirs) and supports out_path override" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const root_dir = dir_buf[0..dir_len];

    try tmp.dir.createDirPath(io, "data");
    try tmp.dir.createDirPath(io, "nested/sub");
    const data_dir = try std.fs.path.join(alloc, &.{ root_dir, "data" });
    defer alloc.free(data_dir);

    const orig_path = try std.fs.path.join(alloc, &.{ root_dir, "nested/sub/photo.bin" });
    defer alloc.free(orig_path);

    const payload = "original file bytes to be offloaded and restored to original path!";
    {
        const f = try std.Io.Dir.createFileAbsolute(io, orig_path, .{});
        defer f.close(io);
        try f.writePositionalAll(io, payload, 0);
    }

    const shard_counts: shard.ShardCounts = .{ .data = 3, .parity = 2 };
    const shard_size: u64 = std.math.divCeil(u64, payload.len, shard_counts.data) catch 1;
    var sharded = try shard.ShardedFile.init(io, alloc, orig_path, shard_counts, shard_size);
    defer sharded.deinit(alloc);

    const s = try store.ShardStore.init(io, data_dir);
    const d = try disk.ShardDisk.init(io, data_dir);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&sharded.metadata);

        for (sharded.data.shards, 0..) |shard_bytes, idx| {
            const spath = try d.write_shard(alloc, sharded.metadata.hash, @intCast(idx), shard_bytes);
            defer alloc.free(spath);
            try store_conn.store_local_shard(sharded.metadata.hash, @intCast(idx), spath, true, false, shard_bytes.len);
        }
    }

    // Delete both the original file and its parent directory to simulate offload + dir removal.
    try std.Io.Dir.deleteFileAbsolute(io, orig_path);
    try tmp.dir.deleteTree(io, "nested");

    var ts_node = try tailscale.Node.init(.{
        .hostname = "tailstore-restore-test",
        .control_url = "http://127.0.0.1:1",
    });
    defer ts_node.disconnect() catch {};

    const cfg: config_mod.Config = .{
        .fault_tolerance = .{ .high = 1, .low = 0 },
        .availability = .high,
        .capacity_bytes = 1024 * 1024,
    };
    const c: Client = .{
        .ts_node = &ts_node,
        .config = &cfg,
        .shard_store = &s,
        .shard_disk = &d,
    };

    // 1. out_path == null restores back to the original file_path stored in SQLite.
    var restored = try c.download_file(io, alloc, sharded.metadata.hash, null);
    defer restored.deinit(alloc);

    try std.testing.expectEqualStrings(orig_path, restored.file_path);
    try std.testing.expectEqual(@as(u64, payload.len), restored.size);

    const disk_bytes = try std.Io.Dir.cwd().readFileAlloc(io, orig_path, alloc, .limited(1024));
    defer alloc.free(disk_bytes);
    try std.testing.expectEqualSlices(u8, payload, disk_bytes);

    // 2. Explicit out_path writes to the alternate destination instead.
    const alt_path = try std.fs.path.join(alloc, &.{ root_dir, "alt/restored.bin" });
    defer alloc.free(alt_path);

    var alt_restored = try c.download_file(io, alloc, sharded.metadata.hash, alt_path);
    defer alt_restored.deinit(alloc);

    try std.testing.expectEqualStrings(alt_path, alt_restored.file_path);
    const alt_bytes = try std.Io.Dir.cwd().readFileAlloc(io, alt_path, alloc, .limited(1024));
    defer alloc.free(alt_bytes);
    try std.testing.expectEqualSlices(u8, payload, alt_bytes);
}

test "client: HTTP transport round-trips /status, /shards/upload, /shards, and 507/500 errors over TCP" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const data_dir = dir_buf[0..dir_len];

    const s = try store.ShardStore.init(io, data_dir);
    const d = try disk.ShardDisk.init(io, data_dir);

    var srv: server.Server = .{
        .io = io,
        .alloc = alloc,
        .config = .{
            .fault_tolerance = .{ .high = 1, .low = 0 },
            .availability = .high,
            .capacity_bytes = 4096,
        },
        .shard_store = &s,
        .shard_disk = &d,
        .since_online = std.Io.Timestamp.now(io, .real),
    };

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var tcp_server = try addr.listen(io, .{ .reuse_address = true });
    defer tcp_server.deinit(io);
    const port = tcp_server.socket.address.getPort();

    const srv_thread = try std.Thread.spawn(.{}, server.Server.serve_tcp, .{ &srv, &tcp_server });
    defer {
        srv.stop();
        if ((tailscale.Transport{ .tcp = {} }).dial(io, "127.0.0.1", port)) |c_val| {
            var c = c_val;
            c.close();
        } else |_| {}
        srv_thread.join();
    }

    var peer_conn = protocol.PeerConn.init(io, .tcp, .{ .host = "127.0.0.1", .port = port });
    defer peer_conn.close();

    // 1. Query /status
    const st0 = try peer_conn.get_status(alloc, .zero);
    try std.testing.expectEqual(shard_split.Availability.high, st0.availability);
    try std.testing.expectEqual(@as(u64, 4096), st0.total_capacity);
    try std.testing.expectEqual(@as(u64, 0), st0.used_capacity);

    // 2. Upload a shard over the same keep-alive connection
    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x42);
    const payload = "hello peer shard payload!";
    const ok = try peer_conn.upload_shard(file_hash, 2, payload, .zero);
    try std.testing.expect(ok);

    // 3. Verify used_capacity updated on /status (from local_shards DB sum)
    const st1 = try peer_conn.get_status(alloc, .zero);
    try std.testing.expectEqual(@as(u64, payload.len), st1.used_capacity);

    // 4. Download the shard back over the same keep-alive connection
    const downloaded = try peer_conn.download_shard(alloc, file_hash, 2, .zero);
    defer alloc.free(downloaded);
    try std.testing.expectEqualSlices(u8, payload, downloaded);

    // 5. Over-capacity upload returns 507 -> upload_shard returns false
    const too_big = try alloc.alloc(u8, 5000);
    defer alloc.free(too_big);
    @memset(too_big, 0xaa);
    const ok_big = try peer_conn.upload_shard(file_hash, 3, too_big, .zero);
    try std.testing.expect(!ok_big);

    // 6. Fault-injected 500 -> upload_shard returns false
    srv.fail_upload_status = .internal_server_error;
    const ok_500 = try peer_conn.upload_shard(file_hash, 4, "small", .zero);
    try std.testing.expect(!ok_500);
}

const MockPeerConfig = struct {
    status_body: []const u8 =
        \\{"availability":"high","since_online":{"nanoseconds":1},"total_capacity":1000000,"used_capacity":100000}
    ,
    status_code: std.http.Status = .ok,
    status_delay: ?std.Io.Duration = null,
    close_on_status: bool = false,
    upload_status: std.http.Status = .ok,
    upload_response_body: []const u8 = "ok",
    upload_delay: ?std.Io.Duration = null,
    close_on_upload: bool = false,
    fail_first_n_uploads: usize = 0,
    force_close_keep_alive: bool = false,
    shard_body: []const u8 = "shard-00",
    shard_status: std.http.Status = .ok,
    shard_delay: ?std.Io.Duration = null,
    shared_in_flight: ?*std.atomic.Value(usize) = null,
    shared_peak_in_flight: ?*std.atomic.Value(usize) = null,
};

const MockPeerServer = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    cfg: MockPeerConfig,
    net_server: std.Io.net.Server,
    group: std.Io.Group = .init,
    addr_buf: [32]u8 = undefined,
    addr_len: usize = 0,

    accepted_conns: std.atomic.Value(usize) = .init(0),
    active_uploads: std.atomic.Value(usize) = .init(0),
    max_concurrent_uploads: std.atomic.Value(usize) = .init(0),
    status_count: std.atomic.Value(usize) = .init(0),
    upload_attempts: std.atomic.Value(usize) = .init(0),
    upload_count: std.atomic.Value(usize) = .init(0),
    shard_get_count: std.atomic.Value(usize) = .init(0),

    mutex: std.Io.Mutex = .init,
    received: std.ArrayList(protocol.ShardPayload) = .empty,

    fn start(io: std.Io, alloc: std.mem.Allocator, cfg: MockPeerConfig) !*MockPeerServer {
        const self = try alloc.create(MockPeerServer);
        errdefer alloc.destroy(self);

        const listen_addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
        const net_server = try listen_addr.listen(io, .{ .reuse_address = true });
        errdefer {
            var s = net_server;
            s.deinit(io);
        }

        self.* = .{
            .io = io,
            .alloc = alloc,
            .cfg = cfg,
            .net_server = net_server,
        };
        const formatted = try std.fmt.bufPrint(&self.addr_buf, "127.0.0.1:{d}", .{
            self.net_server.socket.address.getPort(),
        });
        self.addr_len = formatted.len;

        try self.group.concurrent(io, accept_loop, .{self});
        return self;
    }

    fn uri(self: *const MockPeerServer) []const u8 {
        return self.addr_buf[0..self.addr_len];
    }

    fn stop(self: *MockPeerServer) void {
        self.group.cancel(self.io);
        self.net_server.deinit(self.io);
        for (self.received.items) |item| {
            self.alloc.free(item.data);
        }
        self.received.deinit(self.alloc);
        const alloc = self.alloc;
        alloc.destroy(self);
    }

    fn record_peak(peak: *std.atomic.Value(usize), current: usize) void {
        var observed = peak.load(.monotonic);
        while (current > observed) {
            if (peak.cmpxchgWeak(observed, current, .monotonic, .monotonic)) |actual| {
                observed = actual;
            } else {
                break;
            }
        }
    }

    fn accept_loop(self: *MockPeerServer) std.Io.Cancelable!void {
        while (true) {
            const stream = self.net_server.accept(self.io) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => return,
            };
            _ = self.accepted_conns.fetchAdd(1, .monotonic);
            self.group.concurrent(self.io, handle_conn, .{ self, stream }) catch {
                stream.close(self.io);
                return;
            };
        }
    }

    fn handle_conn(self: *MockPeerServer, stream: std.Io.net.Stream) std.Io.Cancelable!void {
        defer stream.close(self.io);

        var read_buf: [8192]u8 = undefined;
        var write_buf: [4096]u8 = undefined;
        var net_reader = stream.reader(self.io, &read_buf);
        var net_writer = stream.writer(self.io, &write_buf);
        var http_server = std.http.Server.init(&net_reader.interface, &net_writer.interface);

        while (true) {
            var req = http_server.receiveHead() catch |err| switch (err) {
                error.HttpConnectionClosing => return,
                else => return,
            };

            switch (protocol.parse_route(req.head.method, req.head.target)) {
                .status => {
                    if (self.cfg.shared_in_flight) |shared| {
                        const shared_cur = shared.fetchAdd(1, .acq_rel) + 1;
                        if (self.cfg.shared_peak_in_flight) |shared_peak| {
                            record_peak(shared_peak, shared_cur);
                        }
                    }
                    defer if (self.cfg.shared_in_flight) |shared| {
                        _ = shared.fetchSub(1, .acq_rel);
                    };

                    _ = self.status_count.fetchAdd(1, .monotonic);
                    if (self.cfg.status_delay) |delay| {
                        try self.io.sleep(delay, .awake);
                    }
                    if (self.cfg.close_on_status) return;
                    req.respond(self.cfg.status_body, .{
                        .status = self.cfg.status_code,
                        .keep_alive = req.head.keep_alive and !self.cfg.force_close_keep_alive,
                    }) catch return;
                },
                .get_shard => {
                    _ = self.shard_get_count.fetchAdd(1, .monotonic);
                    if (self.cfg.shard_delay) |delay| {
                        try self.io.sleep(delay, .awake);
                    }
                    req.respond(self.cfg.shard_body, .{
                        .status = self.cfg.shard_status,
                        .keep_alive = req.head.keep_alive and !self.cfg.force_close_keep_alive,
                    }) catch return;
                },
                .upload_shard => {
                    const attempt = self.upload_attempts.fetchAdd(1, .monotonic);
                    const should_fail = self.cfg.fail_first_n_uploads == 0 or attempt < self.cfg.fail_first_n_uploads;
                    const effective_close = self.cfg.close_on_upload and should_fail;
                    const effective_status = if (should_fail) self.cfg.upload_status else .ok;

                    const local_cur = self.active_uploads.fetchAdd(1, .acq_rel) + 1;
                    defer _ = self.active_uploads.fetchSub(1, .acq_rel);
                    record_peak(&self.max_concurrent_uploads, local_cur);

                    if (self.cfg.shared_in_flight) |shared| {
                        const shared_cur = shared.fetchAdd(1, .acq_rel) + 1;
                        if (self.cfg.shared_peak_in_flight) |shared_peak| {
                            record_peak(shared_peak, shared_cur);
                        }
                    }
                    defer if (self.cfg.shared_in_flight) |shared| {
                        _ = shared.fetchSub(1, .acq_rel);
                    };

                    var body_buf: [4096]u8 = undefined;
                    const body_reader = req.readerExpectNone(&body_buf);
                    var body_out: std.Io.Writer.Allocating = .init(self.alloc);
                    defer body_out.deinit();
                    _ = body_reader.streamRemaining(&body_out.writer) catch return;

                    if (self.cfg.upload_delay) |delay| {
                        try self.io.sleep(delay, .awake);
                    }

                    if (effective_close) return;

                    if (effective_status == .ok) {
                        const parsed = protocol.ShardPayload.from_bytes(body_out.written()) catch {
                            req.respond("bad payload", .{ .status = .bad_request }) catch return;
                            continue;
                        };
                        const duped_data = self.alloc.dupe(u8, parsed.data) catch return;
                        self.mutex.lockUncancelable(self.io);
                        self.received.append(self.alloc, .{
                            .file_hash = parsed.file_hash,
                            .idx = parsed.idx,
                            .data = duped_data,
                        }) catch {
                            self.mutex.unlock(self.io);
                            self.alloc.free(duped_data);
                            return;
                        };
                        self.mutex.unlock(self.io);
                        _ = self.upload_count.fetchAdd(1, .monotonic);
                    }

                    req.respond(self.cfg.upload_response_body, .{
                        .status = effective_status,
                        .keep_alive = req.head.keep_alive and !self.cfg.force_close_keep_alive,
                    }) catch return;
                },
                .bad_request => |msg| {
                    req.respond(msg, .{ .status = .bad_request }) catch return;
                },
                .not_found => {
                    req.respond("not found", .{ .status = .not_found }) catch return;
                },
            }
        }
    }
};

test "client: fetch_remote_shards requests only k peers first and expands on failure or stall" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;
    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x51);

    // Case 1: All healthy — only the first k=2 peers should be contacted; peer3 gets 0 requests.
    {
        const peer1 = try MockPeerServer.start(io, alloc, .{ .shard_body = "shard-00" });
        defer peer1.stop();
        const peer2 = try MockPeerServer.start(io, alloc, .{ .shard_body = "shard-01" });
        defer peer2.stop();
        const peer3 = try MockPeerServer.start(io, alloc, .{ .shard_body = "shard-02" });
        defer peer3.stop();

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();

        const jobs = [_]store.ShardLocation{
            .{ .idx = 0, .uri = peer1.uri() },
            .{ .idx = 1, .uri = peer2.uri() },
            .{ .idx = 2, .uri = peer3.uri() },
        };
        var data_received = [_]?[]const u8{ null, null };
        var parity_received = [_]?[]const u8{null};
        var fetched_data: usize = 0;
        var fetched_total: usize = 0;

        try fetch_remote_shards(
            .{ .io = io, .trans = .tcp },
            alloc,
            arena.allocator(),
            file_hash,
            &jobs,
            .{
                .data_received = &data_received,
                .parity_received = &parity_received,
                .fetched_data = &fetched_data,
                .fetched_total = &fetched_total,
                .expected_shard_size = 8,
            },
            2,
            .fromSeconds(2),
            .fromMilliseconds(200),
        );

        try std.testing.expectEqual(@as(usize, 2), fetched_total);
        try std.testing.expectEqual(@as(usize, 1), peer1.shard_get_count.load(.monotonic));
        try std.testing.expectEqual(@as(usize, 1), peer2.shard_get_count.load(.monotonic));
        try std.testing.expectEqual(@as(usize, 0), peer3.shard_get_count.load(.monotonic));
    }

    // Case 2: First peer fails (500), second stalls -> backup peers 3 and 4 are brought in.
    {
        const peer_fail = try MockPeerServer.start(io, alloc, .{ .shard_status = .internal_server_error });
        defer peer_fail.stop();
        const peer_stall = try MockPeerServer.start(io, alloc, .{ .shard_delay = .fromSeconds(5) });
        defer peer_stall.stop();
        const peer_backup_1 = try MockPeerServer.start(io, alloc, .{ .shard_body = "backup-1" });
        defer peer_backup_1.stop();
        const peer_backup_2 = try MockPeerServer.start(io, alloc, .{ .shard_body = "backup-2" });
        defer peer_backup_2.stop();

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();

        const jobs = [_]store.ShardLocation{
            .{ .idx = 0, .uri = peer_fail.uri() },
            .{ .idx = 1, .uri = peer_stall.uri() },
            .{ .idx = 2, .uri = peer_backup_1.uri() },
            .{ .idx = 3, .uri = peer_backup_2.uri() },
        };
        var data_received = [_]?[]const u8{ null, null };
        var parity_received = [_]?[]const u8{ null, null };
        var fetched_data: usize = 0;
        var fetched_total: usize = 0;

        const start_ts = std.Io.Timestamp.now(io, .boot);
        try fetch_remote_shards(
            .{ .io = io, .trans = .tcp },
            alloc,
            arena.allocator(),
            file_hash,
            &jobs,
            .{
                .data_received = &data_received,
                .parity_received = &parity_received,
                .fetched_data = &fetched_data,
                .fetched_total = &fetched_total,
                .expected_shard_size = 8,
            },
            2,
            .fromSeconds(2),
            .fromMilliseconds(100),
        );
        const elapsed_ms = @divTrunc(start_ts.untilNow(io, .boot).nanoseconds, std.time.ns_per_ms);

        try std.testing.expectEqual(@as(usize, 2), fetched_total);
        try std.testing.expectEqualStrings("backup-1", parity_received[0].?);
        try std.testing.expectEqualStrings("backup-2", parity_received[1].?);
        try std.testing.expect(elapsed_ms < 1000);
    }
}

test "client: fetch_peer_statuses queries peers concurrently and skips failing or timed-out peers" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const peer_ok_1 = try MockPeerServer.start(io, alloc, .{
        .status_body =
        \\{"availability":"high","since_online":{"nanoseconds":10},"total_capacity":5000,"used_capacity":1000}
        ,
        .status_delay = .fromMilliseconds(40),
    });
    defer peer_ok_1.stop();

    const peer_ok_2 = try MockPeerServer.start(io, alloc, .{
        .status_body =
        \\{"availability":"low","since_online":{"nanoseconds":20},"total_capacity":9000,"used_capacity":3000}
        ,
        .status_delay = .fromMilliseconds(40),
    });
    defer peer_ok_2.stop();

    const peer_err = try MockPeerServer.start(io, alloc, .{
        .status_code = .internal_server_error,
    });
    defer peer_err.stop();

    const peer_hang = try MockPeerServer.start(io, alloc, .{
        .status_delay = .fromSeconds(2),
    });
    defer peer_hang.stop();

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const peers = [_][]const u8{
        peer_ok_1.uri(),
        peer_err.uri(),
        peer_hang.uri(),
        peer_ok_2.uri(),
    };

    const start_ts = std.Io.Timestamp.now(io, .boot);
    const nodes_info = try fetch_peer_statuses(.{ .io = io, .trans = .tcp }, alloc, arena.allocator(), &peers, .{
        .max_concurrent_uploads = 4,
        .status_timeout = .fromMilliseconds(150),
    });
    const elapsed_ms = @divTrunc(start_ts.untilNow(io, .boot).nanoseconds, std.time.ns_per_ms);

    try std.testing.expectEqual(@as(usize, 2), nodes_info.len);
    try std.testing.expectEqualStrings(peer_ok_1.uri(), nodes_info[0].target.remote);
    try std.testing.expectEqual(@as(u64, 4000), nodes_info[0].free_bytes);
    try std.testing.expectEqual(shard_split.Availability.high, nodes_info[0].availability);

    try std.testing.expectEqualStrings(peer_ok_2.uri(), nodes_info[1].target.remote);
    try std.testing.expectEqual(@as(u64, 6000), nodes_info[1].free_bytes);
    try std.testing.expectEqual(shard_split.Availability.low, nodes_info[1].availability);

    // Must return well before peer_hang's 2s sleep.
    try std.testing.expect(elapsed_ms < 1000);
}

test "client: upload_shards uploads concurrently across peers with zero-copy wire format" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    var shared_in_flight: std.atomic.Value(usize) = .init(0);
    var shared_peak: std.atomic.Value(usize) = .init(0);

    const peer1 = try MockPeerServer.start(io, alloc, .{
        .upload_delay = .fromMilliseconds(80),
        .shared_in_flight = &shared_in_flight,
        .shared_peak_in_flight = &shared_peak,
    });
    defer peer1.stop();

    const peer2 = try MockPeerServer.start(io, alloc, .{
        .upload_delay = .fromMilliseconds(80),
        .shared_in_flight = &shared_in_flight,
        .shared_peak_in_flight = &shared_peak,
    });
    defer peer2.stop();

    const peer3 = try MockPeerServer.start(io, alloc, .{
        .upload_delay = .fromMilliseconds(80),
        .shared_in_flight = &shared_in_flight,
        .shared_peak_in_flight = &shared_peak,
    });
    defer peer3.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x42);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x11);
    const meta: shard.FileMetadata = .{
        .file_uri = "/tmp/test.bin",
        .key = key,
        .hash = file_hash,
        .original_size = 36,
        .shard_size = 12,
        .shard_counts = .{ .data = 3, .parity = 1 },
    };
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&meta);
    }

    const data_shards = [_][]const u8{
        "data-shard-0",
        "data-shard-1",
        "data-shard-2",
    };
    const parity_shards = [_][]const u8{
        "parity-shd-0",
    };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer1.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer2.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer3.uri() }, .shard_counts = .{ .data = 0, .parity = 1 } },
        .{ .target = .local, .shard_counts = .{ .data = 1, .parity = 0 } },
    };

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        .{ .max_concurrent_uploads = 8 },
    );

    // Deterministic proof that multiple remote peers uploaded concurrently.
    try std.testing.expect(shared_peak.load(.monotonic) >= 2);

    try std.testing.expectEqual(@as(usize, 1), peer1.received.items.len);
    try std.testing.expectEqual(@as(u32, 0), peer1.received.items[0].idx);
    try std.testing.expectEqualSlices(u8, &file_hash, &peer1.received.items[0].file_hash);
    try std.testing.expectEqualSlices(u8, "data-shard-0", peer1.received.items[0].data);

    try std.testing.expectEqual(@as(usize, 1), peer2.received.items.len);
    try std.testing.expectEqual(@as(u32, 1), peer2.received.items[0].idx);
    try std.testing.expectEqualSlices(u8, "data-shard-1", peer2.received.items[0].data);

    try std.testing.expectEqual(@as(usize, 1), peer3.received.items.len);
    try std.testing.expectEqual(@as(u32, 3), peer3.received.items[0].idx);
    try std.testing.expectEqualSlices(u8, "parity-shd-0", peer3.received.items[0].data);

    var store_conn = try s.get_conn();
    defer store_conn.deinit();

    // Only the 1 local shard (12 bytes) counts toward used_bytes.
    try std.testing.expectEqual(@as(u64, 12), store_conn.used_bytes());

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const records = (try store_conn.get_file_shards(arena.allocator(), file_hash, true)).?;
    try std.testing.expectEqual(@as(usize, 4), records.shards.len);

    try std.testing.expectEqualStrings(peer1.uri(), records.shards[0].uri);
    try std.testing.expect(!records.shards[0].remote_queue);

    try std.testing.expectEqualStrings(peer2.uri(), records.shards[1].uri);
    try std.testing.expect(!records.shards[1].remote_queue);

    // Local shard idx 2 stored on disk.
    try std.testing.expect(!records.shards[2].remote_queue);
    const local_file = try std.Io.Dir.openFileAbsolute(io, records.shards[2].uri, .{});
    defer local_file.close(io);
    var local_buf: [12]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 12), try local_file.readPositionalAll(io, &local_buf, 0));
    try std.testing.expectEqualSlices(u8, "data-shard-2", &local_buf);

    try std.testing.expectEqualStrings(peer3.uri(), records.shards[3].uri);
    try std.testing.expect(!records.shards[3].remote_queue);
}

test "client: upload_shards serializes per-peer uploads and reuses keep-alive connection" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    const peer = try MockPeerServer.start(io, alloc, .{
        .upload_delay = .fromMilliseconds(15),
    });
    defer peer.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x7c);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x22);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/keepalive.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 16,
            .shard_size = 8,
            .shard_counts = .{ .data = 1, .parity = 3 },
        });
    }

    const data_shards = [_][]const u8{"shard-d0"};
    const parity_shards = [_][]const u8{ "shard-p0", "shard-p1", "shard-p2" };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer.uri() }, .shard_counts = .{ .data = 1, .parity = 3 } },
    };

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        .{ .max_concurrent_uploads = 8 },
    );

    try std.testing.expectEqual(@as(usize, 4), peer.upload_count.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 1), peer.max_concurrent_uploads.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 1), peer.accepted_conns.load(.monotonic));
}

test "client: upload_shards falls back to local storage with remote_queue on HTTP 500 and connection drop" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    const peer_500 = try MockPeerServer.start(io, alloc, .{
        .upload_status = .internal_server_error,
    });
    defer peer_500.stop();

    const peer_drop = try MockPeerServer.start(io, alloc, .{
        .close_on_upload = true,
    });
    defer peer_drop.stop();

    const peer_ok = try MockPeerServer.start(io, alloc, .{});
    defer peer_ok.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x99);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x55);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/fallback.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 24,
            .shard_size = 12,
            .shard_counts = .{ .data = 2, .parity = 1 },
        });
    }

    const data_shards = [_][]const u8{ "fail-500-shd", "dropped-shrd" };
    const parity_shards = [_][]const u8{"healthy-shrd"};
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer_500.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer_drop.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer_ok.uri() }, .shard_counts = .{ .data = 0, .parity = 1 } },
    };

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        .{ .max_concurrent_uploads = 4 },
    );

    var store_conn = try s.get_conn();
    defer store_conn.deinit();

    // The two failed shards fell back to local_shards (24 bytes total).
    try std.testing.expectEqual(@as(u64, 24), store_conn.used_bytes());

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const records = (try store_conn.get_file_shards(arena.allocator(), file_hash, true)).?;
    try std.testing.expectEqual(@as(usize, 3), records.shards.len);

    // Shard 0 (HTTP 500) -> local fallback with remote_queue = true.
    try std.testing.expect(records.shards[0].remote_queue);
    {
        const f = try std.Io.Dir.openFileAbsolute(io, records.shards[0].uri, .{});
        defer f.close(io);
        var buf: [12]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 12), try f.readPositionalAll(io, &buf, 0));
        try std.testing.expectEqualSlices(u8, "fail-500-shd", &buf);
    }

    // Shard 1 (connection drop) -> local fallback with remote_queue = true.
    try std.testing.expect(records.shards[1].remote_queue);
    {
        const f = try std.Io.Dir.openFileAbsolute(io, records.shards[1].uri, .{});
        defer f.close(io);
        var buf: [12]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 12), try f.readPositionalAll(io, &buf, 0));
        try std.testing.expectEqualSlices(u8, "dropped-shrd", &buf);
    }

    // Shard 2 (healthy) -> remote URI with remote_queue = false.
    try std.testing.expectEqualStrings(peer_ok.uri(), records.shards[2].uri);
    try std.testing.expect(!records.shards[2].remote_queue);
}

fn closedLoopbackUri(io: std.Io, buf: []u8) ![]const u8 {
    const listen_addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var srv = try listen_addr.listen(io, .{ .reuse_address = true });
    const port = srv.socket.address.getPort();
    srv.deinit(io);
    return std.fmt.bufPrint(buf, "127.0.0.1:{d}", .{port});
}

test "client: max_concurrent_uploads bounds in-flight requests for status and uploads" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    var shared_in_flight: std.atomic.Value(usize) = .init(0);
    var shared_peak: std.atomic.Value(usize) = .init(0);

    var peers: [6]*MockPeerServer = undefined;
    var started: usize = 0;
    defer for (peers[0..started]) |p| p.stop();

    for (&peers) |*slot| {
        slot.* = try MockPeerServer.start(io, alloc, .{
            .status_delay = .fromMilliseconds(40),
            .upload_delay = .fromMilliseconds(40),
            .shared_in_flight = &shared_in_flight,
            .shared_peak_in_flight = &shared_peak,
        });
        started += 1;
    }

    var peer_uris: [6][]const u8 = undefined;
    for (peers, 0..) |p, i| peer_uris[i] = p.uri();

    // 1. Bound status discovery concurrency to 2.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const nodes_info = try fetch_peer_statuses(.{ .io = io, .trans = .tcp }, alloc, arena.allocator(), &peer_uris, .{
        .max_concurrent_uploads = 2,
        .status_timeout = .fromSeconds(2),
    });
    try std.testing.expectEqual(@as(usize, 6), nodes_info.len);
    const status_peak = shared_peak.load(.monotonic);
    try std.testing.expect(status_peak >= 1 and status_peak <= 2);

    // 2. Bound shard upload concurrency to 2.
    shared_peak.store(0, .monotonic);
    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x31);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x13);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/bounded.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 48,
            .shard_size = 8,
            .shard_counts = .{ .data = 6, .parity = 0 },
        });
    }

    const data_shards = [_][]const u8{
        "shard-00", "shard-01", "shard-02", "shard-03", "shard-04", "shard-05",
    };
    var allocations: [6]shard_split.NodeAllocation = undefined;
    for (peer_uris, 0..) |uri, i| {
        allocations[i] = .{ .target = .{ .remote = uri }, .shard_counts = .{ .data = 1, .parity = 0 } };
    }

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &.{},
        .{ .max_concurrent_uploads = 2 },
    );

    const upload_peak = shared_peak.load(.monotonic);
    try std.testing.expect(upload_peak >= 1 and upload_peak <= 2);
    for (peers) |p| {
        try std.testing.expectEqual(@as(usize, 1), p.upload_count.load(.monotonic));
    }

    // 3. max_concurrent_uploads = 0 clamps to 1 worker without hanging.
    shared_peak.store(0, .monotonic);
    const clamped_nodes = try fetch_peer_statuses(.{ .io = io, .trans = .tcp }, alloc, arena.allocator(), peer_uris[0..2], .{
        .max_concurrent_uploads = 0,
        .status_timeout = .fromSeconds(2),
    });
    try std.testing.expectEqual(@as(usize, 2), clamped_nodes.len);
    try std.testing.expectEqual(@as(usize, 1), shared_peak.load(.monotonic));
}

test "client: fetch_peer_statuses handles malformed JSON, EOF, unreachable peer, underflow, and zero timeout" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const peer_bad_json = try MockPeerServer.start(io, alloc, .{
        .status_body = "{not valid json",
    });
    defer peer_bad_json.stop();

    const peer_eof = try MockPeerServer.start(io, alloc, .{
        .close_on_status = true,
    });
    defer peer_eof.stop();

    const peer_underflow = try MockPeerServer.start(io, alloc, .{
        .status_body =
        \\{"availability":"low","since_online":{"nanoseconds":5},"total_capacity":500,"used_capacity":900}
        ,
    });
    defer peer_underflow.stop();

    var closed_buf: [32]u8 = undefined;
    const unreachable_uri = try closedLoopbackUri(io, &closed_buf);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    // Empty peer list fast path.
    const empty_res = try fetch_peer_statuses(.{ .io = io, .trans = .tcp }, alloc, arena.allocator(), &.{}, .{});
    try std.testing.expectEqual(@as(usize, 0), empty_res.len);

    // Mixed failing peers + capacity underflow with status_timeout = .zero (direct path).
    const peers = [_][]const u8{
        peer_bad_json.uri(),
        peer_eof.uri(),
        unreachable_uri,
        peer_underflow.uri(),
    };
    const nodes_info = try fetch_peer_statuses(.{ .io = io, .trans = .tcp }, alloc, arena.allocator(), &peers, .{
        .max_concurrent_uploads = 4,
        .status_timeout = .zero,
    });
    try std.testing.expectEqual(@as(usize, 1), nodes_info.len);
    try std.testing.expectEqualStrings(peer_underflow.uri(), nodes_info[0].target.remote);
    try std.testing.expectEqual(@as(u64, 0), nodes_info[0].free_bytes);
    try std.testing.expectEqual(shard_split.Availability.low, nodes_info[0].availability);

    // All peers failing returns an empty slice cleanly.
    const only_bad = [_][]const u8{ peer_bad_json.uri(), peer_eof.uri(), unreachable_uri };
    const none = try fetch_peer_statuses(.{ .io = io, .trans = .tcp }, alloc, arena.allocator(), &only_bad, .{
        .max_concurrent_uploads = 3,
        .status_timeout = .fromMilliseconds(200),
    });
    try std.testing.expectEqual(@as(usize, 0), none.len);
}

test "client: upload_shards recovers after mid-batch drop, HTTP 500 body, and Connection: close" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    const peer_drop_first = try MockPeerServer.start(io, alloc, .{
        .close_on_upload = true,
        .fail_first_n_uploads = 1,
    });
    defer peer_drop_first.stop();

    const peer_500_then_ok = try MockPeerServer.start(io, alloc, .{
        .upload_status = .internal_server_error,
        .upload_response_body = "temporary error payload that must be drained cleanly",
        .fail_first_n_uploads = 1,
    });
    defer peer_500_then_ok.stop();

    const peer_conn_close = try MockPeerServer.start(io, alloc, .{
        .force_close_keep_alive = true,
    });
    defer peer_conn_close.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xa4);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x4a);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/recovery.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 64,
            .shard_size = 8,
            .shard_counts = .{ .data = 5, .parity = 3 },
        });
    }

    const data_shards = [_][]const u8{
        "drop-sh0", "drop-sh1", "drop-sh2",
        "e500-sh3", "e500-sh4",
    };
    const parity_shards = [_][]const u8{
        "clse-sh5", "clse-sh6", "clse-sh7",
    };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer_drop_first.uri() }, .shard_counts = .{ .data = 3, .parity = 0 } },
        .{ .target = .{ .remote = peer_500_then_ok.uri() }, .shard_counts = .{ .data = 2, .parity = 0 } },
        .{ .target = .{ .remote = peer_conn_close.uri() }, .shard_counts = .{ .data = 0, .parity = 3 } },
    };

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        .{ .max_concurrent_uploads = 4 },
    );

    // peer_drop_first: shard 0 fell back locally, shards 1 & 2 reconnected and succeeded.
    try std.testing.expectEqual(@as(usize, 2), peer_drop_first.received.items.len);
    try std.testing.expect(peer_drop_first.accepted_conns.load(.monotonic) >= 2);

    // peer_500_then_ok: shard 3 got 500 with body, shard 4 reused keep-alive and succeeded.
    try std.testing.expectEqual(@as(usize, 1), peer_500_then_ok.received.items.len);
    try std.testing.expectEqual(@as(u32, 4), peer_500_then_ok.received.items[0].idx);
    try std.testing.expectEqual(@as(usize, 1), peer_500_then_ok.accepted_conns.load(.monotonic));

    // peer_conn_close: all 3 shards succeeded over 3 separate connections.
    try std.testing.expectEqual(@as(usize, 3), peer_conn_close.received.items.len);
    try std.testing.expectEqual(@as(usize, 3), peer_conn_close.accepted_conns.load(.monotonic));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var store_conn = try s.get_conn();
    defer store_conn.deinit();
    const records = (try store_conn.get_file_shards(arena.allocator(), file_hash, true)).?;
    try std.testing.expectEqual(@as(usize, 8), records.shards.len);

    try std.testing.expect(records.shards[0].remote_queue);
    try std.testing.expect(!records.shards[1].remote_queue);
    try std.testing.expect(!records.shards[2].remote_queue);
    try std.testing.expect(records.shards[3].remote_queue);
    try std.testing.expect(!records.shards[4].remote_queue);
    try std.testing.expect(!records.shards[5].remote_queue);
    try std.testing.expect(!records.shards[6].remote_queue);
    try std.testing.expect(!records.shards[7].remote_queue);
}

test "client: upload_shards falls back on unreachable peer and HTTP 302 redirect" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    var closed_buf: [32]u8 = undefined;
    const unreachable_uri = try closedLoopbackUri(io, &closed_buf);

    const peer_redirect = try MockPeerServer.start(io, alloc, .{
        .upload_status = .found,
    });
    defer peer_redirect.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xb7);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x7b);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/unreachable_redirect.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 24,
            .shard_size = 12,
            .shard_counts = .{ .data = 2, .parity = 0 },
        });
    }

    const data_shards = [_][]const u8{ "unreach-shrd", "redirct-shrd" };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = unreachable_uri }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer_redirect.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
    };

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &.{},
        .{ .max_concurrent_uploads = 2 },
    );

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var store_conn = try s.get_conn();
    defer store_conn.deinit();
    const records = (try store_conn.get_file_shards(arena.allocator(), file_hash, true)).?;
    try std.testing.expectEqual(@as(usize, 2), records.shards.len);

    for (records.shards, data_shards) |rec, expected| {
        try std.testing.expect(rec.remote_queue);
        const f = try std.Io.Dir.openFileAbsolute(io, rec.uri, .{});
        defer f.close(io);
        var buf: [12]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 12), try f.readPositionalAll(io, &buf, 0));
        try std.testing.expectEqualSlices(u8, expected, &buf);
    }
}

test "client: upload_shards handles large concurrent payloads, zero-byte shards, and empty allocations" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    const peer1 = try MockPeerServer.start(io, alloc, .{});
    defer peer1.stop();
    const peer2 = try MockPeerServer.start(io, alloc, .{});
    defer peer2.stop();
    const peer3 = try MockPeerServer.start(io, alloc, .{});
    defer peer3.stop();

    const large_len = 128 * 1024;
    const large_a = try alloc.alloc(u8, large_len);
    defer alloc.free(large_a);
    const large_b = try alloc.alloc(u8, large_len);
    defer alloc.free(large_b);
    for (0..large_len) |i| {
        large_a[i] = @truncate(i *% 31 +% 7);
        large_b[i] = @truncate(i *% 17 +% 3);
    }

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xc3);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x3c);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/large_and_empty.bin",
            .key = key,
            .hash = file_hash,
            .original_size = large_len * 2,
            .shard_size = large_len,
            .shard_counts = .{ .data = 3, .parity = 1 },
        });
    }

    const data_shards = [_][]const u8{ large_a, large_b, "" };
    const parity_shards = [_][]const u8{""};
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer1.uri() }, .shard_counts = .{ .data = 0, .parity = 0 } },
        .{ .target = .{ .remote = peer1.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer2.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer3.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .local, .shard_counts = .{ .data = 0, .parity = 1 } },
    };

    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        .{ .max_concurrent_uploads = 4 },
    );

    try std.testing.expectEqual(@as(usize, 1), peer1.received.items.len);
    try std.testing.expectEqualSlices(u8, large_a, peer1.received.items[0].data);

    try std.testing.expectEqual(@as(usize, 1), peer2.received.items.len);
    try std.testing.expectEqualSlices(u8, large_b, peer2.received.items[0].data);

    try std.testing.expectEqual(@as(usize, 1), peer3.received.items.len);
    try std.testing.expectEqual(@as(usize, 0), peer3.received.items[0].data.len);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var store_conn = try s.get_conn();
    defer store_conn.deinit();
    const records = (try store_conn.get_file_shards(arena.allocator(), file_hash, true)).?;
    try std.testing.expectEqual(@as(usize, 4), records.shards.len);

    // Local zero-byte parity shard written cleanly as an empty file.
    try std.testing.expect(!records.shards[3].remote_queue);
    const local_f = try std.Io.Dir.openFileAbsolute(io, records.shards[3].uri, .{});
    defer local_f.close(io);
    try std.testing.expectEqual(@as(u64, 0), try local_f.length(io));
}

test "client: external cancellation aborts in-flight fetch_peer_statuses and upload_shards cleanly" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const peer_slow_1 = try MockPeerServer.start(io, alloc, .{
        .status_delay = .fromSeconds(5),
        .upload_delay = .fromSeconds(5),
    });
    defer peer_slow_1.stop();

    const peer_slow_2 = try MockPeerServer.start(io, alloc, .{
        .status_delay = .fromSeconds(5),
        .upload_delay = .fromSeconds(5),
    });
    defer peer_slow_2.stop();

    const peer_uris = [_][]const u8{ peer_slow_1.uri(), peer_slow_2.uri() };

    // 1. Cancel in-flight fetch_peer_statuses.
    {
        const StatusRunner = struct {
            fn run(
                runner_io: std.Io,
                runner_alloc: std.mem.Allocator,
                uris: []const []const u8,
            ) std.Io.Cancelable!void {
                var arena = std.heap.ArenaAllocator.init(runner_alloc);
                defer arena.deinit();
                _ = fetch_peer_statuses(.{ .io = runner_io, .trans = .tcp }, runner_alloc, arena.allocator(), uris, .{
                    .max_concurrent_uploads = 2,
                    .status_timeout = .fromSeconds(10),
                }) catch |err| switch (err) {
                    error.Canceled => return error.Canceled,
                    else => return,
                };
            }
        };

        var group: std.Io.Group = .init;
        const start_ts = std.Io.Timestamp.now(io, .boot);
        try group.concurrent(io, StatusRunner.run, .{ io, alloc, &peer_uris });
        try io.sleep(.fromMilliseconds(30), .awake);
        group.cancel(io);
        const elapsed_ms = @divTrunc(start_ts.untilNow(io, .boot).nanoseconds, std.time.ns_per_ms);
        try std.testing.expect(elapsed_ms < 1000);
    }

    // 2. Cancel in-flight upload_shards.
    {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
        const dir_len = try tmp.dir.realPath(io, &dir_buf);
        const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
        const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

        const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xd9);
        const key: [shard.KEY_LENGTH]u8 = @splat(0x9d);
        {
            var store_conn = try s.get_conn();
            defer store_conn.deinit();
            try store_conn.store_file(&.{
                .file_uri = "/tmp/cancel.bin",
                .key = key,
                .hash = file_hash,
                .original_size = 16,
                .shard_size = 8,
                .shard_counts = .{ .data = 2, .parity = 0 },
            });
        }

        const data_shards = [_][]const u8{ "cancel-0", "cancel-1" };
        const allocations = [_]shard_split.NodeAllocation{
            .{ .target = .{ .remote = peer_slow_1.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
            .{ .target = .{ .remote = peer_slow_2.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        };

        const UploadRunner = struct {
            fn run(
                runner_io: std.Io,
                runner_alloc: std.mem.Allocator,
                shard_store_ptr: *const store.ShardStore,
                shard_disk_ptr: *const disk.ShardDisk,
                hash: [shard.HASH_LENGTH]u8,
                allocs: []const shard_split.NodeAllocation,
                shards: []const []const u8,
            ) std.Io.Cancelable!void {
                upload_shards(
                    .{ .io = runner_io, .trans = .tcp },
                    runner_alloc,
                    shard_store_ptr,
                    shard_disk_ptr,
                    hash,
                    allocs,
                    shards,
                    &.{},
                    .{ .max_concurrent_uploads = 2 },
                ) catch |err| switch (err) {
                    error.Canceled => return error.Canceled,
                    else => return,
                };
            }
        };

        var group: std.Io.Group = .init;
        const start_ts = std.Io.Timestamp.now(io, .boot);
        try group.concurrent(io, UploadRunner.run, .{
            io,
            alloc,
            &s,
            &d,
            file_hash,
            &allocations,
            &data_shards,
        });
        try io.sleep(.fromMilliseconds(30), .awake);
        group.cancel(io);
        const elapsed_ms = @divTrunc(start_ts.untilNow(io, .boot).nanoseconds, std.time.ns_per_ms);
        try std.testing.expect(elapsed_ms < 1000);
    }
}

test "client: upload_shards falls back to local remote_queue when peer stalls past upload_timeout" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const s = try store.ShardStore.init(io, dir_buf[0..dir_len]);
    const d = try disk.ShardDisk.init(io, dir_buf[0..dir_len]);

    const peer_stall = try MockPeerServer.start(io, alloc, .{
        .upload_delay = .fromSeconds(5),
    });
    defer peer_stall.stop();

    const peer_ok = try MockPeerServer.start(io, alloc, .{});
    defer peer_ok.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xe2);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x2e);
    {
        var store_conn = try s.get_conn();
        defer store_conn.deinit();
        try store_conn.store_file(&.{
            .file_uri = "/tmp/upload_timeout.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 16,
            .shard_size = 8,
            .shard_counts = .{ .data = 2, .parity = 0 },
        });
    }

    const data_shards = [_][]const u8{ "stall-00", "fast--01" };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer_stall.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
        .{ .target = .{ .remote = peer_ok.uri() }, .shard_counts = .{ .data = 1, .parity = 0 } },
    };

    const start_ts = std.Io.Timestamp.now(io, .boot);
    try upload_shards(
        .{ .io = io, .trans = .tcp },
        alloc,
        &s,
        &d,
        file_hash,
        &allocations,
        &data_shards,
        &.{},
        .{
            .max_concurrent_uploads = 2,
            .upload_timeout = .fromMilliseconds(120),
        },
    );
    const elapsed_ms = @divTrunc(start_ts.untilNow(io, .boot).nanoseconds, std.time.ns_per_ms);
    try std.testing.expect(elapsed_ms < 1000);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var store_conn = try s.get_conn();
    defer store_conn.deinit();
    const records = (try store_conn.get_file_shards(arena.allocator(), file_hash, true)).?;
    try std.testing.expectEqual(@as(usize, 2), records.shards.len);

    // Timed-out peer shard fell back to local remote_queue.
    try std.testing.expect(records.shards[0].remote_queue);
    const local_bytes = try d.read_shard(alloc, records.shards[0].uri, 1024);
    defer alloc.free(local_bytes);
    try std.testing.expectEqualSlices(u8, "stall-00", local_bytes);

    // Healthy peer shard succeeded remotely.
    try std.testing.expect(!records.shards[1].remote_queue);
    try std.testing.expectEqualStrings(peer_ok.uri(), records.shards[1].uri);
}
