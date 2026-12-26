const std = @import("std");

const config_mod = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const tools = @import("tools.zig");
const server = @import("server.zig");
const shard_split = @import("../data/shard_split.zig");
const store = @import("../data/store.zig");
const shard = @import("../data/shard.zig");

pub const NodeStatus = tools.NodeStatus;
pub const DEFAULT_PORT = tools.DEFAULT_PORT;
pub const HttpResponse = tools.HttpResponse;
pub const http_request = tools.http_request;

pub const ClientError = error{
    NotInitialized,
    HttpError,
    Timeout,
    InvalidPeerUri,
    FileNotFound,
    InvalidResponse,
};

pub const UploadOptions = struct {
    /// Maximum number of simultaneous in-flight peer uploads and `/status` probes.
    /// Each remote peer uses 1 serialized connection so HTTP/1.1 keep-alive connections
    /// are reused without extra handshakes or competing congestion streams.
    /// Tunable down (e.g. 1-2) on cellular / power-constrained devices.
    max_concurrent_uploads: usize = 8,
    /// Per-peer timeout for `/status` discovery.
    status_timeout: std.Io.Duration = .fromSeconds(5),
};

pub const UploadResult = struct {
    hash: [shard.HASH_LENGTH]u8,
    key: [shard.KEY_LENGTH]u8,
    original_size: u64,
    shard_size: u64,
    shard_counts: shard.ShardCounts,
};

pub const Client = struct {
    ts_node: ?*const tailscale.Node = null,
    config: ?*const config_mod.Config = null,
    shard_store: ?*store.ShardStore = null,
    port: u16 = DEFAULT_PORT,

    pub fn init(
        ts_node: *const tailscale.Node,
        cfg: *const config_mod.Config,
        shard_store: *store.ShardStore,
        port: u16,
    ) Client {
        return .{
            .ts_node = ts_node,
            .config = cfg,
            .shard_store = shard_store,
            .port = port,
        };
    }

    pub fn used_capacity(self: *const Client) u64 {
        const s = self.shard_store orelse return 0;
        return s.used_bytes();
    }

    pub fn upload_file(
        self: *Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_uri: []const u8,
        opts: UploadOptions,
    ) !UploadResult {
        const node = self.ts_node orelse return ClientError.NotInitialized;
        const cfg = self.config orelse return ClientError.NotInitialized;
        const s = self.shard_store orelse return ClientError.NotInitialized;
        const trans = node.transport();

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const peer_uris = try node.find_peers(alloc);

        const remote_nodes = try fetch_peer_statuses(
            io,
            backing_alloc,
            alloc,
            trans,
            peer_uris,
            self.port,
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

        try s.store_file(&sharded_file.metadata);

        try upload_shards(
            io,
            backing_alloc,
            trans,
            s,
            sharded_file.metadata.hash,
            shard_distribution.allocations,
            sharded_file.data_shards(),
            sharded_file.parity_shards(),
            self.port,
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
    /// via Reed-Solomon decoding, verifies the keyed BLAKE3 hash, and returns the bytes.
    pub fn download_file(
        self: *Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
    ) ![]u8 {
        const node = self.ts_node orelse return ClientError.NotInitialized;
        const s = self.shard_store orelse return ClientError.NotInitialized;
        const trans = node.transport();

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const records = (try s.get_file_shards(alloc, file_hash, true)) orelse return ClientError.FileNotFound;
        const meta = records.metadata orelse return ClientError.FileNotFound;
        const data_count: usize = meta.shard_counts.data;
        const parity_count: usize = meta.shard_counts.parity;

        const data_received = try alloc.alloc(?[]const u8, data_count);
        @memset(data_received, null);
        const parity_received = try alloc.alloc(?[]const u8, parity_count);
        @memset(parity_received, null);

        // Snapshot currently online peers so known-offline peers are skipped without dial timeouts.
        const online_peers = node.find_peers(alloc) catch &[_][]const u8{};

        var fetched_data: usize = 0;
        var fetched_total: usize = 0;

        // Pass 1: Read all locally stored shards immediately (no network I/O).
        var remote_jobs: std.ArrayList(RemoteShardJob) = .empty;
        for (records.shards) |rec| {
            if (rec.idx >= data_count + parity_count) continue;

            if (std.fs.path.isAbsolute(rec.uri)) {
                const bytes = std.Io.Dir.cwd().readFileAlloc(io, rec.uri, alloc, .limited(tools.MAX_SHARD_BODY)) catch continue;
                if (bytes.len != meta.shard_size) continue;
                record_shard_bytes(data_received, parity_received, data_count, rec.idx, bytes, &fetched_data, &fetched_total);
            } else if (contains_ip(online_peers, rec.uri)) {
                try remote_jobs.append(alloc, .{
                    .idx = rec.idx,
                    .peer_uri = rec.uri,
                });
            }
        }

        // Pass 2: Request only enough peers to cover `needed` shards first, bringing in
        // additional backup peers only when initial peers fail or stall.
        if (fetched_data < data_count and fetched_total < data_count and remote_jobs.items.len > 0) {
            const needed = data_count - fetched_total;
            try fetch_remote_shards(
                io,
                backing_alloc,
                alloc,
                trans,
                file_hash,
                meta.shard_size,
                self.port,
                remote_jobs.items,
                data_received,
                parity_received,
                data_count,
                &fetched_data,
                &fetched_total,
                needed,
                .fromSeconds(5),
                .fromMilliseconds(500),
            );
        }

        return try shard.reconstruct(
            backing_alloc,
            data_received,
            parity_received,
            &meta,
        );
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

const ShardTask = struct {
    shard_idx: u32,
    data: []const u8,
};

const PeerShardBatch = struct {
    target: shard_split.NodeTarget,
    shards: []const ShardTask,
};

fn fetch_peer_statuses(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    out_alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    peer_uris: []const []const u8,
    default_port: u16,
    opts: UploadOptions,
) ![]const shard_split.NodeInfo {
    if (peer_uris.len == 0) return &.{};

    const results = try backing_alloc.alloc(?NodeStatus, peer_uris.len);
    defer backing_alloc.free(results);
    @memset(results, null);

    const StatusCtx = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        trans: tailscale.Transport,
        default_port: u16,
        timeout: std.Io.Duration,
        peer_uris: []const []const u8,
        results: []?NodeStatus,

        fn work(ctx: *@This(), idx: usize) std.Io.Cancelable!void {
            const status = get_status(
                ctx.io,
                ctx.alloc,
                ctx.trans,
                ctx.timeout,
                ctx.peer_uris[idx],
                ctx.default_port,
            ) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                return;
            };
            ctx.results[idx] = status;
        }
    };

    var ctx: StatusCtx = .{
        .io = io,
        .alloc = backing_alloc,
        .trans = trans,
        .default_port = default_port,
        .timeout = opts.status_timeout,
        .peer_uris = peer_uris,
        .results = results,
    };
    try run_pool(io, peer_uris.len, opts.max_concurrent_uploads, &ctx, StatusCtx.work);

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

pub fn get_status(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    timeout: std.Io.Duration,
    peer_uri: []const u8,
    default_port: u16,
) anyerror!NodeStatus {
    const Fetch = struct {
        fn run(
            f_io: std.Io,
            f_alloc: std.mem.Allocator,
            f_trans: tailscale.Transport,
            f_peer_uri: []const u8,
            f_default_port: u16,
        ) anyerror!NodeStatus {
            const endpoint = try tools.parse_peer_endpoint(f_peer_uri, f_default_port);
            var resp = try tools.http_request(f_io, f_alloc, f_trans, endpoint.host, endpoint.port, .GET, "/status", null);
            defer resp.deinit(f_alloc);

            if (resp.status != .ok) return ClientError.HttpError;

            const parsed = try std.json.parseFromSlice(
                NodeStatus,
                f_alloc,
                resp.body,
                .{ .ignore_unknown_fields = true },
            );
            defer parsed.deinit();

            return parsed.value;
        }
    };

    if (timeout.nanoseconds > 0) {
        const StatusSelect = union(enum) {
            status: anyerror!NodeStatus,
            timeout: std.Io.Cancelable!void,
        };

        var buf: [2]StatusSelect = undefined;
        var sel = std.Io.Select(StatusSelect).init(io, &buf);
        defer sel.cancelDiscard();

        if (sel.concurrent(.status, Fetch.run, .{ io, alloc, trans, peer_uri, default_port })) {
            if (sel.concurrent(.timeout, std.Io.sleep, .{ io, timeout, .awake })) {
                return switch (try sel.await()) {
                    .status => |res| res,
                    .timeout => |res| {
                        try res;
                        return ClientError.Timeout;
                    },
                };
            } else |_| {
                sel.cancelDiscard();
            }
        } else |_| {}
    }

    return Fetch.run(io, alloc, trans, peer_uri, default_port);
}

fn upload_shards(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    s: *store.ShardStore,
    file_hash: [shard.HASH_LENGTH]u8,
    allocations: []const shard_split.NodeAllocation,
    data_shards: []const []const u8,
    parity_shards: []const []const u8,
    default_port: u16,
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
        for (0..allocation.data_shards) |_| {
            tasks[task_idx] = .{
                .shard_idx = data_shard_idx,
                .data = data_shards[data_shard_idx],
            };
            task_idx += 1;
            data_shard_idx += 1;
        }

        for (0..allocation.parity_shards) |_| {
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
        io: std.Io,
        alloc: std.mem.Allocator,
        trans: tailscale.Transport,
        default_port: u16,
        s: *store.ShardStore,
        file_hash: [shard.HASH_LENGTH]u8,
        batches: []const PeerShardBatch,
        err_code: std.atomic.Value(u16) = .init(0),

        fn work(ctx: *@This(), idx: usize) std.Io.Cancelable!void {
            upload_shard_batch(
                ctx.io,
                ctx.alloc,
                ctx.trans,
                ctx.default_port,
                ctx.s,
                ctx.file_hash,
                ctx.batches[idx],
            ) catch |err| {
                if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                _ = ctx.err_code.cmpxchgStrong(0, @intFromError(err), .release, .monotonic);
            };
        }
    };

    var ctx: UploadCtx = .{
        .io = io,
        .alloc = backing_alloc,
        .trans = trans,
        .default_port = default_port,
        .s = s,
        .file_hash = file_hash,
        .batches = active_batches,
    };
    try run_pool(io, active_batches.len, opts.max_concurrent_uploads, &ctx, UploadCtx.work);

    const code = ctx.err_code.load(.acquire);
    if (code != 0) return @errorFromInt(code);
}

fn upload_shard_batch(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    default_port: u16,
    s: *store.ShardStore,
    file_hash: [shard.HASH_LENGTH]u8,
    batch: PeerShardBatch,
) !void {
    // Shards targeting the same peer run sequentially so each peer uses
    // 1 connection and reuses HTTP/1.1 keep-alive without competing streams.
    var peer_conn: ?tools.PeerConn = switch (batch.target) {
        .local => null,
        .remote => |peer_uri| if (tools.parse_peer_endpoint(peer_uri, default_port)) |ep|
            tools.PeerConn.init(io, trans, ep)
        else |_|
            null,
    };
    defer if (peer_conn) |*pc| pc.close();

    for (batch.shards) |task| {
        const uploaded = if (peer_conn) |*pc| blk: {
            break :blk pc.upload_shard(file_hash, task.shard_idx, task.data) catch |err| {
                if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                break :blk false;
            };
        } else false;

        if (uploaded) {
            try s.store_remote_shard(file_hash, task.shard_idx, batch.target.remote);
        } else {
            // Path handles the local shard that stays on device as well as
            // failed remote shards queued locally for later promotion.
            const shard_fpath = try write_local_shard(
                io,
                alloc,
                s.shards_dpath,
                file_hash,
                task.shard_idx,
                task.data,
            );
            defer alloc.free(shard_fpath);

            try s.store_local_shard(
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

const RemoteShardJob = struct {
    idx: u32,
    peer_uri: []const u8,
};

fn record_shard_bytes(
    data_received: []?[]const u8,
    parity_received: []?[]const u8,
    data_count: usize,
    idx: u32,
    bytes: []const u8,
    fetched_data: *usize,
    fetched_total: *usize,
) void {
    const idx_usize: usize = @intCast(idx);
    if (idx_usize < data_count) {
        if (data_received[idx_usize] == null) {
            data_received[idx_usize] = bytes;
            fetched_data.* += 1;
            fetched_total.* += 1;
        }
    } else {
        const p_idx = idx_usize - data_count;
        if (parity_received[p_idx] == null) {
            parity_received[p_idx] = bytes;
            fetched_total.* += 1;
        }
    }
}

const DownloadItem = struct {
    result_slot: usize,
    shard_idx: u32,
};

const PeerDownloadBatch = struct {
    peer_uri: []const u8,
    items: []const DownloadItem,
};

fn fetch_remote_shards(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    arena_alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    file_hash: [shard.HASH_LENGTH]u8,
    expected_shard_size: u64,
    default_port: u16,
    jobs: []const RemoteShardJob,
    data_received: []?[]const u8,
    parity_received: []?[]const u8,
    data_count: usize,
    fetched_data: *usize,
    fetched_total: *usize,
    needed_remote: usize,
    total_timeout: std.Io.Duration,
    hedge_timeout: std.Io.Duration,
) !void {
    const n = jobs.len;
    if (n == 0 or needed_remote == 0) return;

    const results = try backing_alloc.alloc(?[]u8, n);
    @memset(results, null);
    defer {
        for (results) |maybe_buf| {
            if (maybe_buf) |buf| backing_alloc.free(buf);
        }
        backing_alloc.free(results);
    }

    // Group remote shard jobs by peer so each peer reuses 1 keep-alive connection.
    const grouped_items = try arena_alloc.alloc(DownloadItem, n);
    var batches: std.ArrayList(PeerDownloadBatch) = .empty;
    const assigned = try arena_alloc.alloc(bool, n);
    @memset(assigned, false);

    var write_pos: usize = 0;
    for (jobs, 0..) |job, i| {
        if (assigned[i]) continue;
        const start = write_pos;
        for (jobs[i..], i..) |cand, j| {
            if (assigned[j]) continue;
            if (!std.mem.eql(u8, cand.peer_uri, job.peer_uri)) continue;
            assigned[j] = true;
            grouped_items[write_pos] = .{
                .result_slot = j,
                .shard_idx = cand.idx,
            };
            write_pos += 1;
        }
        try batches.append(arena_alloc, .{
            .peer_uri = job.peer_uri,
            .items = grouped_items[start..write_pos],
        });
    }

    const DownloadCtx = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        trans: tailscale.Transport,
        file_hash: [shard.HASH_LENGTH]u8,
        expected_shard_size: u64,
        default_port: u16,
        batches: []const PeerDownloadBatch,
        results: []?[]u8,
        needed: usize,
        mutex: std.Io.Mutex = .init,
        cond: std.Io.Condition = .init,
        succeeded: usize = 0,
        active_batches: usize = 0,
        active_potential: usize = 0,

        fn work(ctx: *@This(), batch_idx: usize) std.Io.Cancelable!void {
            const batch = ctx.batches[batch_idx];
            var remaining_in_batch: usize = batch.items.len;
            defer {
                ctx.mutex.lockUncancelable(ctx.io);
                ctx.active_batches -= 1;
                ctx.active_potential -= remaining_in_batch;
                ctx.cond.signal(ctx.io);
                ctx.mutex.unlock(ctx.io);
            }

            const endpoint = tools.parse_peer_endpoint(batch.peer_uri, ctx.default_port) catch return;
            var peer_conn = tools.PeerConn.init(ctx.io, ctx.trans, endpoint);
            defer peer_conn.close();

            for (batch.items) |item| {
                ctx.mutex.lockUncancelable(ctx.io);
                const done = ctx.succeeded >= ctx.needed;
                ctx.mutex.unlock(ctx.io);
                if (done) return;

                const bytes = peer_conn.download_shard(ctx.alloc, ctx.file_hash, item.shard_idx) catch |err| {
                    if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                    if (!peer_conn.is_open()) return;
                    ctx.mutex.lockUncancelable(ctx.io);
                    remaining_in_batch -= 1;
                    ctx.active_potential -= 1;
                    ctx.cond.signal(ctx.io);
                    ctx.mutex.unlock(ctx.io);
                    continue;
                };
                if (bytes.len != ctx.expected_shard_size) {
                    ctx.alloc.free(bytes);
                    ctx.mutex.lockUncancelable(ctx.io);
                    remaining_in_batch -= 1;
                    ctx.active_potential -= 1;
                    ctx.cond.signal(ctx.io);
                    ctx.mutex.unlock(ctx.io);
                    continue;
                }

                ctx.results[item.result_slot] = bytes;
                ctx.mutex.lockUncancelable(ctx.io);
                remaining_in_batch -= 1;
                ctx.active_potential -= 1;
                ctx.succeeded += 1;
                ctx.cond.signal(ctx.io);
                const reached = ctx.succeeded >= ctx.needed;
                ctx.mutex.unlock(ctx.io);
                if (reached) return;
            }
        }
    };

    var ctx: DownloadCtx = .{
        .io = io,
        .alloc = backing_alloc,
        .trans = trans,
        .file_hash = file_hash,
        .expected_shard_size = expected_shard_size,
        .default_port = default_port,
        .batches = batches.items,
        .results = results,
        .needed = needed_remote,
    };

    var group: std.Io.Group = .init;
    defer group.cancel(io);

    const start_ts = std.Io.Timestamp.now(io, .boot);
    var next_batch_idx: usize = 0;

    // Launch only enough peers to cover `needed_remote`, then lazily add backup peers
    // when an active peer fails or stalls past `hedge_timeout`.
    ctx.mutex.lockUncancelable(io);
    defer ctx.mutex.unlock(io);

    while (true) {
        if (ctx.succeeded >= needed_remote) break;

        // Top up active peers whenever current in-flight capacity is below `needed_remote`.
        while (next_batch_idx < batches.items.len and
            ctx.succeeded + ctx.active_potential < needed_remote)
        {
            const b_idx = next_batch_idx;
            next_batch_idx += 1;
            ctx.active_batches += 1;
            ctx.active_potential += batches.items[b_idx].items.len;
            group.concurrent(io, DownloadCtx.work, .{ &ctx, b_idx }) catch {
                group.async(io, DownloadCtx.work, .{ &ctx, b_idx });
            };
        }

        if (ctx.active_batches == 0 and next_batch_idx >= batches.items.len) break;

        const elapsed_ns = start_ts.untilNow(io, .boot).nanoseconds;
        if (elapsed_ns >= total_timeout.nanoseconds) break;
        const remaining_ns = total_timeout.nanoseconds - elapsed_ns;

        const wait_ns = if (next_batch_idx < batches.items.len and hedge_timeout.nanoseconds > 0)
            @min(remaining_ns, hedge_timeout.nanoseconds)
        else
            remaining_ns;

        ctx.cond.waitTimeout(io, &ctx.mutex, .{
            .duration = .{ .raw = .{ .nanoseconds = @intCast(wait_ns) }, .clock = .awake },
        }) catch |err| switch (err) {
            error.Timeout => {
                // An active peer stalled; bring in one backup peer if available.
                if (next_batch_idx < batches.items.len and ctx.succeeded < needed_remote) {
                    const b_idx = next_batch_idx;
                    next_batch_idx += 1;
                    ctx.active_batches += 1;
                    ctx.active_potential += batches.items[b_idx].items.len;
                    group.concurrent(io, DownloadCtx.work, .{ &ctx, b_idx }) catch {
                        group.async(io, DownloadCtx.work, .{ &ctx, b_idx });
                    };
                }
            },
            error.Canceled => return error.Canceled,
        };
    }

    // Unlock before canceling/joining workers since workers lock `ctx.mutex` in their defer.
    ctx.mutex.unlock(io);
    group.cancel(io);
    ctx.mutex.lockUncancelable(io);

    for (results, jobs) |maybe_bytes, job| {
        const bytes = maybe_bytes orelse continue;
        const copy = try arena_alloc.dupe(u8, bytes);
        record_shard_bytes(data_received, parity_received, data_count, job.idx, copy, fetched_data, fetched_total);
    }
}

fn contains_ip(list: []const []const u8, target: []const u8) bool {
    for (list) |item| {
        if (std.mem.eql(u8, item, target)) return true;
    }
    return false;
}

pub fn write_local_shard(
    io: std.Io,
    alloc: std.mem.Allocator,
    shards_dpath: []const u8,
    file_hash: [shard.HASH_LENGTH]u8,
    shard_idx: u32,
    data: []const u8,
) ![]u8 {
    const fname = try std.fmt.allocPrint(alloc, "{x}_{d}", .{ &file_hash, shard_idx });
    defer alloc.free(fname);

    const shard_fpath = try std.fs.path.join(alloc, &.{ shards_dpath, fname });
    errdefer alloc.free(shard_fpath);

    const f = try std.Io.Dir.createFileAbsolute(io, shard_fpath, .{});
    defer f.close(io);
    if (data.len > 0) {
        try f.writePositionalAll(io, data, 0);
    }

    return shard_fpath;
}

// ============================================================================
// Tests
// ============================================================================

test "client: public API compiles and rejects uninitialized state" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    _ = Client.init;

    var c: Client = .{};

    try std.testing.expectError(
        ClientError.NotInitialized,
        c.upload_file(io, alloc, "/tmp/nonexistent.bin", .{}),
    );
    const dummy_hash: [shard.HASH_LENGTH]u8 = @splat(0x11);
    try std.testing.expectError(
        ClientError.NotInitialized,
        c.download_file(io, alloc, dummy_hash),
    );
    try std.testing.expectEqual(@as(u64, 0), c.used_capacity());
}

test "client: Client.init borrows externally owned config, tailscale node, and shard store" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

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

    var s = try store.ShardStore.init(io, alloc, data_dir);
    defer s.deinit(alloc);

    const c = Client.init(&ts_node, &cfg, &s, DEFAULT_PORT);
    try std.testing.expectEqual(@as(u64, 1048576), c.config.?.capacity_bytes);
    try std.testing.expectEqual(@as(u64, 0), c.used_capacity());
    try std.testing.expect(c.ts_node.?.sd >= 0);
}

test "client: NodeStatus JSON parsing handles std.Io.Timestamp" {
    const alloc = std.testing.allocator;
    const sample_json =
        \\{
        \\  "availability": "high",
        \\  "since_online": { "nanoseconds": 1700000000000000000 },
        \\  "total_capacity": 1000000,
        \\  "used_capacity": 250000,
        \\  "extra_field": true
        \\}
    ;

    const parsed = try std.json.parseFromSlice(NodeStatus, alloc, sample_json, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    try std.testing.expectEqual(shard_split.Availability.high, parsed.value.availability);
    try std.testing.expectEqual(@as(i96, 1700000000000000000), parsed.value.since_online.nanoseconds);
    try std.testing.expectEqual(@as(u64, 1000000), parsed.value.total_capacity);
    try std.testing.expectEqual(@as(u64, 250000), parsed.value.used_capacity);
}

test "client: write_local_shard writes shard bytes to expected path" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const shards_dpath = dir_buf[0..dir_len];

    const hash: [shard.HASH_LENGTH]u8 = @splat(0xab);
    const payload = "local shard test payload";

    const shard_fpath = try write_local_shard(io, alloc, shards_dpath, hash, 3, payload);
    defer alloc.free(shard_fpath);

    const expected_name = try std.fmt.allocPrint(alloc, "{x}_3", .{&hash});
    defer alloc.free(expected_name);
    try std.testing.expect(std.mem.endsWith(u8, shard_fpath, expected_name));

    const f = try std.Io.Dir.openFileAbsolute(io, shard_fpath, .{});
    defer f.close(io);
    var read_buf: [payload.len]u8 = undefined;
    const n = try f.readPositionalAll(io, &read_buf, 0);
    try std.testing.expectEqual(payload.len, n);
    try std.testing.expectEqualSlices(u8, payload, &read_buf);
}

test "client: HTTP transport round-trips /status, /upload_shard, /shard, and 507/500 errors over TCP" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const data_dir = dir_buf[0..dir_len];

    var s = try store.ShardStore.init(io, alloc, data_dir);
    defer s.deinit(alloc);

    var srv = server.Server.init(
        io,
        alloc,
        .{
            .fault_tolerance = .{ .high = 1, .low = 0 },
            .availability = .high,
            .capacity_bytes = 4096,
        },
        &s,
        std.Io.Timestamp.now(io, .real),
        null,
    );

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

    const trans: tailscale.Transport = .tcp;

    // 1. Query /status
    const st0 = try get_status(io, alloc, trans, .zero, "127.0.0.1", port);
    try std.testing.expectEqual(shard_split.Availability.high, st0.availability);
    try std.testing.expectEqual(@as(u64, 4096), st0.total_capacity);
    try std.testing.expectEqual(@as(u64, 0), st0.used_capacity);

    var peer_conn = tools.PeerConn.init(io, trans, .{ .host = "127.0.0.1", .port = port });
    defer peer_conn.close();

    // 2. Upload a shard
    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x42);
    const payload = "hello peer shard payload!";
    const ok = try peer_conn.upload_shard(file_hash, 2, payload);
    try std.testing.expect(ok);

    // 3. Verify used_capacity updated on /status (from local_shards DB sum)
    const st1 = try get_status(io, alloc, trans, .zero, "127.0.0.1", port);
    try std.testing.expectEqual(@as(u64, payload.len), st1.used_capacity);

    // 4. Download the shard back over the same keep-alive connection
    const downloaded = try peer_conn.download_shard(alloc, file_hash, 2);
    defer alloc.free(downloaded);
    try std.testing.expectEqualSlices(u8, payload, downloaded);

    // 5. Over-capacity upload returns 507 -> upload_shard returns false
    const too_big = try alloc.alloc(u8, 5000);
    defer alloc.free(too_big);
    @memset(too_big, 0xaa);
    const ok_big = try peer_conn.upload_shard(file_hash, 3, too_big);
    try std.testing.expect(!ok_big);

    // 6. Fault-injected 500 -> upload_shard returns false
    srv.fail_upload_status = .internal_server_error;
    const ok_500 = try peer_conn.upload_shard(file_hash, 4, "small");
    try std.testing.expect(!ok_500);
}

const ReceivedShard = struct {
    file_hash: [shard.HASH_LENGTH]u8,
    idx: u32,
    data: []u8,
};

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
    received: std.ArrayList(ReceivedShard) = .empty,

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

            if (std.mem.eql(u8, req.head.target, "/status")) {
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
            } else if (std.mem.startsWith(u8, req.head.target, "/shard/")) {
                _ = self.shard_get_count.fetchAdd(1, .monotonic);
                if (self.cfg.shard_delay) |delay| {
                    try self.io.sleep(delay, .awake);
                }
                req.respond(self.cfg.shard_body, .{
                    .status = self.cfg.shard_status,
                    .keep_alive = req.head.keep_alive and !self.cfg.force_close_keep_alive,
                }) catch return;
            } else if (std.mem.eql(u8, req.head.target, "/upload_shard")) {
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
                    const parsed = shard.ShardInfo.from_bytes(body_out.written()) catch {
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
            } else {
                req.respond("not found", .{ .status = .not_found }) catch return;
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

        const jobs = [_]RemoteShardJob{
            .{ .idx = 0, .peer_uri = peer1.uri() },
            .{ .idx = 1, .peer_uri = peer2.uri() },
            .{ .idx = 2, .peer_uri = peer3.uri() },
        };
        var data_received = [_]?[]const u8{ null, null };
        var parity_received = [_]?[]const u8{null};
        var fetched_data: usize = 0;
        var fetched_total: usize = 0;

        try fetch_remote_shards(
            io,
            alloc,
            arena.allocator(),
            .tcp,
            file_hash,
            8,
            DEFAULT_PORT,
            &jobs,
            &data_received,
            &parity_received,
            2,
            &fetched_data,
            &fetched_total,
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

        const jobs = [_]RemoteShardJob{
            .{ .idx = 0, .peer_uri = peer_fail.uri() },
            .{ .idx = 1, .peer_uri = peer_stall.uri() },
            .{ .idx = 2, .peer_uri = peer_backup_1.uri() },
            .{ .idx = 3, .peer_uri = peer_backup_2.uri() },
        };
        var data_received = [_]?[]const u8{ null, null };
        var parity_received = [_]?[]const u8{ null, null };
        var fetched_data: usize = 0;
        var fetched_total: usize = 0;

        const start_ts = std.Io.Timestamp.now(io, .boot);
        try fetch_remote_shards(
            io,
            alloc,
            arena.allocator(),
            .tcp,
            file_hash,
            8,
            DEFAULT_PORT,
            &jobs,
            &data_received,
            &parity_received,
            2,
            &fetched_data,
            &fetched_total,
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
    const nodes_info = try fetch_peer_statuses(io, alloc, arena.allocator(), .tcp, &peers, DEFAULT_PORT, .{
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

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
    try s.store_file(&meta);

    const data_shards = [_][]const u8{
        "data-shard-0",
        "data-shard-1",
        "data-shard-2",
    };
    const parity_shards = [_][]const u8{
        "parity-shd-0",
    };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer1.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer2.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer3.uri() }, .data_shards = 0, .parity_shards = 1 },
        .{ .target = .local, .data_shards = 1, .parity_shards = 0 },
    };

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        DEFAULT_PORT,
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

    // Only the 1 local shard (12 bytes) counts toward used_bytes.
    try std.testing.expectEqual(@as(u64, 12), s.used_bytes());

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const records = (try s.get_file_shards(arena.allocator(), file_hash, true)).?;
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

    const peer = try MockPeerServer.start(io, alloc, .{
        .upload_delay = .fromMilliseconds(15),
    });
    defer peer.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x7c);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x22);
    try s.store_file(&.{
        .file_uri = "/tmp/keepalive.bin",
        .key = key,
        .hash = file_hash,
        .original_size = 16,
        .shard_size = 8,
        .shard_counts = .{ .data = 1, .parity = 3 },
    });

    const data_shards = [_][]const u8{"shard-d0"};
    const parity_shards = [_][]const u8{ "shard-p0", "shard-p1", "shard-p2" };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer.uri() }, .data_shards = 1, .parity_shards = 3 },
    };

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        DEFAULT_PORT,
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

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
    try s.store_file(&.{
        .file_uri = "/tmp/fallback.bin",
        .key = key,
        .hash = file_hash,
        .original_size = 24,
        .shard_size = 12,
        .shard_counts = .{ .data = 2, .parity = 1 },
    });

    const data_shards = [_][]const u8{ "fail-500-shd", "dropped-shrd" };
    const parity_shards = [_][]const u8{"healthy-shrd"};
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer_500.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer_drop.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer_ok.uri() }, .data_shards = 0, .parity_shards = 1 },
    };

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        DEFAULT_PORT,
        .{ .max_concurrent_uploads = 4 },
    );

    // The two failed shards fell back to local_shards (24 bytes total).
    try std.testing.expectEqual(@as(u64, 24), s.used_bytes());

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const records = (try s.get_file_shards(arena.allocator(), file_hash, true)).?;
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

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
    const nodes_info = try fetch_peer_statuses(io, alloc, arena.allocator(), .tcp, &peer_uris, DEFAULT_PORT, .{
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
    try s.store_file(&.{
        .file_uri = "/tmp/bounded.bin",
        .key = key,
        .hash = file_hash,
        .original_size = 48,
        .shard_size = 8,
        .shard_counts = .{ .data = 6, .parity = 0 },
    });

    const data_shards = [_][]const u8{
        "shard-00", "shard-01", "shard-02", "shard-03", "shard-04", "shard-05",
    };
    var allocations: [6]shard_split.NodeAllocation = undefined;
    for (peer_uris, 0..) |uri, i| {
        allocations[i] = .{ .target = .{ .remote = uri }, .data_shards = 1, .parity_shards = 0 };
    }

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &.{},
        DEFAULT_PORT,
        .{ .max_concurrent_uploads = 2 },
    );

    const upload_peak = shared_peak.load(.monotonic);
    try std.testing.expect(upload_peak >= 1 and upload_peak <= 2);
    for (peers) |p| {
        try std.testing.expectEqual(@as(usize, 1), p.upload_count.load(.monotonic));
    }

    // 3. max_concurrent_uploads = 0 clamps to 1 worker without hanging.
    shared_peak.store(0, .monotonic);
    const clamped_nodes = try fetch_peer_statuses(io, alloc, arena.allocator(), .tcp, peer_uris[0..2], DEFAULT_PORT, .{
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
    const empty_res = try fetch_peer_statuses(io, alloc, arena.allocator(), .tcp, &.{}, DEFAULT_PORT, .{});
    try std.testing.expectEqual(@as(usize, 0), empty_res.len);

    // Mixed failing peers + capacity underflow with status_timeout = .zero (direct path).
    const peers = [_][]const u8{
        peer_bad_json.uri(),
        peer_eof.uri(),
        unreachable_uri,
        peer_underflow.uri(),
    };
    const nodes_info = try fetch_peer_statuses(io, alloc, arena.allocator(), .tcp, &peers, DEFAULT_PORT, .{
        .max_concurrent_uploads = 4,
        .status_timeout = .zero,
    });
    try std.testing.expectEqual(@as(usize, 1), nodes_info.len);
    try std.testing.expectEqualStrings(peer_underflow.uri(), nodes_info[0].target.remote);
    try std.testing.expectEqual(@as(u64, 0), nodes_info[0].free_bytes);
    try std.testing.expectEqual(shard_split.Availability.low, nodes_info[0].availability);

    // All peers failing returns an empty slice cleanly.
    const only_bad = [_][]const u8{ peer_bad_json.uri(), peer_eof.uri(), unreachable_uri };
    const none = try fetch_peer_statuses(io, alloc, arena.allocator(), .tcp, &only_bad, DEFAULT_PORT, .{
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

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
    try s.store_file(&.{
        .file_uri = "/tmp/recovery.bin",
        .key = key,
        .hash = file_hash,
        .original_size = 64,
        .shard_size = 8,
        .shard_counts = .{ .data = 5, .parity = 3 },
    });

    const data_shards = [_][]const u8{
        "drop-sh0", "drop-sh1", "drop-sh2",
        "e500-sh3", "e500-sh4",
    };
    const parity_shards = [_][]const u8{
        "clse-sh5", "clse-sh6", "clse-sh7",
    };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer_drop_first.uri() }, .data_shards = 3, .parity_shards = 0 },
        .{ .target = .{ .remote = peer_500_then_ok.uri() }, .data_shards = 2, .parity_shards = 0 },
        .{ .target = .{ .remote = peer_conn_close.uri() }, .data_shards = 0, .parity_shards = 3 },
    };

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        DEFAULT_PORT,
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
    const records = (try s.get_file_shards(arena.allocator(), file_hash, true)).?;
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

    var closed_buf: [32]u8 = undefined;
    const unreachable_uri = try closedLoopbackUri(io, &closed_buf);

    const peer_redirect = try MockPeerServer.start(io, alloc, .{
        .upload_status = .found,
    });
    defer peer_redirect.stop();

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xb7);
    const key: [shard.KEY_LENGTH]u8 = @splat(0x7b);
    try s.store_file(&.{
        .file_uri = "/tmp/unreachable_redirect.bin",
        .key = key,
        .hash = file_hash,
        .original_size = 24,
        .shard_size = 12,
        .shard_counts = .{ .data = 2, .parity = 0 },
    });

    const data_shards = [_][]const u8{ "unreach-shrd", "redirct-shrd" };
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = unreachable_uri }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer_redirect.uri() }, .data_shards = 1, .parity_shards = 0 },
    };

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &.{},
        DEFAULT_PORT,
        .{ .max_concurrent_uploads = 2 },
    );

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const records = (try s.get_file_shards(arena.allocator(), file_hash, true)).?;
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
    var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
    defer s.deinit(alloc);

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
    try s.store_file(&.{
        .file_uri = "/tmp/large_and_empty.bin",
        .key = key,
        .hash = file_hash,
        .original_size = large_len * 2,
        .shard_size = large_len,
        .shard_counts = .{ .data = 3, .parity = 1 },
    });

    const data_shards = [_][]const u8{ large_a, large_b, "" };
    const parity_shards = [_][]const u8{""};
    const allocations = [_]shard_split.NodeAllocation{
        .{ .target = .{ .remote = peer1.uri() }, .data_shards = 0, .parity_shards = 0 },
        .{ .target = .{ .remote = peer1.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer2.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .{ .remote = peer3.uri() }, .data_shards = 1, .parity_shards = 0 },
        .{ .target = .local, .data_shards = 0, .parity_shards = 1 },
    };

    try upload_shards(
        io,
        alloc,
        .tcp,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        DEFAULT_PORT,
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
    const records = (try s.get_file_shards(arena.allocator(), file_hash, true)).?;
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
                _ = fetch_peer_statuses(runner_io, runner_alloc, arena.allocator(), .tcp, uris, DEFAULT_PORT, .{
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
        var s = try store.ShardStore.init(io, alloc, dir_buf[0..dir_len]);
        defer s.deinit(alloc);

        const file_hash: [shard.HASH_LENGTH]u8 = @splat(0xd9);
        const key: [shard.KEY_LENGTH]u8 = @splat(0x9d);
        try s.store_file(&.{
            .file_uri = "/tmp/cancel.bin",
            .key = key,
            .hash = file_hash,
            .original_size = 16,
            .shard_size = 8,
            .shard_counts = .{ .data = 2, .parity = 0 },
        });

        const data_shards = [_][]const u8{ "cancel-0", "cancel-1" };
        const allocations = [_]shard_split.NodeAllocation{
            .{ .target = .{ .remote = peer_slow_1.uri() }, .data_shards = 1, .parity_shards = 0 },
            .{ .target = .{ .remote = peer_slow_2.uri() }, .data_shards = 1, .parity_shards = 0 },
        };

        const UploadRunner = struct {
            fn run(
                runner_io: std.Io,
                runner_alloc: std.mem.Allocator,
                shard_store_ptr: *store.ShardStore,
                hash: [shard.HASH_LENGTH]u8,
                allocs: []const shard_split.NodeAllocation,
                shards: []const []const u8,
            ) std.Io.Cancelable!void {
                upload_shards(
                    runner_io,
                    runner_alloc,
                    .tcp,
                    shard_store_ptr,
                    hash,
                    allocs,
                    shards,
                    &.{},
                    DEFAULT_PORT,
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
