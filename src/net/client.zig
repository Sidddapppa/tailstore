const std = @import("std");

const config_mod = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const server = @import("server.zig");
const shard_split = @import("../data/shard_split.zig");
const store = @import("../data/store.zig");
const shard = @import("../data/shard.zig");

pub const NodeStatus = server.NodeStatus;
pub const DEFAULT_PORT = server.DEFAULT_PORT;

pub const ClientError = error{
    NotInitialized,
    HttpError,
    FileNotFound,
    InvalidResponse,
};

pub const ClientOptions = struct {
    hostname: [:0]const u8,
    app_dir: []const u8,
    control_url: ?[:0]const u8 = null,
    auth_key: ?[:0]const u8 = null,
    ephemeral: bool = true,
    port: u16 = DEFAULT_PORT,
    log_to_stderr: bool = false,
    /// Optional explicit tsnet state directory; defaults to `<app_dir>/tsnet`.
    state_dir: ?[:0]const u8 = null,
};

pub const UploadResult = struct {
    hash: [shard.HASH_LENGTH]u8,
    key: [shard.KEY_LENGTH]u8,
    original_size: u64,
    shard_size: u64,
    shard_counts: shard.ShardCounts,
};

pub const HttpResponse = struct {
    status: std.http.Status,
    body: []u8,

    pub fn deinit(self: *HttpResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const Client = struct {
    app_dir: []u8,
    state_dir_owned: ?[:0]u8 = null,
    ts_node: ?tailscale.Node = null,
    config: ?config_mod.Config = null,
    shard_store: ?store.ShardStore = null,
    store_mutex: std.Io.Mutex = .init,
    port: u16 = DEFAULT_PORT,
    since_online: std.Io.Timestamp,

    pub fn init(io: std.Io, alloc: std.mem.Allocator, opts: ClientOptions) !Client {
        const app_dir = try alloc.dupe(u8, opts.app_dir);
        errdefer alloc.free(app_dir);

        var state_dir_owned: ?[:0]u8 = null;
        errdefer if (state_dir_owned) |sd| alloc.free(sd);

        const state_dir: [:0]const u8 = if (opts.state_dir) |sd|
            sd
        else blk: {
            var app_dir_handle = try std.Io.Dir.openDirAbsolute(io, app_dir, .{});
            defer app_dir_handle.close(io);
            try app_dir_handle.createDirPath(io, "tsnet");
            const sd = try std.fs.path.joinZ(alloc, &.{ app_dir, "tsnet" });
            state_dir_owned = sd;
            break :blk sd;
        };

        const ts_node = try tailscale.Node.init(.{
            .hostname = opts.hostname,
            .state_dir = state_dir,
            .control_url = opts.control_url,
            .auth_key = opts.auth_key,
            .ephemeral = opts.ephemeral,
            .log_to_stderr = opts.log_to_stderr,
        });

        return .{
            .app_dir = app_dir,
            .state_dir_owned = state_dir_owned,
            .ts_node = ts_node,
            .port = opts.port,
            .since_online = std.Io.Timestamp.now(io, .real),
        };
    }

    pub fn up(self: *Client, io: std.Io, alloc: std.mem.Allocator) !void {
        if (self.ts_node) |*node| {
            if (try node.connect(io, alloc)) |auth_url| {
                alloc.free(auth_url);
            }
            self.since_online = std.Io.Timestamp.now(io, .real);
        }

        if (self.config == null) {
            const config_uri = try std.fs.path.join(alloc, &.{ self.app_dir, "config.json" });
            defer alloc.free(config_uri);
            self.config = try config_mod.import_from_file(io, alloc, config_uri);
        }

        if (self.shard_store == null) {
            var app_dir_handle = try std.Io.Dir.openDirAbsolute(io, self.app_dir, .{});
            defer app_dir_handle.close(io);
            try app_dir_handle.createDirPath(io, "data");

            const data_dir = try std.fs.path.join(alloc, &.{ self.app_dir, "data" });
            defer alloc.free(data_dir);

            self.shard_store = try store.ShardStore.init(io, alloc, data_dir);
        }
    }

    pub fn deinit(self: *Client, alloc: std.mem.Allocator) void {
        if (self.ts_node) |*node| {
            node.deinit();
            self.ts_node = null;
        }
        self.config = null;
        if (self.shard_store) |*s| {
            s.deinit(alloc);
            self.shard_store = null;
        }
        if (self.state_dir_owned) |sd| {
            alloc.free(sd);
            self.state_dir_owned = null;
        }
        alloc.free(self.app_dir);
        self.* = undefined;
    }

    pub fn transport(self: *const Client) ClientError!tailscale.Transport {
        const node = &(self.ts_node orelse return ClientError.NotInitialized);
        return node.transport();
    }

    pub fn used_capacity(self: *Client, io: std.Io) u64 {
        const s = &(self.shard_store orelse return 0);
        self.store_mutex.lockUncancelable(io);
        defer self.store_mutex.unlock(io);
        return s.used_bytes(io);
    }

    pub fn make_server(
        self: *Client,
        io: std.Io,
        alloc: std.mem.Allocator,
        fail_upload_status: ?std.http.Status,
    ) ClientError!server.Server {
        const cfg = self.config orelse return ClientError.NotInitialized;
        const s = &(self.shard_store orelse return ClientError.NotInitialized);
        return .{
            .io = io,
            .alloc = alloc,
            .config = cfg,
            .shard_store = s,
            .store_mutex = &self.store_mutex,
            .since_online = self.since_online,
            .fail_upload_status = fail_upload_status,
        };
    }

    pub fn upload_file(
        self: *Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_uri: []const u8,
    ) !UploadResult {
        const node = &(self.ts_node orelse return ClientError.NotInitialized);
        const cfg = self.config orelse return ClientError.NotInitialized;
        const s = &(self.shard_store orelse return ClientError.NotInitialized);
        const trans = node.transport();

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const peer_uris = try node.find_peers(alloc);

        var nodes_info: std.ArrayList(shard_split.NodeInfo) = .empty;
        if (peer_uris.len > 0) {
            const statuses = try fetch_peer_statuses_concurrent(io, backing_alloc, trans, peer_uris, self.port, 5_000);
            defer backing_alloc.free(statuses);

            for (peer_uris, statuses) |uri, maybe_status| {
                const node_status = maybe_status orelse continue;
                try nodes_info.append(alloc, .{
                    .target = .{ .remote = uri },
                    .free_bytes = node_status.total_capacity -| node_status.used_capacity,
                    .availability = node_status.availability,
                });
            }
        }

        const local_used = self.used_capacity(io);
        try nodes_info.append(alloc, .{
            .target = .local,
            .free_bytes = cfg.capacity_bytes -| local_used,
            .availability = cfg.availability,
        });

        const file_size: u64 = blk: {
            const file = try std.Io.Dir.openFileAbsolute(io, file_uri, .{});
            defer file.close(io);
            break :blk try file.length(io);
        };

        const shard_distribution = try shard_split.distribute_shards(
            alloc,
            nodes_info.items,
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
            self.store_mutex.lockUncancelable(io);
            defer self.store_mutex.unlock(io);
            try s.store_file(&sharded_file.metadata);
        }

        const file_hash = sharded_file.metadata.hash;
        const data_shards = sharded_file.data_shards();
        const parity_shards = sharded_file.parity_shards();

        var data_shard_idx: usize = 0;
        var parity_shard_idx: usize = 0;
        for (shard_distribution.allocations) |allocation| {
            for (0..allocation.data_shards) |_| {
                const shard_idx = data_shard_idx;
                const shard_data = data_shards[data_shard_idx];
                try self.place_shard(io, alloc, trans, s, file_hash, shard_idx, shard_data, allocation.target);
                data_shard_idx += 1;
            }

            for (0..allocation.parity_shards) |_| {
                const shard_idx = data_shards.len + parity_shard_idx;
                const shard_data = parity_shards[parity_shard_idx];
                try self.place_shard(io, alloc, trans, s, file_hash, shard_idx, shard_data, allocation.target);
                parity_shard_idx += 1;
            }
        }

        return .{
            .hash = sharded_file.metadata.hash,
            .key = sharded_file.metadata.key,
            .original_size = sharded_file.metadata.original_size,
            .shard_size = sharded_file.metadata.shard_size,
            .shard_counts = sharded_file.metadata.shard_counts,
        };
    }

    fn place_shard(
        self: *Client,
        io: std.Io,
        alloc: std.mem.Allocator,
        trans: tailscale.Transport,
        s: *store.ShardStore,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: usize,
        shard_data: []const u8,
        target: shard_split.NodeTarget,
    ) !void {
        switch (target) {
            .local => {
                const shard_fpath = try write_local_shard(io, alloc, s.shards_dpath, file_hash, shard_idx, shard_data);
                self.store_mutex.lockUncancelable(io);
                defer self.store_mutex.unlock(io);
                try s.store_shard(file_hash, shard_idx, shard_fpath, true, false);
            },
            .remote => |peer_uri| {
                const uploaded = upload_shard(io, alloc, trans, .{
                    .file_hash = file_hash,
                    .idx = shard_idx,
                    .data = shard_data,
                }, peer_uri, self.port) catch false;

                if (uploaded) {
                    self.store_mutex.lockUncancelable(io);
                    defer self.store_mutex.unlock(io);
                    try s.store_shard(file_hash, shard_idx, peer_uri, true, false);
                } else {
                    const shard_fpath = try write_local_shard(io, alloc, s.shards_dpath, file_hash, shard_idx, shard_data);
                    self.store_mutex.lockUncancelable(io);
                    defer self.store_mutex.unlock(io);
                    try s.store_shard(file_hash, shard_idx, shard_fpath, true, true);
                }
            },
        }
    }

    /// Downloads/reads stored shards for `file_hash`, reconstructs the original file
    /// via Reed-Solomon decoding, verifies the keyed BLAKE3 hash, and returns the bytes.
    pub fn download_file(
        self: *Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
    ) ![]u8 {
        const node = &(self.ts_node orelse return ClientError.NotInitialized);
        const s = &(self.shard_store orelse return ClientError.NotInitialized);
        const trans = node.transport();

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const records = blk: {
            self.store_mutex.lockUncancelable(io);
            defer self.store_mutex.unlock(io);
            break :blk (try s.get_file_shards(alloc, file_hash, true)) orelse return ClientError.FileNotFound;
        };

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
                const bytes = std.Io.Dir.cwd().readFileAlloc(io, rec.uri, alloc, .limited(server.MAX_SHARD_BODY)) catch continue;
                if (bytes.len != meta.shard_size) continue;
                record_shard_bytes(data_received, parity_received, data_count, rec.idx, bytes, &fetched_data, &fetched_total);
            } else if (contains_ip(online_peers, rec.uri)) {
                try remote_jobs.append(alloc, .{
                    .idx = rec.idx,
                    .peer_uri = rec.uri,
                });
            }
        }

        // Pass 2: Fetch remaining shards concurrently with a bounded timeout so dead/SIGKILL'd peers
        // cannot stall recovery when >= k shards are available on surviving peers.
        if (fetched_data < data_count and fetched_total < data_count and remote_jobs.items.len > 0) {
            const needed = data_count - fetched_total;
            try fetch_remote_shards_concurrent(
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
                5_000,
            );
        }

        return try shard.reconstruct(
            backing_alloc,
            data_received,
            parity_received,
            @intCast(meta.original_size),
            @intCast(meta.shard_size),
            meta.shard_counts,
            meta.key,
            meta.hash,
        );
    }
};

const RemoteShardJob = struct {
    idx: usize,
    peer_uri: []const u8,
};

fn record_shard_bytes(
    data_received: []?[]const u8,
    parity_received: []?[]const u8,
    data_count: usize,
    idx: usize,
    bytes: []const u8,
    fetched_data: *usize,
    fetched_total: *usize,
) void {
    if (idx < data_count) {
        if (data_received[idx] == null) {
            data_received[idx] = bytes;
            fetched_data.* += 1;
            fetched_total.* += 1;
        }
    } else {
        const p_idx = idx - data_count;
        if (parity_received[p_idx] == null) {
            parity_received[p_idx] = bytes;
            fetched_total.* += 1;
        }
    }
}

const StatusBatch = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    port: u16,
    peer_uris: [][]u8,
    results: []?NodeStatus,
    mutex: std.Io.Mutex = .init,
    completed: std.atomic.Value(usize) = .init(0),
    refs: std.atomic.Value(usize),

    fn release(self: *StatusBatch) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            for (self.peer_uris) |u| self.alloc.free(u);
            self.alloc.free(self.peer_uris);
            self.alloc.free(self.results);
            self.alloc.destroy(self);
        }
    }

    fn worker(self: *StatusBatch, slot: usize) void {
        defer self.release();
        defer _ = self.completed.fetchAdd(1, .release);

        const st = get_status(self.io, self.alloc, self.trans, self.peer_uris[slot], self.port) catch return;
        self.mutex.lockUncancelable(self.io);
        self.results[slot] = st;
        self.mutex.unlock(self.io);
    }
};

fn fetch_peer_statuses_concurrent(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    peer_uris: []const []const u8,
    port: u16,
    timeout_ms: i64,
) ![]?NodeStatus {
    const n = peer_uris.len;
    const out = try alloc.alloc(?NodeStatus, n);
    @memset(out, null);
    errdefer alloc.free(out);

    const batch = try alloc.create(StatusBatch);
    const owned_uris = try alloc.alloc([]u8, n);
    var duped: usize = 0;
    errdefer {
        for (owned_uris[0..duped]) |u| alloc.free(u);
        alloc.free(owned_uris);
        alloc.destroy(batch);
    }
    for (peer_uris, 0..) |u, i| {
        owned_uris[i] = try alloc.dupe(u8, u);
        duped += 1;
    }

    const results = try alloc.alloc(?NodeStatus, n);
    @memset(results, null);

    batch.* = .{
        .io = io,
        .alloc = alloc,
        .trans = trans,
        .port = port,
        .peer_uris = owned_uris,
        .results = results,
        .refs = .init(1),
    };
    defer batch.release();

    var spawned: usize = 0;
    for (0..n) |i| {
        _ = batch.refs.fetchAdd(1, .acq_rel);
        if (std.Thread.spawn(.{}, StatusBatch.worker, .{ batch, i })) |t| {
            t.detach();
            spawned += 1;
        } else |_| {
            batch.release();
            _ = batch.completed.fetchAdd(1, .release);
        }
    }

    const start_ts = std.Io.Timestamp.now(io, .boot);
    const timeout_ns: i96 = @as(i96, timeout_ms) * std.time.ns_per_ms;
    while (batch.completed.load(.acquire) < n) {
        if (start_ts.untilNow(io, .boot).nanoseconds >= timeout_ns) break;
        io.sleep(.fromMilliseconds(10), .awake) catch break;
    }

    batch.mutex.lockUncancelable(io);
    @memcpy(out, batch.results);
    batch.mutex.unlock(io);
    return out;
}

const ShardFetchBatch = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    file_hash: [shard.HASH_LENGTH]u8,
    expected_shard_size: u64,
    port: u16,
    idxs: []usize,
    peer_uris: [][]u8,
    results: []?[]u8,
    mutex: std.Io.Mutex = .init,
    succeeded: std.atomic.Value(usize) = .init(0),
    completed: std.atomic.Value(usize) = .init(0),
    refs: std.atomic.Value(usize),

    fn release(self: *ShardFetchBatch) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            for (self.results) |maybe_buf| {
                if (maybe_buf) |buf| self.alloc.free(buf);
            }
            for (self.peer_uris) |u| self.alloc.free(u);
            self.alloc.free(self.results);
            self.alloc.free(self.peer_uris);
            self.alloc.free(self.idxs);
            self.alloc.destroy(self);
        }
    }

    fn worker(self: *ShardFetchBatch, slot: usize) void {
        defer self.release();
        defer _ = self.completed.fetchAdd(1, .release);

        const bytes = download_shard(
            self.io,
            self.alloc,
            self.trans,
            self.file_hash,
            self.idxs[slot],
            self.peer_uris[slot],
            self.port,
        ) catch return;

        if (bytes.len != self.expected_shard_size) {
            self.alloc.free(bytes);
            return;
        }

        self.mutex.lockUncancelable(self.io);
        self.results[slot] = bytes;
        self.mutex.unlock(self.io);
        _ = self.succeeded.fetchAdd(1, .release);
    }
};

fn fetch_remote_shards_concurrent(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    arena_alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    file_hash: [shard.HASH_LENGTH]u8,
    expected_shard_size: u64,
    port: u16,
    jobs: []const RemoteShardJob,
    data_received: []?[]const u8,
    parity_received: []?[]const u8,
    data_count: usize,
    fetched_data: *usize,
    fetched_total: *usize,
    needed_remote: usize,
    timeout_ms: i64,
) !void {
    const n = jobs.len;
    const batch = try backing_alloc.create(ShardFetchBatch);
    const idxs = try backing_alloc.alloc(usize, n);
    const owned_uris = try backing_alloc.alloc([]u8, n);
    var duped: usize = 0;
    errdefer {
        for (owned_uris[0..duped]) |u| backing_alloc.free(u);
        backing_alloc.free(owned_uris);
        backing_alloc.free(idxs);
        backing_alloc.destroy(batch);
    }
    for (jobs, 0..) |job, i| {
        idxs[i] = job.idx;
        owned_uris[i] = try backing_alloc.dupe(u8, job.peer_uri);
        duped += 1;
    }

    const results = try backing_alloc.alloc(?[]u8, n);
    @memset(results, null);

    batch.* = .{
        .io = io,
        .alloc = backing_alloc,
        .trans = trans,
        .file_hash = file_hash,
        .expected_shard_size = expected_shard_size,
        .port = port,
        .idxs = idxs,
        .peer_uris = owned_uris,
        .results = results,
        .refs = .init(1),
    };
    defer batch.release();

    for (0..n) |i| {
        _ = batch.refs.fetchAdd(1, .acq_rel);
        if (std.Thread.spawn(.{}, ShardFetchBatch.worker, .{ batch, i })) |t| {
            t.detach();
        } else |_| {
            batch.release();
            _ = batch.completed.fetchAdd(1, .release);
        }
    }

    const start_ts = std.Io.Timestamp.now(io, .boot);
    const timeout_ns: i96 = @as(i96, timeout_ms) * std.time.ns_per_ms;
    while (batch.completed.load(.acquire) < n and batch.succeeded.load(.acquire) < needed_remote) {
        if (start_ts.untilNow(io, .boot).nanoseconds >= timeout_ns) break;
        io.sleep(.fromMilliseconds(10), .awake) catch break;
    }

    batch.mutex.lockUncancelable(io);
    defer batch.mutex.unlock(io);
    for (batch.results, batch.idxs) |maybe_bytes, idx| {
        const bytes = maybe_bytes orelse continue;
        const copy = try arena_alloc.dupe(u8, bytes);
        record_shard_bytes(data_received, parity_received, data_count, idx, copy, fetched_data, fetched_total);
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
    shard_idx: usize,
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

/// Performs a single HTTP/1.1 request over a `tailscale.Transport` (`.tailscale` or `.tcp`).
pub fn http_request(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    host: []const u8,
    port: u16,
    method: std.http.Method,
    path: []const u8,
    payload: ?[]const u8,
) !HttpResponse {
    var conn = try trans.dial(io, host, port);
    defer conn.close();

    const f = conn.file();
    var write_buf: [16 * 1024]u8 = undefined;
    var read_buf: [16 * 1024]u8 = undefined;
    var fw = f.writerStreaming(io, &write_buf);
    var fr = f.readerStreaming(io, &read_buf);

    const w = &fw.interface;
    try w.print("{s} {s} HTTP/1.1\r\nHost: {s}:{d}\r\nConnection: close\r\n", .{
        @tagName(method),
        path,
        host,
        port,
    });
    if (payload) |body| {
        try w.print("Content-Length: {d}\r\n\r\n", .{body.len});
        if (body.len > 0) {
            try w.writeAll(body);
        }
    } else {
        try w.writeAll("\r\n");
    }
    try w.flush();

    var http_reader: std.http.Reader = .{
        .in = &fr.interface,
        .state = .ready,
        .interface = undefined,
        .max_head_len = read_buf.len,
        .side = .response,
    };

    const head_bytes = http_reader.receiveHead() catch return ClientError.HttpError;
    const head = std.http.Client.Response.Head.parse(head_bytes) catch return ClientError.InvalidResponse;

    var body_buf: [8192]u8 = undefined;
    const body_reader = http_reader.bodyReader(&body_buf, head.transfer_encoding, head.content_length);
    const body = body_reader.allocRemaining(alloc, .limited(server.MAX_SHARD_BODY)) catch return ClientError.HttpError;

    return .{
        .status = head.status,
        .body = body,
    };
}

pub fn upload_shard(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    shard_info: shard.ShardInfo,
    peer_uri: []const u8,
    port: u16,
) !bool {
    const body = try shard_info.to_bytes(alloc);
    defer alloc.free(body);

    var resp = try http_request(io, alloc, trans, peer_uri, port, .POST, "/upload_shard", body);
    defer resp.deinit(alloc);

    return resp.status == .ok;
}

pub fn download_shard(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    file_hash: [shard.HASH_LENGTH]u8,
    shard_idx: usize,
    peer_uri: []const u8,
    port: u16,
) ![]u8 {
    var path_buf: [128]u8 = undefined;
    const path = std.fmt.bufPrint(&path_buf, "/shard/{x}/{d}", .{ &file_hash, shard_idx }) catch
        return ClientError.InvalidResponse;

    var resp = try http_request(io, alloc, trans, peer_uri, port, .GET, path, null);
    errdefer resp.deinit(alloc);

    if (resp.status != .ok) {
        resp.deinit(alloc);
        return ClientError.HttpError;
    }

    return resp.body;
}

pub fn get_status(
    io: std.Io,
    alloc: std.mem.Allocator,
    trans: tailscale.Transport,
    peer_uri: []const u8,
    port: u16,
) !NodeStatus {
    var resp = try http_request(io, alloc, trans, peer_uri, port, .GET, "/status", null);
    defer resp.deinit(alloc);

    if (resp.status != .ok) return ClientError.HttpError;

    const parsed = try std.json.parseFromSlice(
        NodeStatus,
        alloc,
        resp.body,
        .{ .ignore_unknown_fields = true },
    );
    defer parsed.deinit();

    return parsed.value;
}

// ============================================================================
// Tests
// ============================================================================

test "client: uninitialized Client rejects upload_file and download_file" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var c = Client{
        .app_dir = try alloc.dupe(u8, "/tmp"),
        .since_online = std.Io.Timestamp.now(io, .real),
    };
    defer c.deinit(alloc);

    try std.testing.expectError(
        ClientError.NotInitialized,
        c.upload_file(io, alloc, "/tmp/nonexistent.bin"),
    );
    const dummy_hash: [shard.HASH_LENGTH]u8 = @splat(0x11);
    try std.testing.expectError(
        ClientError.NotInitialized,
        c.download_file(io, alloc, dummy_hash),
    );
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

    var mutex: std.Io.Mutex = .init;
    var srv = server.Server{
        .io = io,
        .alloc = alloc,
        .config = .{
            .fault_tolerance = .{ .high = 1, .low = 0 },
            .availability = .high,
            .capacity_bytes = 4096,
        },
        .shard_store = &s,
        .store_mutex = &mutex,
        .since_online = std.Io.Timestamp.now(io, .real),
    };

    const addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var tcp_server = try addr.listen(io, .{ .reuse_address = true });
    defer tcp_server.deinit(io);
    const port = tcp_server.socket.address.getPort();

    const srv_thread = try std.Thread.spawn(.{}, server.Server.serve_tcp, .{ &srv, &tcp_server });
    defer {
        srv.stop();
        // Wake up accept() with a quick dummy connection so thread exits cleanly.
        if ((tailscale.Transport{ .tcp = {} }).dial(io, "127.0.0.1", port)) |c_val| {
            var c = c_val;
            c.close();
        } else |_| {}
        srv_thread.join();
    }

    const trans: tailscale.Transport = .tcp;

    // 1. Query /status
    const st0 = try get_status(io, alloc, trans, "127.0.0.1", port);
    try std.testing.expectEqual(shard_split.Availability.high, st0.availability);
    try std.testing.expectEqual(@as(u64, 4096), st0.total_capacity);
    try std.testing.expectEqual(@as(u64, 0), st0.used_capacity);

    // 2. Upload a shard
    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x42);
    const payload = "hello peer shard payload!";
    const ok = try upload_shard(io, alloc, trans, .{
        .file_hash = file_hash,
        .idx = 2,
        .data = payload,
    }, "127.0.0.1", port);
    try std.testing.expect(ok);

    // 3. Verify used_capacity updated on /status
    const st1 = try get_status(io, alloc, trans, "127.0.0.1", port);
    try std.testing.expectEqual(@as(u64, payload.len), st1.used_capacity);

    // 4. Download the shard back
    const downloaded = try download_shard(io, alloc, trans, file_hash, 2, "127.0.0.1", port);
    defer alloc.free(downloaded);
    try std.testing.expectEqualSlices(u8, payload, downloaded);

    // 5. Over-capacity upload returns 507 -> upload_shard returns false
    const too_big = try alloc.alloc(u8, 5000);
    defer alloc.free(too_big);
    @memset(too_big, 0xaa);
    const ok_big = try upload_shard(io, alloc, trans, .{
        .file_hash = file_hash,
        .idx = 3,
        .data = too_big,
    }, "127.0.0.1", port);
    try std.testing.expect(!ok_big);

    // 6. Fault-injected 500 -> upload_shard returns false
    srv.fail_upload_status = .internal_server_error;
    const ok_500 = try upload_shard(io, alloc, trans, .{
        .file_hash = file_hash,
        .idx = 4,
        .data = "small",
    }, "127.0.0.1", port);
    try std.testing.expect(!ok_500);
}
