const std = @import("std");

const config = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const shard_split = @import("../data/shard_split.zig");
const store = @import("../data/store.zig");
const shard = @import("../data/shard.zig");

pub const ClientError = error{
    NotInitialized,
    HttpError,
    Timeout,
    InvalidPeerUri,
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

pub const NodeStatus = struct {
    availability: shard_split.Availability,
    since_online: std.Io.Timestamp,
    total_capacity: u64,
    used_capacity: u64,
};

pub const Client = struct {
    _cfg: ?config.Config = null,
    _ts_node: ?tailscale.Node = null,
    _shard_store: ?store.ShardStore = null,

    pub fn init(
        io: std.Io,
        alloc: std.mem.Allocator,
        hostname: [:0]const u8,
        app_dir: []const u8,
    ) !Client {
        var ts_node = try tailscale.Node.init(tailscale.Config{
            .hostname = hostname,
        });
        errdefer ts_node.disconnect() catch {};

        const config_uri = try std.fs.path.join(
            alloc,
            &.{ app_dir, "config.json" },
        );
        defer alloc.free(config_uri);

        const cfg = try config.import_from_file(io, alloc, config_uri);

        var app_dir_handle = try std.Io.Dir.openDirAbsolute(io, app_dir, .{});
        defer app_dir_handle.close(io);
        try app_dir_handle.createDirPath(io, "data");

        const data_dir = try std.fs.path.join(
            alloc,
            &.{ app_dir, "data" },
        );
        defer alloc.free(data_dir);

        var shard_store = try store.ShardStore.init(io, alloc, data_dir);
        errdefer shard_store.deinit(alloc);

        return .{
            ._cfg = cfg,
            ._ts_node = ts_node,
            ._shard_store = shard_store,
        };
    }

    pub fn up(self: *Client, io: std.Io, alloc: std.mem.Allocator) !void {
        const node = if (self._ts_node) |*n| n else return ClientError.NotInitialized;
        if (try node.connect(io, alloc)) |auth_url| {
            alloc.free(auth_url);
        }
    }

    pub fn down(self: *Client) !void {
        if (self._ts_node) |*node| {
            try node.disconnect();
        }
    }

    pub fn deinit(self: *Client, alloc: std.mem.Allocator) void {
        if (self._ts_node) |*node| {
            node.disconnect() catch {};
            self._ts_node = null;
        }
        self._cfg = null;
        if (self._shard_store) |*s| {
            s.deinit(alloc);
            self._shard_store = null;
        }
    }

    pub fn upload_file(
        self: *Client,
        io: std.Io,
        backing_alloc: std.mem.Allocator,
        client: *std.http.Client,
        file_uri: []const u8,
        opts: UploadOptions,
    ) !void {
        const node = if (self._ts_node) |*n| n else return ClientError.NotInitialized;
        const cfg = self._cfg orelse return ClientError.NotInitialized;
        const s = if (self._shard_store) |*st| st else return ClientError.NotInitialized;

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        defer arena.deinit();
        const alloc = arena.allocator();

        const peer_uris = try node.find_peers(alloc);

        const remote_nodes = try fetch_peer_statuses(
            io,
            backing_alloc,
            alloc,
            client,
            peer_uris,
            opts,
        );
        const nodes_info = try alloc.alloc(shard_split.NodeInfo, remote_nodes.len + 1);
        @memcpy(nodes_info[0..remote_nodes.len], remote_nodes);
        nodes_info[remote_nodes.len] = .{
            .target = .local,
            .free_bytes = cfg.capacity_bytes, // TODO Calculate used bytes from store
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
            client,
            s,
            sharded_file.metadata.hash,
            shard_distribution.allocations,
            sharded_file.data_shards(),
            sharded_file.parity_shards(),
            opts,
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
    client: *std.http.Client,
    peer_uris: []const []const u8,
    opts: UploadOptions,
) ![]const shard_split.NodeInfo {
    if (peer_uris.len == 0) return &.{};

    const results = try backing_alloc.alloc(?NodeStatus, peer_uris.len);
    defer backing_alloc.free(results);
    @memset(results, null);

    const StatusCtx = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        client: *std.http.Client,
        timeout: std.Io.Duration,
        peer_uris: []const []const u8,
        results: []?NodeStatus,

        fn work(ctx: *@This(), idx: usize) std.Io.Cancelable!void {
            const status = get_status(ctx.io, ctx.alloc, ctx.client, ctx.timeout, ctx.peer_uris[idx]) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                return;
            };
            ctx.results[idx] = status;
        }
    };

    var ctx: StatusCtx = .{
        .io = io,
        .alloc = backing_alloc,
        .client = client,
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

fn get_status(
    io: std.Io,
    alloc: std.mem.Allocator,
    client: *std.http.Client,
    timeout: std.Io.Duration,
    peer_uri: []const u8,
) anyerror!NodeStatus {
    if (timeout.nanoseconds > 0) {
        const StatusSelect = union(enum) {
            status: anyerror!NodeStatus,
            timeout: std.Io.Cancelable!void,
        };

        var buf: [2]StatusSelect = undefined;
        var sel = std.Io.Select(StatusSelect).init(io, &buf);
        defer sel.cancelDiscard();

        // Map get_status and sleep (used as timeout) functions to tagged union
        // to know which one finishes first
        if (sel.concurrent(.status, get_status, .{ io, alloc, client, .zero, peer_uri })) {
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

    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();

    const uri = try build_peer_uri(peer_uri, "/status");
    const res = try client.fetch(.{
        .location = .{ .uri = uri },
        .response_writer = &out.writer,
    });

    if (res.status != .ok) return ClientError.HttpError;

    const parsed = try std.json.parseFromSlice(
        NodeStatus,
        alloc,
        out.written(),
        .{ .ignore_unknown_fields = true },
    );
    defer parsed.deinit();

    return parsed.value;
}

fn upload_shards(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    client: *std.http.Client,
    s: *store.ShardStore,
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
        client: *std.http.Client,
        s: *store.ShardStore,
        file_hash: [shard.HASH_LENGTH]u8,
        batches: []const PeerShardBatch,
        err_code: std.atomic.Value(u16) = .init(0),

        fn work(ctx: *@This(), idx: usize) std.Io.Cancelable!void {
            upload_shard_batch(ctx.io, ctx.alloc, ctx.client, ctx.s, ctx.file_hash, ctx.batches[idx]) catch |err| {
                if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                _ = ctx.err_code.cmpxchgStrong(0, @intFromError(err), .release, .monotonic);
            };
        }
    };

    var ctx: UploadCtx = .{
        .io = io,
        .alloc = backing_alloc,
        .client = client,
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
    client: *std.http.Client,
    s: *store.ShardStore,
    file_hash: [shard.HASH_LENGTH]u8,
    batch: PeerShardBatch,
) !void {
    // Shards targeting the same peer run sequentially so each peer uses
    // 1 connection and reuses HTTP/1.1 keep-alive without competing streams.
    for (batch.shards) |task| {
        const uploaded = switch (batch.target) {
            .local => false,
            .remote => |peer_uri| blk: {
                var header_buf: [shard.ShardInfo.HEADER_SIZE]u8 = undefined;
                @memcpy(header_buf[0..shard.HASH_LENGTH], &file_hash);
                std.mem.writeInt(u32, header_buf[shard.HASH_LENGTH..shard.ShardInfo.HEADER_SIZE], task.shard_idx, .little);

                const uri = build_peer_uri(peer_uri, "/upload_shard") catch break :blk false;
                var req = client.request(.POST, uri, .{
                    .redirect_behavior = .unhandled,
                    .keep_alive = true,
                }) catch |err| {
                    if (@as(anyerror, err) == error.Canceled) return error.Canceled;
                    break :blk false;
                };
                defer req.deinit();

                req.transfer_encoding = .{ .content_length = shard.ShardInfo.HEADER_SIZE + task.data.len };
                const send_err: anyerror = send: {
                    var body = req.sendBodyUnflushed(&.{}) catch |err| break :send err;
                    body.writer.writeAll(&header_buf) catch |err| break :send err;
                    if (task.data.len > 0) body.writer.writeAll(task.data) catch |err| break :send err;
                    body.end() catch |err| break :send err;
                    req.connection.?.flush() catch |err| break :send err;
                    var response = req.receiveHead(&.{}) catch |err| break :send err;
                    const reader = response.reader(&.{});
                    _ = reader.discardRemaining() catch |err| switch (err) {
                        error.ReadFailed => break :send response.bodyErr().?,
                    };
                    break :blk response.head.status == .ok;
                };
                if (req.connection) |conn| conn.closing = true;
                if (send_err == error.Canceled) return error.Canceled;
                break :blk false;
            },
        };

        if (uploaded) {
            try s.store_shard(file_hash, task.shard_idx, batch.target.remote, true, false);
        } else {
            // Path handles the one local shard that will guaranteed stay on device
            const shard_fpath = try write_local_shard(
                io,
                alloc,
                s.shards_dpath,
                file_hash,
                task.shard_idx,
                task.data,
            );
            defer alloc.free(shard_fpath);

            try s.store_shard(file_hash, task.shard_idx, shard_fpath, true, batch.target == .remote);
        }
    }
}

fn build_peer_uri(peer_uri: []const u8, path: []const u8) ClientError!std.Uri {
    if (peer_uri.len == 0) return ClientError.InvalidPeerUri;

    var host: []const u8 = peer_uri;
    var port: ?u16 = null;

    if (peer_uri[0] == '[') {
        const close_idx = std.mem.indexOfScalar(u8, peer_uri, ']') orelse return ClientError.InvalidPeerUri;
        host = peer_uri[1..close_idx];
        if (host.len == 0) return ClientError.InvalidPeerUri;
        if (close_idx + 1 < peer_uri.len) {
            if (peer_uri[close_idx + 1] != ':') return ClientError.InvalidPeerUri;
            port = std.fmt.parseInt(u16, peer_uri[close_idx + 2 ..], 10) catch return ClientError.InvalidPeerUri;
        }
    } else if (std.mem.count(u8, peer_uri, ":") == 1) {
        const colon_idx = std.mem.indexOfScalar(u8, peer_uri, ':').?;
        host = peer_uri[0..colon_idx];
        if (host.len == 0) return ClientError.InvalidPeerUri;
        port = std.fmt.parseInt(u16, peer_uri[colon_idx + 1 ..], 10) catch return ClientError.InvalidPeerUri;
    }

    return .{
        .scheme = "http",
        .host = .{ .raw = host },
        .port = port,
        .path = .{ .raw = path },
    };
}

fn write_local_shard(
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
    _ = Client.up;
    _ = Client.down;
    _ = Client.deinit;

    var c: Client = .{};
    defer c.deinit(alloc);

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

    try std.testing.expectError(ClientError.NotInitialized, c.up(io, alloc));
    try c.down();
    try std.testing.expectError(
        ClientError.NotInitialized,
        c.upload_file(io, alloc, &http_client, "/tmp/nonexistent.bin", .{}),
    );
}

test "client: Client.init, down, and deinit wire config, tailscale node, and shard store" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const cfg_file = try tmp.dir.createFile(io, "config.json", .{});
        defer cfg_file.close(io);
        try cfg_file.writePositionalAll(
            io,
            \\{"fault_tolerance":{"high":2,"low":1},"availability":"high","capacity_bytes":1048576}
            ,
            0,
        );
    }

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const app_dir = dir_buf[0..dir_len];

    var c = try Client.init(io, alloc, "tailstore-client-test", app_dir);
    defer c.deinit(alloc);

    try std.testing.expect(c._cfg != null);
    try std.testing.expectEqual(@as(u64, 1048576), c._cfg.?.capacity_bytes);
    try std.testing.expect(c._ts_node != null);
    try std.testing.expect(c._ts_node.?.sd >= 0);
    try std.testing.expect(c._shard_store != null);

    try c.down();
    try std.testing.expectEqual(@as(c_int, -1), c._ts_node.?.sd);

    // Calling down again is a safe no-op
    try c.down();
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

test "client: build_peer_uri parses bare IPv4, host:port, and IPv6" {
    const uri_ipv4 = try build_peer_uri("100.64.0.2", "/status");
    try std.testing.expectEqualStrings("100.64.0.2", uri_ipv4.host.?.raw);
    try std.testing.expectEqual(@as(?u16, null), uri_ipv4.port);
    try std.testing.expectEqualStrings("/status", uri_ipv4.path.raw);

    const uri_ipv4_port = try build_peer_uri("127.0.0.1:41234", "/upload_shard");
    try std.testing.expectEqualStrings("127.0.0.1", uri_ipv4_port.host.?.raw);
    try std.testing.expectEqual(@as(?u16, 41234), uri_ipv4_port.port);

    const uri_ipv6_port = try build_peer_uri("[::1]:8080", "/status");
    try std.testing.expectEqualStrings("::1", uri_ipv6_port.host.?.raw);
    try std.testing.expectEqual(@as(?u16, 8080), uri_ipv6_port.port);

    const uri_ipv6 = try build_peer_uri("fd7a:115c:a1e0::2", "/status");
    try std.testing.expectEqualStrings("fd7a:115c:a1e0::2", uri_ipv6.host.?.raw);
    try std.testing.expectEqual(@as(?u16, null), uri_ipv6.port);

    try std.testing.expectError(ClientError.InvalidPeerUri, build_peer_uri("", "/status"));
    try std.testing.expectError(ClientError.InvalidPeerUri, build_peer_uri("127.0.0.1:bad", "/status"));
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const peers = [_][]const u8{
        peer_ok_1.uri(),
        peer_err.uri(),
        peer_hang.uri(),
        peer_ok_2.uri(),
    };

    const start_ts = std.Io.Timestamp.now(io, .boot);
    const nodes_info = try fetch_peer_statuses(io, alloc, arena.allocator(), &http_client, &peers, .{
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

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
        &http_client,
        &s,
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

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
        &http_client,
        &s,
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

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
        &http_client,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &parity_shards,
        .{ .max_concurrent_uploads = 4 },
    );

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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

    // 1. Bound status discovery concurrency to 2.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const nodes_info = try fetch_peer_statuses(io, alloc, arena.allocator(), &http_client, &peer_uris, .{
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
        &http_client,
        &s,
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
    const clamped_nodes = try fetch_peer_statuses(io, alloc, arena.allocator(), &http_client, peer_uris[0..2], .{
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    // Empty peer list fast path.
    const empty_res = try fetch_peer_statuses(io, alloc, arena.allocator(), &http_client, &.{}, .{});
    try std.testing.expectEqual(@as(usize, 0), empty_res.len);

    // Mixed failing peers + capacity underflow with status_timeout = .zero (direct path).
    const peers = [_][]const u8{
        peer_bad_json.uri(),
        peer_eof.uri(),
        unreachable_uri,
        peer_underflow.uri(),
    };
    const nodes_info = try fetch_peer_statuses(io, alloc, arena.allocator(), &http_client, &peers, .{
        .max_concurrent_uploads = 4,
        .status_timeout = .zero,
    });
    try std.testing.expectEqual(@as(usize, 1), nodes_info.len);
    try std.testing.expectEqualStrings(peer_underflow.uri(), nodes_info[0].target.remote);
    try std.testing.expectEqual(@as(u64, 0), nodes_info[0].free_bytes);
    try std.testing.expectEqual(shard_split.Availability.low, nodes_info[0].availability);

    // All peers failing returns an empty slice cleanly.
    const only_bad = [_][]const u8{ peer_bad_json.uri(), peer_eof.uri(), unreachable_uri };
    const none = try fetch_peer_statuses(io, alloc, arena.allocator(), &http_client, &only_bad, .{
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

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
        &http_client,
        &s,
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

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
        &http_client,
        &s,
        file_hash,
        &allocations,
        &data_shards,
        &.{},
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

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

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
        &http_client,
        &s,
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
        var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
        defer http_client.deinit();

        const StatusRunner = struct {
            fn run(
                runner_io: std.Io,
                runner_alloc: std.mem.Allocator,
                client: *std.http.Client,
                uris: []const []const u8,
            ) std.Io.Cancelable!void {
                var arena = std.heap.ArenaAllocator.init(runner_alloc);
                defer arena.deinit();
                _ = fetch_peer_statuses(runner_io, runner_alloc, arena.allocator(), client, uris, .{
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
        try group.concurrent(io, StatusRunner.run, .{ io, alloc, &http_client, &peer_uris });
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

        var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
        defer http_client.deinit();

        const UploadRunner = struct {
            fn run(
                runner_io: std.Io,
                runner_alloc: std.mem.Allocator,
                client: *std.http.Client,
                shard_store_ptr: *store.ShardStore,
                hash: [shard.HASH_LENGTH]u8,
                allocs: []const shard_split.NodeAllocation,
                shards: []const []const u8,
            ) std.Io.Cancelable!void {
                upload_shards(
                    runner_io,
                    runner_alloc,
                    client,
                    shard_store_ptr,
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
            &http_client,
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
