const std = @import("std");
const builtin = @import("builtin");

const config_mod = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const http = @import("http.zig");
const protocol = @import("protocol.zig");
const client_mod = @import("client.zig");
const control = @import("control.zig");
const store = @import("../data/store.zig");
const disk = @import("../data/disk.zig");
const shard = @import("../data/shard.zig");

pub const Server = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    config: config_mod.Config,
    shard_store: *const store.ShardStore,
    shard_disk: *const disk.ShardDisk,
    /// Serializes capacity check + shard file write + DB insert inside `handle_upload_shard`.
    upload_mutex: std.Io.Mutex = .init,
    since_online: std.Io.Timestamp,
    /// Optional fault injection: when set, `POST /shards/upload` immediately responds with this status.
    fail_upload_status: ?std.http.Status = null,
    stopping: std.atomic.Value(bool) = .init(false),
    ts_node: ?*const tailscale.Node = null,
    hostname: []const u8 = "",
    ip: []const u8 = "",
    port: u16 = 0,

    pub fn stop(self: *Server) void {
        self.stopping.store(true, .release);
    }

    /// Binds a Unix domain control socket at `socket_path` (removing any stale socket first)
    /// and restricts its permissions to `0o600` on POSIX platforms.
    pub fn bind_control(io: std.Io, socket_path: []const u8) !std.Io.net.Server {
        if (!std.fs.path.isAbsolute(socket_path)) return control.ControlError.NotAbsolutePath;
        const addr = try std.Io.net.UnixAddress.init(socket_path);
        std.Io.Dir.deleteFileAbsolute(io, socket_path) catch {};

        const srv = try addr.listen(io, .{});

        if (builtin.os.tag != .windows) {
            var path_buf: [std.Io.net.UnixAddress.max_len + 1]u8 = undefined;
            @memcpy(path_buf[0..socket_path.len], socket_path);
            path_buf[socket_path.len] = 0;
            _ = std.c.chmod(path_buf[0..socket_path.len :0], 0o600);
        }

        return srv;
    }

    pub fn cleanup_control_socket(io: std.Io, socket_path: []const u8) void {
        std.Io.Dir.deleteFileAbsolute(io, socket_path) catch {};
    }

    /// Runs both the peer-to-peer listener on `ts_listener` and the local Unix domain
    /// control listener on `unix_server` until `stop()` / `/shutdown` is triggered.
    pub fn run(
        self: *Server,
        unix_server: *std.Io.net.Server,
        ts_listener: *tailscale.Listener,
    ) !void {
        const peer_thread = try std.Thread.spawn(.{}, Server.serve_tailscale, .{ self, ts_listener });
        defer {
            self.stop();
            ts_listener.close();
            peer_thread.join();
        }
        self.serve_control(unix_server);
    }

    /// Accepts connections from a local Unix domain control socket until stopped or closed.
    pub fn serve_control(self: *Server, unix_server: *std.Io.net.Server) void {
        while (!self.stopping.load(.acquire)) {
            const stream = unix_server.accept(self.io) catch break;
            self.handle_control_connection(.{ .fd = stream.socket.handle });
        }
    }

    fn handle_control_connection(self: *Server, conn_val: tailscale.Conn) void {
        var conn = conn_val;
        defer conn.close();
        http.serve_connection(self.io, conn.file(), &self.stopping, self, Server.handle_control_request);
    }

    /// Accepts connections from a `tailscale.Listener` until stopped or closed.
    pub fn serve_tailscale(self: *Server, listener: *const tailscale.Listener) void {
        while (!self.stopping.load(.acquire)) {
            const conn = listener.accept() catch break;
            self.dispatch_conn(conn);
        }
    }

    /// Accepts connections from a standard OS TCP server until stopped or closed.
    pub fn serve_tcp(self: *Server, tcp_server: *std.Io.net.Server) void {
        while (!self.stopping.load(.acquire)) {
            const stream = tcp_server.accept(self.io) catch break;
            self.dispatch_conn(.{ .fd = stream.socket.handle });
        }
    }

    fn dispatch_conn(self: *Server, conn: tailscale.Conn) void {
        if (std.Thread.spawn(.{}, connection_worker, .{ self, conn })) |thread| {
            thread.detach();
        } else |_| {
            self.handle_connection(conn);
        }
    }

    fn connection_worker(self: *Server, conn: tailscale.Conn) void {
        self.handle_connection(conn);
    }

    pub fn handle_connection(self: *Server, conn_val: tailscale.Conn) void {
        var conn = conn_val;
        defer conn.close();
        http.serve_connection(self.io, conn.file(), &self.stopping, self, Server.handle_request);
    }

    fn handle_request(self: *Server, req: *std.http.Server.Request) !void {
        switch (protocol.parse_route(req.head.method, req.head.target)) {
            .status => try self.handle_status(req),
            .upload_shard => try self.handle_upload_shard(req),
            .get_shard => |key| try self.handle_get_shard(req, key),
            .bad_request => |msg| try req.respond(msg, .{ .status = .bad_request }),
            .not_found => try req.respond("not found", .{ .status = .not_found }),
        }
    }

    fn handle_status(self: *Server, req: *std.http.Server.Request) !void {
        const used = blk: {
            var store_conn = self.shard_store.get_conn() catch {
                try req.respond("database error", .{ .status = .internal_server_error });
                return;
            };
            defer store_conn.deinit();
            break :blk store_conn.used_bytes();
        };

        const status: protocol.NodeStatus = .{
            .availability = self.config.availability,
            .since_online = self.since_online,
            .total_capacity = self.config.capacity_bytes,
            .used_capacity = used,
        };

        const body = try std.fmt.allocPrint(self.alloc, "{f}", .{std.json.fmt(status, .{})});
        defer self.alloc.free(body);

        try req.respond(body, .{
            .status = .ok,
            .extra_headers = &.{
                .{ .name = "content-type", .value = "application/json" },
            },
        });
    }

    fn handle_upload_shard(self: *Server, req: *std.http.Server.Request) !void {
        var body_buf: [8192]u8 = undefined;
        const body_reader = req.readerExpectContinue(&body_buf) catch {
            try req.respond("expectation failed", .{ .status = .expectation_failed });
            return;
        };

        const body = body_reader.allocRemaining(self.alloc, .limited(protocol.MAX_SHARD_BODY)) catch |err| switch (err) {
            error.StreamTooLong => {
                try req.respond("payload too large", .{ .status = .payload_too_large });
                return;
            },
            else => {
                try req.respond("bad request", .{ .status = .bad_request });
                return;
            },
        };
        defer self.alloc.free(body);

        if (self.fail_upload_status) |injected| {
            try req.respond("injected failure", .{ .status = injected });
            return;
        }

        const shard_payload = protocol.ShardPayload.from_bytes(body) catch {
            try req.respond("invalid shard payload", .{ .status = .bad_request });
            return;
        };

        self.upload_mutex.lockUncancelable(self.io);
        defer self.upload_mutex.unlock(self.io);

        var store_conn = self.shard_store.get_conn() catch {
            try req.respond("database error", .{ .status = .internal_server_error });
            return;
        };
        defer store_conn.deinit();

        const used = store_conn.used_bytes();
        if (used +| shard_payload.data.len > self.config.capacity_bytes) {
            try req.respond("insufficient storage", .{ .status = .insufficient_storage });
            return;
        }

        const shard_fpath = self.shard_disk.write_shard(
            self.alloc,
            shard_payload.file_hash,
            shard_payload.idx,
            shard_payload.data,
        ) catch {
            try req.respond("failed to write shard file", .{ .status = .internal_server_error });
            return;
        };
        defer self.alloc.free(shard_fpath);

        store_conn.store_local_shard(
            shard_payload.file_hash,
            shard_payload.idx,
            shard_fpath,
            false,
            false,
            shard_payload.data.len,
        ) catch {
            self.shard_disk.delete_shard(shard_fpath);
            try req.respond("failed to store shard metadata", .{ .status = .internal_server_error });
            return;
        };

        try req.respond("ok", .{ .status = .ok });
    }

    fn handle_get_shard(self: *Server, req: *std.http.Server.Request, key: protocol.ShardKey) !void {
        const maybe_uri = blk: {
            var store_conn = self.shard_store.get_conn() catch {
                try req.respond("database error", .{ .status = .internal_server_error });
                return;
            };
            defer store_conn.deinit();

            break :blk store_conn.get_shard_uri(self.alloc, key.file_hash, key.idx) catch {
                try req.respond("database error", .{ .status = .internal_server_error });
                return;
            };
        };

        const uri = maybe_uri orelse {
            try req.respond("shard not found", .{ .status = .not_found });
            return;
        };
        defer self.alloc.free(uri);

        if (!std.fs.path.isAbsolute(uri)) {
            try req.respond("shard not stored locally", .{ .status = .not_found });
            return;
        }

        const bytes = self.shard_disk.read_shard(self.alloc, uri, protocol.MAX_SHARD_BODY) catch |err| switch (err) {
            error.FileNotFound => {
                try req.respond("shard file missing", .{ .status = .not_found });
                return;
            },
            else => {
                try req.respond("failed to read shard", .{ .status = .internal_server_error });
                return;
            },
        };
        defer self.alloc.free(bytes);

        try req.respond(bytes, .{
            .status = .ok,
            .extra_headers = &.{
                .{ .name = "content-type", .value = "application/octet-stream" },
            },
        });
    }

    fn make_client(self: *const Server) !client_mod.Client {
        const ts_node = self.ts_node orelse return error.MissingTailscaleNode;
        return .{
            .ts_node = ts_node,
            .config = &self.config,
            .shard_store = self.shard_store,
            .shard_disk = self.shard_disk,
            .port = self.port,
        };
    }

    fn handle_control_request(self: *Server, req: *std.http.Server.Request) !void {
        const method = req.head.method;
        const target = req.head.target;

        if (method == .GET and std.mem.eql(u8, target, "/status")) {
            try self.handle_control_status(req);
            return;
        }
        if (method == .POST and std.mem.eql(u8, target, "/upload")) {
            try self.handle_control_upload(req);
            return;
        }
        if (method == .POST and std.mem.eql(u8, target, "/download")) {
            try self.handle_control_download(req);
            return;
        }
        if (method == .POST and std.mem.eql(u8, target, "/shutdown")) {
            self.stop();
            try req.respond("{\"ok\":true}", .{
                .status = .ok,
                .keep_alive = false,
                .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
            });
            return;
        }

        try req.respond("{\"error\":\"not_found\"}", .{
            .status = .not_found,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }

    fn handle_control_status(self: *Server, req: *std.http.Server.Request) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();

        const cli = try self.make_client();
        const st = try cli.ts_node.get_status(a);

        var peers_list: std.ArrayList(control.Peer) = .empty;
        if (st.value.Peer) |peers_map| {
            for (peers_map.map.values()) |p| {
                const ips = p.TailscaleIPs orelse &.{};
                const peer_ip = if (ips.len > 0) ips[0] else "";
                try peers_list.append(a, .{
                    .hostname = p.HostName,
                    .ip = peer_ip,
                    .online = p.Online,
                });
            }
        }

        const resp: control.StatusResponse = .{
            .hostname = self.hostname,
            .ip = self.ip,
            .port = self.port,
            .backend_state = st.value.BackendState,
            .used_capacity = cli.used_capacity(),
            .total_capacity = self.config.capacity_bytes,
            .peers = peers_list.items,
        };

        const body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(resp, .{})});
        try req.respond(body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }

    fn handle_control_upload(self: *Server, req: *std.http.Server.Request) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();

        var body_buf: [4096]u8 = undefined;
        const reader = try req.readerExpectContinue(&body_buf);
        const raw = try reader.allocRemaining(a, .limited(64 * 1024));

        const parsed = std.json.parseFromSlice(control.UploadRequest, a, raw, .{
            .ignore_unknown_fields = true,
        }) catch {
            try respond_json_error(a, req, .bad_request, "InvalidJson");
            return;
        };

        const cli = try self.make_client();
        const start_ts = std.Io.Timestamp.now(self.io, .boot);
        const res = cli.upload_file(self.io, self.alloc, parsed.value.file_path, .{}) catch |err| {
            const status: std.http.Status = switch (err) {
                error.InsufficientClusterCapacity,
                error.InsufficientNodes,
                error.InvalidFaultTolerance,
                => .insufficient_storage,
                error.FileNotFound => .not_found,
                else => .internal_server_error,
            };
            try respond_json_error(a, req, status, @errorName(err));
            return;
        };
        const elapsed_ns = start_ts.untilNow(self.io, .boot).nanoseconds;
        const duration_ms: u64 = if (elapsed_ns > 0) @intCast(@divTrunc(elapsed_ns, std.time.ns_per_ms)) else 0;

        const hash_hex = try std.fmt.allocPrint(a, "{x}", .{&res.hash});
        const resp: control.UploadResponse = .{
            .hash = hash_hex,
            .original_size = res.original_size,
            .shard_size = res.shard_size,
            .data_shards = res.shard_counts.data,
            .parity_shards = res.shard_counts.parity,
            .duration_ms = duration_ms,
        };
        const out_body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(resp, .{})});
        try req.respond(out_body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }

    fn handle_control_download(self: *Server, req: *std.http.Server.Request) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();

        var body_buf: [4096]u8 = undefined;
        const reader = try req.readerExpectContinue(&body_buf);
        const raw = try reader.allocRemaining(a, .limited(64 * 1024));

        const parsed = std.json.parseFromSlice(control.DownloadRequest, a, raw, .{
            .ignore_unknown_fields = true,
        }) catch {
            try respond_json_error(a, req, .bad_request, "InvalidJson");
            return;
        };

        if (parsed.value.hash.len != shard.HASH_LENGTH * 2) {
            try respond_json_error(a, req, .bad_request, "InvalidHash");
            return;
        }
        var file_hash: [shard.HASH_LENGTH]u8 = undefined;
        _ = std.fmt.hexToBytes(&file_hash, parsed.value.hash) catch {
            try respond_json_error(a, req, .bad_request, "InvalidHash");
            return;
        };

        const cli = try self.make_client();
        const start_ts = std.Io.Timestamp.now(self.io, .boot);
        var res = cli.download_file(self.io, self.alloc, file_hash, parsed.value.out_path) catch |err| {
            const status: std.http.Status = switch (err) {
                error.InsufficientShards => .service_unavailable,
                error.FileNotFound => .not_found,
                error.InvalidFilePath => .bad_request,
                else => .internal_server_error,
            };
            try respond_json_error(a, req, status, @errorName(err));
            return;
        };
        defer res.deinit(self.alloc);
        const elapsed_ns = start_ts.untilNow(self.io, .boot).nanoseconds;
        const duration_ms: u64 = if (elapsed_ns > 0) @intCast(@divTrunc(elapsed_ns, std.time.ns_per_ms)) else 0;

        const resp: control.DownloadResponse = .{
            .hash = parsed.value.hash,
            .file_path = res.file_path,
            .size = res.size,
            .duration_ms = duration_ms,
        };
        const out_body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(resp, .{})});
        try req.respond(out_body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }
};

fn respond_json_error(
    alloc: std.mem.Allocator,
    req: *std.http.Server.Request,
    status: std.http.Status,
    err_name: []const u8,
) !void {
    const body = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(control.ErrorResponse{ .@"error" = err_name }, .{})});
    try req.respond(body, .{
        .status = status,
        .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
    });
}

// ============================================================================
// Tests
// ============================================================================

test "server: control UDS bind, permissions, unknown route, and graceful shutdown round-trip" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const sock_path = try control.default_socket_path(alloc, dir_buf[0..dir_len]);
    defer alloc.free(sock_path);

    // Pre-create a stale file to verify bind replaces it cleanly.
    {
        const stale = try std.Io.Dir.createFileAbsolute(io, sock_path, .{});
        stale.close(io);
    }

    var unix_srv = try Server.bind_control(io, sock_path);
    defer {
        unix_srv.deinit(io);
        Server.cleanup_control_socket(io, sock_path);
    }

    var srv: Server = .{
        .io = io,
        .alloc = alloc,
        .config = undefined,
        .shard_store = undefined,
        .shard_disk = undefined,
        .since_online = std.Io.Timestamp.now(io, .real),
        .hostname = "test-node",
        .ip = "100.64.0.1",
        .port = 8080,
    };

    const srv_thread = try std.Thread.spawn(.{}, Server.serve_control, .{ &srv, &unix_srv });
    defer srv_thread.join();

    const cli = control.ControlClient.init(io, sock_path);

    // Unknown route returns 404 JSON error.
    {
        var resp = try cli.request_raw(alloc, .GET, "/nonexistent", null);
        defer resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.not_found, resp.status);
        const err_parsed = try std.json.parseFromSlice(control.ErrorResponse, alloc, resp.body, .{});
        defer err_parsed.deinit();
        try std.testing.expectEqualStrings("not_found", err_parsed.value.@"error");
    }

    // Shutdown sets stopping and terminates the server loop cleanly.
    try cli.shutdown(alloc);
    try std.testing.expect(srv.stopping.load(.acquire));
}
