const std = @import("std");

const config_mod = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const tools = @import("tools.zig");
const store = @import("../data/store.zig");
const shard = @import("../data/shard.zig");

pub const DEFAULT_PORT = tools.DEFAULT_PORT;
pub const MAX_SHARD_BODY = tools.MAX_SHARD_BODY;
pub const NodeStatus = tools.NodeStatus;

pub const Server = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    config: config_mod.Config,
    shard_store: *store.ShardStore,
    /// Serializes capacity check + shard file write + DB insert inside `handle_upload_shard`.
    upload_mutex: std.Io.Mutex = .init,
    since_online: std.Io.Timestamp,
    /// Optional fault injection: when set, `POST /upload_shard` immediately responds with this status.
    fail_upload_status: ?std.http.Status = null,
    stopping: std.atomic.Value(bool) = .init(false),

    pub fn init(
        io: std.Io,
        alloc: std.mem.Allocator,
        config: config_mod.Config,
        shard_store: *store.ShardStore,
        since_online: std.Io.Timestamp,
        fail_upload_status: ?std.http.Status,
    ) Server {
        return .{
            .io = io,
            .alloc = alloc,
            .config = config,
            .shard_store = shard_store,
            .since_online = since_online,
            .fail_upload_status = fail_upload_status,
        };
    }

    pub fn stop(self: *Server) void {
        self.stopping.store(true, .release);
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

        const f = conn.file();
        var read_buf: [16 * 1024]u8 = undefined;
        var write_buf: [16 * 1024]u8 = undefined;
        var file_reader = f.readerStreaming(self.io, &read_buf);
        var file_writer = f.writerStreaming(self.io, &write_buf);

        var http_server = std.http.Server.init(&file_reader.interface, &file_writer.interface);
        while (!self.stopping.load(.acquire)) {
            var req = http_server.receiveHead() catch break;
            const keep_alive = req.head.keep_alive;
            self.handle_request(&req) catch break;
            if (!keep_alive) break;
        }
    }

    fn handle_request(self: *Server, req: *std.http.Server.Request) !void {
        const method = req.head.method;
        const target = req.head.target;

        if (method == .GET and std.mem.eql(u8, target, "/status")) {
            try self.handle_status(req);
            return;
        }

        if (method == .POST and std.mem.eql(u8, target, "/upload_shard")) {
            try self.handle_upload_shard(req);
            return;
        }

        if (method == .GET and std.mem.startsWith(u8, target, "/shard/")) {
            try self.handle_get_shard(req, target["/shard/".len..]);
            return;
        }

        try req.respond("not found", .{ .status = .not_found });
    }

    fn handle_status(self: *Server, req: *std.http.Server.Request) !void {
        const used = self.shard_store.used_bytes();

        const status: NodeStatus = .{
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

        const body = body_reader.allocRemaining(self.alloc, .limited(MAX_SHARD_BODY)) catch |err| switch (err) {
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

        const shard_info = shard.ShardInfo.from_bytes(body) catch {
            try req.respond("invalid shard payload", .{ .status = .bad_request });
            return;
        };

        self.upload_mutex.lockUncancelable(self.io);
        defer self.upload_mutex.unlock(self.io);

        const used = self.shard_store.used_bytes();
        if (used +| shard_info.data.len > self.config.capacity_bytes) {
            try req.respond("insufficient storage", .{ .status = .insufficient_storage });
            return;
        }

        const fname = std.fmt.allocPrint(self.alloc, "{x}_{d}", .{ &shard_info.file_hash, shard_info.idx }) catch {
            try req.respond("internal error", .{ .status = .internal_server_error });
            return;
        };
        defer self.alloc.free(fname);

        const shard_fpath = std.fs.path.join(self.alloc, &.{ self.shard_store.shards_dpath, fname }) catch {
            try req.respond("internal error", .{ .status = .internal_server_error });
            return;
        };
        defer self.alloc.free(shard_fpath);

        const f = std.Io.Dir.createFileAbsolute(self.io, shard_fpath, .{}) catch {
            try req.respond("failed to create shard file", .{ .status = .internal_server_error });
            return;
        };
        defer f.close(self.io);

        if (shard_info.data.len > 0) {
            f.writePositionalAll(self.io, shard_info.data, 0) catch {
                try req.respond("failed to write shard file", .{ .status = .internal_server_error });
                return;
            };
        }

        self.shard_store.store_local_shard(
            shard_info.file_hash,
            shard_info.idx,
            shard_fpath,
            false,
            false,
            shard_info.data.len,
        ) catch {
            try req.respond("failed to store shard metadata", .{ .status = .internal_server_error });
            return;
        };

        try req.respond("ok", .{ .status = .ok });
    }

    fn handle_get_shard(self: *Server, req: *std.http.Server.Request, rest: []const u8) !void {
        const slash = std.mem.indexOfScalar(u8, rest, '/') orelse {
            try req.respond("bad shard path", .{ .status = .bad_request });
            return;
        };
        const hash_hex = rest[0..slash];
        const idx_str = rest[slash + 1 ..];
        if (hash_hex.len != shard.HASH_LENGTH * 2) {
            try req.respond("invalid hash", .{ .status = .bad_request });
            return;
        }

        var file_hash: [shard.HASH_LENGTH]u8 = undefined;
        _ = std.fmt.hexToBytes(&file_hash, hash_hex) catch {
            try req.respond("invalid hex hash", .{ .status = .bad_request });
            return;
        };
        const idx = std.fmt.parseInt(u32, idx_str, 10) catch {
            try req.respond("invalid shard index", .{ .status = .bad_request });
            return;
        };

        const maybe_uri = self.shard_store.get_shard_uri(self.alloc, file_hash, idx) catch {
            try req.respond("database error", .{ .status = .internal_server_error });
            return;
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

        const bytes = std.Io.Dir.cwd().readFileAlloc(self.io, uri, self.alloc, .limited(MAX_SHARD_BODY)) catch |err| switch (err) {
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
};
