const std = @import("std");

pub const HttpError = error{
    HttpError,
    InvalidResponse,
};

pub const Response = struct {
    status: std.http.Status,
    body: []u8,

    pub fn deinit(self: *Response, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const RequestOptions = struct {
    host: []const u8,
    port: ?u16 = null,
    content_type: ?[]const u8 = null,
    keep_alive: bool = false,
    max_body_bytes: usize = 64 * 1024 * 1024,
};

pub const SendResult = struct {
    response: Response,
    keep_alive: bool,
};

fn write_host_header(w: *std.Io.Writer, host: []const u8, port: ?u16) !void {
    if (port) |p| {
        if (std.mem.indexOfScalar(u8, host, ':') != null) {
            try w.print("Host: [{s}]:{d}\r\n", .{ host, p });
        } else {
            try w.print("Host: {s}:{d}\r\n", .{ host, p });
        }
    } else {
        try w.print("Host: {s}\r\n", .{host});
    }
}

fn is_canceled_err(maybe_err: anytype) bool {
    return if (maybe_err) |e| @as(anyerror, e) == error.Canceled else false;
}

/// Streaming HTTP/1.1 client buffers bound to an open `std.Io.File` fd.
/// Must remain pinned in memory after `bind` because `fr` and `fw` borrow `read_buf`/`write_buf`.
pub const ClientStream = struct {
    read_buf: [16 * 1024]u8 = undefined,
    write_buf: [16 * 1024]u8 = undefined,
    fr: std.Io.File.Reader = undefined,
    fw: std.Io.File.Writer = undefined,

    pub fn bind(self: *ClientStream, io: std.Io, file: std.Io.File) void {
        self.fr = file.readerStreaming(io, &self.read_buf);
        self.fw = file.writerStreaming(io, &self.write_buf);
    }

    /// Sends an HTTP/1.1 request with zero-copy `body_parts` over the bound stream.
    /// When `alloc` is non-null, returns the allocated response body (bounded by `opts.max_body_bytes`);
    /// otherwise drains and discards the response body cleanly.
    pub fn send_request(
        self: *ClientStream,
        method: std.http.Method,
        path: []const u8,
        body_parts: []const []const u8,
        opts: RequestOptions,
        alloc: ?std.mem.Allocator,
    ) !SendResult {
        const w = &self.fw.interface;
        send: {
            w.print("{s} {s} HTTP/1.1\r\n", .{ @tagName(method), path }) catch break :send;
            write_host_header(w, opts.host, opts.port) catch break :send;
            if (opts.keep_alive) {
                w.writeAll("Connection: keep-alive\r\n") catch break :send;
            } else {
                w.writeAll("Connection: close\r\n") catch break :send;
            }
            if (body_parts.len > 0) {
                if (opts.content_type) |ct| {
                    w.print("Content-Type: {s}\r\n", .{ct}) catch break :send;
                }
                var total_len: usize = 0;
                for (body_parts) |part| total_len += part.len;
                w.print("Content-Length: {d}\r\n\r\n", .{total_len}) catch break :send;
                for (body_parts) |part| {
                    if (part.len > 0) w.writeAll(part) catch break :send;
                }
            } else {
                w.writeAll("\r\n") catch break :send;
            }
            w.flush() catch break :send;

            var http_reader: std.http.Reader = .{
                .in = &self.fr.interface,
                .state = .ready,
                .interface = undefined,
                .max_head_len = self.read_buf.len,
                .side = .response,
            };

            const head_bytes = http_reader.receiveHead() catch |err| {
                if (err == error.ReadFailed and is_canceled_err(self.fr.err)) return error.Canceled;
                return HttpError.HttpError;
            };
            const head = std.http.Client.Response.Head.parse(head_bytes) catch {
                return HttpError.InvalidResponse;
            };

            var body_buf: [8192]u8 = undefined;
            const body_reader = http_reader.bodyReader(&body_buf, head.transfer_encoding, head.content_length);

            var out_body: []u8 = &.{};
            if (alloc) |a| {
                out_body = body_reader.allocRemaining(a, .limited(opts.max_body_bytes)) catch |err| {
                    if (err == error.ReadFailed and is_canceled_err(self.fr.err)) return error.Canceled;
                    return HttpError.HttpError;
                };
            } else {
                _ = body_reader.discardRemaining() catch |err| {
                    if (err == error.ReadFailed and is_canceled_err(self.fr.err)) return error.Canceled;
                    return HttpError.HttpError;
                };
            }

            const can_keep_alive = opts.keep_alive and head.keep_alive and
                (head.content_length != null or head.transfer_encoding == .chunked);

            return .{
                .response = .{
                    .status = head.status,
                    .body = out_body,
                },
                .keep_alive = can_keep_alive,
            };
        }

        if (is_canceled_err(self.fw.err)) return error.Canceled;
        return HttpError.HttpError;
    }
};

/// Performs a single one-shot HTTP/1.1 request (`Connection: close`) over an already-open `file`.
pub fn send_once(
    io: std.Io,
    file: std.Io.File,
    method: std.http.Method,
    path: []const u8,
    body_parts: []const []const u8,
    opts: RequestOptions,
    alloc: ?std.mem.Allocator,
) !Response {
    var stream: ClientStream = .{};
    stream.bind(io, file);
    var req_opts = opts;
    req_opts.keep_alive = false;
    const res = try stream.send_request(method, path, body_parts, req_opts, alloc);
    return res.response;
}

/// Runs an HTTP/1.1 keep-alive request loop on an open `file` until EOF, handler error,
/// `!keep_alive`, or `stopping` becomes true.
pub fn serve_connection(
    io: std.Io,
    file: std.Io.File,
    stopping: *const std.atomic.Value(bool),
    ctx: anytype,
    comptime handle_req: fn (@TypeOf(ctx), *std.http.Server.Request) anyerror!void,
) void {
    var read_buf: [16 * 1024]u8 = undefined;
    var write_buf: [16 * 1024]u8 = undefined;
    var fr = file.readerStreaming(io, &read_buf);
    var fw = file.writerStreaming(io, &write_buf);

    var http_server = std.http.Server.init(&fr.interface, &fw.interface);
    while (!stopping.load(.acquire)) {
        var req = http_server.receiveHead() catch break;
        const keep_alive = req.head.keep_alive;
        handle_req(ctx, &req) catch break;
        if (!keep_alive or stopping.load(.acquire)) break;
    }
}

// ============================================================================
// Tests
// ============================================================================

test "http: ClientStream keep-alive, multi-part body, send_once, and serve_connection round-trip" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const listen_addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var tcp_srv = try listen_addr.listen(io, .{ .reuse_address = true });
    defer tcp_srv.deinit(io);
    const port = tcp_srv.socket.address.getPort();

    var stopping: std.atomic.Value(bool) = .init(false);

    const EchoServer = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        srv: *std.Io.net.Server,
        stopping: *const std.atomic.Value(bool),
        req_count: std.atomic.Value(usize) = .init(0),

        fn run(self: *@This()) void {
            while (!self.stopping.load(.acquire)) {
                const s = self.srv.accept(self.io) catch break;
                defer s.close(self.io);
                const f: std.Io.File = .{ .handle = s.socket.handle, .flags = .{ .nonblocking = false } };
                serve_connection(self.io, f, self.stopping, self, handle_req);
            }
        }

        fn handle_req(self: *@This(), req: *std.http.Server.Request) !void {
            _ = self.req_count.fetchAdd(1, .monotonic);
            var body_buf: [4096]u8 = undefined;
            const reader = try req.readerExpectContinue(&body_buf);
            const body = try reader.allocRemaining(self.alloc, .limited(64 * 1024));
            defer self.alloc.free(body);

            try req.respond(body, .{
                .status = .ok,
                .extra_headers = &.{.{ .name = "content-type", .value = "application/octet-stream" }},
            });
        }
    };

    var echo: EchoServer = .{
        .io = io,
        .alloc = alloc,
        .srv = &tcp_srv,
        .stopping = &stopping,
    };
    const thread = try std.Thread.spawn(.{}, EchoServer.run, .{&echo});
    defer {
        stopping.store(true, .release);
        if (std.Io.net.IpAddress.parseIp4("127.0.0.1", port)) |ip| {
            if (ip.connect(io, .{ .mode = .stream })) |st| st.close(io) else |_| {}
        } else |_| {}
        thread.join();
    }

    // 1. Keep-alive ClientStream with multi-slice body parts.
    {
        const ip = try std.Io.net.IpAddress.parseIp4("127.0.0.1", port);
        const st = try ip.connect(io, .{ .mode = .stream });
        defer st.close(io);
        const f: std.Io.File = .{ .handle = st.socket.handle, .flags = .{ .nonblocking = false } };

        var cs: ClientStream = .{};
        cs.bind(io, f);

        var r1 = try cs.send_request(
            .POST,
            "/echo",
            &.{ "hello-", "world" },
            .{ .host = "127.0.0.1", .port = port, .keep_alive = true },
            alloc,
        );
        defer r1.response.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, r1.response.status);
        try std.testing.expect(r1.keep_alive);
        try std.testing.expectEqualStrings("hello-world", r1.response.body);

        // Reuse the same stream with alloc == null (discard body).
        const r2 = try cs.send_request(
            .POST,
            "/echo",
            &.{"second"},
            .{ .host = "127.0.0.1", .port = port, .keep_alive = true },
            null,
        );
        try std.testing.expectEqual(std.http.Status.ok, r2.response.status);
        try std.testing.expect(r2.keep_alive);
        try std.testing.expectEqual(@as(usize, 0), r2.response.body.len);
    }

    // 2. One-shot send_once without port (Host: localhost).
    {
        const ip = try std.Io.net.IpAddress.parseIp4("127.0.0.1", port);
        const st = try ip.connect(io, .{ .mode = .stream });
        defer st.close(io);
        const f: std.Io.File = .{ .handle = st.socket.handle, .flags = .{ .nonblocking = false } };

        var resp = try send_once(
            io,
            f,
            .POST,
            "/echo",
            &.{"oneshot"},
            .{ .host = "localhost", .content_type = "text/plain" },
            alloc,
        );
        defer resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, resp.status);
        try std.testing.expectEqualStrings("oneshot", resp.body);
    }

    try std.testing.expectEqual(@as(usize, 3), echo.req_count.load(.monotonic));
}
