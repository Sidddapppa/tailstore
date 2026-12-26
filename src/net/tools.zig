const std = @import("std");

const tailscale = @import("tailscale.zig");
const shard = @import("../data/shard.zig");
const shard_split = @import("../data/shard_split.zig");

pub const DEFAULT_PORT: u16 = 8080;
pub const MAX_SHARD_BODY: usize = 64 * 1024 * 1024;

pub const NetError = error{
    HttpError,
    InvalidPeerUri,
    InvalidResponse,
};

pub const NodeStatus = struct {
    availability: shard_split.Availability,
    since_online: std.Io.Timestamp,
    total_capacity: u64,
    used_capacity: u64,
};

pub const HttpResponse = struct {
    status: std.http.Status,
    body: []u8,

    pub fn deinit(self: *HttpResponse, alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const PeerEndpoint = struct {
    host: []const u8,
    port: u16,
};

pub fn parse_peer_endpoint(peer_uri: []const u8, default_port: u16) NetError!PeerEndpoint {
    if (peer_uri.len == 0) return NetError.InvalidPeerUri;

    if (peer_uri[0] == '[') {
        const close_idx = std.mem.indexOfScalar(u8, peer_uri, ']') orelse return NetError.InvalidPeerUri;
        const host = peer_uri[1..close_idx];
        if (host.len == 0) return NetError.InvalidPeerUri;
        if (close_idx + 1 < peer_uri.len) {
            if (peer_uri[close_idx + 1] != ':') return NetError.InvalidPeerUri;
            const port = std.fmt.parseInt(u16, peer_uri[close_idx + 2 ..], 10) catch return NetError.InvalidPeerUri;
            return .{ .host = host, .port = port };
        }
        return .{ .host = host, .port = default_port };
    }

    if (std.mem.count(u8, peer_uri, ":") == 1) {
        const colon_idx = std.mem.indexOfScalar(u8, peer_uri, ':').?;
        const host = peer_uri[0..colon_idx];
        if (host.len == 0) return NetError.InvalidPeerUri;
        const port = std.fmt.parseInt(u16, peer_uri[colon_idx + 1 ..], 10) catch return NetError.InvalidPeerUri;
        return .{ .host = host, .port = port };
    }

    return .{ .host = peer_uri, .port = default_port };
}

fn write_host_header(w: *std.Io.Writer, host: []const u8, port: u16) !void {
    if (std.mem.indexOfScalar(u8, host, ':') != null) {
        try w.print("Host: [{s}]:{d}\r\n", .{ host, port });
    } else {
        try w.print("Host: {s}:{d}\r\n", .{ host, port });
    }
}

fn is_canceled_err(maybe_err: anytype) bool {
    return if (maybe_err) |e| @as(anyerror, e) == error.Canceled else false;
}

/// Persistent HTTP/1.1 connection to a single peer over `tailscale.Transport`.
/// Must remain pinned in memory once opened because `fr` and `fw` borrow `read_buf`/`write_buf`.
pub const PeerConn = struct {
    io: std.Io,
    trans: tailscale.Transport,
    endpoint: PeerEndpoint,
    conn: tailscale.Conn = .{ .fd = -1 },
    read_buf: [16 * 1024]u8 = undefined,
    write_buf: [16 * 1024]u8 = undefined,
    fr: std.Io.File.Reader = undefined,
    fw: std.Io.File.Writer = undefined,

    pub fn init(io: std.Io, trans: tailscale.Transport, endpoint: PeerEndpoint) PeerConn {
        return .{
            .io = io,
            .trans = trans,
            .endpoint = endpoint,
        };
    }

    pub fn is_open(self: *const PeerConn) bool {
        return self.conn.fd >= 0;
    }

    pub fn close(self: *PeerConn) void {
        self.conn.close();
    }

    fn ensure_open(self: *PeerConn) !void {
        if (self.is_open()) return;
        self.conn = try self.trans.dial(self.io, self.endpoint.host, self.endpoint.port);
        const f = self.conn.file();
        self.fr = f.readerStreaming(self.io, &self.read_buf);
        self.fw = f.writerStreaming(self.io, &self.write_buf);
    }

    /// Sends an HTTP/1.1 request with zero-copy body slices (`body_parts`), optionally
    /// keeping the connection alive. When `alloc` is non-null, returns the allocated
    /// response body; otherwise drains and discards the body cleanly.
    pub fn send_request(
        self: *PeerConn,
        method: std.http.Method,
        path: []const u8,
        body_parts: []const []const u8,
        keep_alive: bool,
        alloc: ?std.mem.Allocator,
    ) !HttpResponse {
        try self.ensure_open();

        const w = &self.fw.interface;
        send: {
            w.print("{s} {s} HTTP/1.1\r\n", .{ @tagName(method), path }) catch break :send;
            write_host_header(w, self.endpoint.host, self.endpoint.port) catch break :send;
            if (keep_alive) {
                w.writeAll("Connection: keep-alive\r\n") catch break :send;
            } else {
                w.writeAll("Connection: close\r\n") catch break :send;
            }
            if (body_parts.len > 0) {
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
                const io_err = self.fr.err;
                self.close();
                if (err == error.ReadFailed and is_canceled_err(io_err)) return error.Canceled;
                return NetError.HttpError;
            };
            const head = std.http.Client.Response.Head.parse(head_bytes) catch {
                self.close();
                return NetError.InvalidResponse;
            };

            var body_buf: [8192]u8 = undefined;
            const body_reader = http_reader.bodyReader(&body_buf, head.transfer_encoding, head.content_length);

            var out_body: []u8 = &.{};
            if (alloc) |a| {
                out_body = body_reader.allocRemaining(a, .limited(MAX_SHARD_BODY)) catch |err| {
                    const io_err = self.fr.err;
                    self.close();
                    if (err == error.ReadFailed and is_canceled_err(io_err)) return error.Canceled;
                    return NetError.HttpError;
                };
            } else {
                _ = body_reader.discardRemaining() catch |err| {
                    const io_err = self.fr.err;
                    self.close();
                    if (err == error.ReadFailed and is_canceled_err(io_err)) return error.Canceled;
                    return NetError.HttpError;
                };
            }

            const can_keep_alive = keep_alive and head.keep_alive and
                (head.content_length != null or head.transfer_encoding == .chunked);
            if (!can_keep_alive) {
                self.close();
            }

            return .{
                .status = head.status,
                .body = out_body,
            };
        }

        const io_err = self.fw.err;
        self.close();
        if (is_canceled_err(io_err)) return error.Canceled;
        return NetError.HttpError;
    }

    /// Streams a shard upload directly (`[32-byte file_hash][4-byte LE idx][data]`) without
    /// heap-copying the shard payload, reusing the underlying connection via HTTP/1.1 keep-alive.
    pub fn upload_shard(
        self: *PeerConn,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: u32,
        data: []const u8,
    ) !bool {
        var header_buf: [shard.ShardInfo.HEADER_SIZE]u8 = undefined;
        @memcpy(header_buf[0..shard.HASH_LENGTH], &file_hash);
        std.mem.writeInt(u32, header_buf[shard.HASH_LENGTH..shard.ShardInfo.HEADER_SIZE], shard_idx, .little);

        const resp = try self.send_request(.POST, "/upload_shard", &.{ &header_buf, data }, true, null);
        return resp.status == .ok;
    }

    /// Downloads a shard over this keep-alive connection.
    pub fn download_shard(
        self: *PeerConn,
        alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: u32,
    ) ![]u8 {
        var path_buf: [128]u8 = undefined;
        const path = std.fmt.bufPrint(&path_buf, "/shard/{x}/{d}", .{ &file_hash, shard_idx }) catch
            return NetError.InvalidResponse;

        var resp = try self.send_request(.GET, path, &.{}, true, alloc);
        if (resp.status != .ok) {
            resp.deinit(alloc);
            return NetError.HttpError;
        }
        return resp.body;
    }
};

/// Performs a single one-shot HTTP/1.1 request (`Connection: close`) over `tailscale.Transport`.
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
    var peer_conn = PeerConn.init(io, trans, .{ .host = host, .port = port });
    defer peer_conn.close();

    const parts: []const []const u8 = if (payload) |body| &.{body} else &.{};
    return peer_conn.send_request(method, path, parts, false, alloc);
}

// ============================================================================
// Tests
// ============================================================================

test "tools: parse_peer_endpoint parses bare IPv4, host:port, and IPv6" {
    const ep_ipv4 = try parse_peer_endpoint("100.64.0.2", DEFAULT_PORT);
    try std.testing.expectEqualStrings("100.64.0.2", ep_ipv4.host);
    try std.testing.expectEqual(DEFAULT_PORT, ep_ipv4.port);

    const ep_ipv4_port = try parse_peer_endpoint("127.0.0.1:41234", DEFAULT_PORT);
    try std.testing.expectEqualStrings("127.0.0.1", ep_ipv4_port.host);
    try std.testing.expectEqual(@as(u16, 41234), ep_ipv4_port.port);

    const ep_ipv6_port = try parse_peer_endpoint("[::1]:8080", 9000);
    try std.testing.expectEqualStrings("::1", ep_ipv6_port.host);
    try std.testing.expectEqual(@as(u16, 8080), ep_ipv6_port.port);

    const ep_ipv6 = try parse_peer_endpoint("fd7a:115c:a1e0::2", DEFAULT_PORT);
    try std.testing.expectEqualStrings("fd7a:115c:a1e0::2", ep_ipv6.host);
    try std.testing.expectEqual(DEFAULT_PORT, ep_ipv6.port);

    try std.testing.expectError(NetError.InvalidPeerUri, parse_peer_endpoint("", DEFAULT_PORT));
    try std.testing.expectError(NetError.InvalidPeerUri, parse_peer_endpoint("127.0.0.1:bad", DEFAULT_PORT));
}
