const std = @import("std");

const tailscale = @import("tailscale.zig");
const http = @import("http.zig");
const shard = @import("../data/shard.zig");
const shard_split = @import("../data/shard_split.zig");

pub const DEFAULT_PORT: u16 = 8080;
pub const MAX_SHARD_BODY: usize = 64 * 1024 * 1024;

pub const STATUS_PATH = "/status";
pub const UPLOAD_SHARD_PATH = "/shards/upload";
pub const SHARD_PREFIX = "/shards/";

pub const ProtocolError = error{
    HttpError,
    Timeout,
    InvalidPeerUri,
    InvalidResponse,
    InvalidShardPayload,
};

pub const NodeStatus = struct {
    availability: shard_split.Availability,
    since_online: std.Io.Timestamp,
    total_capacity: u64,
    used_capacity: u64,
};

pub const ShardKey = struct {
    file_hash: [shard.HASH_LENGTH]u8,
    idx: u32,
};

pub const Route = union(enum) {
    status,
    upload_shard,
    get_shard: ShardKey,
    bad_request: []const u8,
    not_found,
};

/// Parses an inbound peer HTTP method + target path into a typed `Route`.
pub fn parse_route(method: std.http.Method, target: []const u8) Route {
    if (std.mem.eql(u8, target, STATUS_PATH)) {
        return if (method == .GET) .status else .not_found;
    }

    if (std.mem.eql(u8, target, UPLOAD_SHARD_PATH)) {
        return if (method == .POST) .upload_shard else .not_found;
    }

    if (method == .GET and std.mem.startsWith(u8, target, SHARD_PREFIX)) {
        const rest = target[SHARD_PREFIX.len..];
        const slash = std.mem.indexOfScalar(u8, rest, '/') orelse
            return .{ .bad_request = "bad shard path" };
        const hash_hex = rest[0..slash];
        const idx_str = rest[slash + 1 ..];
        if (hash_hex.len != shard.HASH_LENGTH * 2) {
            return .{ .bad_request = "invalid hash" };
        }

        var file_hash: [shard.HASH_LENGTH]u8 = undefined;
        _ = std.fmt.hexToBytes(&file_hash, hash_hex) catch
            return .{ .bad_request = "invalid hex hash" };
        const idx = std.fmt.parseInt(u32, idx_str, 10) catch
            return .{ .bad_request = "invalid shard index" };

        return .{ .get_shard = .{
            .file_hash = file_hash,
            .idx = idx,
        } };
    }

    return .not_found;
}

/// Formats the shard GET route path `"/shards/{hex}/{idx}"` into `buf`.
pub fn format_shard_path(
    buf: []u8,
    file_hash: [shard.HASH_LENGTH]u8,
    idx: u32,
) std.fmt.BufPrintError![]const u8 {
    return std.fmt.bufPrint(buf, SHARD_PREFIX ++ "{x}/{d}", .{ &file_hash, idx });
}

/// Binary wire payload for `POST /shards/upload`:
/// `[32-byte file_hash][4-byte LE shard idx][raw shard bytes]`.
pub const ShardPayload = struct {
    file_hash: [shard.HASH_LENGTH]u8,
    idx: u32,
    data: []const u8 = &.{},

    pub const HEADER_SIZE = shard.HASH_LENGTH + @sizeOf(u32);

    /// Encodes only the 36-byte header on the stack so callers can stream `&.{ &header, data }` zero-copy.
    pub fn encode_header(file_hash: [shard.HASH_LENGTH]u8, idx: u32) [HEADER_SIZE]u8 {
        var header_buf: [HEADER_SIZE]u8 = undefined;
        @memcpy(header_buf[0..shard.HASH_LENGTH], &file_hash);
        std.mem.writeInt(u32, header_buf[shard.HASH_LENGTH..HEADER_SIZE], idx, .little);
        return header_buf;
    }

    /// Deserializes a wire payload. Returned `data` borrows from `bytes`.
    pub fn from_bytes(bytes: []const u8) ProtocolError!ShardPayload {
        if (bytes.len < HEADER_SIZE) return ProtocolError.InvalidShardPayload;
        var file_hash: [shard.HASH_LENGTH]u8 = undefined;
        @memcpy(&file_hash, bytes[0..shard.HASH_LENGTH]);
        const idx = std.mem.readInt(u32, bytes[shard.HASH_LENGTH..HEADER_SIZE], .little);
        return .{
            .file_hash = file_hash,
            .idx = idx,
            .data = bytes[HEADER_SIZE..],
        };
    }
};

pub const PeerEndpoint = struct {
    host: []const u8,
    port: u16,
};

pub fn parse_peer_endpoint(peer_uri: []const u8, default_port: u16) ProtocolError!PeerEndpoint {
    if (peer_uri.len == 0) return ProtocolError.InvalidPeerUri;

    if (peer_uri[0] == '[') {
        const close_idx = std.mem.indexOfScalar(u8, peer_uri, ']') orelse return ProtocolError.InvalidPeerUri;
        const host = peer_uri[1..close_idx];
        if (host.len == 0) return ProtocolError.InvalidPeerUri;
        if (close_idx + 1 < peer_uri.len) {
            if (peer_uri[close_idx + 1] != ':') return ProtocolError.InvalidPeerUri;
            const port = std.fmt.parseInt(u16, peer_uri[close_idx + 2 ..], 10) catch return ProtocolError.InvalidPeerUri;
            return .{ .host = host, .port = port };
        }
        return .{ .host = host, .port = default_port };
    }

    if (std.mem.count(u8, peer_uri, ":") == 1) {
        const colon_idx = std.mem.indexOfScalar(u8, peer_uri, ':').?;
        const host = peer_uri[0..colon_idx];
        if (host.len == 0) return ProtocolError.InvalidPeerUri;
        const port = std.fmt.parseInt(u16, peer_uri[colon_idx + 1 ..], 10) catch return ProtocolError.InvalidPeerUri;
        return .{ .host = host, .port = port };
    }

    return .{ .host = peer_uri, .port = default_port };
}

/// Persistent HTTP/1.1 connection to a single peer over `tailscale.Transport`.
/// Must remain pinned in memory once opened because `stream` borrows its internal buffers.
pub const PeerConn = struct {
    io: std.Io,
    trans: tailscale.Transport,
    endpoint: PeerEndpoint,
    conn: tailscale.Conn = .{ .fd = -1 },
    stream: http.ClientStream = .{},

    pub fn init(io: std.Io, trans: tailscale.Transport, endpoint: PeerEndpoint) PeerConn {
        return .{
            .io = io,
            .trans = trans,
            .endpoint = endpoint,
        };
    }

    pub fn init_uri(
        io: std.Io,
        trans: tailscale.Transport,
        peer_uri: []const u8,
        default_port: u16,
    ) ProtocolError!PeerConn {
        const endpoint = try parse_peer_endpoint(peer_uri, default_port);
        return init(io, trans, endpoint);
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
        self.stream.bind(self.io, self.conn.file());
    }

    fn send_request_direct(
        self: *PeerConn,
        method: std.http.Method,
        path: []const u8,
        body_parts: []const []const u8,
        keep_alive: bool,
        alloc: ?std.mem.Allocator,
    ) anyerror!http.Response {
        try self.ensure_open();

        const res = self.stream.send_request(
            method,
            path,
            body_parts,
            .{
                .host = self.endpoint.host,
                .port = self.endpoint.port,
                .keep_alive = keep_alive,
                .max_body_bytes = MAX_SHARD_BODY,
            },
            alloc,
        ) catch |err| {
            self.close();
            if (@as(anyerror, err) == error.Canceled) return error.Canceled;
            if (err == http.HttpError.InvalidResponse) return ProtocolError.InvalidResponse;
            return ProtocolError.HttpError;
        };

        if (!res.keep_alive) {
            self.close();
        }
        return res.response;
    }

    /// Sends an HTTP/1.1 request over this peer connection, enforcing `timeout` when > 0.
    /// On timeout or outer cancellation, cancels the in-flight request, frees any raced body,
    /// and closes the underlying socket so a half-written/half-read stream is never reused.
    pub fn send_request(
        self: *PeerConn,
        method: std.http.Method,
        path: []const u8,
        body_parts: []const []const u8,
        keep_alive: bool,
        alloc: ?std.mem.Allocator,
        timeout: std.Io.Duration,
    ) anyerror!http.Response {
        if (timeout.nanoseconds > 0) {
            const ReqSelect = union(enum) {
                req: anyerror!http.Response,
                timeout: std.Io.Cancelable!void,
            };

            const drain = struct {
                fn run(s: *std.Io.Select(ReqSelect), a: ?std.mem.Allocator) void {
                    while (s.cancel()) |ev| {
                        switch (ev) {
                            .req => |r| if (r) |resp| {
                                var owned = resp;
                                if (a) |allocator| owned.deinit(allocator);
                            } else |_| {},
                            .timeout => {},
                        }
                    }
                }
            }.run;

            var buf: [2]ReqSelect = undefined;
            var sel = std.Io.Select(ReqSelect).init(self.io, &buf);

            if (sel.concurrent(.req, send_request_direct, .{ self, method, path, body_parts, keep_alive, alloc })) {
                if (sel.concurrent(.timeout, std.Io.sleep, .{ self.io, timeout, .awake })) {
                    const first = sel.await() catch |err| {
                        drain(&sel, alloc);
                        self.close();
                        return err;
                    };
                    switch (first) {
                        .req => |res| {
                            drain(&sel, alloc);
                            return res;
                        },
                        .timeout => |res| {
                            drain(&sel, alloc);
                            self.close();
                            try res;
                            return ProtocolError.Timeout;
                        },
                    }
                } else |_| {
                    // Concurrency unavailable for timer; await the already-started request.
                    const only = sel.await() catch |err| {
                        drain(&sel, alloc);
                        self.close();
                        return err;
                    };
                    drain(&sel, alloc);
                    return only.req;
                }
            } else |_| {}
        }

        return self.send_request_direct(method, path, body_parts, keep_alive, alloc);
    }

    /// Queries `GET /status` from the peer and parses `NodeStatus`.
    pub fn get_status(
        self: *PeerConn,
        alloc: std.mem.Allocator,
        timeout: std.Io.Duration,
    ) anyerror!NodeStatus {
        var resp = try self.send_request(.GET, STATUS_PATH, &.{}, true, alloc, timeout);
        defer resp.deinit(alloc);

        if (resp.status != .ok) return ProtocolError.HttpError;

        const parsed = try std.json.parseFromSlice(
            NodeStatus,
            alloc,
            resp.body,
            .{ .ignore_unknown_fields = true },
        );
        defer parsed.deinit();

        return parsed.value;
    }

    /// Streams a shard upload directly (`[32-byte file_hash][4-byte LE idx][data]`) without
    /// heap-copying the shard payload, reusing the underlying connection via HTTP/1.1 keep-alive.
    pub fn upload_shard(
        self: *PeerConn,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: u32,
        data: []const u8,
        timeout: std.Io.Duration,
    ) anyerror!bool {
        const header = ShardPayload.encode_header(file_hash, shard_idx);
        const resp = try self.send_request(.POST, UPLOAD_SHARD_PATH, &.{ &header, data }, true, null, timeout);
        return resp.status == .ok;
    }

    /// Downloads a shard (`GET /shards/{hex}/{idx}`) over this keep-alive connection.
    pub fn download_shard(
        self: *PeerConn,
        alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: u32,
        timeout: std.Io.Duration,
    ) anyerror![]u8 {
        var path_buf: [128]u8 = undefined;
        const path = format_shard_path(&path_buf, file_hash, shard_idx) catch
            return ProtocolError.InvalidResponse;

        var resp = try self.send_request(.GET, path, &.{}, true, alloc, timeout);
        if (resp.status != .ok) {
            resp.deinit(alloc);
            return ProtocolError.HttpError;
        }
        return resp.body;
    }
};

// ============================================================================
// Tests
// ============================================================================

test "protocol: parse_peer_endpoint parses bare IPv4, host:port, and IPv6" {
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

    try std.testing.expectError(ProtocolError.InvalidPeerUri, parse_peer_endpoint("", DEFAULT_PORT));
    try std.testing.expectError(ProtocolError.InvalidPeerUri, parse_peer_endpoint("127.0.0.1:bad", DEFAULT_PORT));
}

test "protocol: parse_route and format_shard_path round-trip and reject malformed routes" {
    try std.testing.expectEqual(Route.status, parse_route(.GET, "/status"));
    try std.testing.expectEqual(Route.not_found, parse_route(.POST, "/status"));

    try std.testing.expectEqual(Route.upload_shard, parse_route(.POST, "/shards/upload"));
    try std.testing.expectEqual(Route.not_found, parse_route(.GET, "/shards/upload"));
    try std.testing.expectEqual(Route.not_found, parse_route(.POST, "/upload_shard"));

    var file_hash: [shard.HASH_LENGTH]u8 = undefined;
    for (&file_hash, 0..) |*b, i| b.* = @truncate(i * 11 + 3);

    var path_buf: [128]u8 = undefined;
    const shard_path = try format_shard_path(&path_buf, file_hash, 42);
    switch (parse_route(.GET, shard_path)) {
        .get_shard => |key| {
            try std.testing.expectEqualSlices(u8, &file_hash, &key.file_hash);
            try std.testing.expectEqual(@as(u32, 42), key.idx);
        },
        else => return error.TestUnexpectedResult,
    }

    // Legacy route is no longer matched.
    try std.testing.expectEqual(Route.not_found, parse_route(.GET, "/shard/00/0"));

    // Malformed /shards/ paths yield bad_request.
    try std.testing.expect(parse_route(.GET, "/shards/no_slash") == .bad_request);
    try std.testing.expect(parse_route(.GET, "/shards/short/0") == .bad_request);
    const bad_hex: [shard.HASH_LENGTH * 2]u8 = @splat('z');
    const bad_hex_path = try std.fmt.bufPrint(&path_buf, "/shards/{s}/0", .{&bad_hex});
    try std.testing.expect(parse_route(.GET, bad_hex_path) == .bad_request);
    const valid_hex: [shard.HASH_LENGTH * 2]u8 = @splat('a');
    const bad_idx_path = try std.fmt.bufPrint(&path_buf, "/shards/{s}/notanint", .{&valid_hex});
    try std.testing.expect(parse_route(.GET, bad_idx_path) == .bad_request);
}

test "protocol: ShardPayload.encode_header and from_bytes round-trip binary and empty payloads" {
    const alloc = std.testing.allocator;

    var hash: [shard.HASH_LENGTH]u8 = undefined;
    for (&hash, 0..) |*b, i| b.* = @truncate(i * 7 + 1);

    const payload = [_]u8{ 0x00, 0xff, 0x10, 0x20, 0x30, 0x40, 0x55 };
    const header = ShardPayload.encode_header(hash, 42);

    const wire = try alloc.alloc(u8, ShardPayload.HEADER_SIZE + payload.len);
    defer alloc.free(wire);
    @memcpy(wire[0..ShardPayload.HEADER_SIZE], &header);
    @memcpy(wire[ShardPayload.HEADER_SIZE..], &payload);

    const decoded = try ShardPayload.from_bytes(wire);
    try std.testing.expectEqualSlices(u8, &hash, &decoded.file_hash);
    try std.testing.expectEqual(@as(u32, 42), decoded.idx);
    try std.testing.expectEqualSlices(u8, &payload, decoded.data);

    // Empty data payload.
    const empty_header = ShardPayload.encode_header(hash, 0);
    const decoded_empty = try ShardPayload.from_bytes(&empty_header);
    try std.testing.expectEqualSlices(u8, &hash, &decoded_empty.file_hash);
    try std.testing.expectEqual(@as(u32, 0), decoded_empty.idx);
    try std.testing.expectEqual(@as(usize, 0), decoded_empty.data.len);

    // Truncated bytes fail with InvalidShardPayload.
    try std.testing.expectError(
        ProtocolError.InvalidShardPayload,
        ShardPayload.from_bytes(wire[0 .. ShardPayload.HEADER_SIZE - 1]),
    );
}

test "protocol: NodeStatus JSON parsing handles std.Io.Timestamp" {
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

test "protocol: PeerConn enforces per-request timeout on status, upload, and download and closes socket" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const listen_addr = try std.Io.net.IpAddress.parseIp4("127.0.0.1", 0);
    var tcp_srv = try listen_addr.listen(io, .{ .reuse_address = true });
    defer tcp_srv.deinit(io);
    const port = tcp_srv.socket.address.getPort();

    const SlowServer = struct {
        io: std.Io,
        srv: *std.Io.net.Server,
        group: std.Io.Group = .init,

        fn accept_loop(self: *@This()) std.Io.Cancelable!void {
            while (true) {
                const s = self.srv.accept(self.io) catch |err| switch (err) {
                    error.Canceled => return error.Canceled,
                    else => return,
                };
                self.group.concurrent(self.io, stall_conn, .{ self.io, s }) catch {
                    s.close(self.io);
                    return;
                };
            }
        }

        fn stall_conn(s_io: std.Io, stream: std.Io.net.Stream) std.Io.Cancelable!void {
            defer stream.close(s_io);
            try s_io.sleep(.fromSeconds(5), .awake);
        }
    };

    var slow: SlowServer = .{ .io = io, .srv = &tcp_srv };
    try slow.group.concurrent(io, SlowServer.accept_loop, .{&slow});
    defer slow.group.cancel(io);

    const file_hash: [shard.HASH_LENGTH]u8 = @splat(0x7e);
    const timeout = std.Io.Duration.fromMilliseconds(80);

    // 1. get_status timeout
    {
        var pc = PeerConn.init(io, .tcp, .{ .host = "127.0.0.1", .port = port });
        defer pc.close();
        try std.testing.expectError(ProtocolError.Timeout, pc.get_status(alloc, timeout));
        try std.testing.expect(!pc.is_open());
    }

    // 2. upload_shard timeout
    {
        var pc = PeerConn.init(io, .tcp, .{ .host = "127.0.0.1", .port = port });
        defer pc.close();
        try std.testing.expectError(ProtocolError.Timeout, pc.upload_shard(file_hash, 0, "payload", timeout));
        try std.testing.expect(!pc.is_open());
    }

    // 3. download_shard timeout
    {
        var pc = PeerConn.init(io, .tcp, .{ .host = "127.0.0.1", .port = port });
        defer pc.close();
        try std.testing.expectError(ProtocolError.Timeout, pc.download_shard(alloc, file_hash, 0, timeout));
        try std.testing.expect(!pc.is_open());
    }
}
