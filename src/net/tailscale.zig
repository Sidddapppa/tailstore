const std = @import("std");

const ts = @import("tailscale");
const mvzr = @import("mvzr");

const AUTH_URL_REGEX = mvzr.compile("https://login\\.tailscale\\.com([/?#][^ \\t\\r\\n\"'<>]*)?").?;

pub const TailscaleError = error{
    SetConfigFailed,
    GetIpFailed,
    PipeFailed,
    NotConnected,
    StatusUnavailable,
    DisconnectFailed,
};

// JSON-mapped struct from tailscale_status_json
pub const Status = struct {
    Version: []const u8,
    TUN: bool,
    BackendState: []const u8,
    HaveNodeKey: ?bool = null,
    AuthURL: []const u8,
    TailscaleIPs: ?[]const []const u8 = &.{},
    Self: ?struct {
        ID: []const u8,
        HostName: []const u8,
        DNSName: []const u8,
        TailscaleIPs: ?[]const []const u8 = &.{},
        Online: bool = false,
    } = null,
    ExitNodeStatus: ?std.json.Value = null,
    ClientVersion: ?std.json.Value = null,
    Peer: ?std.json.ArrayHashMap(struct {
        ID: []const u8,
        HostName: []const u8,
        DNSName: []const u8,
        TailscaleIPs: ?[]const []const u8 = &.{},
        Online: bool = false,
    }) = .{},
    User: ?std.json.ArrayHashMap(struct {
        ID: i64,
        LoginName: []const u8,
        DisplayName: []const u8,
    }) = .{},
};

pub const Config = struct {
    // Name shown on Tailnet
    hostname: [:0]const u8,
    // Stores Tailnet auth key
    state_dir: ?[:0]const u8 = null,
};

pub const Node = struct {
    sd: ts.tailscale,
    // Read and write file descriptors to ingest Tailscale logs
    // that show details like auth login urls, etc.
    fds: [2]?std.posix.fd_t = .{ null, null },

    pub fn init(config: Config) TailscaleError!Node {
        const sd = ts.tailscale_new();
        errdefer _ = ts.tailscale_close(sd);

        if (config.state_dir) |dir| {
            if (ts.tailscale_set_dir(sd, dir.ptr) != 0) {
                return TailscaleError.SetConfigFailed;
            }
        }

        if (ts.tailscale_set_hostname(sd, config.hostname.ptr) != 0) {
            return TailscaleError.SetConfigFailed;
        }

        if (ts.tailscale_set_ephemeral(sd, 1) != 0) {
            return TailscaleError.SetConfigFailed;
        }

        var fds: [2]std.posix.fd_t = undefined;
        if (std.posix.errno(std.posix.system.pipe(&fds)) != .SUCCESS) {
            return TailscaleError.SetConfigFailed;
        }
        if (ts.tailscale_set_logfd(sd, fds[1]) != 0) {
            return TailscaleError.SetConfigFailed;
        }

        return .{
            .sd = sd,
            .fds = .{ fds[0], fds[1] },
        };
    }

    pub fn connect(self: *const Node, io: std.Io, alloc: std.mem.Allocator) !?[]const u8 {
        if (ts.tailscale_start(self.sd) != 0) {
            return TailscaleError.NotConnected;
        }

        // Used for:
        // 1) Waiting for initial connection
        // 2) Waiting for URL to print
        // 3) Waiting for authenticated connection
        const timeout = std.Io.Duration.fromSeconds(10);

        const waiting_online_start = std.Io.Timestamp.now(io, .boot);
        while (waiting_online_start.untilNow(io, .boot).nanoseconds <= timeout.nanoseconds) {
            const pre_online_status = try self.get_status(alloc);
            defer pre_online_status.deinit();

            if (std.mem.eql(u8, pre_online_status.value.BackendState, "NeedsLogin")) {
                const read_fd = self.fds[0] orelse return TailscaleError.PipeFailed;

                var read_buf: [4096]u8 = undefined;
                var line_buf: std.ArrayList(u8) = .empty;
                defer line_buf.deinit(alloc);

                const reading_url_start = std.Io.Timestamp.now(io, .boot);
                while (reading_url_start.untilNow(io, .boot).nanoseconds <= timeout.nanoseconds) {
                    const n = try std.posix.read(read_fd, &read_buf);

                    // When read_buf has multiple '\n', process each as a sub-slice of till_new_line_chunks
                    // |chunk_1 \n chunk_2 \n chunk_3|
                    // till_new_line_chunk will start as the whole thing but indexOfScalar will splice that slice
                    // into various other chunks
                    var till_new_line_chunk: []const u8 = read_buf[0..n];
                    std.debug.print("{s}\n", .{till_new_line_chunk});
                    while (std.mem.indexOfScalar(u8, till_new_line_chunk, '\n')) |new_line_n| {
                        try line_buf.appendSlice(alloc, till_new_line_chunk[0..new_line_n]);

                        const m = AUTH_URL_REGEX.match(line_buf.items) orelse {
                            line_buf.clearRetainingCapacity();
                            till_new_line_chunk = till_new_line_chunk[(new_line_n + 1)..];
                            continue;
                        };
                        std.debug.print("{s}\n", .{ m.slice });
                        
                        // TODO Need a callback here for client side apps to authenticate via the URL
                        // return try alloc.dupe(u8, m.slice);

                        const waiting_connect_start = std.Io.Timestamp.now(io, .boot);
                        while (waiting_connect_start.untilNow(io, .boot).nanoseconds <= timeout.nanoseconds) {
                            const pre_connect_status = try self.get_status(alloc);
                            defer pre_connect_status.deinit();

                            if (std.mem.eql(u8, pre_connect_status.value.BackendState, "Running")) {
                                return null;
                            }
                        }

                        return TailscaleError.NotConnected;
                    }
                }

                // Took too long to find a url
                return TailscaleError.NotConnected;

            } else if (!std.mem.eql(u8, pre_online_status.value.BackendState, "NoState")) {
                // TODO Handle other connection statuses
                return null;
            }

            try io.sleep(.fromMilliseconds(250), .awake);
        }

        return TailscaleError.NotConnected;
    }

    /// Writes the node's assigned tailnet IP addresses (comma-separated) into `buf`
    /// and returns the populated slice.
    pub fn get_ip(self: *const Node, buf: []u8) TailscaleError![]const u8 {
        const rc = ts.tailscale_getips(self.sd, buf.ptr, buf.len);
        if (rc != 0) {
            return TailscaleError.GetIpFailed;
        }
        return std.mem.sliceTo(buf, 0);
    }

    pub fn find_peers(self: *const Node, alloc: std.mem.Allocator) ![][]const u8 {
        const status = try self.get_status(alloc);
        defer status.deinit();

        var peer_ips: std.ArrayList([]const u8) = .empty;
        errdefer {
            for (peer_ips.items) |ip| alloc.free(ip);
            peer_ips.deinit(alloc);
        }

        if (status.value.Peer) |peers| {
            for (peers.map.values()) |peer| {
                const ips = peer.TailscaleIPs orelse continue;
                if (ips.len == 0) continue;

                const ip = try alloc.dupe(u8, ips[0]);
                errdefer alloc.free(ip);
                try peer_ips.append(alloc, ip);
            }
        }

        return try peer_ips.toOwnedSlice(alloc);
    }

    // Fetches status of tailscale Node
    // BEWARE: tailscale_status_json uses a hidden allocation to fetch the JSON content
    // TODO Swap to using a callback function and free-ing the allocated JSON in the function
    pub fn get_status(self: *const Node, alloc: std.mem.Allocator) !std.json.Parsed(Status) {
        var status_json_buf: [*c]u8 = null;
        defer std.c.free(status_json_buf);

        if (ts.tailscale_status_json(self.sd, &status_json_buf) != 0) {
            return TailscaleError.StatusUnavailable;
        }

        const status_json_slice = std.mem.span(status_json_buf);
        return try std.json.parseFromSlice(Status, alloc, status_json_slice, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        });
    }

    /// Disconnects the Tailscale node from the tailnet and closes its log pipe.
    /// Safe to call multiple times; subsequent calls are no-ops.
    pub fn disconnect(self: *Node) TailscaleError!void {
        if (self.sd < 0) return;

        const rc = ts.tailscale_close(self.sd);
        self.sd = -1;
        self.close_fds();

        if (rc != 0) {
            return TailscaleError.DisconnectFailed;
        }
    }

    fn close_fds(self: *Node) void {
        for (&self.fds) |*maybe_fd| {
            if (maybe_fd.*) |fd| {
                std.Io.Threaded.closeFd(fd);
                maybe_fd.* = null;
            }
        }
    }
};


fn get_err_msg(sd: ts.tailscale, buf: []u8) []const u8 {
    if (ts.tailscale_errmsg(sd, buf.ptr, buf.len) != 0) {
        return "unknown tailscale error";
    }
    return std.mem.sliceTo(buf, 0);
}

// ============================================================================
// Tests
// ============================================================================

test "Status JSON parsing handles online, offline, and empty-IP peers" {
    const alloc = std.testing.allocator;
    const sample_json =
        \\{
        \\  "Version": "1.76.0",
        \\  "TUN": false,
        \\  "BackendState": "Running",
        \\  "HaveNodeKey": true,
        \\  "AuthURL": "",
        \\  "TailscaleIPs": ["100.64.0.1"],
        \\  "Peer": {
        \\    "nodekey:aaa": {
        \\      "ID": "1",
        \\      "HostName": "peer-online",
        \\      "DNSName": "peer-online.tail.ts.net.",
        \\      "TailscaleIPs": ["100.64.0.2", "fd7a:115c:a1e0::2"],
        \\      "Online": true
        \\    },
        \\    "nodekey:bbb": {
        \\      "ID": "2",
        \\      "HostName": "peer-offline",
        \\      "DNSName": "peer-offline.tail.ts.net.",
        \\      "TailscaleIPs": ["100.64.0.3"],
        \\      "Online": false
        \\    },
        \\    "nodekey:ccc": {
        \\      "ID": "3",
        \\      "HostName": "peer-no-ip",
        \\      "DNSName": "peer-no-ip.tail.ts.net.",
        \\      "TailscaleIPs": [],
        \\      "Online": true
        \\    }
        \\  }
        \\}
    ;

    const parsed = try std.json.parseFromSlice(Status, alloc, sample_json, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_always,
    });
    defer parsed.deinit();

    try std.testing.expectEqualStrings("Running", parsed.value.BackendState);
    const peers = parsed.value.Peer.?;
    try std.testing.expectEqual(@as(usize, 3), peers.map.count());

    const online_peer = peers.map.get("nodekey:aaa").?;
    try std.testing.expect(online_peer.Online);
    try std.testing.expectEqualStrings("100.64.0.2", online_peer.TailscaleIPs.?[0]);

    const offline_peer = peers.map.get("nodekey:bbb").?;
    try std.testing.expect(!offline_peer.Online);
    try std.testing.expectEqualStrings("100.64.0.3", offline_peer.TailscaleIPs.?[0]);

    const no_ip_peer = peers.map.get("nodekey:ccc").?;
    try std.testing.expectEqual(@as(usize, 0), no_ip_peer.TailscaleIPs.?.len);
}

test "Node.find_peers compiles and handles an unconnected node without leaking" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes + 1]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, dir_buf[0..std.fs.max_path_bytes]);
    dir_buf[dir_len] = 0;
    const state_dir: [:0]const u8 = dir_buf[0..dir_len :0];

    var node = try Node.init(.{
        .hostname = "tailstore-test",
        .state_dir = state_dir,
    });
    defer node.disconnect() catch {};

    if (node.find_peers(alloc)) |peers| {
        defer {
            for (peers) |ip| alloc.free(ip);
            alloc.free(peers);
        }
        try std.testing.expectEqual(@as(usize, 0), peers.len);
    } else |err| {
        try std.testing.expectEqual(TailscaleError.StatusUnavailable, err);
    }
}

test "Node.disconnect closes handle and fds idempotently" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes + 1]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, dir_buf[0..std.fs.max_path_bytes]);
    dir_buf[dir_len] = 0;
    const state_dir: [:0]const u8 = dir_buf[0..dir_len :0];

    var node = try Node.init(.{
        .hostname = "tailstore-disconnect-test",
        .state_dir = state_dir,
    });
    defer node.disconnect() catch {};

    try std.testing.expect(node.sd >= 0);
    try std.testing.expect(node.fds[0] != null);
    try std.testing.expect(node.fds[1] != null);

    try node.disconnect();
    try std.testing.expectEqual(@as(ts.tailscale, -1), node.sd);
    try std.testing.expectEqual(@as(?std.posix.fd_t, null), node.fds[0]);
    try std.testing.expectEqual(@as(?std.posix.fd_t, null), node.fds[1]);

    // Subsequent disconnect calls are safe no-ops
    try node.disconnect();

    // Operations on a disconnected node fail cleanly
    try std.testing.expectError(TailscaleError.StatusUnavailable, node.get_status(alloc));
    var ip_buf: [128]u8 = @splat(0);
    try std.testing.expectError(TailscaleError.GetIpFailed, node.get_ip(&ip_buf));
}
