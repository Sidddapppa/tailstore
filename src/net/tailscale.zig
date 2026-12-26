const std = @import("std");

const ts = @import("tailscale");
const mvzr = @import("mvzr");

const AUTH_URL_REGEX = mvzr.compile("https://login\\.tailscale\\.com([/?#][^ \\t\\r\\n\"'<>]*)?").?;

pub const TailscaleError = error{
    SetConfigFailed,
    GetIpFailed,
    GetRemoteAddrFailed,
    PipeFailed,
    NotConnected,
    StatusUnavailable,
    ListenFailed,
    AcceptFailed,
    DialFailed,
    InvalidAddress,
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
    // Stores Tailnet node state & keys
    state_dir: ?[:0]const u8 = null,
    // Optional custom control server URL (e.g. local testcontrol or headscale)
    control_url: ?[:0]const u8 = null,
    // Optional pre-auth key for non-interactive login
    auth_key: ?[:0]const u8 = null,
    // Whether the node registers as ephemeral
    ephemeral: bool = true,
    // If true, route tsnet logs to stderr instead of discarding in non-interactive mode
    log_to_stderr: bool = false,
};

/// A bidirectional stream connection backed by a POSIX fd (either a libtailscale
/// socketpair fd or a standard OS TCP socket fd).
pub const Conn = struct {
    fd: std.posix.fd_t,

    pub fn file(self: Conn) std.Io.File {
        return .{
            .handle = self.fd,
            .flags = .{ .nonblocking = false },
        };
    }

    pub fn close(self: *Conn) void {
        if (self.fd >= 0) {
            std.Io.Threaded.closeFd(self.fd);
            self.fd = -1;
        }
    }
};

/// A listening socket on the tailnet backed by a libtailscale listener fd.
pub const Listener = struct {
    fd: ts.tailscale_listener,

    pub fn accept(self: Listener) TailscaleError!Conn {
        var conn_fd: ts.tailscale_conn = -1;
        if (ts.tailscale_accept(self.fd, &conn_fd) != 0) {
            return TailscaleError.AcceptFailed;
        }
        return .{ .fd = conn_fd };
    }

    pub fn get_remote_addr(self: Listener, conn: Conn, buf: []u8) TailscaleError![]const u8 {
        if (buf.len == 0) return TailscaleError.GetRemoteAddrFailed;
        if (ts.tailscale_getremoteaddr(self.fd, conn.fd, buf.ptr, buf.len) != 0) {
            return TailscaleError.GetRemoteAddrFailed;
        }
        return std.mem.sliceTo(buf, 0);
    }

    pub fn close(self: *Listener) void {
        if (self.fd >= 0) {
            // Wake any thread blocked in tailscale_accept (recvmsg) on this socketpair.
            _ = std.posix.system.shutdown(self.fd, std.posix.SHUT.RDWR);
            std.Io.Threaded.closeFd(self.fd);
            self.fd = -1;
        }
    }
};

/// Outbound stream transport: either through an embedded libtailscale `Node`
/// (`tailscale_dial`) or direct OS TCP sockets (for unit tests or system tailscaled).
pub const Transport = union(enum) {
    tailscale: *const Node,
    tcp: void,

    pub fn dial(self: Transport, io: std.Io, host: []const u8, port: u16) !Conn {
        switch (self) {
            .tailscale => |node| {
                var addr_buf: [256]u8 = undefined;
                const addr_slice = if (std.mem.indexOfScalar(u8, host, ':') != null and (host.len == 0 or host[0] != '['))
                    std.fmt.bufPrint(addr_buf[0 .. addr_buf.len - 1], "[{s}]:{d}", .{ host, port }) catch return TailscaleError.InvalidAddress
                else
                    std.fmt.bufPrint(addr_buf[0 .. addr_buf.len - 1], "{s}:{d}", .{ host, port }) catch return TailscaleError.InvalidAddress;
                addr_buf[addr_slice.len] = 0;
                const addr_z: [:0]const u8 = addr_buf[0..addr_slice.len :0];
                return node.dial_cancelable(io, addr_z);
            },
            .tcp => {
                const ip = try std.Io.net.IpAddress.resolve(io, host, port);
                const stream = try ip.connect(io, .{ .mode = .stream });
                return .{ .fd = stream.socket.handle };
            },
        }
    }
};

const DialAttempt = struct {
    io: std.Io,
    sd: ts.tailscale,
    addr_buf: [256]u8 = undefined,
    addr_len: usize = 0,
    done: std.Io.Event = .unset,
    /// 0 = pending, 1 = worker completed, 2 = caller canceled
    state: std.atomic.Value(u8) = .init(0),
    refs: std.atomic.Value(u8) = .init(2),
    conn_fd: ts.tailscale_conn = -1,
    ok: bool = false,

    fn release(self: *DialAttempt) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            std.heap.c_allocator.destroy(self);
        }
    }

    fn run(self: *DialAttempt) void {
        defer self.release();
        const addr_z: [:0]const u8 = self.addr_buf[0..self.addr_len :0];
        var fd: ts.tailscale_conn = -1;
        const rc = ts.tailscale_dial(self.sd, "tcp", addr_z.ptr, &fd);
        self.conn_fd = fd;
        self.ok = (rc == 0);

        if (self.state.cmpxchgStrong(0, 1, .acq_rel, .acquire) != null) {
            if (rc == 0 and fd >= 0) {
                std.Io.Threaded.closeFd(fd);
            }
            return;
        }
        self.done.set(self.io);
    }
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

        if (config.control_url) |url| {
            if (ts.tailscale_set_control_url(sd, url.ptr) != 0) {
                return TailscaleError.SetConfigFailed;
            }
        }

        if (config.auth_key) |auth_key| {
            if (ts.tailscale_set_authkey(sd, auth_key.ptr) != 0) {
                return TailscaleError.SetConfigFailed;
            }
        }

        if (ts.tailscale_set_ephemeral(sd, if (config.ephemeral) 1 else 0) != 0) {
            return TailscaleError.SetConfigFailed;
        }

        const non_interactive = config.control_url != null or config.auth_key != null;
        if (config.log_to_stderr) {
            // libtailscale wraps the fd in Go's os.NewFile, whose GC finalizer closes it.
            // Dup STDERR_FILENO so Go's finalizer never closes the process's actual stderr.
            const dup_rc = std.posix.system.dup(std.posix.STDERR_FILENO);
            if (std.posix.errno(dup_rc) != .SUCCESS) {
                return TailscaleError.SetConfigFailed;
            }
            const dup_fd: std.posix.fd_t = @intCast(dup_rc);
            if (ts.tailscale_set_logfd(sd, dup_fd) != 0) {
                std.Io.Threaded.closeFd(dup_fd);
                return TailscaleError.SetConfigFailed;
            }
            return .{ .sd = sd };
        } else if (non_interactive) {
            // Discard logs in non-interactive mode so an unread pipe buffer can never block tsnet.
            if (ts.tailscale_set_logfd(sd, -1) != 0) {
                return TailscaleError.SetConfigFailed;
            }
            return .{ .sd = sd };
        }

        var fds: [2]std.posix.fd_t = undefined;
        if (std.posix.errno(std.posix.system.pipe(&fds)) != .SUCCESS) {
            return TailscaleError.SetConfigFailed;
        }
        if (ts.tailscale_set_logfd(sd, fds[1]) != 0) {
            std.Io.Threaded.closeFd(fds[0]);
            std.Io.Threaded.closeFd(fds[1]);
            return TailscaleError.SetConfigFailed;
        }

        return .{
            .sd = sd,
            .fds = .{ fds[0], fds[1] },
        };
    }

    /// Blocks until the embedded Tailscale node is connected and usable (`tailscale_up`).
    pub fn up(self: *const Node) TailscaleError!void {
        if (ts.tailscale_up(self.sd) != 0) {
            return TailscaleError.NotConnected;
        }
    }

    pub fn connect(self: *const Node, io: std.Io, alloc: std.mem.Allocator) !?[]const u8 {
        if (ts.tailscale_start(self.sd) != 0) {
            return TailscaleError.NotConnected;
        }

        const timeout = std.Io.Duration.fromSeconds(30);

        const waiting_online_start = std.Io.Timestamp.now(io, .boot);
        while (waiting_online_start.untilNow(io, .boot).nanoseconds <= timeout.nanoseconds) {
            const pre_online_status = self.get_status(alloc) catch {
                try io.sleep(.fromMilliseconds(100), .awake);
                continue;
            };
            defer pre_online_status.deinit();

            const state = pre_online_status.value.BackendState;
            if (std.mem.eql(u8, state, "Running")) {
                const ips = pre_online_status.value.TailscaleIPs orelse &.{};
                if (ips.len > 0) {
                    return null;
                }
            } else if (std.mem.eql(u8, state, "NeedsLogin")) {
                // In non-interactive mode (control_url / auth_key), `fds[0]` is null and
                // NeedsLogin is a transient state while testcontrol / auth key auto-approves.
                const read_fd = self.fds[0] orelse {
                    try io.sleep(.fromMilliseconds(100), .awake);
                    continue;
                };

                var read_buf: [4096]u8 = undefined;
                var line_buf: std.ArrayList(u8) = .empty;
                defer line_buf.deinit(alloc);

                const reading_url_start = std.Io.Timestamp.now(io, .boot);
                while (reading_url_start.untilNow(io, .boot).nanoseconds <= timeout.nanoseconds) {
                    const n = try std.posix.read(read_fd, &read_buf);
                    if (n == 0) return TailscaleError.NotConnected;

                    var till_new_line_chunk: []const u8 = read_buf[0..n];
                    while (std.mem.indexOfScalar(u8, till_new_line_chunk, '\n')) |new_line_n| {
                        try line_buf.appendSlice(alloc, till_new_line_chunk[0..new_line_n]);

                        const m = AUTH_URL_REGEX.match(line_buf.items) orelse {
                            line_buf.clearRetainingCapacity();
                            till_new_line_chunk = till_new_line_chunk[(new_line_n + 1)..];
                            continue;
                        };
                        std.debug.print("{s}\n", .{m.slice});

                        const waiting_connect_start = std.Io.Timestamp.now(io, .boot);
                        while (waiting_connect_start.untilNow(io, .boot).nanoseconds <= timeout.nanoseconds) {
                            const pre_connect_status = self.get_status(alloc) catch {
                                try io.sleep(.fromMilliseconds(100), .awake);
                                continue;
                            };
                            defer pre_connect_status.deinit();

                            if (std.mem.eql(u8, pre_connect_status.value.BackendState, "Running")) {
                                return null;
                            }
                            try io.sleep(.fromMilliseconds(100), .awake);
                        }

                        return TailscaleError.NotConnected;
                    }
                    if (till_new_line_chunk.len > 0) {
                        try line_buf.appendSlice(alloc, till_new_line_chunk);
                    }
                }

                // Took too long to find a url
                return TailscaleError.NotConnected;
            }

            try io.sleep(.fromMilliseconds(100), .awake);
        }

        return TailscaleError.NotConnected;
    }

    pub fn transport(self: *const Node) Transport {
        return .{ .tailscale = self };
    }

    pub fn listen(self: *const Node, network: [:0]const u8, addr: [:0]const u8) TailscaleError!Listener {
        var ln_fd: ts.tailscale_listener = -1;
        if (ts.tailscale_listen(self.sd, network.ptr, addr.ptr, &ln_fd) != 0) {
            return TailscaleError.ListenFailed;
        }
        return .{ .fd = ln_fd };
    }

    pub fn dial(self: *const Node, network: [:0]const u8, addr: [:0]const u8) TailscaleError!Conn {
        var conn_fd: ts.tailscale_conn = -1;
        if (ts.tailscale_dial(self.sd, network.ptr, addr.ptr, &conn_fd) != 0) {
            return TailscaleError.DialFailed;
        }
        return .{ .fd = conn_fd };
    }

    /// Dials a TCP address over the tailnet while honoring `std.Io` cancellation.
    /// Because `tailscale_dial` is a blocking CGo call that cannot be interrupted directly,
    /// the dial runs on a helper thread and any connection established after cancellation is closed.
    pub fn dial_cancelable(self: *const Node, io: std.Io, addr: [:0]const u8) !Conn {
        if (self.sd < 0) return TailscaleError.DialFailed;
        if (addr.len >= 256) return TailscaleError.InvalidAddress;

        const attempt = std.heap.c_allocator.create(DialAttempt) catch return self.dial("tcp", addr);
        attempt.* = .{
            .io = io,
            .sd = self.sd,
            .addr_len = addr.len,
        };
        @memcpy(attempt.addr_buf[0..addr.len], addr);
        attempt.addr_buf[addr.len] = 0;

        if (std.Thread.spawn(.{}, DialAttempt.run, .{attempt})) |thread| {
            thread.detach();
        } else |_| {
            std.heap.c_allocator.destroy(attempt);
            return self.dial("tcp", addr);
        }

        attempt.done.wait(io) catch |err| {
            if (attempt.state.cmpxchgStrong(0, 2, .acq_rel, .acquire) != null) {
                if (attempt.ok and attempt.conn_fd >= 0) {
                    std.Io.Threaded.closeFd(attempt.conn_fd);
                }
            }
            attempt.release();
            return err;
        };

        const ok = attempt.ok;
        const fd = attempt.conn_fd;
        attempt.release();
        if (!ok or fd < 0) return TailscaleError.DialFailed;
        return .{ .fd = fd };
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

    /// Writes the node's first (IPv4) tailnet IP into `buf` and returns it.
    pub fn get_ipv4(self: *const Node, buf: []u8) TailscaleError![]const u8 {
        const ips = try self.get_ip(buf);
        if (std.mem.indexOfScalar(u8, ips, ',')) |comma| {
            return ips[0..comma];
        }
        return ips;
    }

    /// Returns IPv4 addresses of all currently online peers on the tailnet.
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
                if (!peer.Online) continue;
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

    pub fn get_err_msg(self: *const Node, buf: []u8) []const u8 {
        return get_err_msg_sd(self.sd, buf);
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

    /// Shuts down the Tailscale node and closes file descriptors, ignoring close errors.
    pub fn deinit(self: *Node) void {
        self.disconnect() catch {};
    }

    fn close_fds(self: *Node) void {
        // Only close the read end (`fds[0]`). `fds[1]` ownership was transferred to
        // libtailscale's `os.NewFile(fd, "logfd")`, whose Go GC finalizer closes it;
        // closing `fds[1]` here would double-close an fd later reused by SQLite/sockets.
        if (self.fds[0]) |fd| {
            std.Io.Threaded.closeFd(fd);
            self.fds[0] = null;
        }
        self.fds[1] = null;
    }
};

fn get_err_msg_sd(sd: ts.tailscale, buf: []u8) []const u8 {
    if (buf.len == 0) return "unknown tailscale error";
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

test "Node.init accepts control_url and auth_key without leaking" {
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
        .control_url = "http://127.0.0.1:1",
        .auth_key = "tskey-auth-dummy",
        .ephemeral = false,
    });
    defer node.disconnect() catch {};

    // Non-interactive init must not allocate log pipe descriptors.
    try std.testing.expectEqual(@as(?std.posix.fd_t, null), node.fds[0]);
    try std.testing.expectEqual(@as(?std.posix.fd_t, null), node.fds[1]);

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
