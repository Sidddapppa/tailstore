const std = @import("std");
const ts = @import("tailscale");

pub const Error = error{
    SetDirFailed,
    SetHostnameFailed,
    SetAuthKeyFailed,
    SetControlUrlFailed,
    SetEphemeralFailed,
    SetLogFdFailed,
    UpFailed,
    GetIpsFailed,
    BufferTooSmall,
};

pub const Config = struct {
    /// Hostname this node will advertise on the tailnet.
    hostname: [:0]const u8,
    /// Auth key generated from the existing tailnet's admin console (e.g. "tskey-auth-...").
    authkey: [:0]const u8,
    /// Directory to persist Tailscale node state/keys across restarts.
    state_dir: ?[:0]const u8 = null,
    /// Optional file descriptor for Tailscale logs (-1 discards all logs).
    log_fd: ?c_int = null,
};

pub const Node = struct {
    sd: ts.tailscale,

    pub fn init(config: Config) Error!Node {
        const sd = ts.tailscale_new();
        errdefer _ = ts.tailscale_close(sd);

        if (config.state_dir) |dir| {
            if (ts.tailscale_set_dir(sd, dir.ptr) != 0) {
                logLastError(sd, "tailscale_set_dir");
                return Error.SetDirFailed;
            }
        }

        if (ts.tailscale_set_hostname(sd, config.hostname.ptr) != 0) {
            logLastError(sd, "tailscale_set_hostname");
            return Error.SetHostnameFailed;
        }

        if (ts.tailscale_set_authkey(sd, config.authkey.ptr) != 0) {
            logLastError(sd, "tailscale_set_authkey");
            return Error.SetAuthKeyFailed;
        }

        // if (ts.tailscale_set_ephemeral(sd, 1) != 0) {
        //     logLastError(sd, "tailscale_set_ephemeral");
        //     return Error.SetEphemeralFailed;
        // }

        if (config.log_fd) |fd| {
            if (ts.tailscale_set_logfd(sd, fd) != 0) {
                logLastError(sd, "tailscale_set_logfd");
                return Error.SetLogFdFailed;
            }
        }

        // Login URL set here
        if (ts.tailscale_up(sd) != 0) {
            logLastError(sd, "tailscale_up");
            return Error.UpFailed;
        }

        return .{ .sd = sd };
    }

    /// Shuts down the Tailscale node and releases its handle.
    pub fn deinit(self: *Node) void {
        _ = ts.tailscale_close(self.sd);
        self.sd = -1;
    }

    /// Writes the node's assigned tailnet IP addresses (comma-separated) into `buf`
    /// and returns the populated slice.
    pub fn getIp(self: Node, buf: []u8) Error![]const u8 {
        const rc = ts.tailscale_getips(self.sd, buf.ptr, buf.len);
        if (rc != 0) {
            if (rc == @intFromEnum(std.c.E.RANGE)) return Error.BufferTooSmall;
            return Error.GetIpsFailed;
        }
        return std.mem.sliceTo(buf, 0);
    }
};

fn getErrMsg(sd: ts.tailscale, buf: []u8) []const u8 {
    if (ts.tailscale_errmsg(sd, buf.ptr, buf.len) != 0) {
        return "unknown tailscale error";
    }
    return std.mem.sliceTo(buf, 0);
}

fn logLastError(sd: ts.tailscale, op: []const u8) void {
    var err_buf: [512]u8 = undefined;
    const msg = getErrMsg(sd, &err_buf);
    std.log.err("{s} failed: {s}", .{ op, msg });
}
