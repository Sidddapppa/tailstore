const std = @import("std");

const tailscale = @import("tailscale.zig");

pub const CLIENT_NAME = "node1";

pub fn main() !void {
    const ts_node = try tailscale.Node.init(tailscale.Config{
        .hostname = "dev1",
        .authkey = "",
    });

    var ip_buf: [128]u8 = undefined;
    const ip = try ts_node.getIp(&ip_buf);
    std.debug.print("Tailscale node '{s} ({s})' is online\n", .{
        CLIENT_NAME,
        ip,
    });
}
