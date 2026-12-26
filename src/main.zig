const std = @import("std");

const tailscale = @import("net/tailscale.zig");

pub const CLIENT_NAME = "node1";

pub fn main(init: std.process.Init) !void {
    var ts_node = try tailscale.Node.init(tailscale.Config{
        .hostname = "dev1"
    });
    defer ts_node.disconnect() catch {};

    if (try ts_node.connect(init.io, init.gpa)) |url| {
        defer init.gpa.free(url);
        std.debug.print("{s}\n", .{url});
    }

    var ip_buf: [128]u8 = @splat(0);
    const ip = try ts_node.get_ip(&ip_buf);
    std.debug.print("Tailscale node '{s} ({s})' is online\n", .{
        CLIENT_NAME,
        ip,
    });
}
