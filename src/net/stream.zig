const ts = @import("tailscale.zig");


pub fn find_best_nodes(
    alloc: std.mem.Allocator,
    min_node_count: u8,
    node: *const tailscale.Node,
) !void {
    const status = tailscale.get_status(alloc);
    defer status.deinit();

    var best_nodes: std.ArrayList([]const u8) = .empty;

    for (status.value.Peer) |peer| {
        if (peer.Online) {
            
        }
    }
}


fn healthcheck(ip: []const u8) !void {
    
}
