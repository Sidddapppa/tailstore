pub const config = @import("config.zig");
pub const tailscale = @import("net/tailscale.zig");
pub const server = @import("net/server.zig");
pub const client = @import("net/client.zig");
pub const shard = @import("data/shard.zig");
pub const shard_split = @import("data/shard_split.zig");
pub const store = @import("data/store.zig");

test {
    _ = config;
    _ = tailscale;
    _ = server;
    _ = client;
}
