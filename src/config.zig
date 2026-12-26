const shard_split = @import("net/shard_split.zig");


pub const Config = struct {
    fault_tolerance: shard_split.FaultTolerance,
    availability: shard_split.Availability,
    capacity_bytes: u64,
};


pub fn import_from_file(alloc: std.mem.Allocator, config_file: std.Uri) !Config {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc);
    defer alloc.free(bytes);

    return try std.json.parseFromSlice(Config, alloc, bytes, .{
        .allocate = .alloc_always,
        .ignore_unknown_fields = true,
    });
}
