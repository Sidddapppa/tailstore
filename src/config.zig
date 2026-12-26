const std = @import("std");
const shard_split = @import("data/shard_split.zig");

const MAX_CONFIG_BYTES = 64 * 1024;

pub const ConfigError = error{
    NotAbsolutePath,
};

pub const Config = struct {
    fault_tolerance: shard_split.FaultTolerance,
    availability: shard_split.Availability,
    capacity_bytes: u64,
};

pub fn import_from_file(
    io: std.Io,
    alloc: std.mem.Allocator,
    config_uri: []const u8,
) !Config {
    if (!std.fs.path.isAbsolute(config_uri)) return ConfigError.NotAbsolutePath;

    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, config_uri, alloc, .limited(MAX_CONFIG_BYTES));
    defer alloc.free(bytes);

    const parsed = try std.json.parseFromSlice(Config, alloc, bytes, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    return parsed.value;
}

// ============================================================================
// Tests
// ============================================================================

fn write_temp_config(
    io: std.Io,
    alloc: std.mem.Allocator,
    tmp: *std.testing.TmpDir,
    filename: []const u8,
    content: []const u8,
) ![]u8 {
    {
        const f = try tmp.dir.createFile(io, filename, .{});
        defer f.close(io);
        try f.writePositionalAll(io, content, 0);
    }

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    return std.fs.path.join(alloc, &.{ dir_buf[0..dir_len], filename });
}

test "import_from_file parses valid config and ignores unknown fields" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path = try write_temp_config(
        io,
        alloc,
        &tmp,
        "config.json",
        \\{
        \\  "fault_tolerance": { "high": 2, "low": 1 },
        \\  "availability": "high",
        \\  "capacity_bytes": 1073741824,
        \\  "extra_ignored_field": "hello"
        \\}
    );
    defer alloc.free(path);

    const cfg = try import_from_file(io, alloc, path);
    try std.testing.expectEqual(@as(u32, 2), cfg.fault_tolerance.high);
    try std.testing.expectEqual(@as(u32, 1), cfg.fault_tolerance.low);
    try std.testing.expectEqual(shard_split.Availability.high, cfg.availability);
    try std.testing.expectEqual(@as(u64, 1073741824), cfg.capacity_bytes);
}

test "import_from_file rejects relative paths" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    try std.testing.expectError(ConfigError.NotAbsolutePath, import_from_file(io, alloc, "config.json"));
    try std.testing.expectError(ConfigError.NotAbsolutePath, import_from_file(io, alloc, "./config.json"));
}

test "import_from_file fails on missing file, malformed JSON, and missing fields" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const missing_path = try std.fs.path.join(alloc, &.{ dir_buf[0..dir_len], "missing.json" });
    defer alloc.free(missing_path);
    try std.testing.expectError(error.FileNotFound, import_from_file(io, alloc, missing_path));

    const bad_json_path = try write_temp_config(io, alloc, &tmp, "bad.json", "{ not valid json");
    defer alloc.free(bad_json_path);
    try std.testing.expectError(error.SyntaxError, import_from_file(io, alloc, bad_json_path));

    const incomplete_path = try write_temp_config(
        io,
        alloc,
        &tmp,
        "incomplete.json",
        \\{ "availability": "low", "capacity_bytes": 100 }
    );
    defer alloc.free(incomplete_path);
    try std.testing.expectError(error.MissingField, import_from_file(io, alloc, incomplete_path));
}
