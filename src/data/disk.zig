const std = @import("std");
const shard = @import("shard.zig");

pub const SHARDS_DIR_NAME = "shards";

pub const DiskError = error{
    NotAbsolutePath,
    PathTooLong,
};

var next_tmp_seq: std.atomic.Value(u64) = .init(0);

fn format_shards_dpath(buf: *[std.fs.max_path_bytes]u8, data_dir: []const u8) DiskError!usize {
    const trimmed = std.mem.trimEnd(u8, data_dir, &.{std.fs.path.sep});
    const path = if (trimmed.len == 0)
        std.fmt.bufPrint(buf, "{c}{s}", .{ std.fs.path.sep, SHARDS_DIR_NAME }) catch return DiskError.PathTooLong
    else
        std.fmt.bufPrint(buf, "{s}{c}{s}", .{ trimmed, std.fs.path.sep, SHARDS_DIR_NAME }) catch return DiskError.PathTooLong;
    return path.len;
}

/// Manages on-disk local shard files inside `<data_dir>/shards/`.
/// Keeps filesystem layout and atomic writes decoupled from SQLite (`ShardStore`).
pub const ShardDisk = struct {
    io: std.Io,
    shards_dpath_buf: [std.fs.max_path_bytes]u8,
    shards_dpath_len: usize,

    pub fn init(
        io: std.Io,
        data_dir: []const u8,
    ) !ShardDisk {
        if (!std.fs.path.isAbsolute(data_dir)) return DiskError.NotAbsolutePath;

        var data_dir_handle = try std.Io.Dir.openDirAbsolute(io, data_dir, .{});
        defer data_dir_handle.close(io);
        try data_dir_handle.createDirPath(io, SHARDS_DIR_NAME);

        var shards_dpath_buf: [std.fs.max_path_bytes]u8 = undefined;
        const shards_dpath_len = try format_shards_dpath(&shards_dpath_buf, data_dir);

        return .{
            .io = io,
            .shards_dpath_buf = shards_dpath_buf,
            .shards_dpath_len = shards_dpath_len,
        };
    }

    pub fn shards_dpath(self: *const ShardDisk) []const u8 {
        return self.shards_dpath_buf[0..self.shards_dpath_len];
    }

    /// Formats the canonical absolute path for a shard: `<shards_dpath>/<hex_hash>_<idx>`.
    pub fn shard_path(
        self: *const ShardDisk,
        alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: u32,
    ) ![]u8 {
        const fname = try std.fmt.allocPrint(alloc, "{x}_{d}", .{ &file_hash, shard_idx });
        defer alloc.free(fname);
        return std.fs.path.join(alloc, &.{ self.shards_dpath(), fname });
    }

    /// Atomically writes `data` for `(file_hash, shard_idx)` via a temp file + rename
    /// and returns the owned final absolute file path.
    pub fn write_shard(
        self: *const ShardDisk,
        alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
        shard_idx: u32,
        data: []const u8,
    ) ![]u8 {
        const final_path = try self.shard_path(alloc, file_hash, shard_idx);
        errdefer alloc.free(final_path);

        const seq = next_tmp_seq.fetchAdd(1, .monotonic);
        const tmp_name = try std.fmt.allocPrint(alloc, ".tmp_{x}_{d}_{x}", .{ &file_hash, shard_idx, seq });
        defer alloc.free(tmp_name);

        const tmp_path = try std.fs.path.join(alloc, &.{ self.shards_dpath(), tmp_name });
        defer alloc.free(tmp_path);

        var committed = false;
        errdefer if (!committed) {
            std.Io.Dir.deleteFileAbsolute(self.io, tmp_path) catch {};
        };

        {
            const f = try std.Io.Dir.createFileAbsolute(self.io, tmp_path, .{});
            defer f.close(self.io);
            if (data.len > 0) {
                try f.writePositionalAll(self.io, data, 0);
            }
        }

        try std.Io.Dir.renameAbsolute(tmp_path, final_path, self.io);
        committed = true;

        return final_path;
    }

    /// Reads a locally stored shard file at absolute `path`, bounded by `max_bytes`.
    pub fn read_shard(
        self: *const ShardDisk,
        alloc: std.mem.Allocator,
        path: []const u8,
        max_bytes: usize,
    ) ![]u8 {
        if (!std.fs.path.isAbsolute(path)) return DiskError.NotAbsolutePath;
        return std.Io.Dir.cwd().readFileAlloc(self.io, path, alloc, .limited(max_bytes));
    }

    /// Best-effort deletion of a local shard file (e.g. rollback if metadata insert fails).
    pub fn delete_shard(self: *const ShardDisk, path: []const u8) void {
        if (!std.fs.path.isAbsolute(path)) return;
        std.Io.Dir.deleteFileAbsolute(self.io, path) catch {};
    }
};

// ============================================================================
// Tests
// ============================================================================

fn temp_data_dir(
    io: std.Io,
    alloc: std.mem.Allocator,
    tmp: *std.testing.TmpDir,
) ![]u8 {
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    return alloc.dupe(u8, dir_buf[0..dir_len]);
}

test "ShardDisk.init creates shards directory and normalizes trailing slashes" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    const expected = try std.fs.path.join(alloc, &.{ data_dir, SHARDS_DIR_NAME });
    defer alloc.free(expected);

    {
        const disk = try ShardDisk.init(io, data_dir);
        try std.testing.expectEqualStrings(expected, disk.shards_dpath());

        var shards_dir = try tmp.dir.openDir(io, SHARDS_DIR_NAME, .{});
        shards_dir.close(io);
    }

    const data_dir_trailing = try std.fmt.allocPrint(alloc, "{s}/", .{data_dir});
    defer alloc.free(data_dir_trailing);

    {
        const disk = try ShardDisk.init(io, data_dir_trailing);
        try std.testing.expectEqualStrings(expected, disk.shards_dpath());
    }
}

test "ShardDisk.init rejects relative paths, missing dirs, and file blockers" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    try std.testing.expectError(DiskError.NotAbsolutePath, ShardDisk.init(io, ""));
    try std.testing.expectError(DiskError.NotAbsolutePath, ShardDisk.init(io, "relative/dir"));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    const missing_dir = try std.fs.path.join(alloc, &.{ data_dir, "does_not_exist" });
    defer alloc.free(missing_dir);
    try std.testing.expectError(error.FileNotFound, ShardDisk.init(io, missing_dir));

    {
        const blocker = try tmp.dir.createFile(io, SHARDS_DIR_NAME, .{});
        blocker.close(io);
    }
    try std.testing.expectError(error.NotDir, ShardDisk.init(io, data_dir));
}

test "ShardDisk.write_shard writes atomically, overwrites cleanly, reads back, and deletes" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    const disk = try ShardDisk.init(io, data_dir);

    const hash: [shard.HASH_LENGTH]u8 = @splat(0xab);
    const payload = "atomic shard test payload";

    const fpath = try disk.write_shard(alloc, hash, 3, payload);
    defer alloc.free(fpath);

    const expected_name = try std.fmt.allocPrint(alloc, "{x}_3", .{&hash});
    defer alloc.free(expected_name);
    try std.testing.expect(std.mem.endsWith(u8, fpath, expected_name));

    const got = try disk.read_shard(alloc, fpath, 1024);
    defer alloc.free(got);
    try std.testing.expectEqualSlices(u8, payload, got);

    // Overwrite same shard atomically with empty payload.
    const fpath2 = try disk.write_shard(alloc, hash, 3, "");
    defer alloc.free(fpath2);
    try std.testing.expectEqualStrings(fpath, fpath2);

    const got_empty = try disk.read_shard(alloc, fpath2, 1024);
    defer alloc.free(got_empty);
    try std.testing.expectEqual(@as(usize, 0), got_empty.len);

    // Relative path rejected on read_shard.
    try std.testing.expectError(DiskError.NotAbsolutePath, disk.read_shard(alloc, "relative/shard", 1024));

    // Delete removes the shard file cleanly.
    disk.delete_shard(fpath);
    try std.testing.expectError(error.FileNotFound, disk.read_shard(alloc, fpath, 1024));
}
