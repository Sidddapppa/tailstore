const std = @import("std");
const sqlite = @import("sqlite");
const shard = @import("shard.zig");

const SHARDS_DIR_NAME = "shards";
const DB_FILE_NAME = "store.db";

pub const StoreError = error{
    NotAbsolutePath,
    ShardCountMismatch,
};

pub const ShardRecords = struct {
    metadata: ?shard.FileMetadata,
    shards: []ShardInfo,
};

pub const ShardInfo = struct {
    idx: usize,
    uri: std.Uri,
    data: []u8,
    uploaded: bool,
};

const FileRow = struct {
    hash: [shard.HASH_LENGTH]u8,
    key: [shard.KEY_LENGTH]u8,
    original_size: u64,
    shard_size: u64,
    data_count: u32,
    parity_count: u32,
};

const ShardRow = struct {
    idx: usize,
    uri: []const u8,
    uploaded: i64,
};

const GET_FILE_METADATA_SQL =
    \\SELECT
    \\    hash, key,
    \\    original_size, shard_size,
    \\    data_count, parity_count
    \\FROM files
    \\WHERE hash = ?;
;

const GET_SHARDS_SQL =
    \\SELECT
    \\    idx, uri, uploaded
    \\FROM shards
    \\WHERE file_hash = ? and owned = ?
    \\ORDER BY idx ASC;
;

pub const ShardStore = struct {
    db: sqlite.Db,
    shards_dpath: []u8,

    // Recommended writable directories for `data_dir`:
    // - Linux:   $XDG_DATA_HOME/<app>/ (fallback: ~/.local/share/<app>/)
    // - Windows: %LOCALAPPDATA%\<app>\
    // - Android: context.getFilesDir() or context.getDatabasePath(...)
    // - iOS:     Application Support/<app>/
    pub fn init(
        io: std.Io,
        alloc: std.mem.Allocator,
        data_dir: []const u8,
    ) !ShardStore {
        if (!std.fs.path.isAbsolute(data_dir)) return StoreError.NotAbsolutePath;

        var data_dir_handle = try std.Io.Dir.openDirAbsolute(io, data_dir, .{});
        defer data_dir_handle.close(io);
        try data_dir_handle.createDirPath(io, SHARDS_DIR_NAME);

        // TODO Swap to using stack buffers
        const shards_dpath = try std.fs.path.join(
            alloc,
            &.{ data_dir, SHARDS_DIR_NAME },
        );
        errdefer alloc.free(shards_dpath);

        const db_path = try std.fs.path.joinZ(
            alloc,
            &.{ data_dir, DB_FILE_NAME },
        );
        defer alloc.free(db_path);

        var db = try sqlite.Db.init(.{
            .mode = .{ .File = db_path },
            .open_flags = .{
                .write = true,
                .create = true,
            },
            .threading_mode = .MultiThread,
        });
        errdefer db.deinit();

        try db.exec("PRAGMA foreign_keys = ON;", .{}, .{});
        try db.exec("PRAGMA synchronous = NORMAL;", .{}, .{});

        // journal_mode returns a result so can't just use db.exec for it
        var wal_stmt = try db.prepare("PRAGMA journal_mode = WAL;");
        defer wal_stmt.deinit();
        _ = try wal_stmt.one(void, .{}, .{});

        try db.exec(
            \\CREATE TABLE IF NOT EXISTS files (
            \\    hash BLOB NOT NULL,
            \\    key BLOB NOT NULL,
            \\    original_size INTEGER NOT NULL,
            \\    shard_size INTEGER NOT NULL,
            \\    data_count INTEGER NOT NULL,
            \\    parity_count INTEGER NOT NULL,
            \\    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
            \\    PRIMARY KEY (hash)
            \\);
        , .{}, .{});

        try db.exec(
            \\CREATE TABLE IF NOT EXISTS shards (
            \\    file_hash BLOB NOT NULL,
            \\    idx INTEGER NOT NULL,
            \\    uri TEXT,
            \\    owned INTEGER NOT NULL CHECK (owned IN (0, 1)),
            \\    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
            \\    PRIMARY KEY (file_hash, idx)
            \\);
        , .{}, .{});

        return .{
            .db = db,
            .shards_dpath = shards_dpath,
        };
    }

    pub fn deinit(self: *ShardStore, alloc: std.mem.Allocator) void {
        self.db.deinit();
        alloc.free(self.shards_dpath);
        self.* = undefined;
    }

    pub fn store_shard(
        self: *ShardStore,
        file_hash: [shard.HASH_LENGTH]u8,
        data: []const u8,
        shard_idx: usize,
        uri: ?std.Uri,
    ) !void {
        var committed = false;
        try self.db.exec("SAVEPOINT store_shard_sp;", .{}, .{});
        errdefer if (!committed) {
            self.db.exec("ROLLBACK TO SAVEPOINT store_shard_sp;", .{}, .{}) catch {};
            self.db.exec("RELEASE SAVEPOINT store_shard_sp;", .{}, .{}) catch {};
        };

        switch (shard_idx) {
            0 => {
                const file = try std.Io.Dir.createFileAbsolute(io, shard_fpath, .{});
                defer file.close(io);

                try file.writeStreamingAll(io, s);
            },
            else => void
        }

        // TODO Don't update set on conflict to avoid losing existing shard data
        var stmt = try self.db.prepare(
            \\INSERT INTO shards (
            \\    file_hash, idx, owned, uploaded, uri
            \\) VALUES (?, ?, ?, ?, ?)
            \\ON CONFLICT(file_hash, idx) DO UPDATE SET
            \\    uri = excluded.uri,
            \\    uploaded = excluded.uploaded;
        );
        defer stmt.deinit();
        errdefer _ = sqlite.c.sqlite3_reset(stmt.dynamic_stmt.stmt);

        try stmt.exec(
            .{},
            .{
                sqlite.Blob{ .data = &file_hash },
                shard_idx,
                @intFromBool(owned),
                @intFromBool(uploaded),
                uri,
            },
        );

        try self.db.exec("RELEASE SAVEPOINT store_shard_sp;", .{}, .{});
        committed = true;
    }

    /// Returns the stored `ShardRecords` (file metadata and all shard entries sorted by
    /// `shard_idx` ascending) for `file_hash`, or `null` if no file record exists for it.
    /// All memory backing the returned `ShardRecords` (including parsed `std.Uri` slices)
    /// is allocated from `arena` and freed when the caller deinits `arena`.
    pub fn get_file_shards(
        self: *ShardStore,
        arena: std.mem.Allocator,
        hash: [shard.HASH_LENGTH]u8,
        owned: bool,
    ) !?ShardRecords {
        var metadata: ?shard.FileMetadata = null;
        if (owned) {
            // Part 1: Fetch file metadata.
            var file_stmt = try self.db.prepare(GET_FILE_METADATA_SQL);
            defer file_stmt.deinit();

            const file_row = (try file_stmt.one(
                FileRow,
                .{},
                .{sqlite.Blob{ .data = &hash }},
            )) orelse return null;

            metadata = .{
                .file_uri = .{ .scheme = "" },
                .key = file_row.key,
                .hash = file_row.hash,
                .original_size = file_row.original_size,
                .shard_size = file_row.shard_size,
                .shard_counts = .{
                    .data = file_row.data_count,
                    .parity = file_row.parity_count,
                },
            };
        }

        // Part 2: Fetch all shard entries for the file.
        var shards_stmt = try self.db.prepare(GET_SHARDS_SQL);
        defer shards_stmt.deinit();

        var shards: std.ArrayList(ShardInfo) = .empty;

        var iter = try shards_stmt.iteratorAlloc(
            ShardRow,
            arena,
            .{
                sqlite.Blob{ .data = &hash },
                @intFromBool(owned),
            },
        );
        while (try iter.nextAlloc(arena, .{})) |row| {
            try shards.append(arena, .{
                .data = &.{},
                .idx = row.idx,
                .uri = try std.Uri.parse(row.uri),
                .uploaded = row.uploaded != 0,
            });
        }

        return .{
            .metadata = metadata,
            .shards = try shards.toOwnedSlice(arena),
        };
    }

    pub fn delete_file(self: *ShardStore, hash: [shard.HASH_LENGTH]u8) !void {
        try self.db.exec(
            "DELETE FROM files WHERE hash = ?;",
            .{},
            .{sqlite.Blob{ .data = &hash }},
        );
    }
};

// ============================================================================
// Tests
// ============================================================================

fn expect_uri_equal(alloc: std.mem.Allocator, expected: []const u8, actual: std.Uri) !void {
    const formatted = try std.fmt.allocPrint(alloc, "{f}", .{actual});
    defer alloc.free(formatted);
    try std.testing.expectEqualStrings(expected, formatted);
}

fn temp_data_dir(
    io: std.Io,
    alloc: std.mem.Allocator,
    tmp: *std.testing.TmpDir,
) ![]u8 {
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    return alloc.dupe(u8, dir_buf[0..dir_len]);
}

fn temp_file_path(
    io: std.Io,
    alloc: std.mem.Allocator,
    tmp: *std.testing.TmpDir,
    filename: []const u8,
) ![:0]u8 {
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    return std.fs.path.joinZ(alloc, &.{ dir_buf[0..dir_len], filename });
}

fn make_sharded_file(
    hash_seed: u8,
    key_seed: u8,
    file_path: []const u8,
    original_size: u64,
    shard_size: u64,
    data_count: u32,
    parity_count: u32,
) shard.ShardedFile {
    var hash: [shard.HASH_LENGTH]u8 = undefined;
    var key: [shard.KEY_LENGTH]u8 = undefined;
    for (&hash, 0..) |*b, i| b.* = hash_seed +% @as(u8, @truncate(i));
    for (&key, 0..) |*b, i| b.* = key_seed +% @as(u8, @truncate(i));

    return .{
        .metadata = .{
            .file_uri = .{ .scheme = "file", .path = .{ .raw = file_path } },
            .key = key,
            .hash = hash,
            .original_size = original_size,
            .shard_size = shard_size,
            .shard_counts = .{
                .data = data_count,
                .parity = parity_count,
            },
        },
        .data = .{
            .storage = &.{},
            .shards = &.{},
        },
    };
}

fn test_shard_size(file_size: u64, shard_counts: shard.ShardCounts) u64 {
    const raw_size: u64 = if (file_size == 0) 1 else std.math.divCeil(u64, file_size, shard_counts.data) catch 1;
    const min_side: u64 = @min(shard_counts.data, shard_counts.parity);
    const max_side: u64 = @max(shard_counts.data, shard_counts.parity);
    const parent_span: u64 = if (min_side == 0) max_side else std.math.ceilPowerOfTwoAssert(u64, min_side) +| max_side;
    return if (parent_span > 256) (@max(@as(u64, 2), raw_size) + 1) & ~@as(u64, 1) else raw_size;
}

test "ShardStore.init creates shards directory, configures pragmas, and enforces schema" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    // Verify shards/ directory was created in data_dir.
    var shards_dir = try tmp.dir.openDir(io, SHARDS_DIR_NAME, .{});
    shards_dir.close(io);

    // Verify database file exists.
    const db_file = try tmp.dir.openFile(io, DB_FILE_NAME, .{});
    db_file.close(io);

    // Verify PRAGMA settings.
    const fk = try store.db.one(i64, "PRAGMA foreign_keys;", .{}, .{});
    try std.testing.expectEqual(@as(?i64, 1), fk);

    const sync_mode = try store.db.one(i64, "PRAGMA synchronous;", .{}, .{});
    try std.testing.expectEqual(@as(?i64, 1), sync_mode); // NORMAL == 1

    const journal_mode = (try store.db.oneAlloc([]const u8, alloc, "PRAGMA journal_mode;", .{}, .{})).?;
    defer alloc.free(journal_mode);
    try std.testing.expectEqualStrings("wal", journal_mode);

    // Verify CHECK constraints reject owned/uploaded values outside {0, 1}.
    const dummy_hash: [shard.HASH_LENGTH]u8 = @splat(0xaa);
    var bad_owned_stmt = try store.db.prepare(
        \\INSERT INTO shards (file_hash, idx, owned, uploaded, uri)
        \\VALUES (?, ?, ?, ?, ?);
    );
    defer bad_owned_stmt.deinit();
    try std.testing.expectError(
        error.SQLiteConstraint,
        bad_owned_stmt.exec(.{}, .{
            sqlite.Blob{ .data = &dummy_hash },
            @as(usize, 0),
            @as(i64, 2),
            @as(i64, 0),
            "file:/shards/a_0.shard",
        }),
    );
    // Clear statement error state so zig-sqlite's deinit doesn't log SQLITE_CONSTRAINT on finalize.
    _ = sqlite.c.sqlite3_reset(bad_owned_stmt.dynamic_stmt.stmt);

    try std.testing.expectError(
        error.SQLiteConstraint,
        bad_owned_stmt.exec(.{}, .{
            sqlite.Blob{ .data = &dummy_hash },
            @as(usize, 1),
            @as(i64, 1),
            @as(i64, 2),
            "file:/shards/a_1.shard",
        }),
    );
    _ = sqlite.c.sqlite3_reset(bad_owned_stmt.dynamic_stmt.stmt);
}

test "ShardStore.init fails when data directory does not exist" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const missing_dir = try temp_file_path(io, alloc, &tmp, "does_not_exist");
    defer alloc.free(missing_dir);

    try std.testing.expectError(error.FileNotFound, ShardStore.init(io, alloc, missing_dir));
}

test "ShardStore.init fails if shards path is an existing regular file" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const blocker = try tmp.dir.createFile(io, SHARDS_DIR_NAME, .{});
        blocker.close(io);
    }

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    try std.testing.expectError(error.NotDir, ShardStore.init(io, alloc, data_dir));
}

test "ShardStore.store_shard and get_file_shards store, sort, filter by owned, and return metadata" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const file = make_sharded_file(0x10, 0x20, "/data/photos/trip.jpg", 4096, 1024, 4, 2);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    // Querying owned shards before any file inserts yields null.
    const empty = try store.get_file_shards(arena.allocator(), file.metadata.hash, true);
    try std.testing.expectEqual(@as(?ShardRecords, null), empty);

    _ = try store.store_file(io, &file, &.{});

    // Insert owned shards intentionally out of order and mix with unowned shards.
    try store.store_shard(file.metadata.hash, 5, try std.Uri.parse("peer-5://shards/trip_5"), true, true);
    try store.store_shard(file.metadata.hash, 1, try std.Uri.parse("peer-1://shards/trip_1"), true, false);
    try store.store_shard(file.metadata.hash, 3, try std.Uri.parse("peer-3://shards/trip_3"), true, true);
    try store.store_shard(file.metadata.hash, 0, try std.Uri.parse("file:/shards/trip_0"), true, false);
    try store.store_shard(file.metadata.hash, 4, try std.Uri.parse("file:/shards/unowned_trip_4"), false, true);
    try store.store_shard(file.metadata.hash, 2, try std.Uri.parse("file:/shards/unowned_trip_2"), false, false);

    const record = (try store.get_file_shards(arena.allocator(), file.metadata.hash, true)).?;

    const meta = record.metadata.?;
    try std.testing.expectEqualSlices(u8, &file.metadata.hash, &meta.hash);
    try std.testing.expectEqualSlices(u8, &file.metadata.key, &meta.key);
    try std.testing.expectEqualStrings("", meta.file_uri.scheme);
    try std.testing.expect(meta.file_uri.path.isEmpty());
    try std.testing.expectEqual(file.metadata.original_size, meta.original_size);
    try std.testing.expectEqual(file.metadata.shard_size, meta.shard_size);
    try std.testing.expectEqual(file.metadata.shard_counts.data, meta.shard_counts.data);
    try std.testing.expectEqual(file.metadata.shard_counts.parity, meta.shard_counts.parity);

    try std.testing.expectEqual(@as(usize, 4), record.shards.len);

    const expected_idxs = [_]usize{ 0, 1, 3, 5 };
    const expected_uris = [_][]const u8{
        "file:/shards/trip_0",
        "peer-1://shards/trip_1",
        "peer-3://shards/trip_3",
        "peer-5://shards/trip_5",
    };
    const expected_uploaded = [_]bool{ false, false, true, true };

    for (record.shards, expected_idxs, expected_uris, expected_uploaded) |s, idx, uri, uploaded| {
        try std.testing.expectEqual(idx, s.idx);
        try expect_uri_equal(alloc, uri, s.uri);
        try std.testing.expectEqual(@as(usize, 0), s.data.len);
        try std.testing.expectEqual(uploaded, s.uploaded);
    }

    // Querying unowned shards returns metadata = null and only owned = false rows sorted by idx.
    const unowned = (try store.get_file_shards(arena.allocator(), file.metadata.hash, false)).?;

    try std.testing.expectEqual(@as(?shard.FileMetadata, null), unowned.metadata);
    try std.testing.expectEqual(@as(usize, 2), unowned.shards.len);
    try std.testing.expectEqual(@as(usize, 2), unowned.shards[0].idx);
    try expect_uri_equal(alloc, "file:/shards/unowned_trip_2", unowned.shards[0].uri);
    try std.testing.expectEqual(false, unowned.shards[0].uploaded);
    try std.testing.expectEqual(@as(usize, 4), unowned.shards[1].idx);
    try expect_uri_equal(alloc, "file:/shards/unowned_trip_4", unowned.shards[1].uri);
    try std.testing.expectEqual(true, unowned.shards[1].uploaded);
}

test "ShardStore.store_shard upserts on (file_hash, idx) conflict" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const initial = make_sharded_file(0x30, 0x40, "/local/v1.bin", 1000, 256, 4, 2);
    _ = try store.store_file(io, &initial, &.{});
    try store.store_shard(initial.metadata.hash, 2, try std.Uri.parse("file:/shards/v1_2"), true, false);

    // Same file_hash (0x30) and idx (2), updated metadata, URI, and uploaded status.
    const updated = make_sharded_file(0x30, 0x55, "/local/v2.bin", 2048, 512, 5, 3);
    _ = try store.store_file(io, &updated, &.{});
    try store.store_shard(updated.metadata.hash, 2, try std.Uri.parse("peer-2://remote/v2_2"), true, true);

    // Updated row should exist exactly once with all updated columns.
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const rec = (try store.get_file_shards(arena.allocator(), updated.metadata.hash, true)).?;

    const meta = rec.metadata.?;
    try std.testing.expectEqualSlices(u8, &updated.metadata.hash, &meta.hash);
    try std.testing.expectEqualSlices(u8, &updated.metadata.key, &meta.key);
    try std.testing.expectEqualStrings("", meta.file_uri.scheme);
    try std.testing.expect(meta.file_uri.path.isEmpty());
    try std.testing.expectEqual(@as(u64, 2048), meta.original_size);
    try std.testing.expectEqual(@as(u64, 512), meta.shard_size);
    try std.testing.expectEqual(@as(u32, 5), meta.shard_counts.data);
    try std.testing.expectEqual(@as(u32, 3), meta.shard_counts.parity);

    try std.testing.expectEqual(@as(usize, 1), rec.shards.len);
    try std.testing.expectEqual(@as(usize, 2), rec.shards[0].idx);
    try expect_uri_equal(alloc, "peer-2://remote/v2_2", rec.shards[0].uri);
    try std.testing.expectEqual(@as(usize, 0), rec.shards[0].data.len);
    try std.testing.expectEqual(true, rec.shards[0].uploaded);
}

test "ShardStore isolates multiple files and delete_file only removes matching file_hash" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const file_a = make_sharded_file(0x01, 0x11, "/files/a.dat", 500, 128, 4, 2);
    const file_b = make_sharded_file(0x02, 0x22, "/files/b.dat", 900, 300, 3, 1);

    _ = try store.store_file(io, &file_a, &.{});
    try store.store_shard(file_a.metadata.hash, 0, try std.Uri.parse("file:/shards/a_0"), true, false);
    try store.store_shard(file_a.metadata.hash, 1, try std.Uri.parse("node-a://shards/a_1"), true, true);
    try store.store_shard(file_a.metadata.hash, 4, try std.Uri.parse("node-a://shards/a_4"), true, true);

    _ = try store.store_file(io, &file_b, &.{});
    try store.store_shard(file_b.metadata.hash, 0, try std.Uri.parse("file:/shards/b_0"), true, false);
    try store.store_shard(file_b.metadata.hash, 2, try std.Uri.parse("node-b://shards/b_2"), true, true);

    // Deleting a non-existent hash is a safe no-op.
    const unknown_hash: [shard.HASH_LENGTH]u8 = @splat(0xff);
    try store.delete_file(unknown_hash);

    // Delete file_a and confirm file_b is unaffected.
    try store.delete_file(file_a.metadata.hash);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const a_after = try store.get_file_shards(arena.allocator(), file_a.metadata.hash, true);
    try std.testing.expectEqual(@as(?ShardRecords, null), a_after);

    const b_after = (try store.get_file_shards(arena.allocator(), file_b.metadata.hash, true)).?;
    try std.testing.expectEqual(@as(usize, 2), b_after.shards.len);
    try std.testing.expectEqual(@as(usize, 0), b_after.shards[0].idx);
    try expect_uri_equal(alloc, "file:/shards/b_0", b_after.shards[0].uri);
    try std.testing.expectEqual(@as(usize, 2), b_after.shards[1].idx);
    try expect_uri_equal(alloc, "node-b://shards/b_2", b_after.shards[1].uri);

    // Deleting file_a again is idempotent, and re-storing works.
    try store.delete_file(file_a.metadata.hash);
    _ = try store.store_file(io, &file_a, &.{});
    try store.store_shard(file_a.metadata.hash, 3, try std.Uri.parse("file:/shards/a_3"), true, false);

    const a_restored = (try store.get_file_shards(arena.allocator(), file_a.metadata.hash, true)).?;
    try std.testing.expectEqual(@as(usize, 4), a_restored.shards.len);
    try std.testing.expectEqual(@as(usize, 0), a_restored.shards[0].idx);
    try expect_uri_equal(alloc, "file:/shards/a_0", a_restored.shards[0].uri);
    try std.testing.expectEqual(@as(usize, 1), a_restored.shards[1].idx);
    try expect_uri_equal(alloc, "node-a://shards/a_1", a_restored.shards[1].uri);
    try std.testing.expectEqual(@as(usize, 3), a_restored.shards[2].idx);
    try expect_uri_equal(alloc, "file:/shards/a_3", a_restored.shards[2].uri);
    try std.testing.expectEqual(@as(usize, 4), a_restored.shards[3].idx);
    try expect_uri_equal(alloc, "node-a://shards/a_4", a_restored.shards[3].uri);
}

test "ShardStore persists data across deinit and re-init" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    const file = make_sharded_file(0x70, 0x80, "/data/archive.tar", 8192, 2048, 4, 2);

    {
        var store = try ShardStore.init(io, alloc, data_dir);
        defer store.deinit(alloc);

        _ = try store.store_file(io, &file, &.{});
        try store.store_shard(file.metadata.hash, 0, try std.Uri.parse("file:/shards/archive_0"), true, false);
        try store.store_shard(file.metadata.hash, 3, try std.Uri.parse("peer-1://shards/archive_3"), true, true);
    }

    // Re-opening must succeed even though shards/ and the DB already exist.
    {
        var reopened = try ShardStore.init(io, alloc, data_dir);
        defer reopened.deinit(alloc);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();

        const record = (try reopened.get_file_shards(arena.allocator(), file.metadata.hash, true)).?;

        try std.testing.expectEqualStrings("", record.metadata.?.file_uri.scheme);
        try std.testing.expect(record.metadata.?.file_uri.path.isEmpty());
        try std.testing.expectEqual(@as(usize, 2), record.shards.len);
        try std.testing.expectEqual(@as(usize, 0), record.shards[0].idx);
        try expect_uri_equal(alloc, "file:/shards/archive_0", record.shards[0].uri);
        try std.testing.expectEqual(false, record.shards[0].uploaded);
        try std.testing.expectEqual(@as(usize, 3), record.shards[1].idx);
        try expect_uri_equal(alloc, "peer-1://shards/archive_3", record.shards[1].uri);
        try std.testing.expectEqual(true, record.shards[1].uploaded);
    }
}

test "ShardStore integrates end-to-end with ShardedFile.init" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "Tailstore end-to-end shard metadata persistence test payload! 0123456789";
    {
        const f = try tmp.dir.createFile(io, "sample.bin", .{});
        defer f.close(io);
        try f.writePositionalAll(io, payload, 0);
    }

    const file_path = try temp_file_path(io, alloc, &tmp, "sample.bin");
    defer alloc.free(file_path);

    const shard_counts: shard.ShardCounts = .{ .data = 4, .parity = 2 };
    var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(payload.len, shard_counts));
    defer sharded.deinit(alloc);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const uploaded = [_]bool{ true, false, true, false, true, false };
    try std.testing.expect(try store.store_file(io, &sharded, &uploaded));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const record = (try store.get_file_shards(arena.allocator(), sharded.metadata.hash, true)).?;

    const meta = record.metadata.?;
    try std.testing.expectEqualSlices(u8, &sharded.metadata.hash, &meta.hash);
    try std.testing.expectEqualSlices(u8, &sharded.metadata.key, &meta.key);
    try std.testing.expectEqualStrings("", meta.file_uri.scheme);
    try std.testing.expect(meta.file_uri.path.isEmpty());
    try std.testing.expectEqual(sharded.metadata.original_size, meta.original_size);
    try std.testing.expectEqual(sharded.metadata.shard_size, meta.shard_size);
    try std.testing.expectEqual(sharded.metadata.shard_counts.data, meta.shard_counts.data);
    try std.testing.expectEqual(sharded.metadata.shard_counts.parity, meta.shard_counts.parity);

    try std.testing.expectEqual(sharded.data.shards.len, record.shards.len);
    for (record.shards, uploaded) |s, exp_uploaded| {
        try std.testing.expectEqual(exp_uploaded, s.uploaded);
    }
    for (record.shards, 0..) |s, idx| {
        try std.testing.expectEqual(idx, s.idx);
        try std.testing.expectEqualStrings("file", s.uri.scheme);
        try std.testing.expectEqual(@as(usize, 0), s.data.len);
    }

    try store.delete_file(sharded.metadata.hash);
    const after_delete = try store.get_file_shards(arena.allocator(), sharded.metadata.hash, true);
    try std.testing.expectEqual(@as(?ShardRecords, null), after_delete);
}

fn check_get_file_shards_oom(
    alloc: std.mem.Allocator,
    store: *ShardStore,
    file_hash: [shard.HASH_LENGTH]u8,
    owned: bool,
    expected_count: usize,
) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const record = (try store.get_file_shards(arena.allocator(), file_hash, owned)).?;
    try std.testing.expectEqual(expected_count, record.shards.len);
}

test "ShardStore.get_file_shards handles allocation failures without leaking" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const file = make_sharded_file(0x90, 0xa0, "/data/oom_test_file.bin", 1024, 256, 4, 2);
    _ = try store.store_file(io, &file, &.{});
    for (0..4) |idx| {
        try store.store_shard(
            file.metadata.hash,
            idx,
            try std.Uri.parse("peer://user:pass@node.local:8080/shards/oom_shard?v=1#frag"),
            true,
            true,
        );
    }

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_get_file_shards_oom,
        .{ &store, file.metadata.hash, true, @as(usize, 4) },
    );

    const remote_hash: [shard.HASH_LENGTH]u8 = @splat(0xab);
    for (0..3) |idx| {
        try store.store_shard(remote_hash, idx, try std.Uri.parse("file:/shards/unowned_oom"), false, true);
    }

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_get_file_shards_oom,
        .{ &store, remote_hash, false, @as(usize, 3) },
    );
}

fn read_file_exact(
    io: std.Io,
    alloc: std.mem.Allocator,
    uri: std.Uri,
) ![]u8 {
    try std.testing.expectEqualStrings("file", uri.scheme);
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const abs_path = try uri.path.toRaw(&path_buf);

    const f = try std.Io.Dir.openFileAbsolute(io, abs_path, .{});
    defer f.close(io);

    const len: usize = @intCast(try f.length(io));
    const buf = try alloc.alloc(u8, len);
    errdefer alloc.free(buf);

    if (len > 0) {
        const read_len = try f.readPositionalAll(io, buf, 0);
        try std.testing.expectEqual(len, read_len);
    }
    return buf;
}

test "ShardStore.shards_dpath returns expected shards directory path" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    const expected = try std.fs.path.join(alloc, &.{ data_dir, SHARDS_DIR_NAME });
    defer alloc.free(expected);

    {
        var store = try ShardStore.init(io, alloc, data_dir);
        defer store.deinit(alloc);
        try std.testing.expectEqualStrings(expected, store.shards_dpath);
    }

    // Trailing slash on data_dir should normalize cleanly via std.fs.path.join.
    const data_dir_trailing = try std.fmt.allocPrint(alloc, "{s}/", .{data_dir});
    defer alloc.free(data_dir_trailing);

    {
        var store = try ShardStore.init(io, alloc, data_dir_trailing);
        defer store.deinit(alloc);
        try std.testing.expectEqualStrings(expected, store.shards_dpath);
    }
}

test "ShardStore.init fails when data_dir is a regular file" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile(io, "not_a_dir", .{});
        f.close(io);
    }

    const file_path = try temp_file_path(io, alloc, &tmp, "not_a_dir");
    defer alloc.free(file_path);

    try std.testing.expectError(error.NotDir, ShardStore.init(io, alloc, file_path));
}

test "ShardStore.init fails when data_dir is a relative path" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    try std.testing.expectError(StoreError.NotAbsolutePath, ShardStore.init(io, alloc, ""));
    try std.testing.expectError(StoreError.NotAbsolutePath, ShardStore.init(io, alloc, "relative/data_dir"));
    try std.testing.expectError(StoreError.NotAbsolutePath, ShardStore.init(io, alloc, "./data_dir"));
}

fn check_store_init_oom(
    alloc: std.mem.Allocator,
    io: std.Io,
    data_dir: []const u8,
) !void {
    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);
    try std.testing.expect(std.mem.endsWith(u8, store.shards_dpath, SHARDS_DIR_NAME));
}

test "ShardStore.init handles allocation failures without leaking" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_store_init_oom,
        .{ io, data_dir },
    );
}

test "ShardStore.store_file writes shard files to disk with expected URIs and reconstructible bytes" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "Verify exact shard bytes written to disk and reconstructed via Leopard2! 9876543210";
    {
        const f = try tmp.dir.createFile(io, "disk_check.bin", .{});
        defer f.close(io);
        try f.writePositionalAll(io, payload, 0);
    }

    const file_path = try temp_file_path(io, alloc, &tmp, "disk_check.bin");
    defer alloc.free(file_path);

    const shard_counts: shard.ShardCounts = .{ .data = 4, .parity = 2 };
    var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(payload.len, shard_counts));
    defer sharded.deinit(alloc);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const uploaded: [6]bool = @splat(false);
    try std.testing.expect(try store.store_file(io, &sharded, &uploaded));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const record = (try store.get_file_shards(arena.allocator(), sharded.metadata.hash, true)).?;

    const meta = record.metadata.?;
    try std.testing.expectEqual(@as(usize, 6), record.shards.len);

    var disk_shards: [6][]u8 = undefined;
    var loaded: usize = 0;
    defer for (disk_shards[0..loaded]) |buf| alloc.free(buf);

    for (record.shards, 0..) |s, idx| {
        const expected_fname = try std.fmt.allocPrint(alloc, "{x}_{d}", .{ &sharded.metadata.hash, idx });
        defer alloc.free(expected_fname);
        const expected_path = try std.fs.path.join(alloc, &.{ store.shards_dpath, expected_fname });
        defer alloc.free(expected_path);

        try std.testing.expectEqualStrings("file", s.uri.scheme);
        try std.testing.expectEqual(@as(?std.Uri.Component, null), s.uri.host);
        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        try std.testing.expectEqualStrings(expected_path, try s.uri.path.toRaw(&path_buf));

        disk_shards[idx] = try read_file_exact(io, alloc, s.uri);
        loaded += 1;

        try std.testing.expectEqualSlices(u8, sharded.data.shards[idx], disk_shards[idx]);
    }

    // Drop 2 data shards and reconstruct original payload purely from on-disk shard files.
    const data_received = [_]?[]const u8{
        null,
        disk_shards[1],
        null,
        disk_shards[3],
    };
    const parity_received = [_]?[]const u8{
        disk_shards[4],
        disk_shards[5],
    };

    const recovered = try shard.reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(meta.original_size),
        @intCast(meta.shard_size),
        meta.shard_counts,
        meta.key,
        meta.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "ShardStore.store_file overwrites existing shard files on upsert" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    var v1_s0: [16]u8 = @splat(0xaa);
    var v1_s1: [16]u8 = @splat(0xab);
    var v1_s2: [16]u8 = @splat(0xac);
    var v1_shards = [_][]u8{ &v1_s0, &v1_s1, &v1_s2 };

    var v1 = make_sharded_file(0x41, 0x51, "/v1.bin", 32, 16, 2, 1);
    v1.data.shards = &v1_shards;

    try std.testing.expect(try store.store_file(io, &v1, &.{ false, true, false }));

    // Upsert with same file_hash, new metadata, and fewer shards (2 instead of 3) with shorter bytes.
    var v2_s0: [8]u8 = @splat(0xbb);
    var v2_s1: [8]u8 = @splat(0xbc);
    var v2_shards = [_][]u8{ &v2_s0, &v2_s1 };

    var v2 = make_sharded_file(0x41, 0x61, "/v2.bin", 16, 8, 2, 0);
    v2.data.shards = &v2_shards;

    try std.testing.expect(try store.store_file(io, &v2, &.{ true, false }));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const rec = (try store.get_file_shards(arena.allocator(), v2.metadata.hash, true)).?;

    const meta = rec.metadata.?;
    try std.testing.expectEqualSlices(u8, &v2.metadata.key, &meta.key);
    try std.testing.expectEqual(@as(u64, 16), meta.original_size);
    try std.testing.expectEqual(@as(u64, 8), meta.shard_size);

    // ON CONFLICT updates indices 0 and 1 without deleting excess shard 2.
    try std.testing.expectEqual(@as(usize, 3), rec.shards.len);
    try std.testing.expectEqual(true, rec.shards[0].uploaded);
    try std.testing.expectEqual(false, rec.shards[1].uploaded);
    try std.testing.expectEqual(false, rec.shards[2].uploaded);

    const disk0 = try read_file_exact(io, alloc, rec.shards[0].uri);
    defer alloc.free(disk0);
    try std.testing.expectEqualSlices(u8, &v2_s0, disk0);

    const disk1 = try read_file_exact(io, alloc, rec.shards[1].uri);
    defer alloc.free(disk1);
    try std.testing.expectEqualSlices(u8, &v2_s1, disk1);

    const disk2 = try read_file_exact(io, alloc, rec.shards[2].uri);
    defer alloc.free(disk2);
    try std.testing.expectEqualSlices(u8, &v1_s2, disk2);
}

test "ShardStore.store_shard stores unowned shards without a files row and keeps store usable" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const remote_hash: [shard.HASH_LENGTH]u8 = @splat(0xde);
    try store.store_shard(remote_hash, 0, try std.Uri.parse("file:/shards/remote_0"), false, true);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    try std.testing.expectEqual(@as(?ShardRecords, null), try store.get_file_shards(arena.allocator(), remote_hash, true));

    const remote_rec = (try store.get_file_shards(arena.allocator(), remote_hash, false)).?;
    try std.testing.expectEqual(@as(?shard.FileMetadata, null), remote_rec.metadata);
    try std.testing.expectEqual(@as(usize, 1), remote_rec.shards.len);
    try std.testing.expectEqual(@as(usize, 0), remote_rec.shards[0].idx);
    try expect_uri_equal(alloc, "file:/shards/remote_0", remote_rec.shards[0].uri);
    try std.testing.expectEqual(true, remote_rec.shards[0].uploaded);

    // Ensure subsequent owned file operations work cleanly.
    const valid = make_sharded_file(0x42, 0x52, "/valid.bin", 256, 64, 4, 2);
    try std.testing.expect(try store.store_file(io, &valid, &.{}));
    try store.store_shard(valid.metadata.hash, 0, try std.Uri.parse("file:/shards/valid_0"), true, false);

    const rec = (try store.get_file_shards(arena.allocator(), valid.metadata.hash, true)).?;
    try std.testing.expectEqual(@as(usize, 1), rec.shards.len);
    try expect_uri_equal(alloc, "file:/shards/valid_0", rec.shards[0].uri);
    try std.testing.expectEqual(false, rec.shards[0].uploaded);
}

test "ShardStore.store_file rolls back DB changes when shard file write fails mid-loop" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    var s0: [16]u8 = @splat(0x11);
    var s1: [16]u8 = @splat(0x22);
    var s2: [16]u8 = @splat(0x33);
    var shards_slice = [_][]u8{ &s0, &s1, &s2 };

    var file = make_sharded_file(0x43, 0x53, "/rollback.bin", 32, 16, 2, 1);
    file.data.shards = &shards_slice;

    // Pre-create a directory at shard index 1's target path so shard 0 succeeds and shard 1 fails.
    const blocker_name = try std.fmt.allocPrint(alloc, "{x}_1", .{&file.metadata.hash});
    defer alloc.free(blocker_name);
    const blocker_rel = try std.fs.path.join(alloc, &.{ SHARDS_DIR_NAME, blocker_name });
    defer alloc.free(blocker_rel);
    try tmp.dir.createDirPath(io, blocker_rel);

    try std.testing.expectError(error.IsDir, store.store_file(io, &file, &.{ false, false, false }));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    // Verify savepoint rolled back both the files row and shard 0's row.
    const after_fail = try store.get_file_shards(arena.allocator(), file.metadata.hash, true);
    try std.testing.expectEqual(@as(?ShardRecords, null), after_fail);

    const shard_count = try store.db.one(
        i64,
        "SELECT COUNT(*) FROM shards WHERE file_hash = ?;",
        .{},
        .{sqlite.Blob{ .data = &file.metadata.hash }},
    );
    try std.testing.expectEqual(@as(?i64, 0), shard_count);

    // Removing the blocker allows a subsequent store_file call to succeed cleanly.
    try tmp.dir.deleteDir(io, blocker_rel);
    try std.testing.expect(try store.store_file(io, &file, &.{ true, false, true }));

    const after_retry = (try store.get_file_shards(arena.allocator(), file.metadata.hash, true)).?;
    try std.testing.expectEqual(@as(usize, 3), after_retry.shards.len);
    try std.testing.expectEqual(true, after_retry.shards[0].uploaded);
    try std.testing.expectEqual(false, after_retry.shards[1].uploaded);
    try std.testing.expectEqual(true, after_retry.shards[2].uploaded);
}

test "ShardStore.store_file rejects mismatched uploaded_shards length" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    var s0: [8]u8 = @splat(0x01);
    var s1: [8]u8 = @splat(0x02);
    var shards_slice = [_][]u8{ &s0, &s1 };

    var file = make_sharded_file(0x4a, 0x5a, "/mismatch.bin", 16, 8, 2, 0);
    file.data.shards = &shards_slice;

    // Too few and too many flags must fail before writing any DB rows.
    try std.testing.expectError(StoreError.ShardCountMismatch, store.store_file(io, &file, &.{true}));
    try std.testing.expectError(StoreError.ShardCountMismatch, store.store_file(io, &file, &.{ true, false, true }));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    try std.testing.expectEqual(@as(?ShardRecords, null), try store.get_file_shards(arena.allocator(), file.metadata.hash, true));
}

test "ShardStore.delete_file removes files row without disturbing other files or shards table" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    var a_s0: [8]u8 = @splat(0x01);
    var a_s1: [8]u8 = @splat(0x02);
    var a_s2: [8]u8 = @splat(0x03);
    var a_shards = [_][]u8{ &a_s0, &a_s1, &a_s2 };

    var file_a = make_sharded_file(0x44, 0x54, "/cascade_a.bin", 16, 8, 2, 1);
    file_a.data.shards = &a_shards;

    const file_b = make_sharded_file(0x45, 0x55, "/cascade_b.bin", 16, 8, 2, 1);

    try std.testing.expect(try store.store_file(io, &file_a, &.{ false, false, false }));
    try std.testing.expect(try store.store_file(io, &file_b, &.{}));
    try store.store_shard(file_b.metadata.hash, 0, try std.Uri.parse("file:/shards/b_0"), true, false);
    try store.store_shard(file_b.metadata.hash, 1, try std.Uri.parse("file:/shards/b_1"), true, true);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const rec_a_before = (try store.get_file_shards(arena.allocator(), file_a.metadata.hash, true)).?;
    var saved_path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const saved_shard0_path = try alloc.dupe(u8, try rec_a_before.shards[0].uri.path.toRaw(&saved_path_buf));
    defer alloc.free(saved_shard0_path);

    const a_count_before = try store.db.one(
        i64,
        "SELECT COUNT(*) FROM shards WHERE file_hash = ?;",
        .{},
        .{sqlite.Blob{ .data = &file_a.metadata.hash }},
    );
    try std.testing.expectEqual(@as(?i64, 3), a_count_before);

    try store.delete_file(file_a.metadata.hash);

    try std.testing.expectEqual(@as(?ShardRecords, null), try store.get_file_shards(arena.allocator(), file_a.metadata.hash, true));

    const a_files_after = try store.db.one(
        i64,
        "SELECT COUNT(*) FROM files WHERE hash = ?;",
        .{},
        .{sqlite.Blob{ .data = &file_a.metadata.hash }},
    );
    try std.testing.expectEqual(@as(?i64, 0), a_files_after);

    const b_count_after = try store.db.one(
        i64,
        "SELECT COUNT(*) FROM shards WHERE file_hash = ?;",
        .{},
        .{sqlite.Blob{ .data = &file_b.metadata.hash }},
    );
    try std.testing.expectEqual(@as(?i64, 2), b_count_after);

    // Document current behavior: delete_file removes only the files row without deleting shards rows or files on disk.
    const a_shards_after = try store.db.one(
        i64,
        "SELECT COUNT(*) FROM shards WHERE file_hash = ?;",
        .{},
        .{sqlite.Blob{ .data = &file_a.metadata.hash }},
    );
    try std.testing.expectEqual(@as(?i64, 3), a_shards_after);

    const leftover = try std.Io.Dir.openFileAbsolute(io, saved_shard0_path, .{});
    leftover.close(io);
}

test "ShardStore.get_file_shards returns empty shard slice for file with no shards" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const file = make_sharded_file(0x46, 0x56, "/no_shards.bin", 123, 64, 2, 1);
    try std.testing.expect(try store.store_file(io, &file, &.{}));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const rec = (try store.get_file_shards(arena.allocator(), file.metadata.hash, true)).?;

    const meta = rec.metadata.?;
    try std.testing.expectEqualSlices(u8, &file.metadata.hash, &meta.hash);
    try std.testing.expectEqualSlices(u8, &file.metadata.key, &meta.key);
    try std.testing.expectEqual(@as(u64, 123), meta.original_size);
    try std.testing.expectEqual(@as(u64, 64), meta.shard_size);
    try std.testing.expectEqual(@as(usize, 0), rec.shards.len);

    const unowned_empty = (try store.get_file_shards(arena.allocator(), file.metadata.hash, false)).?;
    try std.testing.expectEqual(@as(?shard.FileMetadata, null), unowned_empty.metadata);
    try std.testing.expectEqual(@as(usize, 0), unowned_empty.shards.len);
}

test "ShardStore.store_shard upsert preserves sibling shards" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const file = make_sharded_file(0x47, 0x57, "/siblings.bin", 1024, 256, 4, 2);
    try std.testing.expect(try store.store_file(io, &file, &.{}));

    try store.store_shard(file.metadata.hash, 0, try std.Uri.parse("file:/shards/s_0"), true, false);
    try store.store_shard(file.metadata.hash, 1, try std.Uri.parse("peer-1://shards/s_1_old"), true, false);
    try store.store_shard(file.metadata.hash, 2, try std.Uri.parse("peer-2://shards/s_2"), true, true);

    // Upsert only shard 1 (marking it uploaded with updated URI).
    try store.store_shard(file.metadata.hash, 1, try std.Uri.parse("peer-9://shards/s_1_new"), true, true);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const rec = (try store.get_file_shards(arena.allocator(), file.metadata.hash, true)).?;

    try std.testing.expectEqual(@as(usize, 3), rec.shards.len);
    try std.testing.expectEqual(@as(usize, 0), rec.shards[0].idx);
    try expect_uri_equal(alloc, "file:/shards/s_0", rec.shards[0].uri);
    try std.testing.expectEqual(false, rec.shards[0].uploaded);
    try std.testing.expectEqual(@as(usize, 1), rec.shards[1].idx);
    try expect_uri_equal(alloc, "peer-9://shards/s_1_new", rec.shards[1].uri);
    try std.testing.expectEqual(true, rec.shards[1].uploaded);
    try std.testing.expectEqual(@as(usize, 2), rec.shards[2].idx);
    try expect_uri_equal(alloc, "peer-2://shards/s_2", rec.shards[2].uri);
    try std.testing.expectEqual(true, rec.shards[2].uploaded);
}

test "ShardStore persists full file metadata and on-disk shards across deinit and re-init" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const payload = "Full metadata persistence check across store restart!";
    {
        const f = try tmp.dir.createFile(io, "persist.bin", .{});
        defer f.close(io);
        try f.writePositionalAll(io, payload, 0);
    }

    const file_path = try temp_file_path(io, alloc, &tmp, "persist.bin");
    defer alloc.free(file_path);

    const shard_counts: shard.ShardCounts = .{ .data = 3, .parity = 2 };
    var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(payload.len, shard_counts));
    defer sharded.deinit(alloc);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    {
        var store = try ShardStore.init(io, alloc, data_dir);
        defer store.deinit(alloc);
        const uploaded = [_]bool{ true, false, true, false, true };
        try std.testing.expect(try store.store_file(io, &sharded, &uploaded));
    }

    {
        var reopened = try ShardStore.init(io, alloc, data_dir);
        defer reopened.deinit(alloc);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const rec = (try reopened.get_file_shards(arena.allocator(), sharded.metadata.hash, true)).?;

        const meta = rec.metadata.?;
        try std.testing.expectEqualSlices(u8, &sharded.metadata.hash, &meta.hash);
        try std.testing.expectEqualSlices(u8, &sharded.metadata.key, &meta.key);
        try std.testing.expectEqualStrings("", meta.file_uri.scheme);
    try std.testing.expect(meta.file_uri.path.isEmpty());
        try std.testing.expectEqual(sharded.metadata.original_size, meta.original_size);
        try std.testing.expectEqual(sharded.metadata.shard_size, meta.shard_size);
        try std.testing.expectEqual(sharded.metadata.shard_counts.data, meta.shard_counts.data);
        try std.testing.expectEqual(sharded.metadata.shard_counts.parity, meta.shard_counts.parity);

        try std.testing.expectEqual(sharded.data.shards.len, rec.shards.len);
        for (rec.shards, 0..) |s, idx| {
            try std.testing.expectEqual(idx, s.idx);
            const disk_bytes = try read_file_exact(io, alloc, s.uri);
            defer alloc.free(disk_bytes);
            try std.testing.expectEqualSlices(u8, sharded.data.shards[idx], disk_bytes);
        }
    }
}

test "ShardStore stores and retrieves empty original file end-to-end" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile(io, "empty.bin", .{});
        f.close(io);
    }

    const file_path = try temp_file_path(io, alloc, &tmp, "empty.bin");
    defer alloc.free(file_path);

    const shard_counts: shard.ShardCounts = .{ .data = 4, .parity = 2 };
    var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(0, shard_counts));
    defer sharded.deinit(alloc);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const uploaded: [6]bool = @splat(false);
    try std.testing.expect(try store.store_file(io, &sharded, &uploaded));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const rec = (try store.get_file_shards(arena.allocator(), sharded.metadata.hash, true)).?;

    const meta = rec.metadata.?;
    try std.testing.expectEqual(@as(u64, 0), meta.original_size);
    try std.testing.expectEqual(sharded.metadata.shard_size, meta.shard_size);
    try std.testing.expectEqual(@as(usize, 6), rec.shards.len);

    var disk_shards: [6][]u8 = undefined;
    var loaded: usize = 0;
    defer for (disk_shards[0..loaded]) |buf| alloc.free(buf);

    for (rec.shards, 0..) |s, idx| {
        disk_shards[idx] = try read_file_exact(io, alloc, s.uri);
        loaded += 1;
        try std.testing.expectEqualSlices(u8, sharded.data.shards[idx], disk_shards[idx]);
    }

    const data_received = [_]?[]const u8{ disk_shards[0], null, disk_shards[2], null };
    const parity_received = [_]?[]const u8{ disk_shards[4], disk_shards[5] };
    const recovered = try shard.reconstruct(
        alloc,
        &data_received,
        &parity_received,
        0,
        @intCast(meta.shard_size),
        meta.shard_counts,
        meta.key,
        meta.hash,
    );
    defer alloc.free(recovered);
    try std.testing.expectEqual(@as(usize, 0), recovered.len);
}

test "ShardStore handles hashes and keys with embedded null bytes" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    // Two distinct hashes that share the exact same prefix before an interior 0x00 byte.
    var hash_a: [shard.HASH_LENGTH]u8 = @splat(0x00);
    hash_a[0] = 0x00;
    hash_a[1] = 0x41;
    hash_a[2] = 0x00;
    hash_a[3] = 0x11;
    hash_a[shard.HASH_LENGTH - 1] = 0x00;

    var hash_b = hash_a;
    hash_b[3] = 0x22;

    var key_a: [shard.KEY_LENGTH]u8 = @splat(0x00);
    key_a[0] = 0x00;
    key_a[4] = 0x7f;
    key_a[16] = 0x00;
    key_a[shard.KEY_LENGTH - 1] = 0xee;

    var key_b = key_a;
    key_b[shard.KEY_LENGTH - 1] = 0xdd;

    const file_a: shard.ShardedFile = .{
        .metadata = .{
            .file_uri = .{ .scheme = "" },
            .key = key_a,
            .hash = hash_a,
            .original_size = 100,
            .shard_size = 50,
            .shard_counts = .{ .data = 2, .parity = 1 },
        },
        .data = .{ .storage = &.{}, .shards = &.{} },
    };
    const file_b: shard.ShardedFile = .{
        .metadata = .{
            .file_uri = .{ .scheme = "" },
            .key = key_b,
            .hash = hash_b,
            .original_size = 200,
            .shard_size = 100,
            .shard_counts = .{ .data = 2, .parity = 1 },
        },
        .data = .{ .storage = &.{}, .shards = &.{} },
    };

    try std.testing.expect(try store.store_file(io, &file_a, &.{}));
    try store.store_shard(hash_a, 0, try std.Uri.parse("file:/shards/null_a"), true, false);
    try std.testing.expect(try store.store_file(io, &file_b, &.{}));
    try store.store_shard(hash_b, 0, try std.Uri.parse("file:/shards/null_b"), true, true);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();

    const rec_a = (try store.get_file_shards(arena.allocator(), hash_a, true)).?;
    try std.testing.expectEqualSlices(u8, &hash_a, &rec_a.metadata.?.hash);
    try std.testing.expectEqualSlices(u8, &key_a, &rec_a.metadata.?.key);
    try expect_uri_equal(alloc, "file:/shards/null_a", rec_a.shards[0].uri);

    const rec_b = (try store.get_file_shards(arena.allocator(), hash_b, true)).?;
    try std.testing.expectEqualSlices(u8, &hash_b, &rec_b.metadata.?.hash);
    try std.testing.expectEqualSlices(u8, &key_b, &rec_b.metadata.?.key);
    try expect_uri_equal(alloc, "file:/shards/null_b", rec_b.shards[0].uri);
}

test "ShardStore handles boundary metadata sizes and special-character URIs" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const max_i64_u64: u64 = std.math.maxInt(i64);
    const file = make_sharded_file(
        0x48,
        0x58,
        "/boundary.bin",
        max_i64_u64,
        max_i64_u64 - 1,
        std.math.maxInt(u32),
        std.math.maxInt(u32) - 1,
    );

    try std.testing.expect(try store.store_file(io, &file, &.{}));

    const special_uris = [_]struct {
        uri: std.Uri,
        expected_path: []const u8,
    }{
        .{
            .uri = .{
                .scheme = "peer",
                .user = .{ .raw = "alice" },
                .password = .{ .raw = "s3cr3t" },
                .host = .{ .raw = "node-0.ts.net" },
                .port = 9443,
                .path = .{ .raw = "/shards/full" },
                .query = .{ .raw = "v=2" },
                .fragment = .{ .raw = "part0" },
            },
            .expected_path = "/shards/full",
        },
        .{
            .uri = .{
                .scheme = "peer",
                .host = .{ .raw = "node-1" },
                .path = .{ .raw = "/path with spaces/日本語_shard" },
            },
            .expected_path = "/path with spaces/日本語_shard",
        },
        .{
            .uri = .{
                .scheme = "peer",
                .host = .{ .raw = "node-2" },
                .path = .{ .raw = "/it's a shard; DROP TABLE files;--" },
            },
            .expected_path = "/it's a shard; DROP TABLE files;--",
        },
    };
    for (special_uris, 0..) |item, idx| {
        try store.store_shard(file.metadata.hash, idx, item.uri, true, idx % 2 == 0);
    }

    // Invalid URI scheme is rejected before writing to SQLite.
    try std.testing.expectError(
        error.UnexpectedCharacter,
        store.store_shard(file.metadata.hash, 99, .{ .scheme = "" }, true, false),
    );

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const rec = (try store.get_file_shards(arena.allocator(), file.metadata.hash, true)).?;

    const meta = rec.metadata.?;
    try std.testing.expectEqual(max_i64_u64, meta.original_size);
    try std.testing.expectEqual(max_i64_u64 - 1, meta.shard_size);
    try std.testing.expectEqual(@as(u32, std.math.maxInt(u32)), meta.shard_counts.data);
    try std.testing.expectEqual(@as(u32, std.math.maxInt(u32) - 1), meta.shard_counts.parity);

    try std.testing.expectEqual(special_uris.len, rec.shards.len);
    for (special_uris, rec.shards) |expected, actual| {
        try std.testing.expectEqualStrings(expected.uri.scheme, actual.uri.scheme);
        var path_buf: [512]u8 = undefined;
        try std.testing.expectEqualStrings(expected.expected_path, try actual.uri.path.toRaw(&path_buf));
    }

    // Verify all parsed components of the full URI round-tripped cleanly.
    const full = rec.shards[0].uri;
    try std.testing.expectEqualStrings("alice", full.user.?.percent_encoded);
    try std.testing.expectEqualStrings("s3cr3t", full.password.?.percent_encoded);
    try std.testing.expectEqualStrings("node-0.ts.net", full.host.?.percent_encoded);
    try std.testing.expectEqual(@as(?u16, 9443), full.port);
    try std.testing.expectEqualStrings("v=2", full.query.?.percent_encoded);
    try std.testing.expectEqualStrings("part0", full.fragment.?.percent_encoded);
}

fn check_get_file_shards_missing_oom(
    alloc: std.mem.Allocator,
    store: *ShardStore,
    file_hash: [shard.HASH_LENGTH]u8,
) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const record = try store.get_file_shards(arena.allocator(), file_hash, true);
    try std.testing.expectEqual(@as(?ShardRecords, null), record);
}

test "ShardStore.get_file_shards OOM handling for missing and zero-shard files" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const missing_hash: [shard.HASH_LENGTH]u8 = @splat(0xfe);
    try std.testing.checkAllAllocationFailures(
        alloc,
        check_get_file_shards_missing_oom,
        .{ &store, missing_hash },
    );

    const empty_shards_file = make_sharded_file(0x49, 0x59, "/oom_zero.bin", 64, 32, 2, 1);
    try std.testing.expect(try store.store_file(io, &empty_shards_file, &.{}));

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_get_file_shards_oom,
        .{ &store, empty_shards_file.metadata.hash, true, @as(usize, 0) },
    );

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_get_file_shards_oom,
        .{ &store, missing_hash, false, @as(usize, 0) },
    );
}

fn verify_store_and_reconstruct_file(
    io: std.Io,
    alloc: std.mem.Allocator,
    tmp: *std.testing.TmpDir,
    store: *ShardStore,
    filename: []const u8,
    payload: []const u8,
    data_count: u32,
    parity_count: u32,
) ![shard.HASH_LENGTH]u8 {
    {
        const f = try tmp.dir.createFile(io, filename, .{});
        defer f.close(io);
        if (payload.len > 0) {
            try f.writePositionalAll(io, payload, 0);
        }
    }

    const file_path = try temp_file_path(io, alloc, tmp, filename);
    defer alloc.free(file_path);

    const shard_counts: shard.ShardCounts = .{
        .data = data_count,
        .parity = parity_count,
    };
    var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(payload.len, shard_counts));
    defer sharded.deinit(alloc);

    const uploaded = try alloc.alloc(bool, sharded.data.shards.len);
    defer alloc.free(uploaded);
    for (uploaded, 0..) |*flag, idx| flag.* = idx % 2 == 0;

    try std.testing.expect(try store.store_file(io, &sharded, uploaded));

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const record = (try store.get_file_shards(arena.allocator(), sharded.metadata.hash, true)).?;

    const meta = record.metadata.?;
    try std.testing.expectEqualSlices(u8, &sharded.metadata.hash, &meta.hash);
    try std.testing.expectEqualSlices(u8, &sharded.metadata.key, &meta.key);
    try std.testing.expectEqual(@as(u64, payload.len), meta.original_size);
    try std.testing.expectEqual(sharded.metadata.shard_size, meta.shard_size);
    try std.testing.expectEqual(data_count, meta.shard_counts.data);
    try std.testing.expectEqual(parity_count, meta.shard_counts.parity);

    const total_shards: usize = data_count + parity_count;
    try std.testing.expectEqual(total_shards, record.shards.len);
    for (record.shards, uploaded) |s, exp_uploaded| {
        try std.testing.expectEqual(exp_uploaded, s.uploaded);
    }

    const disk_shards = try alloc.alloc([]u8, total_shards);
    var loaded: usize = 0;
    defer {
        for (disk_shards[0..loaded]) |buf| alloc.free(buf);
        alloc.free(disk_shards);
    }

    for (record.shards, 0..) |s, idx| {
        try std.testing.expectEqual(idx, s.idx);
        disk_shards[idx] = try read_file_exact(io, alloc, s.uri);
        loaded += 1;
        try std.testing.expectEqualSlices(u8, sharded.data.shards[idx], disk_shards[idx]);
    }

    const data_received = try alloc.alloc(?[]const u8, data_count);
    defer alloc.free(data_received);
    const parity_received = try alloc.alloc(?[]const u8, parity_count);
    defer alloc.free(parity_received);

    // 1) Reconstruct using all data shards.
    for (0..data_count) |i| data_received[i] = disk_shards[i];
    for (0..parity_count) |i| parity_received[i] = null;

    const recovered_direct = try shard.reconstruct(
        alloc,
        data_received,
        parity_received,
        @intCast(meta.original_size),
        @intCast(meta.shard_size),
        meta.shard_counts,
        meta.key,
        meta.hash,
    );
    defer alloc.free(recovered_direct);
    try std.testing.expectEqualSlices(u8, payload, recovered_direct);

    // 2) Drop up to `min(data_count, parity_count)` data shards and reconstruct via parity.
    const drop_count = @min(data_count, parity_count);
    for (0..data_count) |i| {
        data_received[i] = if (i < drop_count) null else disk_shards[i];
    }
    for (0..parity_count) |i| {
        parity_received[i] = disk_shards[data_count + i];
    }

    const recovered_parity = try shard.reconstruct(
        alloc,
        data_received,
        parity_received,
        @intCast(meta.original_size),
        @intCast(meta.shard_size),
        meta.shard_counts,
        meta.key,
        meta.hash,
    );
    defer alloc.free(recovered_parity);
    try std.testing.expectEqualSlices(u8, payload, recovered_parity);

    return sharded.metadata.hash;
}

test "ShardStore stores and reconstructs text-based file types (.txt, .json, .csv, .xml, .md)" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    const cases = [_]struct {
        name: []const u8,
        payload: []const u8,
    }{
        .{
            .name = "notes.txt",
            .payload = "Hello Tailstore!\r\nUTF-8 test: café, naïve, 日本語, 🚀✨\nLine 3 with tabs:\tvalue\n",
        },
        .{
            .name = "config.json",
            .payload =
                \\{"name":"tailstore","version":1,"enabled":true,"empty":null,"peers":["node-a","node-b"],"meta":{"ratio":0.75,"escaped":"a\"b\\c\n"}}
            ,
        },
        .{
            .name = "metrics.csv",
            .payload = "id,name,notes,bytes\n1,\"alpha, beta\",\"line1\nline2\",4096\n2,gamma,\"quoted \"\"text\"\"\",8192\n",
        },
        .{
            .name = "manifest.xml",
            .payload = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<manifest version=\"2\"><entry id=\"1\"><![CDATA[<raw>&data</raw>]]></entry></manifest>\n",
        },
        .{
            .name = "README.md",
            .payload = "# Tailstore\n\n- Distributed erasure-coded storage\n- Supports arbitrary file types\n\n```zig\nconst x: u32 = 42;\n```\n",
        },
    };

    for (cases) |c| {
        _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, c.name, c.payload, 4, 2);
    }
}

test "ShardStore stores and reconstructs binary media and document file types (.png, .jpg, .pdf, .wav)" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    // Valid 1x1 transparent PNG.
    const png_bytes = [_]u8{
        0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
        0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
        0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
        0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41,
        0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
        0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00,
        0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
        0x42, 0x60, 0x82,
    };

    // JFIF JPEG header + binary entropy payload (including 0x00 / 0xFF sequences) + EOI marker.
    const jpg_bytes = [_]u8{
        0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46,
        0x49, 0x46, 0x00, 0x01, 0x01, 0x00, 0x00, 0x01,
        0x00, 0x01, 0x00, 0x00, 0xff, 0xdb, 0x00, 0x08,
        0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70,
        0xff, 0xda, 0x00, 0x04, 0x00, 0x00, 0xde, 0xad,
        0xbe, 0xef, 0x00, 0xff, 0x00, 0xaa, 0x55, 0xff,
        0xd9,
    };

    // Minimal valid PDF document.
    const pdf_bytes =
        "%PDF-1.4\n" ++
        "1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n" ++
        "2 0 obj\n<< /Type /Pages /Kids [] /Count 0 >>\nendobj\n" ++
        "xref\n0 3\n0000000000 65535 f \n" ++
        "trailer\n<< /Size 3 /Root 1 0 R >>\nstartxref\n110\n%%EOF\n";

    // Valid RIFF/WAVE header + 16-bit PCM mono samples.
    const wav_bytes = [_]u8{
        'R',  'I',  'F',  'F',  0x2c, 0x00, 0x00, 0x00,
        'W',  'A',  'V',  'E',  'f',  'm',  't',  ' ',
        0x10, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00,
        0x44, 0xac, 0x00, 0x00, 0x88, 0x58, 0x01, 0x00,
        0x02, 0x00, 0x10, 0x00, 'd',  'a',  't',  'a',
        0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x7f,
        0x00, 0x80, 0x34, 0x12,
    };

    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "pixel.png", &png_bytes, 4, 2);
    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "photo.jpg", &jpg_bytes, 3, 2);
    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "report.pdf", pdf_bytes, 4, 2);
    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "tone.wav", &wav_bytes, 5, 2);
}

test "ShardStore stores and reconstructs archive, compressed, and special-named files (.zip, .tar.gz, .env, Makefile)" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    // Minimal valid empty ZIP archive (End of Central Directory record).
    const zip_bytes = [_]u8{
        0x50, 0x4b, 0x05, 0x06, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    };

    // Valid GZIP stream (empty deflate block + CRC32 + ISIZE).
    const targz_bytes = [_]u8{
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x03, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
    };

    const env_bytes = "TAILSTORE_DATA_DIR=/var/lib/tailstore\nTAILSTORE_PORT=8080\n";
    const makefile_bytes = "all:\n\tzig build\n\ntest:\n\tzig build test\n";

    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "bundle.zip", &zip_bytes, 4, 2);
    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "backup.tar.gz", &targz_bytes, 4, 2);
    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, ".env", env_bytes, 3, 1);
    _ = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "Makefile", makefile_bytes, 4, 2);
}

test "ShardStore persists and isolates mixed file types including larger non-aligned media across restart" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    // Deterministic 25,003-byte payload (prime size to exercise non-aligned shard padding)
    // with an MP4 ftyp box prefix followed by full 0x00..0xFF byte range.
    const mp4_payload = try alloc.alloc(u8, 25003);
    defer alloc.free(mp4_payload);
    const mp4_header = [_]u8{
        0x00, 0x00, 0x00, 0x18, 'f', 't', 'y', 'p',
        'i',  's',  'o',  'm',  0x00, 0x00, 0x02, 0x00,
        'i',  's',  'o',  'm',  'i',  's',  'o',  '2',
    };
    @memcpy(mp4_payload[0..mp4_header.len], &mp4_header);
    for (mp4_payload[mp4_header.len..], 0..) |*b, i| {
        b.* = @truncate((i *% 131) +% 17);
    }

    const txt_payload = "Release notes for v1.0\nEverything works across restarts.\n";
    const json_payload = "{\"type\":\"persistence_check\",\"items\":[1,2,3]}";

    var mp4_hash: [shard.HASH_LENGTH]u8 = undefined;
    var txt_hash: [shard.HASH_LENGTH]u8 = undefined;
    var json_hash: [shard.HASH_LENGTH]u8 = undefined;

    {
        var store = try ShardStore.init(io, alloc, data_dir);
        defer store.deinit(alloc);

        mp4_hash = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "clip.mp4", mp4_payload, 6, 3);
        txt_hash = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "notes.txt", txt_payload, 4, 2);
        json_hash = try verify_store_and_reconstruct_file(io, alloc, &tmp, &store, "state.json", json_payload, 4, 2);
    }

    // Reopen store and verify all file types remain intact and reconstructible,
    // and deleting one file type does not disturb the others.
    {
        var reopened = try ShardStore.init(io, alloc, data_dir);
        defer reopened.deinit(alloc);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();

        try reopened.delete_file(txt_hash);
        try std.testing.expectEqual(@as(?ShardRecords, null), try reopened.get_file_shards(arena.allocator(), txt_hash, true));

        const remaining = [_]struct {
            hash: [shard.HASH_LENGTH]u8,
            expected: []const u8,
        }{
            .{ .hash = mp4_hash, .expected = mp4_payload },
            .{ .hash = json_hash, .expected = json_payload },
        };

        for (remaining) |item| {
            defer _ = arena.reset(.retain_capacity);
            const rec = (try reopened.get_file_shards(arena.allocator(), item.hash, true)).?;

            const meta = rec.metadata.?;
            const data_count = meta.shard_counts.data;
            const parity_count = meta.shard_counts.parity;
            try std.testing.expectEqual(@as(usize, data_count + parity_count), rec.shards.len);

            const disk_shards = try alloc.alloc([]u8, rec.shards.len);
            var loaded: usize = 0;
            defer {
                for (disk_shards[0..loaded]) |buf| alloc.free(buf);
                alloc.free(disk_shards);
            }
            for (rec.shards, 0..) |s, idx| {
                disk_shards[idx] = try read_file_exact(io, alloc, s.uri);
                loaded += 1;
            }

            const data_received = try alloc.alloc(?[]const u8, data_count);
            defer alloc.free(data_received);
            const parity_received = try alloc.alloc(?[]const u8, parity_count);
            defer alloc.free(parity_received);

            const drop_count = @min(data_count, parity_count);
            for (0..data_count) |i| {
                data_received[i] = if (i < drop_count) null else disk_shards[i];
            }
            for (0..parity_count) |i| {
                parity_received[i] = disk_shards[data_count + i];
            }

            const recovered = try shard.reconstruct(
                alloc,
                data_received,
                parity_received,
                @intCast(meta.original_size),
                @intCast(meta.shard_size),
                meta.shard_counts,
                meta.key,
                meta.hash,
            );
            defer alloc.free(recovered);
            try std.testing.expectEqualSlices(u8, item.expected, recovered);
        }
    }
}

const LARGE_CHUNK_SIZE = 1024 * 1024; // 1 MiB
const LARGE_BLOCK_SIZE = 4096; // 4 KiB

fn fill_large_pattern_chunk(
    buf: []u8,
    base_block: *const [LARGE_BLOCK_SIZE]u8,
    global_offset: u64,
    header: []const u8,
) void {
    var pos: usize = 0;
    while (pos < buf.len) {
        const block_len = @min(LARGE_BLOCK_SIZE, buf.len - pos);
        @memcpy(buf[pos .. pos + block_len], base_block[0..block_len]);
        if (block_len >= @sizeOf(u64)) {
            std.mem.writeInt(u64, buf[pos..][0..8], global_offset + pos, .little);
        }
        pos += block_len;
    }
    if (global_offset == 0 and header.len > 0) {
        const copy_len = @min(header.len, buf.len);
        @memcpy(buf[0..copy_len], header[0..copy_len]);
    }
}

fn init_large_base_block(seed: u8) [LARGE_BLOCK_SIZE]u8 {
    var block: [LARGE_BLOCK_SIZE]u8 = undefined;
    for (&block, 0..) |*b, i| {
        b.* = @truncate((i *% 73) +% seed);
    }
    return block;
}

fn write_large_patterned_file(
    io: std.Io,
    alloc: std.mem.Allocator,
    tmp: *std.testing.TmpDir,
    filename: []const u8,
    total_size: usize,
    seed: u8,
    header: []const u8,
) !void {
    const base_block = init_large_base_block(seed);
    const chunk = try alloc.alloc(u8, LARGE_CHUNK_SIZE);
    defer alloc.free(chunk);

    const f = try tmp.dir.createFile(io, filename, .{});
    defer f.close(io);

    var offset: usize = 0;
    while (offset < total_size) {
        const len = @min(LARGE_CHUNK_SIZE, total_size - offset);
        fill_large_pattern_chunk(chunk[0..len], &base_block, offset, header);
        try f.writePositionalAll(io, chunk[0..len], offset);
        offset += len;
    }
}

fn expect_large_patterned_bytes(
    alloc: std.mem.Allocator,
    actual: []const u8,
    expected_size: usize,
    seed: u8,
    header: []const u8,
) !void {
    try std.testing.expectEqual(expected_size, actual.len);

    const base_block = init_large_base_block(seed);
    const expected_chunk = try alloc.alloc(u8, LARGE_CHUNK_SIZE);
    defer alloc.free(expected_chunk);

    var offset: usize = 0;
    while (offset < expected_size) {
        const len = @min(LARGE_CHUNK_SIZE, expected_size - offset);
        fill_large_pattern_chunk(expected_chunk[0..len], &base_block, offset, header);
        try std.testing.expectEqualSlices(u8, expected_chunk[0..len], actual[offset .. offset + len]);
        offset += len;
    }
}

test "ShardStore stores and reconstructs a large (~200 MiB) non-aligned video file (.mp4)" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const file_size: usize = 200 * 1024 * 1024 + 137;
    const seed: u8 = 0x3a;
    const mp4_header = [_]u8{
        0x00, 0x00, 0x00, 0x18, 'f', 't', 'y', 'p',
        'i',  's',  'o',  'm',  0x00, 0x00, 0x02, 0x00,
        'i',  's',  'o',  'm',  'i',  's',  'o',  '2',
    };

    try write_large_patterned_file(io, alloc, &tmp, "recording.mp4", file_size, seed, &mp4_header);

    const file_path = try temp_file_path(io, alloc, &tmp, "recording.mp4");
    defer alloc.free(file_path);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, alloc, data_dir);
    defer store.deinit(alloc);

    var file_hash: [shard.HASH_LENGTH]u8 = undefined;
    var expected_shard_size: u64 = 0;
    {
        const shard_counts: shard.ShardCounts = .{ .data = 4, .parity = 2 };
        var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(file_size, shard_counts));
        defer sharded.deinit(alloc);

        file_hash = sharded.metadata.hash;
        expected_shard_size = sharded.metadata.shard_size;
        const uploaded: [6]bool = @splat(false);
        try std.testing.expect(try store.store_file(io, &sharded, &uploaded));
    }

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const record = (try store.get_file_shards(arena.allocator(), file_hash, true)).?;

    const meta = record.metadata.?;
    try std.testing.expectEqual(@as(u64, file_size), meta.original_size);
    try std.testing.expectEqual(expected_shard_size, meta.shard_size);
    try std.testing.expectEqual(@as(usize, 6), record.shards.len);

    // Load only the 4 shards needed for parity recovery (drop data shards 0 and 2).
    const shard_1 = try read_file_exact(io, alloc, record.shards[1].uri);
    defer alloc.free(shard_1);
    const shard_3 = try read_file_exact(io, alloc, record.shards[3].uri);
    defer alloc.free(shard_3);
    const shard_4 = try read_file_exact(io, alloc, record.shards[4].uri);
    defer alloc.free(shard_4);
    const shard_5 = try read_file_exact(io, alloc, record.shards[5].uri);
    defer alloc.free(shard_5);

    const data_received = [_]?[]const u8{ null, shard_1, null, shard_3 };
    const parity_received = [_]?[]const u8{ shard_4, shard_5 };

    const recovered = try shard.reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(meta.original_size),
        @intCast(meta.shard_size),
        meta.shard_counts,
        meta.key,
        meta.hash,
    );
    defer alloc.free(recovered);

    try expect_large_patterned_bytes(alloc, recovered, file_size, seed, &mp4_header);
}

test "ShardStore persists and reconstructs a large (~300 MiB) archive (.tar.gz) across restart" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const file_size: usize = 300 * 1024 * 1024 + 4099;
    const seed: u8 = 0x7c;
    const gzip_header = [_]u8{
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x03,
    };

    try write_large_patterned_file(io, alloc, &tmp, "backup.tar.gz", file_size, seed, &gzip_header);

    const file_path = try temp_file_path(io, alloc, &tmp, "backup.tar.gz");
    defer alloc.free(file_path);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var file_hash: [shard.HASH_LENGTH]u8 = undefined;
    var expected_shard_size: u64 = 0;

    {
        var store = try ShardStore.init(io, alloc, data_dir);
        defer store.deinit(alloc);

        const shard_counts: shard.ShardCounts = .{ .data = 6, .parity = 2 };
        var sharded = try shard.ShardedFile.init(io, alloc, file_path, shard_counts, test_shard_size(file_size, shard_counts));
        defer sharded.deinit(alloc);

        file_hash = sharded.metadata.hash;
        expected_shard_size = sharded.metadata.shard_size;
        const uploaded: [8]bool = @splat(false);
        try std.testing.expect(try store.store_file(io, &sharded, &uploaded));
    }

    // Reopen store and verify metadata, on-disk shards, parity recovery, and deletion.
    {
        var reopened = try ShardStore.init(io, alloc, data_dir);
        defer reopened.deinit(alloc);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const record = (try reopened.get_file_shards(arena.allocator(), file_hash, true)).?;

        const meta = record.metadata.?;
        try std.testing.expectEqual(@as(u64, file_size), meta.original_size);
        try std.testing.expectEqual(expected_shard_size, meta.shard_size);
        try std.testing.expectEqual(@as(u32, 6), meta.shard_counts.data);
        try std.testing.expectEqual(@as(u32, 2), meta.shard_counts.parity);
        try std.testing.expectEqual(@as(usize, 8), record.shards.len);

        // Drop data shards 1 and 5 and recover using remaining 4 data + 2 parity shards.
        const s0 = try read_file_exact(io, alloc, record.shards[0].uri);
        defer alloc.free(s0);
        const s2 = try read_file_exact(io, alloc, record.shards[2].uri);
        defer alloc.free(s2);
        const s3 = try read_file_exact(io, alloc, record.shards[3].uri);
        defer alloc.free(s3);
        const s4 = try read_file_exact(io, alloc, record.shards[4].uri);
        defer alloc.free(s4);
        const p0 = try read_file_exact(io, alloc, record.shards[6].uri);
        defer alloc.free(p0);
        const p1 = try read_file_exact(io, alloc, record.shards[7].uri);
        defer alloc.free(p1);

        const data_received = [_]?[]const u8{ s0, null, s2, s3, s4, null };
        const parity_received = [_]?[]const u8{ p0, p1 };

        const recovered = try shard.reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(meta.original_size),
            @intCast(meta.shard_size),
            meta.shard_counts,
            meta.key,
            meta.hash,
        );
        defer alloc.free(recovered);

        try expect_large_patterned_bytes(alloc, recovered, file_size, seed, &gzip_header);

        try reopened.delete_file(file_hash);
        try std.testing.expectEqual(@as(?ShardRecords, null), try reopened.get_file_shards(arena.allocator(), file_hash, true));
    }
}
