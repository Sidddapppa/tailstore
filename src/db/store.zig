const std = @import("std");
const sqlite = @import("sqlite");
const shard = @import("shard.zig");

const SHARDS_DIR_NAME = "shards";
const DB_FILE_NAME = "store.db";

pub const ShardLoc = union(enum) {
    local: usize,
    remote: usize,

    pub fn from_idx(idx: usize) ShardLoc {
        return switch (idx) {
            0 => .{ .local = 0 },
            else => .{ .remote = idx },
        };
    }

    pub fn get_idx(self: ShardLoc) usize {
        return switch (self) {
            inline else => |idx| idx,
        };
    }
};

pub const ShardRecord = struct {
    pub const ShardInfo = struct {
        loc: ShardLoc,
        uri: []const u8,
        data: shard.shard_t,
    };

    metadata: shard.FileMetadata,
    shards: []ShardInfo,

    pub fn deinit(self: *const ShardRecord, alloc: std.mem.Allocator) void {
        for (self.shards) |s| {
            alloc.free(s.uri);
            alloc.free(s.data);
        }
        alloc.free(self.shards);
        alloc.free(self.metadata.file_path);
    }
};

const FileRow = struct {
    file_hash: [shard.HASH_LENGTH]u8,
    hash_key: [shard.KEY_LENGTH]u8,
    original_size: u64,
    shard_size: u64,
    data_count: u32,
    parity_count: u32,
};

const ShardRow = struct {
    shard_idx: usize,
    owner_uri: []const u8,
};

const GET_FILE_METADATA_SQL =
    \\SELECT
    \\    file_hash, hash_key,
    \\    original_size, shard_size,
    \\    data_count, parity_count
    \\FROM files
    \\WHERE file_hash = ?;
;

const GET_FILE_SHARDS_SQL =
    \\SELECT
    \\    shard_idx, owner_uri
    \\FROM shards
    \\WHERE file_hash = ?
    \\ORDER BY shard_idx ASC;
;

pub const ShardStore = struct {
    db: sqlite.Db,
    shards_dpath_buf: [std.fs.max_path_bytes]u8,
    shards_dpath_len: usize,

    pub fn shards_dpath(self: *const ShardStore) []const u8 {
        return self.shards_dpath_buf[0..self.shards_dpath_len];
    }

    // Recommended writable directories for `data_dir`:
    // - Linux:   $XDG_DATA_HOME/<app>/ (fallback: ~/.local/share/<app>/)
    // - Windows: %LOCALAPPDATA%\<app>\
    // - Android: context.getFilesDir() or context.getDatabasePath(...)
    // - iOS:     Application Support/<app>/
    pub fn init(io: std.Io, data_dir: []const u8) !ShardStore {
        var data_dir_handle = try std.Io.Dir.openDirAbsolute(io, data_dir, .{});
        defer data_dir_handle.close(io);
        try data_dir_handle.createDirPath(io, SHARDS_DIR_NAME);

        var shards_dpath_buf: [std.fs.max_path_bytes]u8 = undefined;
        var shards_fba = std.heap.FixedBufferAllocator.init(&shards_dpath_buf);
        const shards_dpath_slice = try std.fs.path.join(
            shards_fba.allocator(),
            &.{ data_dir, SHARDS_DIR_NAME }
        );

        var db_path_buf: [std.fs.max_path_bytes]u8 = undefined;
        var db_fba = std.heap.FixedBufferAllocator.init(&db_path_buf);
        const db_path = try std.fs.path.joinZ(
            db_fba.allocator(),
            &.{ data_dir, DB_FILE_NAME }
        );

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

        // TODO shard_size may be unnecessary to store since the shard
        // will be saved as a file anyway
        try db.exec(
            \\CREATE TABLE IF NOT EXISTS files (
            \\    file_hash BLOB NOT NULL,
            \\    hash_key BLOB NOT NULL,
            \\    original_size INTEGER NOT NULL,
            \\    shard_size INTEGER NOT NULL,
            \\    data_count INTEGER NOT NULL,
            \\    parity_count INTEGER NOT NULL,
            \\    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
            \\    PRIMARY KEY (file_hash)
            \\);
        , .{}, .{});

        try db.exec(
            \\CREATE TABLE IF NOT EXISTS shards (
            \\    file_hash BLOB NOT NULL,
            \\    shard_idx INTEGER NOT NULL,
            \\    owner_uri TEXT NOT NULL,
            \\    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
            \\    PRIMARY KEY (file_hash, shard_idx),
            \\    FOREIGN KEY (file_hash) REFERENCES files(file_hash) ON DELETE CASCADE
            \\);
        , .{}, .{});

        var store: ShardStore = .{
            .db = db,
            .shards_dpath_buf = undefined,
            .shards_dpath_len = shards_dpath_slice.len,
        };
        @memcpy(store.shards_dpath_buf[0..shards_dpath_slice.len], shards_dpath_slice);
        return store;
    }

    pub fn deinit(self: *ShardStore) void {
        self.db.deinit();
        self.* = undefined;
    }

    pub fn store_file(
        self: *ShardStore,
        io: std.Io,
        sharded_file: *const shard.ShardedFile,
    ) !bool {
        var committed = false;
        try self.db.exec("SAVEPOINT store_sharded_file;", .{}, .{});
        errdefer if (!committed) {
            self.db.exec("ROLLBACK TO SAVEPOINT store_sharded_file;", .{}, .{}) catch {};
            self.db.exec("RELEASE SAVEPOINT store_sharded_file;", .{}, .{}) catch {};
        };

        try self.db.exec(
            \\INSERT INTO files (
            \\    file_hash, hash_key,
            \\    original_size, shard_size,
            \\    data_count, parity_count
            \\) VALUES (?, ?, ?, ?, ?, ?)
            \\ON CONFLICT(file_hash) DO UPDATE SET
            \\    hash_key = excluded.hash_key,
            \\    original_size = excluded.original_size,
            \\    shard_size = excluded.shard_size,
            \\    data_count = excluded.data_count,
            \\    parity_count = excluded.parity_count;
        ,
            .{},
            .{
                sqlite.Blob{ .data = &sharded_file.metadata.hash },
                sqlite.Blob{ .data = &sharded_file.metadata.key },
                sharded_file.metadata.original_size,
                sharded_file.metadata.shard_size,
                sharded_file.metadata.shard_counts.data,
                sharded_file.metadata.shard_counts.parity,
            },
        );

        var path_buf: [std.fs.max_path_bytes]u8 = undefined;
        var fname_buf: [shard.HASH_LENGTH * 2 + 1 + 20]u8 = undefined;

        // Relies on index 0 of sharded_file.data.shards to be a data shard
        for (sharded_file.data.shards, 0..) |s, shard_idx| {
            const loc = ShardLoc.from_idx(shard_idx);

            var uri: []const u8 = undefined;

            switch (loc) {
                // TODO Stream shard for .remote
                else => {
                    const fname = try std.fmt.bufPrint(&fname_buf, "{x}_{d}", .{ &sharded_file.metadata.hash, loc.get_idx() });
                    var fba = std.heap.FixedBufferAllocator.init(&path_buf);
                    const shard_fpath = try std.fs.path.join(
                        fba.allocator(),
                        &.{ self.shards_dpath(), fname }
                    );

                    const file = try std.Io.Dir.createFileAbsolute(io, shard_fpath, .{});
                    defer file.close(io);

                    try file.writeStreamingAll(io, s);

                    uri = shard_fpath[0..];
                }
            }

            try self.store_shard(
                sharded_file.metadata.hash,
                ShardLoc.from_idx(shard_idx),
                uri,
            );
        }

        try self.db.exec("RELEASE SAVEPOINT store_sharded_file;", .{}, .{});
        committed = true;

        return committed;
    }

    // Stores a shard's metadata atomically.
    pub fn store_shard(
        self: *ShardStore,
        file_hash: [shard.HASH_LENGTH]u8,
        loc: ShardLoc,
        uri: []const u8,
    ) !void {
        var committed = false;
        try self.db.exec("SAVEPOINT store_shard_sp;", .{}, .{});
        errdefer if (!committed) {
            self.db.exec("ROLLBACK TO SAVEPOINT store_shard_sp;", .{}, .{}) catch {};
            self.db.exec("RELEASE SAVEPOINT store_shard_sp;", .{}, .{}) catch {};
        };

        try self.db.exec(
            \\INSERT INTO shards (
            \\    file_hash, shard_idx, owner_uri
            \\) VALUES (?, ?, ?)
            \\ON CONFLICT(file_hash, shard_idx) DO UPDATE SET
            \\    owner_uri = excluded.owner_uri;
        ,
            .{},
            .{
                sqlite.Blob{ .data = &file_hash },
                loc.get_idx(),
                uri,
            },
        );

        try self.db.exec("RELEASE SAVEPOINT store_shard_sp;", .{}, .{});
        committed = true;
    }

    /// Returns the stored `ShardRecord` (file metadata and all shard entries sorted by
    /// `shard_idx` ascending) for `file_hash`, or `null` if no file record exists for it.
    /// Caller owns the returned record and must call `record.deinit(alloc)`.
    pub fn get_file_shards(
        self: *ShardStore,
        alloc: std.mem.Allocator,
        file_hash: [shard.HASH_LENGTH]u8,
    ) !?ShardRecord {
        // Part 1: Fetch file metadata.
        var file_stmt = try self.db.prepare(GET_FILE_METADATA_SQL);
        defer file_stmt.deinit();

        const file_row = (try file_stmt.one(
            FileRow,
            .{},
            .{sqlite.Blob{ .data = &file_hash }},
        )) orelse return null;

        const metadata: shard.FileMetadata = .{
            .file_path = "",
            .key = file_row.hash_key,
            .hash = file_row.file_hash,
            .original_size = file_row.original_size,
            .shard_size = file_row.shard_size,
            .shard_counts = .{
                .data = file_row.data_count,
                .parity = file_row.parity_count,
            },
        };
        errdefer alloc.free(metadata.file_path);

        // Part 2: Fetch all shard entries for the file.
        var shards_stmt = try self.db.prepare(GET_FILE_SHARDS_SQL);
        defer shards_stmt.deinit();

        var shards: std.ArrayList(ShardRecord.ShardInfo) = .empty;
        errdefer {
            for (shards.items) |s| {
                alloc.free(s.uri);
                alloc.free(s.data);
            }
            shards.deinit(alloc);
        }

        var row_arena = std.heap.ArenaAllocator.init(alloc);
        defer row_arena.deinit();

        var iter = try shards_stmt.iteratorAlloc(ShardRow, alloc, .{sqlite.Blob{ .data = &file_hash }});
        while (try iter.nextAlloc(row_arena.allocator(), .{})) |row| {
            defer _ = row_arena.reset(.retain_capacity);

            const uri = try alloc.dupe(u8, row.owner_uri);
            errdefer alloc.free(uri);

            try shards.append(alloc, .{
                .data = &.{},
                .loc = ShardLoc.from_idx(row.shard_idx),
                .uri = uri,
            });
        }

        return .{
            .metadata = metadata,
            .shards = try shards.toOwnedSlice(alloc),
        };
    }

    pub fn delete_file(self: *ShardStore, file_hash: [shard.HASH_LENGTH]u8) !void {
        try self.db.exec(
            "DELETE FROM files WHERE file_hash = ?;",
            .{},
            .{sqlite.Blob{ .data = &file_hash }},
        );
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
            .file_path = file_path,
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

test "ShardLoc.from_idx and ShardLoc.get_idx" {
    const local_loc = ShardLoc.from_idx(0);
    try std.testing.expectEqual(ShardLoc{ .local = 0 }, local_loc);
    try std.testing.expectEqual(@as(usize, 0), local_loc.get_idx());

    const remote_loc = ShardLoc.from_idx(3);
    try std.testing.expectEqual(ShardLoc{ .remote = 3 }, remote_loc);
    try std.testing.expectEqual(@as(usize, 3), remote_loc.get_idx());
}

test "ShardStore.init creates shards directory, configures pragmas, and enforces schema" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, data_dir);
    defer store.deinit();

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

    // Verify foreign key constraint rejects shards without a matching files row.
    const dummy_hash: [shard.HASH_LENGTH]u8 = @splat(0xaa);
    var bad_fk_stmt = try store.db.prepare(
        \\INSERT INTO shards (file_hash, shard_idx, owner_uri)
        \\VALUES (?, ?, ?);
    );
    defer bad_fk_stmt.deinit();
    try std.testing.expectError(
        error.SQLiteConstraint,
        bad_fk_stmt.exec(.{}, .{
            sqlite.Blob{ .data = &dummy_hash },
            @as(usize, 0),
            "/shards/a_0.shard",
        }),
    );
    // Clear statement error state so zig-sqlite's deinit doesn't log SQLITE_CONSTRAINT on finalize.
    _ = sqlite.c.sqlite3_reset(bad_fk_stmt.dynamic_stmt.stmt);
}

test "ShardStore.init fails when data directory does not exist" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const missing_dir = try temp_file_path(io, alloc, &tmp, "does_not_exist");
    defer alloc.free(missing_dir);

    try std.testing.expectError(error.FileNotFound, ShardStore.init(io, missing_dir));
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

    try std.testing.expectError(error.NotDir, ShardStore.init(io, data_dir));
}

test "ShardStore.store_shard and get_file_shards store, sort, and return full metadata" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, data_dir);
    defer store.deinit();

    const file = make_sharded_file(0x10, 0x20, "/data/photos/trip.jpg", 4096, 1024, 4, 2);

    // Querying before any inserts yields null.
    const empty = try store.get_file_shards(alloc, file.metadata.hash);
    try std.testing.expectEqual(@as(?ShardRecord, null), empty);

    _ = try store.store_file(io, &file);

    // Insert shards intentionally out of order and mix local / remote locations and URIs.
    try store.store_shard(file.metadata.hash, ShardLoc.from_idx(5), "peer-5://shards/trip_5");
    try store.store_shard(file.metadata.hash, ShardLoc.from_idx(1), "peer-1://shards/trip_1");
    try store.store_shard(file.metadata.hash, ShardLoc.from_idx(3), "peer-3://shards/trip_3");
    try store.store_shard(file.metadata.hash, ShardLoc.from_idx(0), "/shards/trip_0");

    const record = (try store.get_file_shards(alloc, file.metadata.hash)).?;
    defer record.deinit(alloc);

    try std.testing.expectEqualSlices(u8, &file.metadata.hash, &record.metadata.hash);
    try std.testing.expectEqualSlices(u8, &file.metadata.key, &record.metadata.key);
    try std.testing.expectEqualStrings("", record.metadata.file_path);
    try std.testing.expectEqual(file.metadata.original_size, record.metadata.original_size);
    try std.testing.expectEqual(file.metadata.shard_size, record.metadata.shard_size);
    try std.testing.expectEqual(file.metadata.shard_counts.data, record.metadata.shard_counts.data);
    try std.testing.expectEqual(file.metadata.shard_counts.parity, record.metadata.shard_counts.parity);

    try std.testing.expectEqual(@as(usize, 4), record.shards.len);

    const expected_locs = [_]ShardLoc{
        .{ .local = 0 },
        .{ .remote = 1 },
        .{ .remote = 3 },
        .{ .remote = 5 },
    };
    const expected_uris = [_][]const u8{
        "/shards/trip_0",
        "peer-1://shards/trip_1",
        "peer-3://shards/trip_3",
        "peer-5://shards/trip_5",
    };

    for (record.shards, expected_locs, expected_uris) |s, loc, uri| {
        try std.testing.expectEqual(loc, s.loc);
        try std.testing.expectEqualStrings(uri, s.uri);
        try std.testing.expectEqual(@as(usize, 0), s.data.len);
    }
}

test "ShardStore.store_shard upserts on (file_hash, shard_idx) conflict" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, data_dir);
    defer store.deinit();

    const initial = make_sharded_file(0x30, 0x40, "/local/v1.bin", 1000, 256, 4, 2);
    _ = try store.store_file(io, &initial);
    try store.store_shard(initial.metadata.hash, ShardLoc.from_idx(2), "/shards/v1_2");

    // Same file_hash (0x30) and shard_idx (2), updated metadata and URI.
    const updated = make_sharded_file(0x30, 0x55, "/local/v2.bin", 2048, 512, 5, 3);
    _ = try store.store_file(io, &updated);
    try store.store_shard(updated.metadata.hash, ShardLoc.from_idx(2), "peer-2://remote/v2_2");

    // Updated row should exist exactly once with all updated columns.
    const rec = (try store.get_file_shards(alloc, updated.metadata.hash)).?;
    defer rec.deinit(alloc);

    try std.testing.expectEqualSlices(u8, &updated.metadata.hash, &rec.metadata.hash);
    try std.testing.expectEqualSlices(u8, &updated.metadata.key, &rec.metadata.key);
    try std.testing.expectEqualStrings("", rec.metadata.file_path);
    try std.testing.expectEqual(@as(u64, 2048), rec.metadata.original_size);
    try std.testing.expectEqual(@as(u64, 512), rec.metadata.shard_size);
    try std.testing.expectEqual(@as(u32, 5), rec.metadata.shard_counts.data);
    try std.testing.expectEqual(@as(u32, 3), rec.metadata.shard_counts.parity);

    try std.testing.expectEqual(@as(usize, 1), rec.shards.len);
    try std.testing.expectEqual(ShardLoc{ .remote = 2 }, rec.shards[0].loc);
    try std.testing.expectEqualStrings("peer-2://remote/v2_2", rec.shards[0].uri);
    try std.testing.expectEqual(@as(usize, 0), rec.shards[0].data.len);
}

test "ShardStore isolates multiple files and delete_file only removes matching file_hash" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, data_dir);
    defer store.deinit();

    const file_a = make_sharded_file(0x01, 0x11, "/files/a.dat", 500, 128, 4, 2);
    const file_b = make_sharded_file(0x02, 0x22, "/files/b.dat", 900, 300, 3, 1);

    _ = try store.store_file(io, &file_a);
    try store.store_shard(file_a.metadata.hash, ShardLoc.from_idx(0), "/shards/a_0");
    try store.store_shard(file_a.metadata.hash, ShardLoc.from_idx(1), "node-a://shards/a_1");
    try store.store_shard(file_a.metadata.hash, ShardLoc.from_idx(4), "node-a://shards/a_4");

    _ = try store.store_file(io, &file_b);
    try store.store_shard(file_b.metadata.hash, ShardLoc.from_idx(0), "/shards/b_0");
    try store.store_shard(file_b.metadata.hash, ShardLoc.from_idx(2), "node-b://shards/b_2");

    // Deleting a non-existent hash is a safe no-op.
    const unknown_hash: [shard.HASH_LENGTH]u8 = @splat(0xff);
    try store.delete_file(unknown_hash);

    // Delete file_a and confirm file_b is unaffected.
    try store.delete_file(file_a.metadata.hash);

    const a_after = try store.get_file_shards(alloc, file_a.metadata.hash);
    try std.testing.expectEqual(@as(?ShardRecord, null), a_after);

    const b_after = (try store.get_file_shards(alloc, file_b.metadata.hash)).?;
    defer b_after.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), b_after.shards.len);
    try std.testing.expectEqual(ShardLoc{ .local = 0 }, b_after.shards[0].loc);
    try std.testing.expectEqualStrings("/shards/b_0", b_after.shards[0].uri);
    try std.testing.expectEqual(ShardLoc{ .remote = 2 }, b_after.shards[1].loc);
    try std.testing.expectEqualStrings("node-b://shards/b_2", b_after.shards[1].uri);

    // Deleting file_a again is idempotent, and re-storing works.
    try store.delete_file(file_a.metadata.hash);
    _ = try store.store_file(io, &file_a);
    try store.store_shard(file_a.metadata.hash, ShardLoc.from_idx(3), "/shards/a_3");

    const a_restored = (try store.get_file_shards(alloc, file_a.metadata.hash)).?;
    defer a_restored.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), a_restored.shards.len);
    try std.testing.expectEqual(ShardLoc{ .remote = 3 }, a_restored.shards[0].loc);
    try std.testing.expectEqualStrings("/shards/a_3", a_restored.shards[0].uri);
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
        var store = try ShardStore.init(io, data_dir);
        defer store.deinit();

        _ = try store.store_file(io, &file);
        try store.store_shard(file.metadata.hash, ShardLoc.from_idx(0), "/shards/archive_0");
        try store.store_shard(file.metadata.hash, ShardLoc.from_idx(3), "peer-1://shards/archive_3");
    }

    // Re-opening must succeed even though shards/ and the DB already exist.
    {
        var reopened = try ShardStore.init(io, data_dir);
        defer reopened.deinit();

        const record = (try reopened.get_file_shards(alloc, file.metadata.hash)).?;
        defer record.deinit(alloc);

        try std.testing.expectEqualStrings("", record.metadata.file_path);
        try std.testing.expectEqual(@as(usize, 2), record.shards.len);
        try std.testing.expectEqual(ShardLoc{ .local = 0 }, record.shards[0].loc);
        try std.testing.expectEqualStrings("/shards/archive_0", record.shards[0].uri);
        try std.testing.expectEqual(ShardLoc{ .remote = 3 }, record.shards[1].loc);
        try std.testing.expectEqualStrings("peer-1://shards/archive_3", record.shards[1].uri);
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

    var sharded = try shard.ShardedFile.init(io, alloc, file_path, .{ .data = 4, .parity = 2 });
    defer sharded.deinit(alloc);

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, data_dir);
    defer store.deinit();

    try std.testing.expect(try store.store_file(io, &sharded));

    const record = (try store.get_file_shards(alloc, sharded.metadata.hash)).?;
    defer record.deinit(alloc);

    try std.testing.expectEqualSlices(u8, &sharded.metadata.hash, &record.metadata.hash);
    try std.testing.expectEqualSlices(u8, &sharded.metadata.key, &record.metadata.key);
    try std.testing.expectEqualStrings("", record.metadata.file_path);
    try std.testing.expectEqual(sharded.metadata.original_size, record.metadata.original_size);
    try std.testing.expectEqual(sharded.metadata.shard_size, record.metadata.shard_size);
    try std.testing.expectEqual(sharded.metadata.shard_counts.data, record.metadata.shard_counts.data);
    try std.testing.expectEqual(sharded.metadata.shard_counts.parity, record.metadata.shard_counts.parity);

    try std.testing.expectEqual(sharded.data.shards.len, record.shards.len);
    for (record.shards, 0..) |s, idx| {
        try std.testing.expectEqual(ShardLoc.from_idx(idx), s.loc);
        try std.testing.expectEqual(@as(usize, 0), s.data.len);
    }

    try store.delete_file(sharded.metadata.hash);
    const after_delete = try store.get_file_shards(alloc, sharded.metadata.hash);
    try std.testing.expectEqual(@as(?ShardRecord, null), after_delete);
}

fn check_get_file_shards_oom(
    alloc: std.mem.Allocator,
    store: *ShardStore,
    file_hash: [shard.HASH_LENGTH]u8,
    expected_count: usize,
) !void {
    const record = (try store.get_file_shards(alloc, file_hash)).?;
    defer record.deinit(alloc);
    try std.testing.expectEqual(expected_count, record.shards.len);
}

test "ShardStore.get_file_shards handles allocation failures without leaking" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const data_dir = try temp_data_dir(io, alloc, &tmp);
    defer alloc.free(data_dir);

    var store = try ShardStore.init(io, data_dir);
    defer store.deinit();

    const file = make_sharded_file(0x90, 0xa0, "/data/oom_test_file.bin", 1024, 256, 4, 2);
    _ = try store.store_file(io, &file);
    for (0..4) |idx| {
        try store.store_shard(file.metadata.hash, ShardLoc.from_idx(idx), "/shards/oom_shard");
    }

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_get_file_shards_oom,
        .{ &store, file.metadata.hash, @as(usize, 4) },
    );
}
