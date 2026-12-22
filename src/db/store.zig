const std = @import("std");
const sqlite = @import("sqlite");
const shard = @import("shard.zig");

const SHARDS_DIR = "shards";

const FileLoc = enum {
    LOCAL,
    REMOTE,

    pub fn to_string(self: FileLoc) []const u8 {
        return switch (self) {
            .LOCAL => "local",
            .REMOTE => "remote"
        };
    }

    pub fn from_string(s: []const u8) ?FileLoc {
        const map = std.StaticStringMap(FileLoc).initComptime(.{
            .{ "local", .LOCAL },
            .{ "remote", .REMOTE },
        });
        return map.get(s);
    }
};

pub const ShardStore = struct {
    db: sqlite.Db,

    // Recommended writable directories for `db_path`:
    // - Linux:   $XDG_DATA_HOME/<app>/ (fallback: ~/.local/share/<app>/)
    // - Windows: %LOCALAPPDATA%\<app>\
    // - Android: context.getFilesDir() or context.getDatabasePath(...)
    // - iOS:     Application Support/<app>/
    pub fn init(comptime db_path: []const u8) !ShardStore {
        var app_dir = try std.Io.Dir.openDirAbsolute(io, db_path, .{});
        try app_dir.createDir(io, SHARDS_DIR, .default_dir);
        app_dir.close(io);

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
            \\CREATE TABLE IF NOT EXISTS shards (
            \\    file_hash BLOB NOT NULL,
            \\    hash_key BLOB NOT NULL,
            \\    owner_uri_loc TEXT NOT NULL CHECK (owner_uri_loc IN ('remote', 'local')),
            \\    owner_uri TEXT NOT NULL,
            \\    original_size INTEGER NOT NULL,
            \\    shard_index INTEGER NOT NULL,
            \\    shard_size INTEGER NOT NULL,
            \\    data_count INTEGER NOT NULL,
            \\    parity_count INTEGER NOT NULL,
            \\    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
            \\    PRIMARY KEY (hash_key, shard_index)
            \\);
        , .{}, .{});

        return .{ .db = db };
    }

    pub fn deinit(self: *ShardStore) void {
        self.db.deinit();
        // TODO Is this good practice?
        self.* = undefined;
    }

    /// Stores a `ShardedFile` (metadata + all data and parity shards) atomically.
    pub fn store_shard(
        self: *ShardStore,
        sharded: *const shard.ShardedFile,
        loc: FileLoc,
        shard_index: usize,
    ) !bool {
        var committed = false;
        try self.db.exec("SAVEPOINT store_sharded_file;", .{}, .{});
        errdefer if (!committed) {
            self.db.exec("ROLLBACK TO SAVEPOINT store_sharded_file;", .{}, .{}) catch {};
            self.db.exec("RELEASE SAVEPOINT store_sharded_file;", .{}, .{}) catch {};
        };

        try self.db.exec(
            \\INSERT INTO shards (
            \\    file_hash, hash_key,
            \\    owner_uri_loc, owner_uri, original_size,
            \\    shard_index, shard_size,
            \\    data_count, parity_count
            \\) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            \\ON CONFLICT(hash_key, shard_index) DO UPDATE SET
            \\    file_hash = excluded.file_hash,
            \\    owner_uri_loc = excluded.owner_uri_loc,
            \\    owner_uri = excluded.owner_uri,
            \\    original_size = excluded.original_size,
            \\    shard_size = excluded.shard_size,
            \\    data_count = excluded.data_count,
            \\    parity_count = excluded.parity_count;
        ,
            .{},
            .{
                sqlite.Blob{ .data = &sharded_file.file_hash },
                sqlite.Blob{ .data = &sharded_file.key },
                loc.to_string(),
                sharded_file.file_path,
                sharded_file.original_size,
                shard_index,
                sharded_file.shard_size,
                sharded_file.shard_counts.data,
                sharded_file.shard_counts.parity,
            },
        );

        try self.db.exec("RELEASE SAVEPOINT store_sharded_file;", .{}, .{});
        committed = true;

        return committed;
    }

    /// Lists all locally stored shard indices for `file_hash`, sorted ascending.
    /// Caller owns the returned slice and must free it with `alloc.free`.
    pub fn get_file_shards(
        self: *ShardStore,
        alloc: std.mem.Allocator,
        file_hash: [shard.hash_length]u8,
    ) ![]u32 {
        var stmt = try self.db.prepare(
            \\SELECT *
            \\FROM shards
            \\WHERE file_hash = ?
            \\ORDER BY shard_index ASC;
        );
        defer stmt.deinit();

        return try stmt.all(
            u32,
            alloc,
            .{},
            .{sqlite.Blob{ .data = &file_hash }},
        );
    }

    pub fn delete_file(self: *ShardStore, file_hash: [shard.hash_length]u8) !void {
        try self.db.exec(
            "DELETE FROM shards WHERE file_hash = ?;",
            .{},
            .{sqlite.Blob{ .data = &file_hash }},
        );
    }
};
