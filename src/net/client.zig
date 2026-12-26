const std = @import("std");

const config_mod = @import("../config.zig");
const tailscale = @import("tailscale.zig");
const shard_split = @import("../data/shard_split.zig");
const store = @import("../data/store.zig");
const shard = @import("../data/shard.zig");

pub const ClientError = error{
    NotInitialized,
    HttpError,
};

pub const NodeStatus = struct {
    availability: shard_split.Availability,
    since_online: std.Io.Timestamp,
    total_capacity: u64,
    used_capacity: u64,
};

var node_config: ?config_mod.Config = null;
var ts_node: ?tailscale.Node = null;
var shard_store: ?store.ShardStore = null;

pub fn init(hostname: [:0]const u8) !void {
    ts_node = try tailscale.Node.init(tailscale.Config{
        .hostname = hostname,
    });
}

pub fn up(io: std.Io, alloc: std.mem.Allocator, app_dir: []const u8) !void {
    if (ts_node) |*node| {
        if (try node.connect(io, alloc)) |auth_url| {
            alloc.free(auth_url);
        }
    }

    if (node_config == null) {
        const config_uri = try std.fs.path.join(
            alloc,
            &.{ app_dir, "config.json" },
        );
        defer alloc.free(config_uri);

        node_config = try config_mod.import_from_file(io, alloc, config_uri);
    }

    if (shard_store == null) {
        var app_dir_handle = try std.Io.Dir.openDirAbsolute(io, app_dir, .{});
        defer app_dir_handle.close(io);
        try app_dir_handle.createDirPath(io, "data");

        const data_dir = try std.fs.path.join(
            alloc,
            &.{ app_dir, "data" },
        );
        defer alloc.free(data_dir);

        shard_store = try store.ShardStore.init(io, alloc, data_dir);
    }
}

pub fn close(alloc: std.mem.Allocator) void {
    if (ts_node) |*node| {
        node.deinit();
        ts_node = null;
    }
    node_config = null;
    if (shard_store) |*s| {
        s.deinit(alloc);
        shard_store = null;
    }
}

pub fn upload_file(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    client: *std.http.Client,
    file_uri: []const u8,
) !void {
    const node = &(ts_node orelse return ClientError.NotInitialized);
    const cfg = node_config orelse return ClientError.NotInitialized;
    const s = &(shard_store orelse return ClientError.NotInitialized);

    var arena = std.heap.ArenaAllocator.init(backing_alloc);
    defer arena.deinit();
    const alloc = arena.allocator();

    const peer_uris = try node.find_peers(alloc);

    var nodes_info: std.ArrayList(shard_split.NodeInfo) = .empty;
    for (peer_uris) |uri| {
        const node_status = get_status(alloc, client, uri) catch continue;

        try nodes_info.append(alloc, .{
            .target = .{ .remote = uri },
            .free_bytes = node_status.total_capacity -| node_status.used_capacity,
            .availability = node_status.availability,
        });
    }
    try nodes_info.append(alloc, .{
        .target = .local,
        .free_bytes = cfg.capacity_bytes, // TODO Calculate used bytes from store
        .availability = cfg.availability,
    });

    const file_size: u64 = blk: {
        const file = try std.Io.Dir.openFileAbsolute(io, file_uri, .{});
        defer file.close(io);
        break :blk try file.length(io);
    };

    const shard_distribution = try shard_split.distribute_shards(
        alloc,
        nodes_info.items,
        cfg.fault_tolerance,
        file_size,
        shard_split.Options{},
    );

    const sharded_file = try shard.ShardedFile.init(
        io,
        alloc,
        file_uri,
        shard_distribution.shard_counts,
        shard_distribution.shard_size,
    );

    try s.store_file(&sharded_file.metadata);

    const file_hash = sharded_file.metadata.hash;
    const data_shards = sharded_file.data_shards();
    const parity_shards = sharded_file.parity_shards();

    var data_shard_idx: usize = 0;
    var parity_shard_idx: usize = 0;
    for (shard_distribution.allocations) |allocation| {
        for (0..allocation.data_shards) |_| {
            const shard_idx = data_shard_idx;
            const shard_data = data_shards[data_shard_idx];
            switch (allocation.target) {
                .local => {
                    const shard_fpath = try write_local_shard(io, alloc, s.shards_dpath, file_hash, shard_idx, shard_data);
                    try s.store_shard(file_hash, shard_idx, shard_fpath, true, false);
                },
                .remote => |peer_uri| {
                    const uploaded = upload_shard(client, alloc, .{
                        .file_hash = file_hash,
                        .idx = shard_idx,
                        .data = shard_data,
                    }, peer_uri) catch false;

                    if (uploaded) {
                        try s.store_shard(file_hash, shard_idx, peer_uri, true, false);
                    } else {
                        const shard_fpath = try write_local_shard(io, alloc, s.shards_dpath, file_hash, shard_idx, shard_data);
                        try s.store_shard(file_hash, shard_idx, shard_fpath, true, true);
                    }
                },
            }

            data_shard_idx += 1;
        }

        for (0..allocation.parity_shards) |_| {
            // Pre-sum with data_shards length to get true storage idx
            const shard_idx = data_shards.len + parity_shard_idx;
            const shard_data = parity_shards[parity_shard_idx];
            switch (allocation.target) {
                .local => {
                    const shard_fpath = try write_local_shard(io, alloc, s.shards_dpath, file_hash, shard_idx, shard_data);
                    try s.store_shard(file_hash, shard_idx, shard_fpath, true, false);
                },
                .remote => |peer_uri| {
                    const uploaded = upload_shard(client, alloc, .{
                        .file_hash = file_hash,
                        .idx = shard_idx,
                        .data = shard_data,
                    }, peer_uri) catch false;

                    if (uploaded) {
                        try s.store_shard(file_hash, shard_idx, peer_uri, true, false);
                    } else {
                        const shard_fpath = try write_local_shard(io, alloc, s.shards_dpath, file_hash, shard_idx, shard_data);
                        try s.store_shard(file_hash, shard_idx, shard_fpath, true, true);
                    }
                },
            }

            parity_shard_idx += 1;
        }
    }
}

fn write_local_shard(
    io: std.Io,
    alloc: std.mem.Allocator,
    shards_dpath: []const u8,
    file_hash: [shard.HASH_LENGTH]u8,
    shard_idx: usize,
    data: []const u8,
) ![]u8 {
    const fname = try std.fmt.allocPrint(alloc, "{x}_{d}", .{ &file_hash, shard_idx });
    defer alloc.free(fname);

    const shard_fpath = try std.fs.path.join(alloc, &.{ shards_dpath, fname });
    errdefer alloc.free(shard_fpath);

    const f = try std.Io.Dir.createFileAbsolute(io, shard_fpath, .{});
    defer f.close(io);
    if (data.len > 0) {
        try f.writePositionalAll(io, data, 0);
    }

    return shard_fpath;
}

fn upload_shard(
    client: *std.http.Client,
    alloc: std.mem.Allocator,
    shard_info: shard.ShardInfo,
    peer_uri: []const u8,
) !bool {
    const body = try shard_info.to_bytes(alloc);
    defer alloc.free(body);

    const resp = try client.fetch(.{
        .location = .{
            .uri = .{
                .scheme = "http",
                .host = .{ .raw = peer_uri },
                .path = .{ .raw = "/upload_shard" },
            },
        },
        .method = .POST,
        .payload = body,
    });

    return resp.status == .ok;
}

fn get_status(
    alloc: std.mem.Allocator,
    client: *std.http.Client,
    peer_uri: []const u8,
) !NodeStatus {
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();

    const res = try client.fetch(.{
        .location = .{
            .uri = .{
                .scheme = "http",
                .host = .{ .raw = peer_uri },
                .path = .{ .raw = "/status" },
            },
        },
        .response_writer = &out.writer,
    });

    if (res.status != .ok) return ClientError.HttpError;

    const parsed = try std.json.parseFromSlice(
        NodeStatus,
        alloc,
        out.written(),
        .{ .ignore_unknown_fields = true },
    );
    defer parsed.deinit();

    return parsed.value;
}

// ============================================================================
// Tests
// ============================================================================

test "client: public API compiles and upload_file rejects uninitialized state" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    _ = init;
    _ = up;
    _ = close;

    var http_client: std.http.Client = .{ .allocator = alloc, .io = io };
    defer http_client.deinit();

    try std.testing.expectError(
        ClientError.NotInitialized,
        upload_file(io, alloc, &http_client, "/tmp/nonexistent.bin"),
    );
}

test "client: NodeStatus JSON parsing handles std.Io.Timestamp" {
    const alloc = std.testing.allocator;
    const sample_json =
        \\{
        \\  "availability": "high",
        \\  "since_online": { "nanoseconds": 1700000000000000000 },
        \\  "total_capacity": 1000000,
        \\  "used_capacity": 250000,
        \\  "extra_field": true
        \\}
    ;

    const parsed = try std.json.parseFromSlice(NodeStatus, alloc, sample_json, .{
        .ignore_unknown_fields = true,
    });
    defer parsed.deinit();

    try std.testing.expectEqual(shard_split.Availability.high, parsed.value.availability);
    try std.testing.expectEqual(@as(i96, 1700000000000000000), parsed.value.since_online.nanoseconds);
    try std.testing.expectEqual(@as(u64, 1000000), parsed.value.total_capacity);
    try std.testing.expectEqual(@as(u64, 250000), parsed.value.used_capacity);
}

test "client: write_local_shard writes shard bytes to expected path" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const shards_dpath = dir_buf[0..dir_len];

    const hash: [shard.HASH_LENGTH]u8 = @splat(0xab);
    const payload = "local shard test payload";

    const shard_fpath = try write_local_shard(io, alloc, shards_dpath, hash, 3, payload);
    defer alloc.free(shard_fpath);

    const expected_name = try std.fmt.allocPrint(alloc, "{x}_3", .{&hash});
    defer alloc.free(expected_name);
    try std.testing.expect(std.mem.endsWith(u8, shard_fpath, expected_name));

    const f = try std.Io.Dir.openFileAbsolute(io, shard_fpath, .{});
    defer f.close(io);
    var read_buf: [payload.len]u8 = undefined;
    const n = try f.readPositionalAll(io, &read_buf, 0);
    try std.testing.expectEqual(payload.len, n);
    try std.testing.expectEqualSlices(u8, payload, &read_buf);
}
