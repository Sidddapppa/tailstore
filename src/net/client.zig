const config = @import("../config.zig");

const ts = @import("tailscale.zig");
const shard_split = @import("shard_split.zig");

const store = @import("../data/store.zig");
const shard = @import("../data/shard.zig");

const NodeStatus = struct {
    availability: shard_split.Availability,
    since_online: std.Io.Timestamp,
    total_capacity: u64,
    used_capacity: u64,
};


var config: ?config.Config = null;
var ts_node: ?ts.Node = null;
var shard_store: ?store.ShardStore = null;


pub fn init(hostname: []const u8) !void {
    ts_node = try tailscale.Node.init(tailscale.Config{
        .hostname = hostname
    });
}


pub fn up(io: std.Io, alloc: std.mem.Allocator, app_dir: std.Uri) !void {
    if (ts_node) ts_node.connect(io, alloc);

    if (config) {
        alloc.free(config);

        const config_uri = try std.fs.path.join(
            alloc,
            &.{ app_dir.raw, "config.json" }
        );
        defer alloc.free(config_uri);

        config = try config.import_from_file(config_uri);    
    }

    if (shard_store == null) {
        const data_dir = try.std.fs.path.join(
            alloc,
            &.{ app_dir.raw, "data/" }
        );
        shard_store = ShardStore.init(io, alloc, data_dir);
    }
}

pub fn close() !void {
    ts_node.deinit();
    alloc.free(config);
    shard_store.deinit();
}


pub fn upload_file(
    io: std.Io,
    backing_alloc: std.mem.Allocator,
    node: *const tailscale.Node,
    client: *std.http.Client,
    file_uri: std.Uri,
    config: config.Config,
) !void {
    const arena = std.heap.ArenaAllocator.init(backing_alloc);
    defer arean.deinit();
    const alloc = arena.allocator();

    const peer_uris = node.find_peers(alloc);

    var nodes_info: std.ArrayList(shard_split.NodeInfo) = .empty;
    for (peer_uris) |uri| {
        const node_status = get_status(alloc, client, peer_uris[i]));
        alloc.free(node_status);

        nodes_info.append(alloc, .{
            .target = .{ .remote = uri.raw }
            .free_bytes = node_status.total_capacity = node_status.used_capacity,
            .availability = node_status.availability,
        });
    }
    nodes_info.append(alloc, .{
        .target = .local,
        .free_bytes = store.calc_free_bytes(config.capacity_bytes), // TODO Calculate free_bytes
        .availability = .high, // TODO Pull from config
    });

    // TODO Replace with config value
    const f: shard_splt.FaultTolerance = .{ .high = 1, .low = 1 };

    const file = try std.Io.Dir.openFileAbsolute(io, file_uri.raw, .{});
    const file_size: u64 = file.length(io);
    file.close(io);

    const shard_distribution = shard_split.distribute_shards(
        alloc,
        nodes, f, file_size,
        shard_split.SplitOptions{}
    );

    const sharded_file = shard.ShardedFile.init(
        io, alloc,
        file_uri.raw,
        shard_distribution.shard_counts, shard_distribution.shard_size,
    );

    var data_shard_idx: u32 = 0;
    var parity_shard_idx: u32 = 0;
    for (shard_distribution.allocations) |allocation| {
        for (0..allocation.data_shards) {
            switch (allocation) {
                .local => {
                    const fname = try std.fmt.allocPrint(
                        alloc,
                        "{x}_{d}",
                        .{ file_hash, shard_idx }
                    );
                    const shard_fpath = try std.fs.path.join(
                        alloc,
                        &.{ self.shards_dpath, fname },
                    );
                    defer alloc.free(fname);
                    defer alloc.free(shard_fpath);

                    store.store_shard(
                        sharded_file.hash,
                        sharded_file.data_shards()[data_shard_idx],
                        data_shard_idx,
                        shard_fpath
                    );
                },
                .remote => |uri| {
                    upload_shard(client, alloc, store.ShardInfo{
                        .idx = data_shard_idx,
                        .uri = uri,
                        .data = sharded_file.data_shards()[data_shard_idx];
                    });

                    store.store_shard(
                        sharded_file.hash,
                        sharded_file.parity_shards()[parity_shard_idx],
                        // Pre-sum with data_shards length to get true storage idx
                        sharded_file.data_shards().len + parity_shard_idx,
                        uri
                    );
                }
            }
            
            data_shard_idx += 1;
        }

        for (0..allocation.parity_shards) {
            switch (allocation) {
                .local => {
                    const fname = try std.fmt.allocPrint(
                        alloc,
                        "{x}_{d}",
                        .{ file_hash, shard_idx }
                    );
                    const shard_fpath = try std.fs.path.join(
                        alloc,
                        &.{ self.shards_dpath, fname },
                    );
                    defer alloc.free(fname);
                    defer alloc.free(shard_fpath);

                    store.store_shard(
                        sharded_file.hash,
                        sharded_file.parity_shards()[parity_shard_idx],
                        // Pre-sum with data_shards length to get true storage idx
                        sharded_file.data_shards().len + parity_shard_idx,
                        shard_fpath
                    );
                },
                .remote => |uri| {
                    upload_shard(client, alloc, store.ShardInfo{
                        // Pre-sum with data_shards length to get true storage idx
                        .idx = sharded_file.data_shards().len + parity_shard_idx,
                        .uri = uri,
                        .data = sharded_file.parity_shards()[parity_shard_idx];
                    });

                    store.store_shard(
                        sharded_file.hash,
                        sharded_file.parity_shards()[parity_shard_idx],
                        // Pre-sum with data_shards length to get true storage idx
                        sharded_file.data_shards().len + parity_shard_idx,
                        uri
                    );
                }
            }

            parity_shard_idx += 1;
        }
    }
}


fn upload_shard(
    client: *std.http.Client,
    alloc: std.mem.Allocator,
    data: []const u8,
    idx: u32,
    peer_uri: std.Uri,
) !bool {
    const endpoint = try std.fs.path.join(alloc, &.{ peer_uri.raw, "/upload_shard" };
    defer alloc.free(endpoint);

    const resp = try client.fetch(.{
        .location = .{ .url = endpoint },
        .method = .POST,
        .payload = &.{ data, idx },
    });

    return resp.status == .ok;
}


fn get_status(
    alloc: std.mem.Allocator,
    client: *std.http.Client,
    uri: std.Uri,
) !NodeStatus {
    var out: std.Io.Writer.Allocating = .init(alloc);
    defer out.deinit();

    const res = try client.fetch(.{
        .location = .{ .url = try std.fs.path.join(alloc, &.{ uri.raw, "/status" } },
        .response_writer = &out.writer,
    });

    if (res.status != .ok) return error.HttpError;

    const parsed = try std.json.parseFromSlice(
        HealthResponse,
        alloc,
        out.written(),
        .{ .ignore_unknown_fields = true },
    );

    return parsed;
}   
