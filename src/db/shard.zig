const std = @import("std");
const leo2 = @import("leopard2");

const KEY_LENGTH = std.crypto.hash.Blake3.key_length;
const HASH_LENGTH = std.crypto.hash.Blake3.digest_length;

pub const ShardError = error{
    InvalidShardCount,
    InsufficientShards,
    InvalidShardSize,
    UnexpectedEof,
    HashMismatch,
    LeopardContextFailed,
    LeopardCodecFailed,
    LeopardEncodeFailed,
    LeopardDecodeFailed,
};

const ShardCounts = struct {
    // Number of original data shards
    // Must be >= 2
    data: u32,
    // Number of extra Reed-Solomon parity shards
    // Must be >= 1
    parity: u32,
};

const ShardLayout = struct {
    storage: []u8,
    shards: [][]u8,
};

// Wrap in a function to force runtime call on an extern library
fn SCRATCH_BUFFER_ALIGNMENT() std.mem.Alignment {
    return std.mem.Alignment.fromByteUnits(leo2.leo2_scratch_alignment());
}

const ScratchBuffer = struct {
    bytes: []u8,

    fn alloc(allocator: std.mem.Allocator, size: usize) error{OutOfMemory}!ScratchBuffer {
        if (size == 0) {
            return .{ .bytes = &.{} };
        }

        const raw = allocator.rawAlloc(
            size,
            SCRATCH_BUFFER_ALIGNMENT(),
            @returnAddress()
        ) orelse return error.OutOfMemory;

        return .{ .bytes = raw[0..size] };
    }

    fn ptr(self: ScratchBuffer) ?*anyopaque {
        if (self.bytes.len == 0) return null;
        return self.bytes.ptr;
    }

    fn free(self: ScratchBuffer, allocator: std.mem.Allocator) void {
        if (self.bytes.len == 0) return;
        allocator.rawFree(self.bytes, SCRATCH_BUFFER_ALIGNMENT(), @returnAddress());
    }
};

pub const ShardedFile = struct {
    // Randomly generated 32-byte key used for the keyed BLAKE3 hash.
    key: [KEY_LENGTH]u8,
    // 32-byte keyed BLAKE3 hash of the original (unpadded) file contents.
    hash: [HASH_LENGTH]u8,
    // Exact original byte length of the file prior to shard padding.
    original_size: u64,
    // Number of data shards (X).
    shard_counts: ShardCounts,
    // Byte length of each shard (all data and parity shards share this size).
    shard_size: usize,
    storage: []u8,
    shards: [][]u8,

    // Generates a random 32-byte key for a file, hashes the file using
    // keyed BLAKE3, splits it into equal-sized data shards,
    // and appends equal-sized Reed-Solomon parity shards.
    pub fn init(
        io: std.Io,
        alloc: std.mem.Allocator,
        file: std.Io.File,
        shard_counts: ShardCounts,
    ) !ShardedFile {
        if (shard_counts.data <= 1) return ShardError.InvalidShardCount;
        if (shard_counts.parity <= 0) return ShardError.InvalidShardCount;

        var codec_ctx: CodecSession = try CodecSession.init(shard_counts);
        defer codec_ctx.deinit();

        const file_size: usize = std.math.cast(usize, try file.length(io)) orelse return ShardError.InvalidShardSize;
        const field = leo2.leo2_codec_field(codec_ctx.codec);
        const shard_size = try computeShardSize(file_size, shard_counts.data, field);

        var key: [KEY_LENGTH]u8 = undefined;
        try io.randomSecure(&key);

        const layout = try allocateShardLayout(alloc, shard_counts, shard_size);
        errdefer {
            alloc.free(layout.storage);
            alloc.free(layout.shards);
        }

        if (file_size > 0) {
            const bytes_read = try file.readPositionalAll(io, layout.storage[0..file_size], 0);
            // TODO Might be a redundant check since file_size comes from an io call anyway
            if (bytes_read != file_size) return ShardError.UnexpectedEof;
        }

        //  0                  file_size              data_region_len                  total_bytes
        // |--- file bytes ---|--- zero padding -----|-------- parity shards ---------|
        // |<------------- data region ------------->|<------- parity region -------->|
        // Wipe the zero padding section to ensure that data region is only hashing the file byte + 0s
        // to avoid re-using stale heap data
        const data_region_len = @as(usize, shard_counts.data) * shard_size;
        @memset(layout.storage[file_size..data_region_len], 0);

        const hash: [HASH_LENGTH]u8 = hashBytes(layout.storage[0..file_size], key);

        try encodeParity(alloc, codec_ctx.codec, shard_counts, shard_size, layout.shards);

        return .{
            .key = key,
            .hash = hash,
            .original_size = file_size,
            .shard_counts = shard_counts,
            .shard_size = shard_size,
            .storage = layout.storage,
            .shards = layout.shards,
        };
    }

    pub fn deinit(self: *ShardedFile, alloc: std.mem.Allocator) void {
        alloc.free(self.shards);
        alloc.free(self.storage);
        self.* = undefined;
    }

    pub fn data_shards(self: *const ShardedFile) []const []u8 {
        return self.shards[0..self.shard_counts.data];
    }

    pub fn parity_shards(self: *const ShardedFile) []const []u8 {
        return self.shards[self.shard_counts.data..];
    }
};

// Reconstructs the original file bytes from data and parity shards
pub fn reconstruct(
    alloc: std.mem.Allocator,
    data_shards: []const ?[]const u8,
    parity_shards: []const ?[]const u8,
    original_size: usize,
    shard_size: usize,
    shard_counts: ShardCounts,
    key: [KEY_LENGTH]u8,
    expected_hash: [HASH_LENGTH]u8,
) ![]u8 {
    if (shard_counts.data == 0) return ShardError.InvalidShardCount;
    if (data_shards.len != shard_counts.data or parity_shards.len != shard_counts.parity) {
        return ShardError.InvalidShardCount;
    }

    var true_data_count: usize = 0;
    for (data_shards) |maybe_shard| {
        if (maybe_shard) |shard| {
            if (shard.len != shard_size) return ShardError.InvalidShardSize;
            true_data_count += 1;
        }
    }

    const output = try alloc.alloc(u8, original_size);
    errdefer alloc.free(output);

    // Compare true count data shards present to expected count
    if (true_data_count == shard_counts.data) {
        assembleOutput(output, data_shards, null, shard_size);
    } else {
        if (shard_counts.parity == 0) return ShardError.InsufficientShards;

        const parity_present = try alloc.alloc(u8, shard_counts.parity);
        defer alloc.free(parity_present);
        const parity_ptrs = try alloc.alloc(?*const anyopaque, shard_counts.parity);
        defer alloc.free(parity_ptrs);

        var true_parity_count: usize = 0;
        for (parity_shards, 0..) |maybe_shard, i| {
            if (maybe_shard) |shard| {
                if (shard.len != shard_size) return ShardError.InvalidShardSize;
                parity_present[i] = 1;
                parity_ptrs[i] = shard.ptr;
                true_parity_count += 1;
            } else {
                parity_present[i] = 0;
                parity_ptrs[i] = null;
            }
        }

        if (true_data_count + true_parity_count < shard_counts.data) {
            return ShardError.InsufficientShards;
        }

        var session = try CodecSession.init(shard_counts);
        defer session.deinit();

        const data_present = try alloc.alloc(u8, shard_counts.data);
        defer alloc.free(data_present);
        const data_ptrs = try alloc.alloc(?*const anyopaque, shard_counts.data);
        defer alloc.free(data_ptrs);
        const restored_ptrs = try alloc.alloc(?*anyopaque, shard_counts.data);
        defer alloc.free(restored_ptrs);

        const missing_count = shard_counts.data - true_data_count;
        const restored_bytes = std.math.mul(
            usize,
            missing_count,
            shard_size
        ) catch return ShardError.InvalidShardSize;
        const restored_storage = try alloc.alloc(u8, restored_bytes);
        defer alloc.free(restored_storage);

        var missing_idx: usize = 0;
        for (data_shards, 0..) |maybe_shard, i| {
            if (maybe_shard) |shard| {
                data_present[i] = 1;
                data_ptrs[i] = shard.ptr;
                restored_ptrs[i] = null;
            } else {
                const dst = restored_storage[missing_idx * shard_size ..][0..shard_size];
                data_present[i] = 0;
                data_ptrs[i] = null;
                restored_ptrs[i] = dst.ptr;
                missing_idx += 1;
            }
        }

        var plan: ?*leo2.leo2_decode_plan = null;
        const plan_rc = leo2.leo2_decode_plan_create(
            session.codec,
            data_present.ptr,
            parity_present.ptr,
            &plan,
        );
        if (plan_rc != leo2.LEO2_SUCCESS) return mapDecodeResult(plan_rc);
        defer leo2.leo2_decode_plan_destroy(plan);

        var scratch_bytes: usize = 0;
        const scratch_rc = leo2.leo2_decode_plan_scratch_size(plan, shard_size, &scratch_bytes);
        if (scratch_rc != leo2.LEO2_SUCCESS) return mapDecodeResult(scratch_rc);

        const scratch = try ScratchBuffer.alloc(alloc, scratch_bytes);
        defer scratch.free(alloc);

        const exec_rc = leo2.leo2_decode_plan_execute(
            plan,
            shard_size,
            data_ptrs.ptr,
            parity_ptrs.ptr,
            restored_ptrs.ptr,
            scratch.ptr(),
            scratch.bytes.len,
        );
        if (exec_rc != leo2.LEO2_SUCCESS) return mapDecodeResult(exec_rc);

        assembleOutput(output, data_shards, restored_storage, shard_size);
    }

    if (!verifyHash(output, key, expected_hash)) {
        return ShardError.HashMismatch;
    }

    return output;
}


// Computes the 32-byte keyed BLAKE3 hash of `data` using `key`.
fn hashBytes(data: []const u8, key: [KEY_LENGTH]u8) [HASH_LENGTH]u8 {
    var out: [HASH_LENGTH]u8 = undefined;
    std.crypto.hash.Blake3.hash(data, &out, .{ .key = key });
    return out;
}

// Constant-time check that `data` hashes to `expected_hash` under `key`.
fn verifyHash(
    data: []const u8,
    key: [KEY_LENGTH]u8,
    expected_hash: [HASH_LENGTH]u8,
) bool {
    const computed = hashBytes(data, key);
    return std.crypto.timing_safe.eql([HASH_LENGTH]u8, computed, expected_hash);
}


const CodecSession = struct {
    context: *leo2.leo2_context,
    codec: *leo2.leo2_codec,

    fn init(shard_counts: ShardCounts) (ShardError || std.mem.Allocator.Error)!CodecSession {
        var ctx_opts = std.mem.zeroes(leo2.leo2_context_options);
        ctx_opts.struct_size = @sizeOf(leo2.leo2_context_options);
        ctx_opts.backend = leo2.LEO2_BACKEND_AUTO;
        // TODO See if threading within the file encoding is worth it
        ctx_opts.thread_count = 1;

        var ctx: ?*leo2.leo2_context = null;
        const ctx_rc = leo2.leo2_context_create(&ctx_opts, &ctx);
        if (ctx_rc != leo2.LEO2_SUCCESS or ctx == null) {
            return if (ctx_rc == leo2.LEO2_OUT_OF_MEMORY)
                error.OutOfMemory
            else
                ShardError.LeopardContextFailed;
        }
        errdefer leo2.leo2_context_destroy(ctx);

        var codec_opts = std.mem.zeroes(leo2.leo2_codec_options);
        codec_opts.struct_size = @sizeOf(leo2.leo2_codec_options);
        codec_opts.shard_layout = leo2.LEO2_SHARD_LAYOUT_NATIVE_V1;

        var codec: ?*leo2.leo2_codec = null;
        const codec_rc = leo2.leo2_codec_create(
            ctx,
            shard_counts.data,
            shard_counts.parity,
            leo2.LEO2_PROFILE_AUTO,
            leo2.LEO2_FIELD_AUTO,
            &codec_opts,
            &codec,
        );
        if (codec_rc != leo2.LEO2_SUCCESS or codec == null) {
            return switch (codec_rc) {
                leo2.LEO2_INVALID_COUNTS => ShardError.InvalidShardCount,
                leo2.LEO2_OUT_OF_MEMORY => error.OutOfMemory,
                else => ShardError.LeopardCodecFailed,
            };
        }

        return .{
            .context = ctx.?,
            .codec = codec.?,
        };
    }

    fn deinit(self: *CodecSession) void {
        leo2.leo2_codec_destroy(self.codec);
        leo2.leo2_context_destroy(self.context);
        self.* = undefined;
    }
};


fn allocateShardLayout(
    alloc: std.mem.Allocator,
    shard_counts: ShardCounts,
    shard_size: usize,
) (ShardError || std.mem.Allocator.Error)!ShardLayout {
    const total_shards = std.math.add(usize, shard_counts.data, shard_counts.parity) catch return ShardError.InvalidShardCount;
    const total_bytes = std.math.mul(usize, total_shards, shard_size) catch return ShardError.InvalidShardSize;

    const storage = try alloc.alloc(u8, total_bytes);
    errdefer alloc.free(storage);

    const shards = try alloc.alloc([]u8, total_shards);
    errdefer alloc.free(shards);

    for (0..total_shards) |i| {
        const start = i * shard_size;
        shards[i] = storage[start..start+shard_size];
    }

    return .{
        .storage = storage,
        .shards = shards,
    };
}

fn computeShardSize(
    original_size: u64,
    data_shards: u32,
    field: ?leo2.leo2_field,
) ShardError!usize {
    const raw = std.math.divCeil(u64, original_size, data_shards) catch
        return ShardError.InvalidShardCount;

    const adjusted: u64 = if (field) |f| switch (f) {
        leo2.LEO2_FIELD_GF16 => blk: {
            const min_bytes = @max(@as(u64, 2), raw);
            if (min_bytes > std.math.maxInt(usize) - 1) return ShardError.InvalidShardSize;
            break :blk std.mem.alignForward(u64, min_bytes, 2);
        },
        else => @max(@as(u64, 1), raw),
    } else raw;

    return std.math.cast(usize, adjusted) orelse return ShardError.InvalidShardSize;
}

fn encodeParity(
    alloc: std.mem.Allocator,
    codec: *const leo2.leo2_codec,
    shard_counts: ShardCounts,
    shard_size: usize,
    shards: [][]u8,
) (ShardError || std.mem.Allocator.Error)!void {
    // Using anyopaque pointers allows leopard2 to encode any type of data
    const original_ptrs = try alloc.alloc(?*const anyopaque, shard_counts.data);
    defer alloc.free(original_ptrs);
    for (0..shard_counts.data) |i| {
        original_ptrs[i] = shards[i].ptr;
    }
    const parity_shard_pointers = try alloc.alloc(?*anyopaque, shard_counts.parity);
    defer alloc.free(parity_shard_pointers);
    for (0..shard_counts.parity) |j| {
        parity_shard_pointers[j] = shards[shard_counts.data + j].ptr;
    }

    var scratch_bytes: usize = 0;
    const scratch_rc = leo2.leo2_encode_scratch_size(codec, shard_size, &scratch_bytes);
    if (scratch_rc != leo2.LEO2_SUCCESS) {
        return ShardError.LeopardEncodeFailed;
    }

    const scratch = try ScratchBuffer.alloc(alloc, scratch_bytes);
    defer scratch.free(alloc);

    const enc_rc = leo2.leo2_encode(
        codec,
        shard_size,
        original_ptrs.ptr,
        parity_shard_pointers.ptr,
        scratch.ptr(),
        scratch.bytes.len,
    );
    if (enc_rc != leo2.LEO2_SUCCESS) {
        return ShardError.LeopardEncodeFailed;
    }
}

fn assembleOutput(
    output: []u8,
    original_shards: []const ?[]const u8,
    restored_storage: ?[]const u8,
    shard_size: usize
) void {
    var written: usize = 0;
    var missing_idx: usize = 0;
    for (original_shards) |maybe_orig| {
        if (written >= output.len) break;
        const shard = maybe_orig orelse blk: {
            const start = missing_idx * shard_size;
            const s = restored_storage.?[start..start + shard_size];
            missing_idx += 1;
            break :blk s;
        };
        // Last shard could have padding to reach shard_size
        // Use the difference in byte count from what's copied to total length
        // to ensure last copy doesn't take padding, only true data
        // Example: (5 * 19 = 95 bytes):
        // |<--------------------------------------- 91B original file ----------------------------------->|<4B>|
        // +-------------------+-------------------+-------------------+-------------------+---------------+----+
        // |      shard 0      |      shard 1      |      shard 2      |      shard 3      |   shard 4     |0000|
        // |       (19B)       |       (19B)       |       (19B)       |       (19B)       |     (19B)          |
        // +-------------------+-------------------+-------------------+-------------------+---------------+----+
        // 0                  19                  38                  57                  76              91   95
        const copy_len = @min(shard_size, output.len - written);
        @memcpy(output[written..written + copy_len], shard[0..copy_len]);
        written += copy_len;
    }
}

fn mapDecodeResult(rc: leo2.leo2_result) (ShardError || std.mem.Allocator.Error) {
    return switch (rc) {
        leo2.LEO2_NEED_MORE_DATA => ShardError.InsufficientShards,
        leo2.LEO2_INVALID_COUNTS => ShardError.InvalidShardCount,
        leo2.LEO2_OUT_OF_MEMORY => error.OutOfMemory,
        else => ShardError.LeopardDecodeFailed,
    };
}

// ============================================================================
// Tests
// ============================================================================

fn shardBytesForTest(
    io: std.Io,
    alloc: std.mem.Allocator,
    bytes: []const u8,
    shard_counts: ShardCounts,
) !ShardedFile {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile(io, "payload.bin", .{});
        defer f.close(io);
        if (bytes.len > 0) {
            try f.writePositionalAll(io, bytes, 0);
        }
    }

    const f = try tmp.dir.openFile(io, "payload.bin", .{});
    defer f.close(io);
    return ShardedFile.init(io, alloc, f, shard_counts);
}

test "shard file, verify keyed hash, and recover from dropped data and parity shards" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "Decentralized NAS payload that is intentionally not aligned to shard boundaries! 0123456789";
    const shard_counts = ShardCounts{ .data = 5, .parity = 3 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(u64, payload.len), sharded.original_size);
    try std.testing.expectEqual(@as(usize, 8), sharded.shards.len);
    try std.testing.expectEqual(@as(usize, 5), sharded.data_shards().len);
    try std.testing.expectEqual(@as(usize, 3), sharded.parity_shards().len);
    try std.testing.expect(verifyHash(payload, sharded.key, sharded.hash));

    // Drop 3 data shards (maximum recoverable with 3 parity shards).
    var data_received: [5]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[0] = null;
    data_received[2] = null;
    data_received[4] = null;

    var parity_received: [3]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    const recovered = try reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "Reconstruct file without parity" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const shard_counts = ShardCounts{ .data = 5, .parity = 2 };
    var sharded_file = try shardBytesForTest(io, alloc, "hello world", shard_counts);
    defer sharded_file.deinit(alloc);

    var data_received: [5] ?[]const u8 = @splat(null);
    data_received[0] = sharded_file.data_shards()[0];
    data_received[1] = sharded_file.data_shards()[1];
    data_received[2] = sharded_file.data_shards()[2];
    data_received[3] = sharded_file.data_shards()[3];
    data_received[4] = sharded_file.data_shards()[4];

    var parity_received: [2] ?[]const u8 = @splat(null);

    const recovered = try reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(sharded_file.original_size),
        sharded_file.shard_size,
        shard_counts,
        sharded_file.key,
        sharded_file.hash
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, "hello world", recovered);
}

test "low-rate encoding (parity_shards > data_shards)" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var payload: [1027]u8 = undefined;
    for (&payload, 0..) |*b, i| b.* = @truncate(i *% 31 +% 7);

    const shard_counts = ShardCounts{ .data = 3, .parity = 6 };
    var sharded = try shardBytesForTest(io, alloc, &payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 9), sharded.shards.len);
    try std.testing.expect(verifyHash(&payload, sharded.key, sharded.hash));

    // Lose all 3 original data shards and 3 parity shards; keep only 3 parity shards.
    const data_received: [3]?[]const u8 = @splat(null);
    var parity_received: [6]?[]const u8 = @splat(null);
    const parity = sharded.parity_shards();
    parity_received[0] = parity[0];
    parity_received[2] = parity[2];
    parity_received[5] = parity[5];

    const recovered = try reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, &payload, recovered);
}

test "GF16 large shard count with odd raw shard size" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    // 200 data + 100 parity => parent > 256 => Leopard2 AUTO selects GF16.
    // Raw ceil(500 / 200) = 3 (odd), which must be padded to even (4) for GF16.
    var payload: [500]u8 = undefined;
    for (&payload, 0..) |*b, i| b.* = @truncate(i *% 13 +% 3);

    const shard_counts = ShardCounts{ .data = 200, .parity = 100 };
    var sharded = try shardBytesForTest(io, alloc, &payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 4), sharded.shard_size);
    try std.testing.expectEqual(@as(usize, 300), sharded.shards.len);

    const data_received = try alloc.alloc(?[]const u8, 200);
    defer alloc.free(data_received);
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;

    // Drop 50 data shards.
    for (0..50) |i| data_received[i * 3] = null;

    const parity_received = try alloc.alloc(?[]const u8, 100);
    defer alloc.free(parity_received);
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    const recovered = try reconstruct(
        alloc,
        data_received,
        parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, &payload, recovered);
}

test "invalid shard counts" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const no_parity_shard_counts = ShardCounts{ .data = 3, .parity = 0 };
    const no_data_shard_counts = ShardCounts{ .data = 0, .parity = 2 };
    const single_data_shard_counts = ShardCounts{ .data = 1, .parity = 2 };
    try std.testing.expectEqual(
        ShardError.InvalidShardCount,
        shardBytesForTest(io, alloc, "hello world", no_parity_shard_counts)
    );
    try std.testing.expectEqual(
        ShardError.InvalidShardCount,
        shardBytesForTest(io, alloc, "hello world", no_data_shard_counts)
    );
    try std.testing.expectEqual(
        ShardError.InvalidShardCount,
        shardBytesForTest(io, alloc, "hello world", single_data_shard_counts)
    );
}

test "empty file and zero parity shards" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const shard_counts_sf = ShardCounts{ .data = 4, .parity = 2 };
    var empty_sf = try shardBytesForTest(io, alloc, "", shard_counts_sf);
    defer empty_sf.deinit(alloc);

    try std.testing.expectEqual(@as(u64, 0), empty_sf.original_size);
    try std.testing.expect(verifyHash("", empty_sf.key, empty_sf.hash));

    var data_received: [4]?[]const u8 = undefined;
    for (empty_sf.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[0] = null;
    data_received[3] = null;

    var parity_received: [2]?[]const u8 = undefined;
    for (empty_sf.parity_shards(), 0..) |s, i| parity_received[i] = s;

    const recovered = try reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(empty_sf.original_size),
        empty_sf.shard_size,
        shard_counts_sf,
        empty_sf.key,
        empty_sf.hash,
    );
    defer alloc.free(recovered);
    try std.testing.expectEqual(@as(usize, 0), recovered.len);
}

test "key uniqueness, corruption detection, and error handling" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const msg = "integrity checked payload";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var a = try shardBytesForTest(io, alloc, msg, shard_counts);
    defer a.deinit(alloc);
    var b = try shardBytesForTest(io, alloc, msg, shard_counts);
    defer b.deinit(alloc);

    // Distinct 32-byte keys should produce distinct keyed hashes for identical input.
    try std.testing.expect(!std.mem.eql(u8, &a.key, &b.key));
    try std.testing.expect(!std.mem.eql(u8, &a.hash, &b.hash));

    // Too many missing shards -> InsufficientShards.
    var too_few_data: [4]?[]const u8 = undefined;
    for (a.data_shards(), 0..) |s, i| too_few_data[i] = s;
    too_few_data[0] = null;
    too_few_data[1] = null;
    too_few_data[2] = null;

    var parity_ok: [2]?[]const u8 = undefined;
    for (a.parity_shards(), 0..) |s, i| parity_ok[i] = s;

    try std.testing.expectError(
        ShardError.InsufficientShards,
        reconstruct(
            alloc,
            &too_few_data,
            &parity_ok,
            @intCast(a.original_size),
            a.shard_size,
            shard_counts,
            a.key,
            a.hash,
        ),
    );

    // Corrupted shard -> HashMismatch.
    a.shards[1][0] ^= 0xff;
    var corrupted_data: [4]?[]const u8 = undefined;
    for (a.data_shards(), 0..) |s, i| corrupted_data[i] = s;
    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &corrupted_data,
            &parity_ok,
            @intCast(a.original_size),
            a.shard_size,
            shard_counts,
            a.key,
            a.hash,
        ),
    );

    // Zero data shards -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        shardBytesForTest(io, alloc, msg, .{ .data = 0, .parity = 2 }),
    );
}

test "corrupted parity shard during recovery" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "corrupted parity shard should trigger hash mismatch";
    const shard_counts = ShardCounts{ .data = 5, .parity = 3 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    // Flip a byte in a parity shard that will be used to decode missing data.
    sharded.parity_shards()[0][0] ^= 0xff;

    var data_received: [5]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[0] = null;

    var parity_received: [3]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
        ),
    );
}

test "reconstruct with mixed data and parity shard loss" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "Mixed data and parity loss recovery check across non-contiguous shards!";
    const shard_counts = ShardCounts{ .data = 5, .parity = 3 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    // Drop 2 data shards and 1 parity shard (5 of 8 shards remaining).
    var data_received: [5]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[1] = null;
    data_received[4] = null;

    var parity_received: [3]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;
    parity_received[1] = null;

    const recovered = try reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "reconstruct rejects wrong key or expected hash" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "keyed hash verification check";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    var data_received: [4]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;

    var parity_received: [2]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    var wrong_key = sharded.key;
    wrong_key[0] ^= 0x01;
    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            wrong_key,
            sharded.hash,
        ),
    );

    var wrong_hash = sharded.hash;
    wrong_hash[0] ^= 0x01;
    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            wrong_hash,
        ),
    );
}

test "reconstruct input validation errors" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "validation check payload";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    var data_received: [4]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;

    var parity_received: [2]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    // Zero data shards -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        reconstruct(
            alloc,
            &.{},
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            .{ .data = 0, .parity = 2 },
            sharded.key,
            sharded.hash,
        ),
    );

    // Mismatched data_shards slice length -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        reconstruct(
            alloc,
            data_received[0..3],
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
        ),
    );

    // Mismatched parity_shards slice length -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        reconstruct(
            alloc,
            &data_received,
            parity_received[0..1],
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
        ),
    );

    // Mismatched data shard byte length -> InvalidShardSize.
    var bad_size_data = data_received;
    bad_size_data[0] = sharded.data_shards()[0][0 .. sharded.shard_size - 1];
    try std.testing.expectError(
        ShardError.InvalidShardSize,
        reconstruct(
            alloc,
            &bad_size_data,
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
        ),
    );

    // Mismatched parity shard byte length (during parity recovery) -> InvalidShardSize.
    var missing_data = data_received;
    missing_data[0] = null;
    var bad_size_parity = parity_received;
    bad_size_parity[0] = sharded.parity_shards()[0][0 .. sharded.shard_size - 1];
    try std.testing.expectError(
        ShardError.InvalidShardSize,
        reconstruct(
            alloc,
            &missing_data,
            &bad_size_parity,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
        ),
    );

    // Zero parity shards with a missing data shard -> InsufficientShards.
    try std.testing.expectError(
        ShardError.InsufficientShards,
        reconstruct(
            alloc,
            &missing_data,
            &.{},
            @intCast(sharded.original_size),
            sharded.shard_size,
            .{ .data = 4, .parity = 0 },
            sharded.key,
            sharded.hash,
        ),
    );
}

test "minimum valid shard counts" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "minimal 2+1 erasure coding payload";
    const shard_counts = ShardCounts{ .data = 2, .parity = 1 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    const parity_received = [1]?[]const u8{sharded.parity_shards()[0]};

    // Drop first data shard.
    const drop_first = [2]?[]const u8{ null, sharded.data_shards()[1] };
    const recovered_first = try reconstruct(
        alloc,
        &drop_first,
        &parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered_first);
    try std.testing.expectEqualSlices(u8, payload, recovered_first);

    // Drop second data shard.
    const drop_second = [2]?[]const u8{ sharded.data_shards()[0], null };
    const recovered_second = try reconstruct(
        alloc,
        &drop_second,
        &parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered_second);
    try std.testing.expectEqualSlices(u8, payload, recovered_second);
}

test "exact shard-size alignment with zero padding" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "0123456789abcdef"; // 16 bytes across 4 data shards -> 4 bytes/shard, 0 padding.
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 4), sharded.shard_size);
    try std.testing.expectEqual(@as(u64, payload.len), sharded.original_size);

    var data_received: [4]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[0] = null;
    data_received[3] = null;

    var parity_received: [2]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    const recovered = try reconstruct(
        alloc,
        &data_received,
        &parity_received,
        @intCast(sharded.original_size),
        sharded.shard_size,
        shard_counts,
        sharded.key,
        sharded.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "tiny payload smaller than data shard count" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const shard_counts = ShardCounts{ .data = 5, .parity = 2 };

    inline for (.{ "x", "hi" }) |payload| {
        var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
        defer sharded.deinit(alloc);

        try std.testing.expectEqual(@as(usize, 1), sharded.shard_size);

        // Drop the non-empty leading shards and recover from trailing zero-padded shards + parity.
        var data_received: [5]?[]const u8 = undefined;
        for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
        for (0..payload.len) |i| data_received[i] = null;

        var parity_received: [2]?[]const u8 = undefined;
        for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

        const recovered = try reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(sharded.original_size),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
        );
        defer alloc.free(recovered);

        try std.testing.expectEqualSlices(u8, payload, recovered);
    }
}

test "zero-padding invariant in data region" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "1234567"; // 7 bytes across 5 data shards -> shard_size = 2, 3 trailing padding bytes.
    const shard_counts = ShardCounts{ .data = 5, .parity = 2 };

    var sharded = try shardBytesForTest(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    const data_region_len = @as(usize, shard_counts.data) * sharded.shard_size;
    try std.testing.expect(data_region_len > payload.len);
    for (sharded.storage[payload.len..data_region_len]) |b| {
        try std.testing.expectEqual(@as(u8, 0), b);
    }
}

test "computeShardSize rounding, field rules, and overflow" {
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        computeShardSize(10, 0, leo2.LEO2_FIELD_GF8),
    );

    // Zero-length original payload across field modes.
    try std.testing.expectEqual(@as(usize, 1), try computeShardSize(0, 4, leo2.LEO2_FIELD_GF8));
    try std.testing.expectEqual(@as(usize, 2), try computeShardSize(0, 4, leo2.LEO2_FIELD_GF16));
    try std.testing.expectEqual(@as(usize, 0), try computeShardSize(0, 4, null));

    // GF16 minimum of 2 bytes and even-byte alignment.
    try std.testing.expectEqual(@as(usize, 2), try computeShardSize(1, 4, leo2.LEO2_FIELD_GF16));
    try std.testing.expectEqual(@as(usize, 4), try computeShardSize(500, 200, leo2.LEO2_FIELD_GF16));
    try std.testing.expectEqual(@as(usize, 4), try computeShardSize(800, 200, leo2.LEO2_FIELD_GF16));

    // Overflow near maxInt(usize) when aligning up for GF16.
    try std.testing.expectError(
        ShardError.InvalidShardSize,
        computeShardSize(std.math.maxInt(usize), 1, leo2.LEO2_FIELD_GF16),
    );
}

fn checkInitOom(
    alloc: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    shard_counts: ShardCounts,
) !void {
    var sharded = try ShardedFile.init(io, alloc, file, shard_counts);
    defer sharded.deinit(alloc);
}

fn checkReconstructOom(
    alloc: std.mem.Allocator,
    data_shards: []const ?[]const u8,
    parity_shards: []const ?[]const u8,
    original_size: usize,
    shard_size: usize,
    shard_counts: ShardCounts,
    key: [KEY_LENGTH]u8,
    expected_hash: [HASH_LENGTH]u8,
    expected_payload: []const u8,
) !void {
    const recovered = try reconstruct(
        alloc,
        data_shards,
        parity_shards,
        original_size,
        shard_size,
        shard_counts,
        key,
        expected_hash,
    );
    defer alloc.free(recovered);
    try std.testing.expectEqualSlices(u8, expected_payload, recovered);
}

test "allocation failure resilience in ShardedFile.init and reconstruct" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "OOM resilience test payload across multiple shards!";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    {
        const f = try tmp.dir.createFile(io, "payload.bin", .{});
        defer f.close(io);
        try f.writePositionalAll(io, payload, 0);
    }

    const f = try tmp.dir.openFile(io, "payload.bin", .{});
    defer f.close(io);

    try std.testing.checkAllAllocationFailures(alloc, checkInitOom, .{ io, f, shard_counts });

    var sharded = try ShardedFile.init(io, alloc, f, shard_counts);
    defer sharded.deinit(alloc);

    var data_received: [4]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[0] = null;
    data_received[2] = null;

    var parity_received: [2]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    try std.testing.checkAllAllocationFailures(
        alloc,
        checkReconstructOom,
        .{
            &data_received,
            &parity_received,
            @as(usize, @intCast(sharded.original_size)),
            sharded.shard_size,
            shard_counts,
            sharded.key,
            sharded.hash,
            payload,
        },
    );
}
