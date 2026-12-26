const std = @import("std");
const leo2 = @import("leopard2");

pub const KEY_LENGTH = std.crypto.hash.Blake3.key_length;
pub const HASH_LENGTH = std.crypto.hash.Blake3.digest_length;

pub const ShardError = error{
    InvalidShardCount,
    InsufficientShards,
    InvalidShardSize,
    InvalidShardIndex,
    InvalidShardPayload,
    UnexpectedEof,
    HashMismatch,
    LeopardContextFailed,
    LeopardCodecFailed,
    LeopardEncodeFailed,
    LeopardDecodeFailed,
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

pub const FileMetadata = struct {
    file_uri: []const u8,
    key: [KEY_LENGTH]u8,
    hash: [HASH_LENGTH]u8,
    original_size: u64,
    shard_size: u64,
    shard_counts: ShardCounts,
};

pub const ShardInfo = struct {
    file_hash: [HASH_LENGTH]u8,
    idx: usize,
    uri: []const u8 = "",
    data: []const u8 = &.{},
    remote_queue: bool = false,

    pub const HEADER_SIZE = HASH_LENGTH + @sizeOf(u32);

    /// Serializes `{ file_hash, idx, data }` into `[32-byte file_hash][4-byte LE idx][raw data bytes]`.
    pub fn to_bytes(self: ShardInfo, alloc: std.mem.Allocator) ![]u8 {
        const idx_u32 = std.math.cast(u32, self.idx) orelse return ShardError.InvalidShardIndex;
        const buf = try alloc.alloc(u8, HEADER_SIZE + self.data.len);
        @memcpy(buf[0..HASH_LENGTH], &self.file_hash);
        std.mem.writeInt(u32, buf[HASH_LENGTH..HEADER_SIZE], idx_u32, .little);
        @memcpy(buf[HEADER_SIZE..], self.data);
        return buf;
    }

    /// Deserializes a wire payload created by `to_bytes`. Returned `data` borrows from `bytes`.
    pub fn from_bytes(bytes: []const u8) ShardError!ShardInfo {
        if (bytes.len < HEADER_SIZE) return ShardError.InvalidShardPayload;
        var file_hash: [HASH_LENGTH]u8 = undefined;
        @memcpy(&file_hash, bytes[0..HASH_LENGTH]);
        const idx = std.mem.readInt(u32, bytes[HASH_LENGTH..HEADER_SIZE], .little);
        return .{
            .file_hash = file_hash,
            .idx = idx,
            .data = bytes[HEADER_SIZE..],
        };
    }
};

pub const ShardCounts = struct {
    data: u32,
    parity: u32,
};

pub const ShardsLayout = struct {
    storage: []u8,
    shards: [][]u8,
};

pub const ShardedFile = struct {
    metadata: FileMetadata,
    data: ShardsLayout,

    pub fn init(
        io: std.Io,
        alloc: std.mem.Allocator,
        file_path: []const u8,
        shard_counts: ShardCounts,
        shard_size: u64,
    ) !ShardedFile {
        if (shard_counts.data <= 1) return ShardError.InvalidShardCount;
        if (shard_counts.parity <= 0) return ShardError.InvalidShardCount;

        var codec_ctx: CodecSession = try CodecSession.init(shard_counts);
        defer codec_ctx.deinit();

        const file = try std.Io.Dir.openFileAbsolute(io, file_path, .{});
        defer file.close(io);

        const file_size: usize = std.math.cast(usize, try file.length(io)) orelse return ShardError.InvalidShardSize;
        const shard_size_usize: usize = std.math.cast(usize, shard_size) orelse return ShardError.InvalidShardSize;

        var key: [KEY_LENGTH]u8 = undefined;
        try io.randomSecure(&key);

        const layout = try allocate_shard_layout(alloc, shard_counts, shard_size_usize);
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
        const data_region_len = @as(usize, shard_counts.data) * shard_size_usize;
        @memset(layout.storage[file_size..data_region_len], 0);

        const hash: [HASH_LENGTH]u8 = hash_bytes(layout.storage[0..file_size], key);

        try encode_parity(alloc, codec_ctx.codec, shard_counts, shard_size_usize, layout.shards);

        return .{
            .metadata = .{
                .file_uri = try alloc.dupe(u8, file_path),
                .key = key,
                .hash = hash,
                .original_size = file_size,
                .shard_counts = shard_counts,
                .shard_size = shard_size,
            },
            .data = .{
                .storage = layout.storage,
                .shards = layout.shards,
            },
        };
    }

    pub fn deinit(self: *ShardedFile, alloc: std.mem.Allocator) void {
        alloc.free(self.data.shards);
        alloc.free(self.data.storage);
        alloc.free(self.metadata.file_uri);
        self.* = undefined;
    }

    pub fn data_shards(self: *const ShardedFile) []const []u8 {
        return self.data.shards[0..self.metadata.shard_counts.data];
    }

    pub fn parity_shards(self: *const ShardedFile) []const []u8 {
        return self.data.shards[self.metadata.shard_counts.data..];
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
        assemble_output(output, data_shards, null, shard_size);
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
        if (plan_rc != leo2.LEO2_SUCCESS) return map_decode_result(plan_rc);
        defer leo2.leo2_decode_plan_destroy(plan);

        var scratch_bytes: usize = 0;
        const scratch_rc = leo2.leo2_decode_plan_scratch_size(plan, shard_size, &scratch_bytes);
        if (scratch_rc != leo2.LEO2_SUCCESS) return map_decode_result(scratch_rc);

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
        if (exec_rc != leo2.LEO2_SUCCESS) return map_decode_result(exec_rc);

        assemble_output(output, data_shards, restored_storage, shard_size);
    }

    if (!verify_hash(output, key, expected_hash)) {
        return ShardError.HashMismatch;
    }

    return output;
}


// Computes the 32-byte keyed BLAKE3 hash of `data` using `key`.
fn hash_bytes(data: []const u8, key: [KEY_LENGTH]u8) [HASH_LENGTH]u8 {
    var out: [HASH_LENGTH]u8 = undefined;
    std.crypto.hash.Blake3.hash(data, &out, .{ .key = key });
    return out;
}

// Constant-time check that `data` hashes to `expected_hash` under `key`.
fn verify_hash(
    data: []const u8,
    key: [KEY_LENGTH]u8,
    expected_hash: [HASH_LENGTH]u8,
) bool {
    const computed = hash_bytes(data, key);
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


fn allocate_shard_layout(
    alloc: std.mem.Allocator,
    shard_counts: ShardCounts,
    shard_size: usize,
) (ShardError || std.mem.Allocator.Error)!ShardsLayout {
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

fn encode_parity(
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

fn assemble_output(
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

fn map_decode_result(rc: leo2.leo2_result) (ShardError || std.mem.Allocator.Error) {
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

fn shard_bytes_for_test(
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

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const file_path = try std.fs.path.join(alloc, &.{ dir_buf[0..dir_len], "payload.bin" });
    defer alloc.free(file_path);

    const raw_size: u64 = if (bytes.len == 0) 1 else std.math.divCeil(u64, bytes.len, shard_counts.data) catch 1;
    const min_side: u64 = @min(shard_counts.data, shard_counts.parity);
    const max_side: u64 = @max(shard_counts.data, shard_counts.parity);
    const parent_span: u64 = if (min_side == 0) max_side else std.math.ceilPowerOfTwoAssert(u64, min_side) +| max_side;
    const shard_size: u64 = if (parent_span > 256) (@max(@as(u64, 2), raw_size) + 1) & ~@as(u64, 1) else raw_size;

    return ShardedFile.init(io, alloc, file_path, shard_counts, shard_size);
}

test "shard file, verify keyed hash, and recover from dropped data and parity shards" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "Decentralized NAS payload that is intentionally not aligned to shard boundaries! 0123456789";
    const shard_counts = ShardCounts{ .data = 5, .parity = 3 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expect(std.mem.endsWith(u8, sharded.metadata.file_uri, "payload.bin"));
    try std.testing.expectEqual(@as(u64, payload.len), sharded.metadata.original_size);
    try std.testing.expectEqual(@as(usize, 8), sharded.data.shards.len);
    try std.testing.expectEqual(@as(usize, 5), sharded.data_shards().len);
    try std.testing.expectEqual(@as(usize, 3), sharded.parity_shards().len);
    try std.testing.expect(verify_hash(payload, sharded.metadata.key, sharded.metadata.hash));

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
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "Reconstruct file without parity" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const shard_counts = ShardCounts{ .data = 5, .parity = 2 };
    var sharded_file = try shard_bytes_for_test(io, alloc, "hello world", shard_counts);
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
        @intCast(sharded_file.metadata.original_size),
        @intCast(sharded_file.metadata.shard_size),
        shard_counts,
        sharded_file.metadata.key,
        sharded_file.metadata.hash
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
    var sharded = try shard_bytes_for_test(io, alloc, &payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 9), sharded.data.shards.len);
    try std.testing.expect(verify_hash(&payload, sharded.metadata.key, sharded.metadata.hash));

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
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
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
    var sharded = try shard_bytes_for_test(io, alloc, &payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(u64, 4), sharded.metadata.shard_size);
    try std.testing.expectEqual(@as(usize, 300), sharded.data.shards.len);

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
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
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
        shard_bytes_for_test(io, alloc, "hello world", no_parity_shard_counts)
    );
    try std.testing.expectEqual(
        ShardError.InvalidShardCount,
        shard_bytes_for_test(io, alloc, "hello world", no_data_shard_counts)
    );
    try std.testing.expectEqual(
        ShardError.InvalidShardCount,
        shard_bytes_for_test(io, alloc, "hello world", single_data_shard_counts)
    );
}

test "empty file and zero parity shards" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const shard_counts_sf = ShardCounts{ .data = 4, .parity = 2 };
    var empty_sf = try shard_bytes_for_test(io, alloc, "", shard_counts_sf);
    defer empty_sf.deinit(alloc);

    try std.testing.expectEqual(@as(u64, 0), empty_sf.metadata.original_size);
    try std.testing.expect(verify_hash("", empty_sf.metadata.key, empty_sf.metadata.hash));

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
        @intCast(empty_sf.metadata.original_size),
        @intCast(empty_sf.metadata.shard_size),
        shard_counts_sf,
        empty_sf.metadata.key,
        empty_sf.metadata.hash,
    );
    defer alloc.free(recovered);
    try std.testing.expectEqual(@as(usize, 0), recovered.len);
}

test "key uniqueness, corruption detection, and error handling" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const msg = "integrity checked payload";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var a = try shard_bytes_for_test(io, alloc, msg, shard_counts);
    defer a.deinit(alloc);
    var b = try shard_bytes_for_test(io, alloc, msg, shard_counts);
    defer b.deinit(alloc);

    // Distinct 32-byte keys should produce distinct keyed hashes for identical input.
    try std.testing.expect(!std.mem.eql(u8, &a.metadata.key, &b.metadata.key));
    try std.testing.expect(!std.mem.eql(u8, &a.metadata.hash, &b.metadata.hash));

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
            @intCast(a.metadata.original_size),
            @intCast(a.metadata.shard_size),
            shard_counts,
            a.metadata.key,
            a.metadata.hash,
        ),
    );

    // Corrupted shard -> HashMismatch.
    a.data.shards[1][0] ^= 0xff;
    var corrupted_data: [4]?[]const u8 = undefined;
    for (a.data_shards(), 0..) |s, i| corrupted_data[i] = s;
    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &corrupted_data,
            &parity_ok,
            @intCast(a.metadata.original_size),
            @intCast(a.metadata.shard_size),
            shard_counts,
            a.metadata.key,
            a.metadata.hash,
        ),
    );

    // Zero data shards -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        shard_bytes_for_test(io, alloc, msg, .{ .data = 0, .parity = 2 }),
    );
}

test "corrupted parity shard during recovery" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "corrupted parity shard should trigger hash mismatch";
    const shard_counts = ShardCounts{ .data = 5, .parity = 3 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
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
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );
}

test "reconstruct with mixed data and parity shard loss" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "Mixed data and parity loss recovery check across non-contiguous shards!";
    const shard_counts = ShardCounts{ .data = 5, .parity = 3 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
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
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "reconstruct rejects wrong key or expected hash" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "keyed hash verification check";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    var data_received: [4]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;

    var parity_received: [2]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    var wrong_key = sharded.metadata.key;
    wrong_key[0] ^= 0x01;
    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            wrong_key,
            sharded.metadata.hash,
        ),
    );

    var wrong_hash = sharded.metadata.hash;
    wrong_hash[0] ^= 0x01;
    try std.testing.expectError(
        ShardError.HashMismatch,
        reconstruct(
            alloc,
            &data_received,
            &parity_received,
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            wrong_hash,
        ),
    );
}

test "reconstruct input validation errors" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "validation check payload";
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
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
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            .{ .data = 0, .parity = 2 },
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );

    // Mismatched data_shards slice length -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        reconstruct(
            alloc,
            data_received[0..3],
            &parity_received,
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );

    // Mismatched parity_shards slice length -> InvalidShardCount.
    try std.testing.expectError(
        ShardError.InvalidShardCount,
        reconstruct(
            alloc,
            &data_received,
            parity_received[0..1],
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );

    // Mismatched data shard byte length -> InvalidShardSize.
    var bad_size_data = data_received;
    bad_size_data[0] = sharded.data_shards()[0][0 .. @as(usize, @intCast(sharded.metadata.shard_size)) - 1];
    try std.testing.expectError(
        ShardError.InvalidShardSize,
        reconstruct(
            alloc,
            &bad_size_data,
            &parity_received,
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );

    // Mismatched parity shard byte length (during parity recovery) -> InvalidShardSize.
    var missing_data = data_received;
    missing_data[0] = null;
    var bad_size_parity = parity_received;
    bad_size_parity[0] = sharded.parity_shards()[0][0 .. @as(usize, @intCast(sharded.metadata.shard_size)) - 1];
    try std.testing.expectError(
        ShardError.InvalidShardSize,
        reconstruct(
            alloc,
            &missing_data,
            &bad_size_parity,
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );

    // Zero parity shards with a missing data shard -> InsufficientShards.
    try std.testing.expectError(
        ShardError.InsufficientShards,
        reconstruct(
            alloc,
            &missing_data,
            &.{},
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            .{ .data = 4, .parity = 0 },
            sharded.metadata.key,
            sharded.metadata.hash,
        ),
    );
}

test "minimum valid shard counts" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "minimal 2+1 erasure coding payload";
    const shard_counts = ShardCounts{ .data = 2, .parity = 1 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    const parity_received = [1]?[]const u8{sharded.parity_shards()[0]};

    // Drop first data shard.
    const drop_first = [2]?[]const u8{ null, sharded.data_shards()[1] };
    const recovered_first = try reconstruct(
        alloc,
        &drop_first,
        &parity_received,
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
    );
    defer alloc.free(recovered_first);
    try std.testing.expectEqualSlices(u8, payload, recovered_first);

    // Drop second data shard.
    const drop_second = [2]?[]const u8{ sharded.data_shards()[0], null };
    const recovered_second = try reconstruct(
        alloc,
        &drop_second,
        &parity_received,
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
    );
    defer alloc.free(recovered_second);
    try std.testing.expectEqualSlices(u8, payload, recovered_second);
}

test "exact shard-size alignment with zero padding" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const payload = "0123456789abcdef"; // 16 bytes across 4 data shards -> 4 bytes/shard, 0 padding.
    const shard_counts = ShardCounts{ .data = 4, .parity = 2 };

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    try std.testing.expectEqual(@as(u64, 4), sharded.metadata.shard_size);
    try std.testing.expect(std.mem.endsWith(u8, sharded.metadata.file_uri, "payload.bin"));
    try std.testing.expectEqual(@as(u64, payload.len), sharded.metadata.original_size);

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
        @intCast(sharded.metadata.original_size),
        @intCast(sharded.metadata.shard_size),
        shard_counts,
        sharded.metadata.key,
        sharded.metadata.hash,
    );
    defer alloc.free(recovered);

    try std.testing.expectEqualSlices(u8, payload, recovered);
}

test "tiny payload smaller than data shard count" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const shard_counts = ShardCounts{ .data = 5, .parity = 2 };

    inline for (.{ "x", "hi" }) |payload| {
        var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
        defer sharded.deinit(alloc);

        try std.testing.expectEqual(@as(u64, 1), sharded.metadata.shard_size);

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
            @intCast(sharded.metadata.original_size),
            @intCast(sharded.metadata.shard_size),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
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

    var sharded = try shard_bytes_for_test(io, alloc, payload, shard_counts);
    defer sharded.deinit(alloc);

    const data_region_len = @as(usize, shard_counts.data) * @as(usize, @intCast(sharded.metadata.shard_size));
    try std.testing.expect(data_region_len > payload.len);
    for (sharded.data.storage[payload.len..data_region_len]) |b| {
        try std.testing.expectEqual(@as(u8, 0), b);
    }
}

fn check_init_oom(
    alloc: std.mem.Allocator,
    io: std.Io,
    file_path: []const u8,
    shard_counts: ShardCounts,
    shard_size: u64,
) !void {
    var sharded = try ShardedFile.init(io, alloc, file_path, shard_counts, shard_size);
    defer sharded.deinit(alloc);
}

fn check_reconstruct_oom(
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

    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const file_path = try std.fs.path.join(alloc, &.{ dir_buf[0..dir_len], "payload.bin" });
    defer alloc.free(file_path);

    const shard_size: u64 = try std.math.divCeil(u64, payload.len, shard_counts.data);
    try std.testing.checkAllAllocationFailures(alloc, check_init_oom, .{ io, file_path, shard_counts, shard_size });

    var sharded = try ShardedFile.init(io, alloc, file_path, shard_counts, shard_size);
    defer sharded.deinit(alloc);

    var data_received: [4]?[]const u8 = undefined;
    for (sharded.data_shards(), 0..) |s, i| data_received[i] = s;
    data_received[0] = null;
    data_received[2] = null;

    var parity_received: [2]?[]const u8 = undefined;
    for (sharded.parity_shards(), 0..) |s, i| parity_received[i] = s;

    try std.testing.checkAllAllocationFailures(
        alloc,
        check_reconstruct_oom,
        .{
            &data_received,
            &parity_received,
            @as(usize, @intCast(sharded.metadata.original_size)),
            @as(usize, @intCast(sharded.metadata.shard_size)),
            shard_counts,
            sharded.metadata.key,
            sharded.metadata.hash,
            payload,
        },
    );
}

test "ShardInfo.to_bytes and from_bytes round-trip binary and empty payloads" {
    const alloc = std.testing.allocator;

    var hash: [HASH_LENGTH]u8 = undefined;
    for (&hash, 0..) |*b, i| b.* = @truncate(i *% 7 +% 3);

    const payload = [_]u8{ 0x00, 0xff, 0xde, 0xad, 0xbe, 0xef, 0x42 };
    const original = ShardInfo{
        .file_hash = hash,
        .idx = 13,
        .data = &payload,
    };

    const encoded = try original.to_bytes(alloc);
    defer alloc.free(encoded);
    try std.testing.expectEqual(ShardInfo.HEADER_SIZE + payload.len, encoded.len);

    const decoded = try ShardInfo.from_bytes(encoded);
    try std.testing.expectEqualSlices(u8, &hash, &decoded.file_hash);
    try std.testing.expectEqual(@as(usize, 13), decoded.idx);
    try std.testing.expectEqualSlices(u8, &payload, decoded.data);
    try std.testing.expectEqualStrings("", decoded.uri);
    try std.testing.expectEqual(false, decoded.remote_queue);

    // Empty shard data round-trips cleanly.
    const empty = ShardInfo{ .file_hash = hash, .idx = 0, .data = &.{} };
    const encoded_empty = try empty.to_bytes(alloc);
    defer alloc.free(encoded_empty);
    const decoded_empty = try ShardInfo.from_bytes(encoded_empty);
    try std.testing.expectEqual(@as(usize, 0), decoded_empty.idx);
    try std.testing.expectEqual(@as(usize, 0), decoded_empty.data.len);

    // Truncated bytes fail with InvalidShardPayload.
    try std.testing.expectError(ShardError.InvalidShardPayload, ShardInfo.from_bytes(encoded[0 .. ShardInfo.HEADER_SIZE - 1]));
}
