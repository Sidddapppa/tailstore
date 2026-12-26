const std = @import("std");
const ShardCounts = @import("../data/shard.zig").ShardCounts;

pub const Availability = enum {
    high,
    low,
};

pub const FaultTolerance = struct {
    high: u32,
    low: u32,
};

pub const NodeTarget = union(enum) {
    local,
    remote: []const u8,
};

pub const NodeInfo = struct {
    target: NodeTarget,
    free_bytes: u64,
    availability: Availability,
};

pub const NodeAllocation = struct {
    target: NodeTarget,
    data_shards: u32,
    parity_shards: u32,
};

pub const DistributionPlan = struct {
    shard_counts: ShardCounts,
    shard_size: u64,
    allocations: []NodeAllocation,

    pub fn deinit(self: *DistributionPlan, alloc: std.mem.Allocator) void {
        alloc.free(self.allocations);
        self.* = undefined;
    }
};

pub const Options = struct {
    /// Minimum target shard size in bytes to avoid shard explosion on small files.
    /// Hard cap: returns `error.InsufficientClusterCapacity` if nodes cannot fit shards this large.
    /// Set to `0` or `1` to disable.
    min_shard_size: u64 = 16 * 1024,

    /// Ceiling for total shards (`k + m`). Default `256` keeps small/medium clusters on GF(8).
    /// Hard cap: returns `error.InsufficientClusterCapacity` if cluster cannot fit within this limit.
    /// Set to `std.math.maxInt(u32)` to disable.
    // TODO Guarantee that this is larger than the fault tolerance allowed
    max_total_shards: u32 = GF8_MAX_TOTAL_SHARDS,
};

// p   - total # of nodes (grouped by availability tier solely for split fault tolerance f)
// f   - split fault tolerance: survive `f.high` HA failures + `f.low` LA failures simultaneously
// k   - # of data shards (max 1 data shard per node, assigned to largest free_bytes nodes)
// m   - # of parity shards
// w_i - shards assigned to node i (>= 1, scaled proportionally by free_bytes)
pub fn distribute_shards(
    alloc: std.mem.Allocator,
    nodes: []const NodeInfo,
    f: FaultTolerance,
    file_size: u64,
    opts: Options,
) !DistributionPlan {
    const p: u32 = @intCast(nodes.len);
    if (p < 2) return error.InsufficientNodes;

    const f_total: u32 = f.high + f.low;
    if (f_total == 0 or f_total >= p) return error.InvalidFaultTolerance;

    // Absolute lower bound on shard_size since k <= p always.
    const hard_min_shard_size: u64 = if (file_size == 0) 1 else (file_size - 1) / p + 1;

    // Count total and capacity-valid nodes in each fault-tolerance tier.
    var ha_total: u32 = 0;
    var la_total: u32 = 0;
    var ha_valid: u32 = 0;
    var la_valid: u32 = 0;
    for (nodes) |n| {
        const is_valid = n.free_bytes >= hard_min_shard_size;
        switch (n.availability) {
            .high => {
                ha_total += 1;
                if (is_valid) ha_valid += 1;
            },
            .low => {
                la_total += 1;
                if (is_valid) la_valid += 1;
            },
        }
    }

    if (f.high > ha_total or f.low > la_total) return error.InvalidFaultTolerance;
    if (ha_valid < f.high or la_valid < f.low) return error.InsufficientClusterCapacity;
    const valid_total = ha_valid + la_valid;
    if (valid_total < 2 or valid_total <= f_total) return error.InsufficientClusterCapacity;

    // Pack valid nodes into a single scratch buffer and sort each tier by free_bytes DESC.
    const valid_nodes_buf = try alloc.alloc(TierNode, valid_total);
    defer alloc.free(valid_nodes_buf);

    const ha = valid_nodes_buf[0..ha_valid];
    const la = valid_nodes_buf[ha_valid..valid_total];
    var ha_pos: usize = 0;
    var la_pos: usize = 0;
    for (nodes, 0..) |n, i| {
        if (n.free_bytes < hard_min_shard_size) continue;
        const item = TierNode{ .free_bytes = n.free_bytes, .index = @intCast(i) };
        switch (n.availability) {
            .high => {
                ha[ha_pos] = item;
                ha_pos += 1;
            },
            .low => {
                la[la_pos] = item;
                la_pos += 1;
            },
        }
    }

    std.mem.sortUnstable(TierNode, ha, {}, capDescSortLt);
    std.mem.sortUnstable(TierNode, la, {}, capDescSortLt);

    const k_cap: u32 = if (opts.min_shard_size <= 1)
        p
    else
        @intCast(@min(
            @as(u64, p),
            @max(@as(u64, 2), (file_size +| (opts.min_shard_size - 1)) / opts.min_shard_size),
        ));

    const solved = solve(ha, la, f, file_size, k_cap, opts.max_total_shards) orelse
        return error.InsufficientClusterCapacity;

    // Assign shards across all active nodes: 1 data shard per node (up to k)
    // ranked purely by free_bytes DESC (merging the two sorted active slices in O(n)).
    const allocations = try alloc.alloc(NodeAllocation, p);
    for (nodes, allocations) |n, *a| {
        a.* = .{ .target = n.target, .data_shards = 0, .parity_shards = 0 };
    }

    const active_ha = ha[0..solved.ha_len];
    const active_la = la[0..solved.la_len];
    var rem_data: usize = solved.k;
    var hi: usize = 0;
    var li: usize = 0;
    while (hi < active_ha.len or li < active_la.len) {
        const pick_ha = hi < active_ha.len and
            (li == active_la.len or capBetter(active_ha[hi], active_la[li]));
        const t = if (pick_ha) blk: {
            const item = active_ha[hi];
            hi += 1;
            break :blk item;
        } else blk: {
            const item = active_la[li];
            li += 1;
            break :blk item;
        };

        if (rem_data > 0) {
            rem_data -= 1;
            allocations[t.index].data_shards = 1;
            allocations[t.index].parity_shards = t.weight - 1;
        } else {
            allocations[t.index].parity_shards = t.weight;
        }
    }

    return .{
        .shard_counts = .{ .data = solved.k, .parity = @intCast(solved.m) },
        .shard_size = solved.shard_size,
        .allocations = allocations,
    };
}

// ---------------------------------------------------------------------------
// Internal Types & Solver
// ---------------------------------------------------------------------------

const GF8_MAX_TOTAL_SHARDS: u32 = 256;

const TierNode = struct {
    free_bytes: u64,
    index: u32,
    weight: u32 = 0,
};

const SolveResult = struct {
    ha_len: usize,
    la_len: usize,
    k: u32,
    m: u64,
    shard_size: u64,
};

const TierMove = struct {
    idx: usize,
    cost: u64,
    free_bytes: u64,
};

/// Returns Leopard2's unrounded parent span `CeilPow2(min(k, m)) + max(k, m)`.
/// Leopard2 switches from GF(8) to GF(16) iff this exceeds 256.
inline fn leopardParentSpan(k: u32, m: u64) u64 {
    const min_side = @min(@as(u64, k), m);
    const max_side = @max(@as(u64, k), m);
    if (min_side == 0) return max_side;
    return std.math.ceilPowerOfTwoAssert(u64, min_side) +| max_side;
}

inline fn computeShardSize(file_size: u64, k: u32, m: u64) u64 {
    const raw: u64 = if (file_size == 0) 1 else (file_size - 1) / k + 1;
    if (leopardParentSpan(k, m) > GF8_MAX_TOTAL_SHARDS) {
        // Leopard2 GF(16) requires 2-byte aligned shards >= 2 bytes.
        return (@max(@as(u64, 2), raw) + 1) & ~@as(u64, 1);
    }
    return raw;
}

/// Strict total order: largest free_bytes first, tie-breaking by lowest original index.
inline fn capBetter(a: TierNode, b: TierNode) bool {
    if (a.free_bytes != b.free_bytes) return a.free_bytes > b.free_bytes;
    return a.index < b.index;
}

fn capDescSortLt(_: void, a: TierNode, b: TierNode) bool {
    return capBetter(a, b);
}

/// Next breadth-first weight increment within a tier sorted by `free_bytes DESC`.
/// Non-leading survivors (`idx > f_t`) fill up to `tier[f_t].weight` at cost 1 shard each;
/// raising the ceiling `tier[0..f_t+1]` costs `1 + f_t` shards.
fn nextTierMove(
    tier: []const TierNode,
    f_t: usize,
    next_j: usize,
    unit: u64,
    max_k: u32,
    budget: u64,
) ?TierMove {
    if (tier.len <= f_t or budget == 0) return null;

    if (next_j < tier.len) {
        const cand = tier[next_j];
        if (cand.weight < tier[f_t].weight and cand.free_bytes / unit > cand.weight) {
            return .{ .idx = next_j, .cost = 1, .free_bytes = cand.free_bytes };
        }
    }

    const lead = tier[f_t];
    if (1 + f_t <= budget and lead.weight < max_k and lead.free_bytes / unit > lead.weight) {
        return .{ .idx = f_t, .cost = 1 + f_t, .free_bytes = lead.free_bytes };
    }
    return null;
}

fn solve(
    ha: []TierNode,
    la: []TierNode,
    f: FaultTolerance,
    file_size: u64,
    k_cap: u32,
    total_shard_cap: u32,
) ?SolveResult {
    const f_total: u64 = @as(u64, f.high) + f.low;
    const node_cap: usize = @intCast(@min(
        @as(u64, ha.len + la.len),
        @min(@as(u64, k_cap) + f_total, @as(u64, total_shard_cap)),
    ));
    if (node_cap <= f_total or node_cap < 2) return null;

    var ha_len = ha.len;
    var la_len = la.len;

    // Trim excess nodes down to `node_cap`: reserve f.high HA and f.low LA nodes,
    // then fill remaining slots purely by largest free_bytes across both tiers.
    if (ha_len + la_len > node_cap) {
        var keep_ha: usize = f.high;
        var keep_la: usize = f.low;
        while (keep_ha + keep_la < node_cap) {
            const can_ha = keep_ha < ha_len;
            const can_la = keep_la < la_len;
            if (can_ha and (!can_la or capBetter(ha[keep_ha], la[keep_la]))) {
                keep_ha += 1;
            } else {
                keep_la += 1;
            }
        }
        ha_len = keep_ha;
        la_len = keep_la;
    }

    while (ha_len + la_len >= 2 and (ha_len - f.high) + (la_len - f.low) > 0) {
        const active_ha = ha[0..ha_len];
        const active_la = la[0..la_len];
        const surv_ha = ha_len - f.high;
        const surv_la = la_len - f.low;
        const surv_total = surv_ha + surv_la;

        // If only 1 node survives in the worst case (e.g. P=2, f=1), double base weights so k >= 2.
        const base_w: u32 = if (surv_total >= 2) 1 else 2;
        const max_k: u32 = @min(@as(u32, @intCast(ha_len + la_len)), k_cap);

        for (active_ha) |*t| t.weight = base_w;
        for (active_la) |*t| t.weight = base_w;

        var surviving: u64 = @as(u64, surv_total) * base_w;
        var total_shards: u64 = @as(u64, ha_len + la_len) * base_w;
        if (total_shards > total_shard_cap) return null;

        const min_ha: u64 = if (ha_len > 0) active_ha[ha_len - 1].free_bytes else std.math.maxInt(u64);
        const min_la: u64 = if (la_len > 0) active_la[la_len - 1].free_bytes else std.math.maxInt(u64);
        const unit: u64 = @min(min_ha, min_la) / base_w;

        // Water-fill surviving nodes proportionally to free_bytes up to `max_k`,
        // always choosing the lowest parity cost first, then the largest free_bytes node.
        var ha_j: usize = f.high + 1;
        var la_j: usize = f.low + 1;
        while (surviving < max_k and unit > 0) {
            const budget = total_shard_cap - total_shards;
            const hm = nextTierMove(active_ha, f.high, ha_j, unit, max_k, budget);
            const lm = nextTierMove(active_la, f.low, la_j, unit, max_k, budget);

            const pick_ha = if (hm) |h|
                (if (lm) |l| (if (h.cost != l.cost) h.cost < l.cost else h.free_bytes >= l.free_bytes) else true)
            else if (lm != null)
                false
            else
                break;

            const move = if (pick_ha) hm.? else lm.?;
            if (pick_ha) {
                active_ha[move.idx].weight += 1;
                ha_j = if (move.idx == f.high) f.high + 1 else move.idx + 1;
            } else {
                active_la[move.idx].weight += 1;
                la_j = if (move.idx == f.low) f.low + 1 else move.idx + 1;
            }
            surviving += 1;
            total_shards += move.cost;
        }

        // Match top f.high / f.low nodes to their leading survivor's weight so worst-case
        // failures eliminate those exact top nodes and leave `surviving` shards intact.
        if (surv_ha > 0) for (active_ha[0..f.high]) |*t| {
            t.weight = active_ha[f.high].weight;
        };
        if (surv_la > 0) for (active_la[0..f.low]) |*t| {
            t.weight = active_la[f.low].weight;
        };

        const k: u32 = @intCast(@min(@as(u64, max_k), surviving));
        const m: u64 = total_shards - k;
        const shard_size = computeShardSize(file_size, k, m);

        // Because every weight satisfies `weight * unit <= free_bytes`, all active nodes fit
        // iff `unit >= shard_size` (equivalently `min_free >= base_w * shard_size`).
        if (unit >= shard_size) {
            return .{ .ha_len = ha_len, .la_len = la_len, .k = k, .m = m, .shard_size = shard_size };
        }

        // Drop all nodes that cannot fit `base_w * shard_size`.
        const needed = shard_size *| base_w;
        const prev_total = ha_len + la_len;
        while (ha_len > f.high and ha[ha_len - 1].free_bytes < needed) ha_len -= 1;
        while (la_len > f.low and la[la_len - 1].free_bytes < needed) la_len -= 1;
        if (ha_len + la_len == prev_total) return null;
    }

    return null;
}

// ============================================================================
// Tests
// ============================================================================

const shard_mod = @import("../data/shard.zig");

fn verifyPlan(
    alloc: std.mem.Allocator,
    nodes: []const NodeInfo,
    f: FaultTolerance,
    file_size: u64,
    plan: DistributionPlan,
) !void {
    const k = plan.shard_counts.data;
    const m = plan.shard_counts.parity;

    try std.testing.expectEqual(nodes.len, plan.allocations.len);
    try std.testing.expect(k >= 2);
    try std.testing.expect(m >= 1);
    try std.testing.expect(plan.shard_size >= 1);
    try std.testing.expect(@as(u128, plan.shard_size) * k >= file_size);

    if (leopardParentSpan(k, m) > GF8_MAX_TOTAL_SHARDS) {
        try std.testing.expect(plan.shard_size >= 2);
        try std.testing.expectEqual(@as(u64, 0), plan.shard_size % 2);
    }

    var sum_data: u64 = 0;
    var sum_parity: u64 = 0;

    var ha_loads: std.ArrayList(u32) = .empty;
    defer ha_loads.deinit(alloc);
    var la_loads: std.ArrayList(u32) = .empty;
    defer la_loads.deinit(alloc);

    var all_active: std.ArrayList(TierNode) = .empty;
    defer all_active.deinit(alloc);

    for (nodes, plan.allocations, 0..) |n, a, i| {
        switch (n.target) {
            .local => try std.testing.expectEqual(NodeTarget.local, a.target),
            .remote => |ip| switch (a.target) {
                .local => return error.TestUnexpectedResult,
                .remote => |aip| try std.testing.expectEqualStrings(ip, aip),
            },
        }
        try std.testing.expect(a.data_shards <= 1);
        const total_node_shards: u64 = @as(u64, a.data_shards) + @as(u64, a.parity_shards);
        try std.testing.expect(@as(u128, total_node_shards) * plan.shard_size <= n.free_bytes);

        sum_data += a.data_shards;
        sum_parity += a.parity_shards;

        switch (n.availability) {
            .high => try ha_loads.append(alloc, @intCast(total_node_shards)),
            .low => try la_loads.append(alloc, @intCast(total_node_shards)),
        }
        if (total_node_shards > 0) {
            try all_active.append(alloc, .{
                .free_bytes = n.free_bytes,
                .index = @intCast(i),
                .weight = @intCast(total_node_shards),
            });
        }
    }

    try std.testing.expectEqual(@as(u64, k), sum_data);
    try std.testing.expectEqual(@as(u64, m), sum_parity);

    // Worst-case split fault tolerance: losing the f.high heaviest HA nodes AND f.low heaviest LA nodes
    // must still leave >= k surviving shards.
    std.mem.sortUnstable(u32, ha_loads.items, {}, std.sort.desc(u32));
    std.mem.sortUnstable(u32, la_loads.items, {}, std.sort.desc(u32));
    var surviving: u64 = 0;
    for (ha_loads.items[f.high..]) |w| surviving += w;
    for (la_loads.items[f.low..]) |w| surviving += w;
    try std.testing.expect(surviving >= k);

    // Data-shard priority: across ALL active nodes regardless of tier, every node with a data shard
    // must have higher free_bytes (or earlier index on tie) than every active node without one.
    for (all_active.items) |a| {
        if (plan.allocations[a.index].data_shards != 1) continue;
        for (all_active.items) |b| {
            if (plan.allocations[b.index].data_shards != 0) continue;
            try std.testing.expect(capBetter(a, b));
        }
    }

    // Within each tier, nodes with strictly more free_bytes hold >= as many shards.
    for (all_active.items) |a| {
        for (all_active.items) |b| {
            if (nodes[a.index].availability == nodes[b.index].availability and a.free_bytes > b.free_bytes) {
                try std.testing.expect(a.weight >= b.weight);
            }
        }
    }
}

test "valid options" {
    const split_options = Options{};

    try std.testing.expect(split_options.min_shard_size > 1);
}

test "validation errors" {
    const alloc = std.testing.allocator;
    const one = [_]NodeInfo{.{ .target = .local, .free_bytes = 1024, .availability = .high }};
    try std.testing.expectError(error.InsufficientNodes, distribute_shards(alloc, &.{}, .{ .high = 1, .low = 0 }, 100, .{}));
    try std.testing.expectError(error.InsufficientNodes, distribute_shards(alloc, &one, .{ .high = 1, .low = 0 }, 100, .{}));

    const two = [_]NodeInfo{
        .{ .target = .local, .free_bytes = 1024, .availability = .high },
        .{ .target = .{ .remote = "n1" }, .free_bytes = 1024, .availability = .low },
    };
    try std.testing.expectError(error.InvalidFaultTolerance, distribute_shards(alloc, &two, .{ .high = 0, .low = 0 }, 100, .{}));
    try std.testing.expectError(error.InvalidFaultTolerance, distribute_shards(alloc, &two, .{ .high = 1, .low = 1 }, 100, .{}));
    try std.testing.expectError(error.InvalidFaultTolerance, distribute_shards(alloc, &two, .{ .high = 2, .low = 0 }, 100, .{}));
    try std.testing.expectError(error.InvalidFaultTolerance, distribute_shards(alloc, &two, .{ .high = 0, .low = 2 }, 100, .{}));

    const tiny = [_]NodeInfo{
        .{ .target = .local, .free_bytes = 10, .availability = .high },
        .{ .target = .{ .remote = "n1" }, .free_bytes = 10, .availability = .high },
    };
    try std.testing.expectError(error.InsufficientClusterCapacity, distribute_shards(alloc, &tiny, .{ .high = 1, .low = 0 }, 100, .{}));
}

test "minimal 2-node clusters, empty file, and base_w=2" {
    const alloc = std.testing.allocator;
    const nodes = [_]NodeInfo{
        .{ .target = .local, .free_bytes = 10_000, .availability = .high },
        .{ .target = .{ .remote = "la0" }, .free_bytes = 10_000, .availability = .low },
    };

    var plan = try distribute_shards(alloc, &nodes, .{ .high = 0, .low = 1 }, 1000, .{});
    defer plan.deinit(alloc);
    try verifyPlan(alloc, &nodes, .{ .high = 0, .low = 1 }, 1000, plan);
    try std.testing.expectEqual(@as(u32, 2), plan.shard_counts.data);
    try std.testing.expectEqual(@as(u32, 2), plan.shard_counts.parity);
    try std.testing.expectEqual(@as(u64, 500), plan.shard_size);

    var empty_plan = try distribute_shards(alloc, &nodes, .{ .high = 1, .low = 0 }, 0, .{});
    defer empty_plan.deinit(alloc);
    try verifyPlan(alloc, &nodes, .{ .high = 1, .low = 0 }, 0, empty_plan);
    try std.testing.expectEqual(@as(u64, 1), empty_plan.shard_size);
}

test "per-node proportional weight scaling and breadth-first parity minimization" {
    const alloc = std.testing.allocator;
    const opts = Options{ .min_shard_size = 0 };

    // 1. Single tier with mixed capacities: big nodes take 2 shards so small node gets a smaller shard.
    //    ha = [100k, 80k, 60k, 10k], f = {1, 0} -> weights [2, 2, 1, 1], k = 4, m = 2.
    {
        const nodes = [_]NodeInfo{
            .{ .target = .local, .free_bytes = 100_000, .availability = .high },
            .{ .target = .{ .remote = "n1" }, .free_bytes = 80_000, .availability = .high },
            .{ .target = .{ .remote = "n2" }, .free_bytes = 60_000, .availability = .high },
            .{ .target = .{ .remote = "n3" }, .free_bytes = 10_000, .availability = .high },
        };
        const f = FaultTolerance{ .high = 1, .low = 0 };
        var plan = try distribute_shards(alloc, &nodes, f, 36_000, opts);
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes, f, 36_000, plan);
        try std.testing.expectEqual(@as(u32, 4), plan.shard_counts.data);
        try std.testing.expectEqual(@as(u32, 2), plan.shard_counts.parity);
        try std.testing.expectEqual(@as(u64, 9_000), plan.shard_size); // fits 10k node (12k would not!)
        try std.testing.expectEqual(@as(u32, 2), plan.allocations[0].data_shards + plan.allocations[0].parity_shards);
        try std.testing.expectEqual(@as(u32, 2), plan.allocations[1].data_shards + plan.allocations[1].parity_shards);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[2].data_shards + plan.allocations[2].parity_shards);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[3].data_shards + plan.allocations[3].parity_shards);
    }

    // 2. Breadth-first water-filling spreads weights across eligible survivors to minimize parity:
    //    [100k, 80k, 60k, 50k, 10k] with f = {2, 0} -> [2, 2, 2, 2, 1] (m = 4), NOT [3, 3, 3, 1, 1] (m = 6).
    {
        const nodes = [_]NodeInfo{
            .{ .target = .{ .remote = "n0" }, .free_bytes = 100_000, .availability = .high },
            .{ .target = .{ .remote = "n1" }, .free_bytes = 80_000, .availability = .high },
            .{ .target = .{ .remote = "n2" }, .free_bytes = 60_000, .availability = .high },
            .{ .target = .{ .remote = "n3" }, .free_bytes = 50_000, .availability = .high },
            .{ .target = .{ .remote = "n4" }, .free_bytes = 10_000, .availability = .high },
        };
        const f = FaultTolerance{ .high = 2, .low = 0 };
        var plan = try distribute_shards(alloc, &nodes, f, 40_000, opts);
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes, f, 40_000, plan);
        try std.testing.expectEqual(@as(u32, 5), plan.shard_counts.data);
        try std.testing.expectEqual(@as(u32, 4), plan.shard_counts.parity);
        for (0..4) |i| {
            try std.testing.expectEqual(@as(u32, 2), plan.allocations[i].data_shards + plan.allocations[i].parity_shards);
        }
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[4].data_shards + plan.allocations[4].parity_shards);
    }
}

test "no availability bias: larger LA nodes scale weights and get data shards ahead of smaller HA nodes" {
    const alloc = std.testing.allocator;
    const opts = Options{ .min_shard_size = 0 };

    // 1. LA nodes are 10x larger than HA nodes -> LA scales to 3 shards each, reaching k = 4.
    {
        const nodes = [_]NodeInfo{
            .{ .target = .{ .remote = "ha0" }, .free_bytes = 10_000, .availability = .high },
            .{ .target = .{ .remote = "ha1" }, .free_bytes = 10_000, .availability = .high },
            .{ .target = .{ .remote = "la0" }, .free_bytes = 100_000, .availability = .low },
            .{ .target = .{ .remote = "la1" }, .free_bytes = 100_000, .availability = .low },
        };
        const f = FaultTolerance{ .high = 1, .low = 1 };
        var plan = try distribute_shards(alloc, &nodes, f, 32_000, opts);
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes, f, 32_000, plan);
        try std.testing.expectEqual(@as(u32, 4), plan.shard_counts.data);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[0].data_shards + plan.allocations[0].parity_shards);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[1].data_shards + plan.allocations[1].parity_shards);
        try std.testing.expectEqual(@as(u32, 3), plan.allocations[2].data_shards + plan.allocations[2].parity_shards);
        try std.testing.expectEqual(@as(u32, 3), plan.allocations[3].data_shards + plan.allocations[3].parity_shards);
    }

    // 2. Data shards go to the k largest free_bytes nodes regardless of availability tier.
    {
        const nodes_tight = [_]NodeInfo{
            .{ .target = .{ .remote = "ha_small" }, .free_bytes = 10_000, .availability = .high },
            .{ .target = .{ .remote = "la0" }, .free_bytes = 15_000, .availability = .low },
            .{ .target = .{ .remote = "la1" }, .free_bytes = 14_000, .availability = .low },
            .{ .target = .{ .remote = "la2" }, .free_bytes = 13_000, .availability = .low },
        };
        const f = FaultTolerance{ .high = 0, .low = 1 };
        var plan = try distribute_shards(alloc, &nodes_tight, f, 20_000, opts);
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes_tight, f, 20_000, plan);
        try std.testing.expectEqual(@as(u32, 3), plan.shard_counts.data);
        // The 3 LA nodes have more free_bytes than ha_small, so they get the 3 data shards.
        try std.testing.expectEqual(@as(u32, 0), plan.allocations[0].data_shards);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[1].data_shards);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[2].data_shards);
        try std.testing.expectEqual(@as(u32, 1), plan.allocations[3].data_shards);
    }
}

test "surv_ha == 0 does not generate excess parity" {
    const alloc = std.testing.allocator;
    const nodes = [_]NodeInfo{
        .{ .target = .{ .remote = "ha0" }, .free_bytes = 10_000_000, .availability = .high },
        .{ .target = .{ .remote = "ha1" }, .free_bytes = 10_000_000, .availability = .high },
        .{ .target = .{ .remote = "la0" }, .free_bytes = 10_000, .availability = .low },
        .{ .target = .{ .remote = "la1" }, .free_bytes = 10_000, .availability = .low },
        .{ .target = .{ .remote = "la2" }, .free_bytes = 10_000, .availability = .low },
        .{ .target = .{ .remote = "la3" }, .free_bytes = 10_000, .availability = .low },
    };
    const f = FaultTolerance{ .high = 2, .low = 1 }; // surv_ha == 0, surv_la == 3
    const opts = Options{ .min_shard_size = 0 };

    var plan = try distribute_shards(alloc, &nodes, f, 15_000, opts);
    defer plan.deinit(alloc);
    try verifyPlan(alloc, &nodes, f, 15_000, plan);
    try std.testing.expectEqual(@as(u32, 3), plan.shard_counts.data);
    try std.testing.expectEqual(@as(u32, 1), plan.allocations[0].data_shards + plan.allocations[0].parity_shards);
    try std.testing.expectEqual(@as(u32, 1), plan.allocations[1].data_shards + plan.allocations[1].parity_shards);
    try std.testing.expectEqual(@as(u32, 3), plan.shard_counts.parity);
}

test "tight bottleneck node dropped symmetrically when other tier is pinned at f" {
    const alloc = std.testing.allocator;
    const opts = Options{ .min_shard_size = 0 };

    // Case A: LA pinned at f.low = 6, dropping tight HA unlocks higher weights on big HA nodes.
    {
        const nodes = [_]NodeInfo{
            .{ .target = .{ .remote = "ha0" }, .free_bytes = 5000, .availability = .high },
            .{ .target = .{ .remote = "ha1" }, .free_bytes = 5000, .availability = .high },
            .{ .target = .{ .remote = "ha2" }, .free_bytes = 5000, .availability = .high },
            .{ .target = .{ .remote = "ha_tight" }, .free_bytes = 350, .availability = .high },
            .{ .target = .{ .remote = "la0" }, .free_bytes = 170, .availability = .low },
            .{ .target = .{ .remote = "la1" }, .free_bytes = 170, .availability = .low },
            .{ .target = .{ .remote = "la2" }, .free_bytes = 170, .availability = .low },
            .{ .target = .{ .remote = "la3" }, .free_bytes = 170, .availability = .low },
            .{ .target = .{ .remote = "la4" }, .free_bytes = 170, .availability = .low },
            .{ .target = .{ .remote = "la5" }, .free_bytes = 170, .availability = .low },
        };
        const f = FaultTolerance{ .high = 1, .low = 6 };
        var plan = try distribute_shards(alloc, &nodes, f, 1040, opts);
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes, f, 1040, plan);
    }

    // Case B: Symmetric — HA pinned at f.high = 6, dropping tight LA unlocks higher weights on big LA nodes.
    {
        const nodes = [_]NodeInfo{
            .{ .target = .{ .remote = "la0" }, .free_bytes = 5000, .availability = .low },
            .{ .target = .{ .remote = "la1" }, .free_bytes = 5000, .availability = .low },
            .{ .target = .{ .remote = "la2" }, .free_bytes = 5000, .availability = .low },
            .{ .target = .{ .remote = "la_tight" }, .free_bytes = 350, .availability = .low },
            .{ .target = .{ .remote = "ha0" }, .free_bytes = 170, .availability = .high },
            .{ .target = .{ .remote = "ha1" }, .free_bytes = 170, .availability = .high },
            .{ .target = .{ .remote = "ha2" }, .free_bytes = 170, .availability = .high },
            .{ .target = .{ .remote = "ha3" }, .free_bytes = 170, .availability = .high },
            .{ .target = .{ .remote = "ha4" }, .free_bytes = 170, .availability = .high },
            .{ .target = .{ .remote = "ha5" }, .free_bytes = 170, .availability = .high },
        };
        const f = FaultTolerance{ .high = 6, .low = 1 };
        var plan = try distribute_shards(alloc, &nodes, f, 1040, opts);
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes, f, 1040, plan);
    }
}

test "dead nodes filtered upfront and node_cap trims by largest free_bytes across tiers" {
    const alloc = std.testing.allocator;
    var nodes: [14]NodeInfo = undefined;
    for (0..5) |i| nodes[i] = .{ .target = .{ .remote = "ha_ok" }, .free_bytes = 50_000, .availability = .high };
    for (5..9) |i| nodes[i] = .{ .target = .{ .remote = "ha_dead" }, .free_bytes = 0, .availability = .high };
    for (9..14) |i| nodes[i] = .{ .target = .{ .remote = "la_big" }, .free_bytes = 200_000, .availability = .low };

    const f = FaultTolerance{ .high = 1, .low = 1 };
    // file_size = 64 KiB, min_shard_size = 16 KiB -> shard_count_cap = 4, node_cap = 6.
    // Should reserve 1 HA + 1 LA, then pick the 4 remaining largest nodes (all 4 remaining la_big!).
    const opts = Options{ .min_shard_size = 16 * 1024 };
    var plan = try distribute_shards(alloc, &nodes, f, 64 * 1024, opts);
    defer plan.deinit(alloc);
    try verifyPlan(alloc, &nodes, f, 64 * 1024, plan);
    try std.testing.expectEqual(@as(u32, 4), plan.shard_counts.data);
    for (5..9) |i| {
        try std.testing.expectEqual(@as(u32, 0), plan.allocations[i].data_shards + plan.allocations[i].parity_shards);
    }
    // All 5 la_big nodes must be active (only 1 ha_ok needed for f.high = 1).
    for (9..14) |i| {
        try std.testing.expect(plan.allocations[i].data_shards + plan.allocations[i].parity_shards >= 1);
    }
}

test "GF(16) shard alignment matches ShardedFile.init byte-for-byte" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    // k=140, m=100 has total=240 <= 256 yet parent_span = 128 + 140 = 268 > 256 (Leopard2 GF(16)).
    var nodes: [240]NodeInfo = undefined;
    for (0..120) |i| nodes[i] = .{ .target = .{ .remote = "ha" }, .free_bytes = 100_000, .availability = .high };
    for (120..240) |i| nodes[i] = .{ .target = .{ .remote = "la" }, .free_bytes = 100_000, .availability = .low };
    const f = FaultTolerance{ .high = 40, .low = 60 };
    const opts = Options{ .min_shard_size = 0, .max_total_shards = std.math.maxInt(u32) };
    const file_size: u64 = 350; // raw ceil(350 / 140) = 3 (odd) -> GF(16) aligns to 4

    var plan = try distribute_shards(alloc, &nodes, f, file_size, opts);
    defer plan.deinit(alloc);
    try verifyPlan(alloc, &nodes, f, file_size, plan);
    try std.testing.expectEqual(@as(u32, 140), plan.shard_counts.data);
    try std.testing.expectEqual(@as(u32, 100), plan.shard_counts.parity);
    try std.testing.expectEqual(@as(u64, 4), plan.shard_size);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const file = try tmp.dir.createFile(io, "gf16_boundary.bin", .{});
        defer file.close(io);
        var payload: [350]u8 = undefined;
        for (&payload, 0..) |*b, i| b.* = @truncate(i *% 7 +% 1);
        try file.writePositionalAll(io, &payload, 0);
    }
    var dir_buf: [std.fs.max_path_bytes]u8 = undefined;
    const dir_len = try tmp.dir.realPath(io, &dir_buf);
    const path = try std.fs.path.join(alloc, &.{ dir_buf[0..dir_len], "gf16_boundary.bin" });
    defer alloc.free(path);

    var sf = try shard_mod.ShardedFile.init(io, alloc, path, plan.shard_counts, plan.shard_size);
    defer sf.deinit(alloc);
    try std.testing.expectEqual(plan.shard_size, sf.metadata.shard_size);
}

test "hard limits reject infeasible min_shard_size and max_total_shards" {
    const alloc = std.testing.allocator;

    // Enforces min_shard_size as a hard cap when nodes cannot fit shards that large.
    {
        var nodes: [20]NodeInfo = undefined;
        for (&nodes) |*n| n.* = .{ .target = .{ .remote = "n" }, .free_bytes = 5 * 1024, .availability = .high };
        const f = FaultTolerance{ .high = 2, .low = 0 };
        try std.testing.expectError(
            error.InsufficientClusterCapacity,
            distribute_shards(alloc, &nodes, f, 64 * 1024, .{ .min_shard_size = 16 * 1024 }),
        );
        var plan = try distribute_shards(alloc, &nodes, f, 64 * 1024, .{ .min_shard_size = 0 });
        defer plan.deinit(alloc);
        try verifyPlan(alloc, &nodes, f, 64 * 1024, plan);
        try std.testing.expect(plan.shard_counts.data > 4);
    }

    // Enforces max_total_shards as a hard cap; succeeds when raised to unbounded (GF16).
    {
        const n_nodes = 600;
        const nodes = try alloc.alloc(NodeInfo, n_nodes);
        defer alloc.free(nodes);
        for (nodes, 0..) |*n, i| {
            n.* = .{
                .target = if (i == 0) .local else .{ .remote = "node" },
                .free_bytes = 10_000,
                .availability = if (i % 3 == 0) .high else .low,
            };
        }
        const f = FaultTolerance{ .high = 5, .low = 10 };
        try std.testing.expectError(
            error.InsufficientClusterCapacity,
            distribute_shards(alloc, nodes, f, 4_000_000, .{ .min_shard_size = 0, .max_total_shards = GF8_MAX_TOTAL_SHARDS }),
        );
        var plan = try distribute_shards(alloc, nodes, f, 4_000_000, .{ .min_shard_size = 0, .max_total_shards = std.math.maxInt(u32) });
        defer plan.deinit(alloc);
        try verifyPlan(alloc, nodes, f, 4_000_000, plan);
        try std.testing.expect(plan.shard_counts.data >= 400);
    }
}

test "randomized property test across diverse cluster configurations" {
    const alloc = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(0x5eed_cafe_1234_5678);
    const rand = prng.random();

    for (0..250) |_| {
        const p: usize = rand.intRangeAtMost(usize, 2, 120);
        const nodes = try alloc.alloc(NodeInfo, p);
        defer alloc.free(nodes);

        var ha_count: u32 = 0;
        var la_count: u32 = 0;

        for (nodes, 0..) |*n, idx| {
            const kind = rand.intRangeAtMost(u8, 0, 5);
            const free: u64 = switch (kind) {
                0 => 0,
                1 => rand.intRangeAtMost(u64, 1, 500),
                2 => rand.intRangeAtMost(u64, 500, 50_000),
                else => rand.intRangeAtMost(u64, 50_000, 5_000_000),
            };
            const avail: Availability = if (rand.boolean()) .high else .low;
            n.* = .{
                .target = if (idx == 0) .local else .{ .remote = "peer" },
                .free_bytes = free,
                .availability = avail,
            };
            if (avail == .high) ha_count += 1 else la_count += 1;
        }

        const max_fh = @min(ha_count, @as(u32, @intCast(p - 1)));
        const fh = if (max_fh == 0) 0 else rand.intRangeAtMost(u32, 0, max_fh);
        const rem_f = @as(u32, @intCast(p - 1)) - fh;
        const max_fl = @min(la_count, rem_f);
        var fl = if (max_fl == 0) 0 else rand.intRangeAtMost(u32, 0, max_fl);
        if (fh == 0 and fl == 0) {
            if (ha_count > 0) continue;
            fl = 1;
        }

        const f = FaultTolerance{ .high = fh, .low = fl };
        const file_size: u64 = switch (rand.intRangeAtMost(u8, 0, 4)) {
            0 => 0,
            1 => rand.intRangeAtMost(u64, 1, 200),
            2 => rand.intRangeAtMost(u64, 200, 100_000),
            else => rand.intRangeAtMost(u64, 100_000, 10_000_000),
        };
        const opts = Options{
            .min_shard_size = switch (rand.intRangeAtMost(u8, 0, 2)) {
                0 => 0,
                1 => 4 * 1024,
                else => 16 * 1024,
            },
            .max_total_shards = switch (rand.intRangeAtMost(u8, 0, 2)) {
                0 => GF8_MAX_TOTAL_SHARDS,
                1 => 64,
                else => std.math.maxInt(u32),
            },
        };

        var plan = distribute_shards(alloc, nodes, f, file_size, opts) catch |err| {
            try std.testing.expect(err == error.InsufficientClusterCapacity);
            continue;
        };
        defer plan.deinit(alloc);
        try verifyPlan(alloc, nodes, f, file_size, plan);
    }
}
