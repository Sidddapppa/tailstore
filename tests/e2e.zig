const std = @import("std");
const e2e_config = @import("e2e_config");
const tailstore = @import("tailstore");

const tailscale = tailstore.tailscale;
const client = tailstore.client;
const shard = tailstore.shard;
const store = tailstore.store;
const shard_split = tailstore.shard_split;

const CONVERGENCE_TIMEOUT_MS: i64 = 30_000;

const ReadyLine = struct {
    hostname: []const u8,
    ip: []const u8,
    port: u16,
    admin_addr: ?[]const u8 = null,
};

const AdminPeer = struct {
    hostname: []const u8,
    ip: []const u8,
    online: bool,
};

const AdminStatus = struct {
    hostname: []const u8,
    ip: []const u8,
    port: u16,
    backend_state: []const u8,
    used_capacity: u64,
    total_capacity: u64,
    peers: []const AdminPeer,
};

const AdminUploadResp = struct {
    hash: []const u8,
    original_size: u64,
    shard_size: u64,
    data_shards: u32,
    parity_shards: u32,
    duration_ms: u64,
};

const AdminDownloadResp = struct {
    hash: []const u8,
    size: u64,
    duration_ms: u64,
};

const AdminErrorResp = struct {
    @"error": []const u8,
};

const NodeSpec = struct {
    hostname: []const u8,
    availability: shard_split.Availability,
    capacity_bytes: u64,
    fault_tolerance: shard_split.FaultTolerance,
    persistent: bool = true,
    fail_upload_status: ?u16 = null,
};

/// Builds a child environment that inherits standard system vars (PATH, HOME, etc.)
/// while stripping HTTP proxy variables so local loopback testcontrol traffic is never proxied.
fn build_clean_env(alloc: std.mem.Allocator) !std.process.Environ.Map {
    var env = std.process.Environ.Map.init(alloc);
    errdefer env.deinit();

    const envp = std.c.environ;
    var i: usize = 0;
    while (envp[i]) |entry_ptr| : (i += 1) {
        const entry = std.mem.span(entry_ptr);
        const eq = std.mem.indexOfScalar(u8, entry, '=') orelse continue;
        const key = entry[0..eq];
        const val = entry[eq + 1 ..];

        if (std.ascii.eqlIgnoreCase(key, "http_proxy") or
            std.ascii.eqlIgnoreCase(key, "https_proxy") or
            std.ascii.eqlIgnoreCase(key, "all_proxy"))
        {
            continue;
        }
        try env.put(key, val);
    }
    try env.put("NO_PROXY", "127.0.0.1,localhost");
    try env.put("no_proxy", "127.0.0.1,localhost");
    // Allow loopback-only / air-gapped environments (no non-loopback NIC up) to connect to local testcontrol,
    // and disable Tailscale log uploads to log.tailscale.com.
    try env.put("TS_ASSUME_NETWORK_UP_FOR_TEST", "1");
    try env.put("TS_NO_LOGS_NO_SUPPORT", "true");
    return env;
}

/// Reads a single newline-terminated line from a blocking File pipe.
fn read_line_blocking(io: std.Io, alloc: std.mem.Allocator, file: std.Io.File, max_len: usize) ![]u8 {
    var line: std.ArrayList(u8) = .empty;
    errdefer line.deinit(alloc);

    var read_buf: [1]u8 = undefined;
    var reader = file.readerStreaming(io, &read_buf);
    while (line.items.len < max_len) {
        const b = reader.interface.takeByte() catch |err| switch (err) {
            error.EndOfStream => return error.UnexpectedEof,
            else => return err,
        };
        if (b == '\n') {
            if (line.items.len > 0 and line.items[line.items.len - 1] == '\r') {
                _ = line.pop();
            }
            return try line.toOwnedSlice(alloc);
        }
        try line.append(alloc, b);
    }
    return error.LineTooLong;
}

const TestControl = struct {
    child: std.process.Child,
    control_url: []u8,

    fn start(io: std.Io, alloc: std.mem.Allocator, env: *const std.process.Environ.Map) !TestControl {
        var child = try std.process.spawn(io, .{
            .argv = &.{ e2e_config.testcontrol_bin, "-listen", "127.0.0.1" },
            .environ_map = env,
            .stdin = .ignore,
            .stdout = .pipe,
            .stderr = .ignore,
        });
        errdefer child.kill(io);

        const stdout = child.stdout orelse return error.MissingStdoutPipe;
        const url = try read_line_blocking(io, alloc, stdout, 512);
        errdefer alloc.free(url);

        if (!std.mem.startsWith(u8, url, "http://127.0.0.1:")) {
            return error.InvalidControlUrl;
        }

        return .{
            .child = child,
            .control_url = url,
        };
    }

    fn deinit(self: *TestControl, io: std.Io, alloc: std.mem.Allocator) void {
        if (self.child.id) |pid| {
            _ = std.posix.system.kill(pid, std.posix.SIG.TERM);
            _ = self.child.wait(io) catch {
                self.child.kill(io);
            };
        }
        alloc.free(self.control_url);
        self.* = undefined;
    }
};

const NodeProc = struct {
    spec: NodeSpec,
    app_dir: []u8,
    control_url: []const u8,
    child: ?std.process.Child = null,
    ip: ?[]u8 = null,
    admin_port: u16 = 0,

    fn init(
        io: std.Io,
        alloc: std.mem.Allocator,
        root_dir: []const u8,
        control_url: []const u8,
        spec: NodeSpec,
    ) !NodeProc {
        const app_dir = try std.fs.path.join(alloc, &.{ root_dir, spec.hostname });
        errdefer alloc.free(app_dir);

        var parent = try std.Io.Dir.openDirAbsolute(io, root_dir, .{});
        defer parent.close(io);
        try parent.createDirPath(io, spec.hostname);

        const cfg_path = try std.fs.path.join(alloc, &.{ app_dir, "config.json" });
        defer alloc.free(cfg_path);

        const cfg_json = try std.fmt.allocPrint(alloc,
            \\{{
            \\  "fault_tolerance": {{ "high": {d}, "low": {d} }},
            \\  "availability": "{s}",
            \\  "capacity_bytes": {d}
            \\}}
        , .{
            spec.fault_tolerance.high,
            spec.fault_tolerance.low,
            @tagName(spec.availability),
            spec.capacity_bytes,
        });
        defer alloc.free(cfg_json);

        const f = try std.Io.Dir.createFileAbsolute(io, cfg_path, .{});
        defer f.close(io);
        try f.writePositionalAll(io, cfg_json, 0);

        return .{
            .spec = spec,
            .app_dir = app_dir,
            .control_url = control_url,
        };
    }

    fn start(self: *NodeProc, io: std.Io, alloc: std.mem.Allocator, env: *const std.process.Environ.Map) !void {
        var argv: std.ArrayList([]const u8) = .empty;
        defer argv.deinit(alloc);

        try argv.appendSlice(alloc, &.{
            e2e_config.node_bin,
            "serve",
            "--app-dir",
            self.app_dir,
            "--hostname",
            self.spec.hostname,
            "--control-url",
            self.control_url,
            "--admin-listen",
            "127.0.0.1:0",
        });

        if (self.spec.persistent) {
            try argv.append(alloc, "--persistent");
        }

        var status_buf: [16]u8 = undefined;
        if (self.spec.fail_upload_status) |code| {
            const code_str = try std.fmt.bufPrint(&status_buf, "{d}", .{code});
            try argv.appendSlice(alloc, &.{ "--fail-upload-status", code_str });
        }

        var child = try std.process.spawn(io, .{
            .argv = argv.items,
            .environ_map = env,
            .stdin = .ignore,
            .stdout = .pipe,
            .stderr = .ignore,
        });
        errdefer child.kill(io);

        const stdout = child.stdout orelse return error.MissingStdoutPipe;
        const line = try read_line_blocking(io, alloc, stdout, 4096);
        defer alloc.free(line);

        const parsed = try std.json.parseFromSlice(ReadyLine, alloc, line, .{
            .ignore_unknown_fields = true,
        });
        defer parsed.deinit();

        const admin_addr = parsed.value.admin_addr orelse return error.MissingAdminAddr;
        const colon = std.mem.lastIndexOfScalar(u8, admin_addr, ':') orelse return error.InvalidAdminAddr;
        const admin_port = try std.fmt.parseInt(u16, admin_addr[colon + 1 ..], 10);

        if (self.ip) |old_ip| alloc.free(old_ip);
        self.ip = try alloc.dupe(u8, parsed.value.ip);
        self.admin_port = admin_port;
        self.child = child;
    }

    fn sigkill(self: *NodeProc, io: std.Io) void {
        if (self.child) |*ch| {
            ch.kill(io);
            self.child = null;
        }
    }

    fn stop(self: *NodeProc, io: std.Io, alloc: std.mem.Allocator) void {
        if (self.child) |*ch| {
            // Try graceful shutdown via admin endpoint first, fall back to kill.
            if (self.admin_port != 0) {
                if (client.http_request(io, alloc, .{ .tcp = {} }, "127.0.0.1", self.admin_port, .POST, "/admin/shutdown", null)) |resp_val| {
                    var resp = resp_val;
                    resp.deinit(alloc);
                    _ = ch.wait(io) catch {
                        ch.kill(io);
                    };
                    self.child = null;
                    return;
                } else |_| {}
            }
            ch.kill(io);
            self.child = null;
        }
    }

    fn deinit(self: *NodeProc, io: std.Io, alloc: std.mem.Allocator) void {
        self.stop(io, alloc);
        if (self.ip) |ip| {
            alloc.free(ip);
            self.ip = null;
        }
        alloc.free(self.app_dir);
    }

    fn admin_status(self: *const NodeProc, io: std.Io, alloc: std.mem.Allocator) !std.json.Parsed(AdminStatus) {
        var resp = try client.http_request(io, alloc, .{ .tcp = {} }, "127.0.0.1", self.admin_port, .GET, "/admin/status", null);
        defer resp.deinit(alloc);
        if (resp.status != .ok) return error.AdminHttpError;

        return try std.json.parseFromSlice(AdminStatus, alloc, resp.body, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        });
    }

    fn admin_upload_raw(
        self: *const NodeProc,
        io: std.Io,
        alloc: std.mem.Allocator,
        file_path: []const u8,
    ) !client.HttpResponse {
        const Req = struct { file_path: []const u8 };
        const req_body = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(Req{ .file_path = file_path }, .{})});
        defer alloc.free(req_body);

        return try client.http_request(io, alloc, .{ .tcp = {} }, "127.0.0.1", self.admin_port, .POST, "/admin/upload", req_body);
    }

    fn admin_download_raw(
        self: *const NodeProc,
        io: std.Io,
        alloc: std.mem.Allocator,
        hash_hex: []const u8,
        out_path: []const u8,
    ) !client.HttpResponse {
        const Req = struct { hash: []const u8, out_path: []const u8 };
        const req_body = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(Req{
            .hash = hash_hex,
            .out_path = out_path,
        }, .{})});
        defer alloc.free(req_body);

        return try client.http_request(io, alloc, .{ .tcp = {} }, "127.0.0.1", self.admin_port, .POST, "/admin/download", req_body);
    }
};

fn wait_converged(
    io: std.Io,
    alloc: std.mem.Allocator,
    nodes: []const NodeProc,
    expected_online_peers: usize,
) !void {
    const start_ts = std.Io.Timestamp.now(io, .boot);
    const timeout_ns: i96 = @as(i96, CONVERGENCE_TIMEOUT_MS) * std.time.ns_per_ms;

    while (start_ts.untilNow(io, .boot).nanoseconds <= timeout_ns) {
        var all_ready = true;
        for (nodes) |*n| {
            if (n.child == null) continue;
            const st = n.admin_status(io, alloc) catch {
                all_ready = false;
                break;
            };
            defer st.deinit();

            if (!std.mem.eql(u8, st.value.backend_state, "Running")) {
                all_ready = false;
                break;
            }
            var online_count: usize = 0;
            for (st.value.peers) |p| {
                if (p.online and p.ip.len > 0) online_count += 1;
            }
            if (online_count < expected_online_peers) {
                all_ready = false;
                break;
            }
        }
        if (all_ready) return;
        try io.sleep(.fromMilliseconds(150), .awake);
    }
    return error.ConvergenceTimeout;
}

fn write_pattern_file(
    io: std.Io,
    alloc: std.mem.Allocator,
    dir: []const u8,
    name: []const u8,
    size: usize,
    seed: u8,
) !struct { path: []u8, bytes: []u8 } {
    const path = try std.fs.path.join(alloc, &.{ dir, name });
    errdefer alloc.free(path);

    const bytes = try alloc.alloc(u8, size);
    errdefer alloc.free(bytes);

    for (bytes, 0..) |*b, idx| {
        b.* = @truncate((idx *% 131 +% seed) ^ (idx >> 5));
    }

    const f = try std.Io.Dir.createFileAbsolute(io, path, .{});
    defer f.close(io);
    if (bytes.len > 0) {
        try f.writePositionalAll(io, bytes, 0);
    }

    return .{ .path = path, .bytes = bytes };
}

fn read_all_file(io: std.Io, alloc: std.mem.Allocator, path: []const u8) ![]u8 {
    return try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(64 * 1024 * 1024));
}

fn find_node_by_ip(nodes: []const NodeProc, ip: []const u8) ?*const NodeProc {
    for (nodes) |*n| {
        if (n.ip) |nip| {
            if (std.mem.eql(u8, nip, ip)) return n;
        }
    }
    return null;
}

// ============================================================================
// Tier 1 Multi-Process E2E Integration Tests
// ============================================================================

test "e2e: upload, SQLite+disk verification, reconstruction, chaos SIGKILL, and restart persistence" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root_len = try tmp.dir.realPath(io, &root_buf);
    const root_dir = root_buf[0..root_len];

    var env = try build_clean_env(alloc);
    defer env.deinit();

    var tc = try TestControl.start(io, alloc, &env);
    defer tc.deinit(io, alloc);

    const specs = [_]NodeSpec{
        .{ .hostname = "node-0", .availability = .high, .capacity_bytes = 2 * 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 1 } },
        .{ .hostname = "node-1", .availability = .high, .capacity_bytes = 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 1 } },
        .{ .hostname = "node-2", .availability = .high, .capacity_bytes = 512 * 1024, .fault_tolerance = .{ .high = 1, .low = 1 } },
        .{ .hostname = "node-3", .availability = .low, .capacity_bytes = 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 1 } },
        .{ .hostname = "node-4", .availability = .low, .capacity_bytes = 512 * 1024, .fault_tolerance = .{ .high = 1, .low = 1 } },
    };

    var nodes: [specs.len]NodeProc = undefined;
    var initialized: usize = 0;
    defer {
        for (nodes[0..initialized]) |*n| n.deinit(io, alloc);
    }

    for (specs, 0..) |spec, idx| {
        nodes[idx] = try NodeProc.init(io, alloc, root_dir, tc.control_url, spec);
        initialized += 1;
        try nodes[idx].start(io, alloc, &env);
    }

    // Convergence gate: every node sees all N-1 peers online with Tailscale IPs.
    try wait_converged(io, alloc, &nodes, specs.len - 1);

    // 1. Upload an unaligned 95,321-byte file from node-0.
    const sample = try write_pattern_file(io, alloc, root_dir, "payload.bin", 95_321, 0x37);
    defer alloc.free(sample.path);
    defer alloc.free(sample.bytes);

    var up_resp = try nodes[0].admin_upload_raw(io, alloc, sample.path);
    defer up_resp.deinit(alloc);
    try std.testing.expectEqual(std.http.Status.ok, up_resp.status);

    const up_parsed = try std.json.parseFromSlice(AdminUploadResp, alloc, up_resp.body, .{
        .ignore_unknown_fields = true,
    });
    defer up_parsed.deinit();

    try std.testing.expectEqual(@as(u64, sample.bytes.len), up_parsed.value.original_size);
    try std.testing.expect(up_parsed.value.data_shards >= 2);
    try std.testing.expect(up_parsed.value.parity_shards >= 2);

    var file_hash: [shard.HASH_LENGTH]u8 = undefined;
    _ = try std.fmt.hexToBytes(&file_hash, up_parsed.value.hash);

    // 2. Verify SQLite records and shard files on disk across all participating nodes.
    {
        const node0_data_dir = try std.fs.path.join(alloc, &.{ nodes[0].app_dir, "data" });
        defer alloc.free(node0_data_dir);
        var s0 = try store.ShardStore.init(io, alloc, node0_data_dir);
        defer s0.deinit(alloc);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();

        const rec = (try s0.get_file_shards(arena.allocator(), file_hash, true)).?;
        const meta = rec.metadata.?;
        try std.testing.expectEqual(@as(u64, sample.bytes.len), meta.original_size);
        try std.testing.expectEqual(up_parsed.value.data_shards + up_parsed.value.parity_shards, rec.shards.len);

        var remote_count: usize = 0;
        var local_count: usize = 0;
        for (rec.shards) |si| {
            try std.testing.expect(!si.remote_queue);
            if (std.fs.path.isAbsolute(si.uri)) {
                local_count += 1;
                const disk_bytes = try read_all_file(io, arena.allocator(), si.uri);
                try std.testing.expectEqual(@as(usize, @intCast(meta.shard_size)), disk_bytes.len);
            } else {
                remote_count += 1;
                const peer_node = find_node_by_ip(&nodes, si.uri) orelse return error.UnknownPeerIp;
                const peer_data_dir = try std.fs.path.join(arena.allocator(), &.{ peer_node.app_dir, "data" });
                var ps = try store.ShardStore.init(io, alloc, peer_data_dir);
                defer ps.deinit(alloc);

                const peer_shard_uri = (try ps.get_shard_uri(arena.allocator(), file_hash, si.idx)) orelse
                    return error.MissingRemoteShardRecord;
                try std.testing.expect(std.fs.path.isAbsolute(peer_shard_uri));
                const peer_bytes = try read_all_file(io, arena.allocator(), peer_shard_uri);
                try std.testing.expectEqual(@as(usize, @intCast(meta.shard_size)), peer_bytes.len);
            }
        }
        try std.testing.expect(local_count >= 1);
        try std.testing.expect(remote_count >= 2);
    }

    // 3. Round-trip download & reconstruction with all nodes online.
    const out_full = try std.fs.path.join(alloc, &.{ root_dir, "recovered_full.bin" });
    defer alloc.free(out_full);
    {
        var dl_resp = try nodes[0].admin_download_raw(io, alloc, up_parsed.value.hash, out_full);
        defer dl_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, dl_resp.status);

        const recovered = try read_all_file(io, alloc, out_full);
        defer alloc.free(recovered);
        try std.testing.expectEqualSlices(u8, sample.bytes, recovered);
    }

    // 4. Chaos test: SIGKILL f.high (node-1) + f.low (node-3) peers simultaneously.
    const node1_ip = try alloc.dupe(u8, nodes[1].ip.?);
    defer alloc.free(node1_ip);

    nodes[1].sigkill(io);
    nodes[3].sigkill(io);

    // Download & reconstruction MUST still succeed after losing f.high + f.low peers.
    const out_chaos = try std.fs.path.join(alloc, &.{ root_dir, "recovered_chaos.bin" });
    defer alloc.free(out_chaos);
    {
        var dl_resp = try nodes[0].admin_download_raw(io, alloc, up_parsed.value.hash, out_chaos);
        defer dl_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, dl_resp.status);

        const recovered = try read_all_file(io, alloc, out_chaos);
        defer alloc.free(recovered);
        try std.testing.expectEqualSlices(u8, sample.bytes, recovered);
    }

    // 5. Exceeding fault tolerance: SIGKILL one more peer (node-2, now 2 HA + 1 LA dead).
    nodes[2].sigkill(io);

    const out_fail = try std.fs.path.join(alloc, &.{ root_dir, "recovered_fail.bin" });
    defer alloc.free(out_fail);
    {
        var dl_resp = try nodes[0].admin_download_raw(io, alloc, up_parsed.value.hash, out_fail);
        defer dl_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.service_unavailable, dl_resp.status);

        const err_parsed = try std.json.parseFromSlice(AdminErrorResp, alloc, dl_resp.body, .{
            .ignore_unknown_fields = true,
        });
        defer err_parsed.deinit();
        try std.testing.expectEqualStrings("InsufficientShards", err_parsed.value.@"error");
    }

    // 6. Node restart persistence: restart killed node-1 with its existing tsnet/ and data/ dirs.
    try nodes[1].start(io, alloc, &env);
    try std.testing.expectEqualStrings(node1_ip, nodes[1].ip.?);
    try wait_converged(io, alloc, &.{nodes[1]}, specs.len - 1);

    // Download & reconstruction MUST succeed again using shards persisted by node-1.
    // (Give WireGuard/disco a brief moment to re-establish session if needed.)
    const out_restart = try std.fs.path.join(alloc, &.{ root_dir, "recovered_restart.bin" });
    defer alloc.free(out_restart);
    {
        var succeeded = false;
        var attempt: usize = 0;
        while (attempt < 5) : (attempt += 1) {
            var dl_resp = try nodes[0].admin_download_raw(io, alloc, up_parsed.value.hash, out_restart);
            defer dl_resp.deinit(alloc);
            if (dl_resp.status == .ok) {
                const recovered = try read_all_file(io, alloc, out_restart);
                defer alloc.free(recovered);
                try std.testing.expectEqualSlices(u8, sample.bytes, recovered);
                succeeded = true;
                break;
            }
            try io.sleep(.fromMilliseconds(500), .awake);
        }
        try std.testing.expect(succeeded);
    }
}

test "e2e: edge cases - 0-byte file, unaligned small file, 0-free-space exclusion, and insufficient capacity" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root_len = try tmp.dir.realPath(io, &root_buf);
    const root_dir = root_buf[0..root_len];

    var env = try build_clean_env(alloc);
    defer env.deinit();

    var tc = try TestControl.start(io, alloc, &env);
    defer tc.deinit(io, alloc);

    const specs = [_]NodeSpec{
        .{ .hostname = "edge-0", .availability = .high, .capacity_bytes = 256 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 } },
        .{ .hostname = "edge-1", .availability = .high, .capacity_bytes = 256 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 } },
        .{ .hostname = "edge-2", .availability = .high, .capacity_bytes = 256 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 } },
        .{ .hostname = "edge-zero", .availability = .high, .capacity_bytes = 0, .fault_tolerance = .{ .high = 1, .low = 0 } },
    };

    var nodes: [specs.len]NodeProc = undefined;
    var initialized: usize = 0;
    defer {
        for (nodes[0..initialized]) |*n| n.deinit(io, alloc);
    }

    for (specs, 0..) |spec, idx| {
        nodes[idx] = try NodeProc.init(io, alloc, root_dir, tc.control_url, spec);
        initialized += 1;
        try nodes[idx].start(io, alloc, &env);
    }

    try wait_converged(io, alloc, &nodes, specs.len - 1);

    // 1. 0-byte file round-trip.
    {
        const empty = try write_pattern_file(io, alloc, root_dir, "empty.bin", 0, 0);
        defer alloc.free(empty.path);
        defer alloc.free(empty.bytes);

        var up_resp = try nodes[0].admin_upload_raw(io, alloc, empty.path);
        defer up_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, up_resp.status);

        const up = try std.json.parseFromSlice(AdminUploadResp, alloc, up_resp.body, .{ .ignore_unknown_fields = true });
        defer up.deinit();
        try std.testing.expectEqual(@as(u64, 0), up.value.original_size);

        const out_path = try std.fs.path.join(alloc, &.{ root_dir, "empty_out.bin" });
        defer alloc.free(out_path);
        var dl_resp = try nodes[0].admin_download_raw(io, alloc, up.value.hash, out_path);
        defer dl_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, dl_resp.status);

        const recovered = try read_all_file(io, alloc, out_path);
        defer alloc.free(recovered);
        try std.testing.expectEqual(@as(usize, 0), recovered.len);
    }

    // 2. Unaligned 17-byte file round-trip.
    {
        const small = try write_pattern_file(io, alloc, root_dir, "small17.bin", 17, 0x91);
        defer alloc.free(small.path);
        defer alloc.free(small.bytes);

        var up_resp = try nodes[0].admin_upload_raw(io, alloc, small.path);
        defer up_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, up_resp.status);

        const up = try std.json.parseFromSlice(AdminUploadResp, alloc, up_resp.body, .{ .ignore_unknown_fields = true });
        defer up.deinit();

        const out_path = try std.fs.path.join(alloc, &.{ root_dir, "small17_out.bin" });
        defer alloc.free(out_path);
        var dl_resp = try nodes[0].admin_download_raw(io, alloc, up.value.hash, out_path);
        defer dl_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.ok, dl_resp.status);

        const recovered = try read_all_file(io, alloc, out_path);
        defer alloc.free(recovered);
        try std.testing.expectEqualSlices(u8, small.bytes, recovered);
    }

    // 3. Verify 0-free-space peer (edge-zero) received 0 shards.
    {
        const zero_st = try nodes[3].admin_status(io, alloc);
        defer zero_st.deinit();
        try std.testing.expectEqual(@as(u64, 0), zero_st.value.used_capacity);
    }

    // 4. Insufficient cluster capacity (1 MiB file > 768 KiB cluster).
    {
        const huge = try write_pattern_file(io, alloc, root_dir, "huge.bin", 1024 * 1024, 0x55);
        defer alloc.free(huge.path);
        defer alloc.free(huge.bytes);

        var up_resp = try nodes[0].admin_upload_raw(io, alloc, huge.path);
        defer up_resp.deinit(alloc);
        try std.testing.expectEqual(std.http.Status.insufficient_storage, up_resp.status);

        const err_parsed = try std.json.parseFromSlice(AdminErrorResp, alloc, up_resp.body, .{
            .ignore_unknown_fields = true,
        });
        defer err_parsed.deinit();
        try std.testing.expectEqualStrings("InsufficientClusterCapacity", err_parsed.value.@"error");
    }
}

test "e2e: peer /upload_shard 500 and 507 failure handling falls back to local remote_queue" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var root_buf: [std.fs.max_path_bytes]u8 = undefined;
    const root_len = try tmp.dir.realPath(io, &root_buf);
    const root_dir = root_buf[0..root_len];

    var env = try build_clean_env(alloc);
    defer env.deinit();

    var tc = try TestControl.start(io, alloc, &env);
    defer tc.deinit(io, alloc);

    const specs = [_]NodeSpec{
        .{ .hostname = "fail-0", .availability = .high, .capacity_bytes = 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 } },
        .{ .hostname = "fail-ok", .availability = .high, .capacity_bytes = 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 } },
        .{ .hostname = "fail-500", .availability = .high, .capacity_bytes = 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 }, .fail_upload_status = 500 },
        .{ .hostname = "fail-507", .availability = .high, .capacity_bytes = 1024 * 1024, .fault_tolerance = .{ .high = 1, .low = 0 }, .fail_upload_status = 507 },
    };

    var nodes: [specs.len]NodeProc = undefined;
    var initialized: usize = 0;
    defer {
        for (nodes[0..initialized]) |*n| n.deinit(io, alloc);
    }

    for (specs, 0..) |spec, idx| {
        nodes[idx] = try NodeProc.init(io, alloc, root_dir, tc.control_url, spec);
        initialized += 1;
        try nodes[idx].start(io, alloc, &env);
    }

    try wait_converged(io, alloc, &nodes, specs.len - 1);

    const sample = try write_pattern_file(io, alloc, root_dir, "fallback.bin", 64 * 1024, 0xc3);
    defer alloc.free(sample.path);
    defer alloc.free(sample.bytes);

    var up_resp = try nodes[0].admin_upload_raw(io, alloc, sample.path);
    defer up_resp.deinit(alloc);
    try std.testing.expectEqual(std.http.Status.ok, up_resp.status);

    const up = try std.json.parseFromSlice(AdminUploadResp, alloc, up_resp.body, .{ .ignore_unknown_fields = true });
    defer up.deinit();

    var file_hash: [shard.HASH_LENGTH]u8 = undefined;
    _ = try std.fmt.hexToBytes(&file_hash, up.value.hash);

    // Verify failing peers stored 0 shards while uploader queued those shards locally with remote_queue = true.
    {
        const st500 = try nodes[2].admin_status(io, alloc);
        defer st500.deinit();
        try std.testing.expectEqual(@as(u64, 0), st500.value.used_capacity);

        const st507 = try nodes[3].admin_status(io, alloc);
        defer st507.deinit();
        try std.testing.expectEqual(@as(u64, 0), st507.value.used_capacity);

        const node0_data_dir = try std.fs.path.join(alloc, &.{ nodes[0].app_dir, "data" });
        defer alloc.free(node0_data_dir);
        var s0 = try store.ShardStore.init(io, alloc, node0_data_dir);
        defer s0.deinit(alloc);

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const rec = (try s0.get_file_shards(arena.allocator(), file_hash, true)).?;

        var queued_count: usize = 0;
        var remote_ok_count: usize = 0;
        for (rec.shards) |si| {
            if (si.remote_queue) {
                queued_count += 1;
                try std.testing.expect(std.fs.path.isAbsolute(si.uri));
            } else if (!std.fs.path.isAbsolute(si.uri)) {
                remote_ok_count += 1;
                try std.testing.expectEqualStrings(nodes[1].ip.?, si.uri);
            }
        }
        // Both fail-500 and fail-507 must have triggered local remote_queue fallback.
        try std.testing.expect(queued_count >= 2);
        try std.testing.expect(remote_ok_count >= 1);
    }

    // Download & reconstruction still succeeds seamlessly using local queued + healthy remote shards.
    const out_path = try std.fs.path.join(alloc, &.{ root_dir, "fallback_out.bin" });
    defer alloc.free(out_path);
    var dl_resp = try nodes[0].admin_download_raw(io, alloc, up.value.hash, out_path);
    defer dl_resp.deinit(alloc);
    try std.testing.expectEqual(std.http.Status.ok, dl_resp.status);

    const recovered = try read_all_file(io, alloc, out_path);
    defer alloc.free(recovered);
    try std.testing.expectEqualSlices(u8, sample.bytes, recovered);
}
