const std = @import("std");

const config_mod = @import("config.zig");
const tailscale = @import("net/tailscale.zig");
const tools = @import("net/tools.zig");
const server_mod = @import("net/server.zig");
const client_mod = @import("net/client.zig");
const shard = @import("data/shard.zig");
const store = @import("data/store.zig");

pub const CLIENT_NAME = "node1";

const ServeArgs = struct {
    app_dir: []const u8 = "",
    hostname: [:0]const u8 = "",
    control_url: ?[:0]const u8 = null,
    auth_key: ?[:0]const u8 = null,
    port: u16 = tools.DEFAULT_PORT,
    ephemeral: bool = false,
    log_to_stderr: bool = false,
    fail_upload_status: ?std.http.Status = null,
    admin_listen: ?[]const u8 = null,
};

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const alloc = init.gpa;

    var args_it = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer args_it.deinit();

    // Skip argv[0]
    _ = args_it.skip();

    const maybe_cmd = args_it.next();
    if (maybe_cmd) |cmd| {
        if (std.mem.eql(u8, cmd, "serve")) {
            try run_serve(io, alloc, &args_it);
            return;
        }
        if (std.mem.eql(u8, cmd, "--help") or std.mem.eql(u8, cmd, "-h")) {
            const usage =
                \\Usage:
                \\  decentralized_nas serve --app-dir <dir> --hostname <name> [options]
                \\
                \\Options:
                \\  --app-dir <path>           Absolute path to node directory (contains config.json)
                \\  --hostname <name>          Tailscale node hostname
                \\  --control-url <url>        Custom control plane URL (e.g. testcontrol)
                \\  --auth-key <key>           Optional pre-auth key
                \\  --port <port>              Tailnet peer HTTP port (default: 8080)
                \\  --persistent               Register non-ephemeral node (default; persists identity across restarts)
                \\  --ephemeral                Register ephemeral node (auto-removed on disconnect)
                \\  --fail-upload-status <code> Inject HTTP status code on POST /upload_shard (e.g. 500 or 507)
                \\  --admin-listen <ip:port>   Bind local loopback HTTP admin server (e.g. 127.0.0.1:0)
                \\  --log-stderr               Emit tsnet logs to stderr
                \\
            ;
            try std.Io.File.stdout().writeStreamingAll(io, usage);
            return;
        }
        std.debug.print("unknown subcommand: {s}\n", .{cmd});
        return error.InvalidArguments;
    }

    // Default interactive standalone mode
    var ts_node = try tailscale.Node.init(tailscale.Config{
        .hostname = "dev1",
    });
    defer ts_node.disconnect() catch {};

    if (try ts_node.connect(io, alloc)) |url| {
        defer alloc.free(url);
        std.debug.print("{s}\n", .{url});
    }

    var ip_buf: [128]u8 = @splat(0);
    const ip = try ts_node.get_ip(&ip_buf);
    std.debug.print("Tailscale node '{s} ({s})' is online\n", .{
        CLIENT_NAME,
        ip,
    });
}

fn parse_serve_args(it: *std.process.Args.Iterator) !ServeArgs {
    var out: ServeArgs = .{};
    while (it.next()) |arg| {
        if (std.mem.eql(u8, arg, "--app-dir")) {
            out.app_dir = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--hostname")) {
            out.hostname = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--control-url")) {
            out.control_url = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--auth-key")) {
            out.auth_key = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--port")) {
            const p = it.next() orelse return error.MissingArgument;
            out.port = try std.fmt.parseInt(u16, p, 10);
        } else if (std.mem.eql(u8, arg, "--persistent")) {
            out.ephemeral = false;
        } else if (std.mem.eql(u8, arg, "--ephemeral")) {
            out.ephemeral = true;
        } else if (std.mem.eql(u8, arg, "--log-stderr")) {
            out.log_to_stderr = true;
        } else if (std.mem.eql(u8, arg, "--fail-upload-status")) {
            const code_str = it.next() orelse return error.MissingArgument;
            const code = try std.fmt.parseInt(u10, code_str, 10);
            out.fail_upload_status = @enumFromInt(code);
        } else if (std.mem.eql(u8, arg, "--admin-listen")) {
            out.admin_listen = it.next() orelse return error.MissingArgument;
        } else {
            std.debug.print("unknown flag: {s}\n", .{arg});
            return error.InvalidArguments;
        }
    }

    if (out.app_dir.len == 0 or out.hostname.len == 0) {
        std.debug.print("--app-dir and --hostname are required\n", .{});
        return error.MissingArgument;
    }
    return out;
}

const AdminPeer = struct {
    hostname: []const u8,
    ip: []const u8,
    online: bool,
};

const AdminStatusResponse = struct {
    hostname: []const u8,
    ip: []const u8,
    port: u16,
    backend_state: []const u8,
    used_capacity: u64,
    total_capacity: u64,
    peers: []const AdminPeer,
};

const AdminUploadRequest = struct {
    file_path: []const u8,
};

const AdminUploadResponse = struct {
    hash: []const u8,
    original_size: u64,
    shard_size: u64,
    data_shards: u32,
    parity_shards: u32,
    duration_ms: u64,
};

const AdminDownloadRequest = struct {
    hash: []const u8,
    out_path: []const u8,
};

const AdminDownloadResponse = struct {
    hash: []const u8,
    size: u64,
    duration_ms: u64,
};

const AdminErrorResponse = struct {
    @"error": []const u8,
};

const AdminServer = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    client: *client_mod.Client,
    hostname: []const u8,
    ip: []const u8,
    port: u16,
    stopping: *std.atomic.Value(bool),

    fn serve(self: *AdminServer, tcp_server: *std.Io.net.Server) void {
        while (!self.stopping.load(.acquire)) {
            const stream = tcp_server.accept(self.io) catch break;
            self.handle_conn(.{ .fd = stream.socket.handle });
        }
    }

    fn handle_conn(self: *AdminServer, conn_val: tailscale.Conn) void {
        var conn = conn_val;
        defer conn.close();

        const f = conn.file();
        var read_buf: [16 * 1024]u8 = undefined;
        var write_buf: [16 * 1024]u8 = undefined;
        var fr = f.readerStreaming(self.io, &read_buf);
        var fw = f.writerStreaming(self.io, &write_buf);

        var http_server = std.http.Server.init(&fr.interface, &fw.interface);
        while (!self.stopping.load(.acquire)) {
            var req = http_server.receiveHead() catch break;
            const keep_alive = req.head.keep_alive;
            self.handle_req(&req) catch break;
            if (!keep_alive or self.stopping.load(.acquire)) break;
        }
    }

    fn handle_req(self: *AdminServer, req: *std.http.Server.Request) !void {
        const method = req.head.method;
        const target = req.head.target;

        if (method == .GET and std.mem.eql(u8, target, "/admin/status")) {
            try self.handle_status(req);
            return;
        }
        if (method == .POST and std.mem.eql(u8, target, "/admin/upload")) {
            try self.handle_upload(req);
            return;
        }
        if (method == .POST and std.mem.eql(u8, target, "/admin/download")) {
            try self.handle_download(req);
            return;
        }
        if (method == .POST and std.mem.eql(u8, target, "/admin/shutdown")) {
            self.stopping.store(true, .release);
            try req.respond("{\"ok\":true}", .{
                .status = .ok,
                .keep_alive = false,
                .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
            });
            return;
        }

        try req.respond("{\"error\":\"not_found\"}", .{
            .status = .not_found,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }

    fn handle_status(self: *AdminServer, req: *std.http.Server.Request) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();

        const node = self.client.ts_node orelse return error.NotInitialized;
        const cfg = self.client.config orelse return error.NotInitialized;
        const st = try node.get_status(a);

        var peers_list: std.ArrayList(AdminPeer) = .empty;
        if (st.value.Peer) |peers_map| {
            for (peers_map.map.values()) |p| {
                const ips = p.TailscaleIPs orelse &.{};
                const peer_ip = if (ips.len > 0) ips[0] else "";
                try peers_list.append(a, .{
                    .hostname = p.HostName,
                    .ip = peer_ip,
                    .online = p.Online,
                });
            }
        }

        const resp: AdminStatusResponse = .{
            .hostname = self.hostname,
            .ip = self.ip,
            .port = self.port,
            .backend_state = st.value.BackendState,
            .used_capacity = self.client.used_capacity(),
            .total_capacity = cfg.capacity_bytes,
            .peers = peers_list.items,
        };

        const body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(resp, .{})});
        try req.respond(body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }

    fn handle_upload(self: *AdminServer, req: *std.http.Server.Request) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();

        var body_buf: [4096]u8 = undefined;
        const reader = try req.readerExpectContinue(&body_buf);
        const raw = try reader.allocRemaining(a, .limited(64 * 1024));

        const parsed = std.json.parseFromSlice(AdminUploadRequest, a, raw, .{
            .ignore_unknown_fields = true,
        }) catch {
            try respond_json_error(a, req, .bad_request, "InvalidJson");
            return;
        };

        const start_ts = std.Io.Timestamp.now(self.io, .boot);
        const res = self.client.upload_file(self.io, self.alloc, parsed.value.file_path, .{}) catch |err| {
            const status: std.http.Status = switch (err) {
                error.InsufficientClusterCapacity,
                error.InsufficientNodes,
                error.InvalidFaultTolerance,
                => .insufficient_storage,
                error.FileNotFound => .not_found,
                else => .internal_server_error,
            };
            try respond_json_error(a, req, status, @errorName(err));
            return;
        };
        const elapsed_ns = start_ts.untilNow(self.io, .boot).nanoseconds;
        const duration_ms: u64 = if (elapsed_ns > 0) @intCast(@divTrunc(elapsed_ns, std.time.ns_per_ms)) else 0;

        const hash_hex = try std.fmt.allocPrint(a, "{x}", .{&res.hash});
        const resp: AdminUploadResponse = .{
            .hash = hash_hex,
            .original_size = res.original_size,
            .shard_size = res.shard_size,
            .data_shards = res.shard_counts.data,
            .parity_shards = res.shard_counts.parity,
            .duration_ms = duration_ms,
        };
        const out_body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(resp, .{})});
        try req.respond(out_body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }

    fn handle_download(self: *AdminServer, req: *std.http.Server.Request) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();

        var body_buf: [4096]u8 = undefined;
        const reader = try req.readerExpectContinue(&body_buf);
        const raw = try reader.allocRemaining(a, .limited(64 * 1024));

        const parsed = std.json.parseFromSlice(AdminDownloadRequest, a, raw, .{
            .ignore_unknown_fields = true,
        }) catch {
            try respond_json_error(a, req, .bad_request, "InvalidJson");
            return;
        };

        if (parsed.value.hash.len != shard.HASH_LENGTH * 2) {
            try respond_json_error(a, req, .bad_request, "InvalidHash");
            return;
        }
        var file_hash: [shard.HASH_LENGTH]u8 = undefined;
        _ = std.fmt.hexToBytes(&file_hash, parsed.value.hash) catch {
            try respond_json_error(a, req, .bad_request, "InvalidHash");
            return;
        };

        const start_ts = std.Io.Timestamp.now(self.io, .boot);
        const bytes = self.client.download_file(self.io, self.alloc, file_hash) catch |err| {
            const status: std.http.Status = switch (err) {
                error.InsufficientShards => .service_unavailable,
                error.FileNotFound => .not_found,
                else => .internal_server_error,
            };
            try respond_json_error(a, req, status, @errorName(err));
            return;
        };
        defer self.alloc.free(bytes);
        const elapsed_ns = start_ts.untilNow(self.io, .boot).nanoseconds;
        const duration_ms: u64 = if (elapsed_ns > 0) @intCast(@divTrunc(elapsed_ns, std.time.ns_per_ms)) else 0;

        const f = try std.Io.Dir.createFileAbsolute(self.io, parsed.value.out_path, .{});
        defer f.close(self.io);
        if (bytes.len > 0) {
            try f.writePositionalAll(self.io, bytes, 0);
        }

        const resp: AdminDownloadResponse = .{
            .hash = parsed.value.hash,
            .size = bytes.len,
            .duration_ms = duration_ms,
        };
        const out_body = try std.fmt.allocPrint(a, "{f}", .{std.json.fmt(resp, .{})});
        try req.respond(out_body, .{
            .status = .ok,
            .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
        });
    }
};

fn respond_json_error(
    alloc: std.mem.Allocator,
    req: *std.http.Server.Request,
    status: std.http.Status,
    err_name: []const u8,
) !void {
    const body = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(AdminErrorResponse{ .@"error" = err_name }, .{})});
    try req.respond(body, .{
        .status = status,
        .extra_headers = &.{.{ .name = "content-type", .value = "application/json" }},
    });
}

fn run_serve(io: std.Io, alloc: std.mem.Allocator, args_it: *std.process.Args.Iterator) !void {
    const opts = try parse_serve_args(args_it);

    {
        var app_dir_handle = try std.Io.Dir.openDirAbsolute(io, opts.app_dir, .{});
        defer app_dir_handle.close(io);
        try app_dir_handle.createDirPath(io, "tsnet");
        try app_dir_handle.createDirPath(io, "data");
    }

    const state_dir = try std.fs.path.joinZ(alloc, &.{ opts.app_dir, "tsnet" });
    defer alloc.free(state_dir);

    const config_uri = try std.fs.path.join(alloc, &.{ opts.app_dir, "config.json" });
    defer alloc.free(config_uri);
    const cfg = try config_mod.import_from_file(io, alloc, config_uri);

    const data_dir = try std.fs.path.join(alloc, &.{ opts.app_dir, "data" });
    defer alloc.free(data_dir);
    var shard_store = try store.ShardStore.init(io, alloc, data_dir);
    defer shard_store.deinit(alloc);

    var ts_node = try tailscale.Node.init(.{
        .hostname = opts.hostname,
        .state_dir = state_dir,
        .control_url = opts.control_url,
        .auth_key = opts.auth_key,
        .ephemeral = opts.ephemeral,
        .log_to_stderr = opts.log_to_stderr,
    });
    defer ts_node.disconnect() catch {};

    if (try ts_node.connect(io, alloc)) |auth_url| {
        alloc.free(auth_url);
    }
    const since_online = std.Io.Timestamp.now(io, .real);

    var c = client_mod.Client.init(&ts_node, &cfg, &shard_store, opts.port);

    var ip_buf: [128]u8 = @splat(0);
    const ip = try ts_node.get_ipv4(&ip_buf);

    var listen_addr_buf: [32]u8 = undefined;
    const listen_slice = try std.fmt.bufPrint(listen_addr_buf[0 .. listen_addr_buf.len - 1], ":{d}", .{opts.port});
    listen_addr_buf[listen_slice.len] = 0;
    const listen_addr_z: [:0]const u8 = listen_addr_buf[0..listen_slice.len :0];

    var ts_listener = try ts_node.listen("tcp", listen_addr_z);
    defer ts_listener.close();

    var peer_server = server_mod.Server.init(io, alloc, cfg, &shard_store, since_online, opts.fail_upload_status);
    const peer_thread = try std.Thread.spawn(.{}, server_mod.Server.serve_tailscale, .{ &peer_server, &ts_listener });
    defer {
        peer_server.stop();
        ts_listener.close();
        peer_thread.join();
    }

    var admin_tcp: ?std.Io.net.Server = null;
    defer if (admin_tcp) |*s| s.deinit(io);

    var admin_addr_buf: [64]u8 = undefined;
    var admin_addr_str: ?[]const u8 = null;
    if (opts.admin_listen) |listen_spec| {
        const addr = try std.Io.net.IpAddress.parseLiteral(listen_spec);
        admin_tcp = try addr.listen(io, .{ .reuse_address = true });
        const bound_port = admin_tcp.?.socket.address.getPort();
        admin_addr_str = try std.fmt.bufPrint(&admin_addr_buf, "127.0.0.1:{d}", .{bound_port});
    }

    const ReadyLine = struct {
        hostname: []const u8,
        ip: []const u8,
        port: u16,
        admin_addr: ?[]const u8,
    };
    const ready_json = try std.fmt.allocPrint(alloc, "{f}\n", .{std.json.fmt(ReadyLine{
        .hostname = opts.hostname,
        .ip = ip,
        .port = opts.port,
        .admin_addr = admin_addr_str,
    }, .{})});
    defer alloc.free(ready_json);
    try std.Io.File.stdout().writeStreamingAll(io, ready_json);

    if (admin_tcp) |*tcp_srv| {
        var admin_srv = AdminServer{
            .io = io,
            .alloc = alloc,
            .client = &c,
            .hostname = opts.hostname,
            .ip = ip,
            .port = opts.port,
            .stopping = &peer_server.stopping,
        };
        admin_srv.serve(tcp_srv);
    } else {
        while (!peer_server.stopping.load(.acquire)) {
            try io.sleep(.fromMilliseconds(250), .awake);
        }
    }
}
