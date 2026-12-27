const std = @import("std");

const config_mod = @import("config.zig");
const tailscale = @import("net/tailscale.zig");
const http = @import("net/http.zig");
const protocol = @import("net/protocol.zig");
const control_mod = @import("net/control.zig");
const server_mod = @import("net/server.zig");
const store = @import("data/store.zig");
const disk = @import("data/disk.zig");

pub const CLIENT_NAME = "node1";

const ServeArgs = struct {
    app_dir: []const u8 = "",
    ts: tailscale.Config = .{
        .hostname = "",
        .ephemeral = false,
    },
    port: u16 = protocol.DEFAULT_PORT,
    fail_upload_status: ?std.http.Status = null,
    control_socket: ?[]const u8 = null,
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
        if (std.mem.eql(u8, cmd, "status")) {
            try run_control_status(io, alloc, &args_it);
            return;
        }
        if (std.mem.eql(u8, cmd, "upload")) {
            try run_control_upload(io, alloc, &args_it);
            return;
        }
        if (std.mem.eql(u8, cmd, "download")) {
            try run_control_download(io, alloc, &args_it);
            return;
        }
        if (std.mem.eql(u8, cmd, "shutdown")) {
            try run_control_shutdown(io, alloc, &args_it);
            return;
        }
        if (std.mem.eql(u8, cmd, "--help") or std.mem.eql(u8, cmd, "-h")) {
            const usage =
                \\Usage:
                \\  tailstore serve --app-dir <dir> --hostname <name> [options]
                \\  tailstore status (--app-dir <dir> | --socket <path>)
                \\  tailstore upload (--app-dir <dir> | --socket <path>) <file_path>
                \\  tailstore download (--app-dir <dir> | --socket <path>) <hash> [--out <path>]
                \\  tailstore shutdown (--app-dir <dir> | --socket <path>)
                \\
                \\Serve Options:
                \\  --app-dir <path>           Absolute path to node directory (contains config.json)
                \\  --hostname <name>          Tailscale node hostname
                \\  --control-url <url>        Custom control plane URL (e.g. testcontrol)
                \\  --auth-key <key>           Optional pre-auth key
                \\  --port <port>              Tailnet peer HTTP port (default: 8080)
                \\  --control-socket <path>    Unix domain socket for local control (default: <app-dir>/control.sock)
                \\  --persistent               Register non-ephemeral node (default; persists identity across restarts)
                \\  --ephemeral                Register ephemeral node (auto-removed on disconnect)
                \\  --fail-upload-status <code> Inject HTTP status code on POST /shards/upload (e.g. 500 or 507)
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
            out.ts.hostname = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--control-url")) {
            out.ts.control_url = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--auth-key")) {
            out.ts.auth_key = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--port")) {
            const p = it.next() orelse return error.MissingArgument;
            out.port = try std.fmt.parseInt(u16, p, 10);
        } else if (std.mem.eql(u8, arg, "--persistent")) {
            out.ts.ephemeral = false;
        } else if (std.mem.eql(u8, arg, "--ephemeral")) {
            out.ts.ephemeral = true;
        } else if (std.mem.eql(u8, arg, "--log-stderr")) {
            out.ts.log_to_stderr = true;
        } else if (std.mem.eql(u8, arg, "--fail-upload-status")) {
            const code_str = it.next() orelse return error.MissingArgument;
            const code = try std.fmt.parseInt(u10, code_str, 10);
            out.fail_upload_status = @enumFromInt(code);
        } else if (std.mem.eql(u8, arg, "--control-socket")) {
            out.control_socket = it.next() orelse return error.MissingArgument;
        } else {
            std.debug.print("unknown flag: {s}\n", .{arg});
            return error.InvalidArguments;
        }
    }

    if (out.app_dir.len == 0 or out.ts.hostname.len == 0) {
        std.debug.print("--app-dir and --hostname are required\n", .{});
        return error.MissingArgument;
    }
    return out;
}

const ControlTargetArgs = struct {
    socket_path: []u8,
    positional: ?[]const u8 = null,
    out_path: ?[]const u8 = null,

    fn deinit(self: *ControlTargetArgs, alloc: std.mem.Allocator) void {
        alloc.free(self.socket_path);
        self.* = undefined;
    }
};

fn parse_control_args(
    alloc: std.mem.Allocator,
    it: *std.process.Args.Iterator,
    allow_positional: bool,
    allow_out: bool,
) !ControlTargetArgs {
    var app_dir: ?[]const u8 = null;
    var socket_override: ?[]const u8 = null;
    var positional: ?[]const u8 = null;
    var out_path: ?[]const u8 = null;

    while (it.next()) |arg| {
        if (std.mem.eql(u8, arg, "--app-dir")) {
            app_dir = it.next() orelse return error.MissingArgument;
        } else if (std.mem.eql(u8, arg, "--socket") or std.mem.eql(u8, arg, "--control-socket")) {
            socket_override = it.next() orelse return error.MissingArgument;
        } else if (allow_out and std.mem.eql(u8, arg, "--out")) {
            out_path = it.next() orelse return error.MissingArgument;
        } else if (allow_positional and positional == null and !std.mem.startsWith(u8, arg, "--")) {
            positional = arg;
        } else {
            std.debug.print("unknown flag or extra argument: {s}\n", .{arg});
            return error.InvalidArguments;
        }
    }

    const socket_path = if (socket_override) |s|
        try alloc.dupe(u8, s)
    else if (app_dir) |d|
        try control_mod.default_socket_path(alloc, d)
    else {
        std.debug.print("either --app-dir or --socket is required\n", .{});
        return error.MissingArgument;
    };

    return .{
        .socket_path = socket_path,
        .positional = positional,
        .out_path = out_path,
    };
}

fn emit_control_response(io: std.Io, resp: *const http.Response) !void {
    if (resp.status == .ok) {
        try std.Io.File.stdout().writeStreamingAll(io, resp.body);
        try std.Io.File.stdout().writeStreamingAll(io, "\n");
        return;
    }
    try std.Io.File.stderr().writeStreamingAll(io, resp.body);
    try std.Io.File.stderr().writeStreamingAll(io, "\n");
    return error.ControlRequestFailed;
}

fn run_control_status(io: std.Io, alloc: std.mem.Allocator, it: *std.process.Args.Iterator) !void {
    var args = try parse_control_args(alloc, it, false, false);
    defer args.deinit(alloc);

    const cli = control_mod.ControlClient.init(io, args.socket_path);
    var resp = try cli.status_raw(alloc);
    defer resp.deinit(alloc);
    try emit_control_response(io, &resp);
}

fn run_control_upload(io: std.Io, alloc: std.mem.Allocator, it: *std.process.Args.Iterator) !void {
    var args = try parse_control_args(alloc, it, true, false);
    defer args.deinit(alloc);

    const file_path = args.positional orelse {
        std.debug.print("upload requires <file_path>\n", .{});
        return error.MissingArgument;
    };

    const cli = control_mod.ControlClient.init(io, args.socket_path);
    var resp = try cli.upload_raw(alloc, file_path);
    defer resp.deinit(alloc);
    try emit_control_response(io, &resp);
}

fn run_control_download(io: std.Io, alloc: std.mem.Allocator, it: *std.process.Args.Iterator) !void {
    var args = try parse_control_args(alloc, it, true, true);
    defer args.deinit(alloc);

    const hash_hex = args.positional orelse {
        std.debug.print("download requires <hash>\n", .{});
        return error.MissingArgument;
    };

    const cli = control_mod.ControlClient.init(io, args.socket_path);
    var resp = try cli.download_raw(alloc, hash_hex, args.out_path);
    defer resp.deinit(alloc);
    try emit_control_response(io, &resp);
}

fn run_control_shutdown(io: std.Io, alloc: std.mem.Allocator, it: *std.process.Args.Iterator) !void {
    var args = try parse_control_args(alloc, it, false, false);
    defer args.deinit(alloc);

    const cli = control_mod.ControlClient.init(io, args.socket_path);
    try cli.shutdown(alloc);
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
    const shard_store = try store.ShardStore.init(io, data_dir);
    const shard_disk = try disk.ShardDisk.init(io, data_dir);

    var ts_cfg = opts.ts;
    ts_cfg.state_dir = state_dir;
    var ts_node = try tailscale.Node.init(ts_cfg);
    defer ts_node.disconnect() catch {};

    if (try ts_node.connect(io, alloc)) |auth_url| {
        alloc.free(auth_url);
    }
    const since_online = std.Io.Timestamp.now(io, .real);

    var ip_buf: [128]u8 = @splat(0);
    const ip = try ts_node.get_ip(&ip_buf);

    var listen_addr_buf: [32]u8 = undefined;
    const listen_slice = try std.fmt.bufPrint(listen_addr_buf[0 .. listen_addr_buf.len - 1], ":{d}", .{opts.port});
    listen_addr_buf[listen_slice.len] = 0;
    const listen_addr_z: [:0]const u8 = listen_addr_buf[0..listen_slice.len :0];

    var ts_listener = try ts_node.listen("tcp", listen_addr_z);
    defer ts_listener.close();

    const control_socket = if (opts.control_socket) |s|
        try alloc.dupe(u8, s)
    else
        try control_mod.default_socket_path(alloc, opts.app_dir);
    defer alloc.free(control_socket);

    var control_unix = try server_mod.Server.bind_control(io, control_socket);
    defer {
        control_unix.deinit(io);
        server_mod.Server.cleanup_control_socket(io, control_socket);
    }

    const ready_json = try std.fmt.allocPrint(alloc, "{f}\n", .{std.json.fmt(control_mod.ReadyLine{
        .hostname = opts.ts.hostname,
        .ip = ip,
        .port = opts.port,
        .control_socket = control_socket,
    }, .{})});
    defer alloc.free(ready_json);
    try std.Io.File.stdout().writeStreamingAll(io, ready_json);

    var srv: server_mod.Server = .{
        .io = io,
        .alloc = alloc,
        .config = cfg,
        .shard_store = &shard_store,
        .shard_disk = &shard_disk,
        .since_online = since_online,
        .fail_upload_status = opts.fail_upload_status,
        .ts_node = &ts_node,
        .hostname = opts.ts.hostname,
        .ip = ip,
        .port = opts.port,
    };
    try srv.run(&control_unix, &ts_listener);
}
