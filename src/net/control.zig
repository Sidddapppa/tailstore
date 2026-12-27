const std = @import("std");

const tailscale = @import("tailscale.zig");
const http = @import("http.zig");

pub const DEFAULT_SOCKET_NAME = "control.sock";
const MAX_CONTROL_BODY: usize = 1024 * 1024;

pub const ControlError = error{
    NotAbsolutePath,
    HttpError,
    InvalidResponse,
};

pub fn default_socket_path(alloc: std.mem.Allocator, app_dir: []const u8) ![]u8 {
    return std.fs.path.join(alloc, &.{ app_dir, DEFAULT_SOCKET_NAME });
}

pub const ReadyLine = struct {
    hostname: []const u8,
    ip: []const u8,
    port: u16,
    control_socket: []const u8,
};

pub const Peer = struct {
    hostname: []const u8,
    ip: []const u8,
    online: bool,
};

pub const StatusResponse = struct {
    hostname: []const u8,
    ip: []const u8,
    port: u16,
    backend_state: []const u8,
    used_capacity: u64,
    total_capacity: u64,
    peers: []const Peer,
};

pub const UploadRequest = struct {
    file_path: []const u8,
};

pub const UploadResponse = struct {
    hash: []const u8,
    original_size: u64,
    shard_size: u64,
    data_shards: u32,
    parity_shards: u32,
    duration_ms: u64,
};

pub const DownloadRequest = struct {
    hash: []const u8,
    out_path: ?[]const u8 = null,
};

pub const DownloadResponse = struct {
    hash: []const u8,
    file_path: []const u8,
    size: u64,
    duration_ms: u64,
};

pub const ErrorResponse = struct {
    @"error": []const u8,
};

/// Client for communicating with a running daemon over its local Unix domain control socket.
pub const ControlClient = struct {
    io: std.Io,
    socket_path: []const u8,

    pub fn init(io: std.Io, socket_path: []const u8) ControlClient {
        return .{
            .io = io,
            .socket_path = socket_path,
        };
    }

    pub fn request_raw(
        self: ControlClient,
        alloc: std.mem.Allocator,
        method: std.http.Method,
        path: []const u8,
        payload: ?[]const u8,
    ) !http.Response {
        const addr = try std.Io.net.UnixAddress.init(self.socket_path);
        const stream = try addr.connect(self.io);
        var conn: tailscale.Conn = .{ .fd = stream.socket.handle };
        defer conn.close();

        const parts: []const []const u8 = if (payload) |body| &.{body} else &.{};
        return http.send_once(
            self.io,
            conn.file(),
            method,
            path,
            parts,
            .{
                .host = "localhost",
                .content_type = if (payload != null) "application/json" else null,
                .max_body_bytes = MAX_CONTROL_BODY,
            },
            alloc,
        ) catch |err| switch (err) {
            http.HttpError.InvalidResponse => ControlError.InvalidResponse,
            else => ControlError.HttpError,
        };
    }

    pub fn status_raw(self: ControlClient, alloc: std.mem.Allocator) !http.Response {
        return self.request_raw(alloc, .GET, "/status", null);
    }

    pub fn status(self: ControlClient, alloc: std.mem.Allocator) !std.json.Parsed(StatusResponse) {
        var resp = try self.status_raw(alloc);
        defer resp.deinit(alloc);
        if (resp.status != .ok) return ControlError.HttpError;

        return try std.json.parseFromSlice(StatusResponse, alloc, resp.body, .{
            .ignore_unknown_fields = true,
            .allocate = .alloc_always,
        });
    }

    pub fn upload_raw(self: ControlClient, alloc: std.mem.Allocator, file_path: []const u8) !http.Response {
        const req_body = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(UploadRequest{
            .file_path = file_path,
        }, .{})});
        defer alloc.free(req_body);

        return self.request_raw(alloc, .POST, "/upload", req_body);
    }

    pub fn download_raw(
        self: ControlClient,
        alloc: std.mem.Allocator,
        hash_hex: []const u8,
        out_path: ?[]const u8,
    ) !http.Response {
        const req_body = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(DownloadRequest{
            .hash = hash_hex,
            .out_path = out_path,
        }, .{})});
        defer alloc.free(req_body);

        return self.request_raw(alloc, .POST, "/download", req_body);
    }

    pub fn shutdown(self: ControlClient, alloc: std.mem.Allocator) !void {
        var resp = try self.request_raw(alloc, .POST, "/shutdown", null);
        defer resp.deinit(alloc);
        if (resp.status != .ok) return ControlError.HttpError;
    }
};
