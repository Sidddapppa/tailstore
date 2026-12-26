---
id: 6
title: Async per-shard file upload and peer status discovery
status: review
priority: medium
created: 2026-12-26T00:30:27.505540144-06:00
updated: 2026-12-26T00:37:17.696547109-06:00
tags:
    - networking
    - client
    - async
class: standard
---

Make `upload_file` in `src/net/client.zig` execute peer `/status` discovery and per-shard upload/local-write operations concurrently using Zig 0.17 `std.Io` primitives, with bounded concurrency, per-request timeouts, zero-copy HTTP body streaming, and thread-safe SQLite persistence.

## Motivation

Currently `upload_file` queries each peer `/status` sequentially and uploads/writes every data and parity shard one by one. Over tailnet links with non-trivial RTT or slow peers, total upload latency scales linearly with the sum of all peer round-trips rather than the slowest peer. In addition, `upload_shard` copies the entire shard payload via `shard_info.to_bytes(alloc)` before sending, and `ShardStore` opens SQLite in `.MultiThread` mode with a shared `SAVEPOINT store_shard_sp` that is unsafe under concurrent callers.

## Design

### 1. Thread-Safe `ShardStore` (`src/data/store.zig`)
- Store `io: std.Io` and `mutex: std.Io.Mutex = .init` on `ShardStore`.
- Guard `store_file`, `store_shard`, `get_file_shards`, and `delete_file` with `try self.mutex.lock(self.io); defer self.mutex.unlock(self.io);`.
- Allows each shard worker to persist its row to SQLite as soon as its upload or local write completes without savepoint or `.MultiThread` connection races.

### 2. Configurable `UploadOptions` (`src/net/client.zig`)
- `max_concurrent_uploads: usize = 8` — global cap on simultaneous in-flight shard operations (tunable down to 1-2 for cellular/mobile power budgets).
- `max_concurrent_per_peer: usize = 1` — per-peer concurrency cap (default `1` reuses a single HTTP/1.1 keep-alive connection per peer and avoids N redundant TCP handshakes / competing congestion ramps over WireGuard/gVisor; tunable for A/B benchmarking).
- `status_timeout: std.Io.Duration = .fromSeconds(5)` — per-peer `/status` timeout.
- `upload_timeout: std.Io.Duration = .fromSeconds(30)` — per-shard remote upload timeout.
- Keep `upload_file(io, backing_alloc, client, file_uri)` as a convenience wrapper calling `upload_file_with_options(..., .{})`.

### 3. Async Peer `/status` Discovery
- Fan out `get_status` across `peer_uris` using `std.Io.Group` (`group.async`) bounded by `max_concurrent_uploads`.
- Race each `get_status` call against `io.sleep(opts.status_timeout, .awake)` via `std.Io.Select` (`cancelDiscard`) so an unresponsive peer does not stall discovery.
- Write each peer result into a pre-allocated slot `status_results[i]` using the thread-safe `backing_alloc` (never the non-thread-safe `ArenaAllocator`), then collect reachable peers into `nodes_info` after `group.await(io)`.

### 4. Async Per-Shard Upload and Local Write Dispatch
- Flatten the duplicated data-shard and parity-shard loops into an internal testable helper `dispatch_shards(...)` operating on a uniform slice of shard tasks (`shard_idx`, `data`, `allocation_idx`, `target`).
- Spawn one `std.Io.Group` task per shard (`defer group.cancel(io)` for structured cancellation safety).
- Lock ordering for remote shards: acquire `peer_sems[allocation_idx]` first, then `global_sem` (release in reverse). A slow peer with multiple shards never starves global slots needed by faster peers, and no deadlock is possible.
- Worker tasks use the thread-safe `backing_alloc` for any heap allocations (e.g., local shard path construction, freed immediately after `store_shard`).
- Remote upload failure or timeout falls back to `write_local_shard(...)` + `store_shard(..., owned=true, remote_queue=true)`.
- Unrecoverable local I/O or DB errors are captured per-shard in pre-allocated result slots and surfaced after `group.await(io)` (canceling remaining tasks on fatal error / cancellation).

### 5. Zero-Copy Streaming `upload_shard` + Timeout
- Replace `shard_info.to_bytes(alloc)` + `client.fetch` with `client.request(.POST, uri, .{ .redirect_behavior = .unhandled, .keep_alive = true })`.
- Set `req.transfer_encoding = .{ .content_length = shard.ShardInfo.HEADER_SIZE + shard_data.len }`.
- Write the 36-byte header (`[32-byte file_hash][4-byte LE idx]`) from a stack buffer followed directly by `shard_data` into `body.writer`, eliminating full-shard heap copies per in-flight upload.
- Drain the HTTP response body so the connection returns cleanly to `client.connection_pool` for keep-alive reuse.
- Enforce `opts.upload_timeout` via `std.Io.Select` racing the upload against `io.sleep`.

### 6. Verification & Unit Tests
- Add concurrent `ShardStore` test in `src/data/store.zig` verifying parallel `store_shard` calls do not race or lose rows.
- Add local loopback `std.http.Server` mock-peer tests in `src/net/client.zig`:
  - Parallel `/status` discovery skips failing/timed-out peers and completes concurrently.
  - Parallel shard dispatch uploads to multiple slow peers concurrently (wall time proves parallelism) and verifies exact wire format (`[hash][idx_le][data]`) and SQLite rows.
  - Per-peer serialization (`max_concurrent_per_peer = 1`) limits concurrent in-flight requests per peer to 1 and reuses keep-alive.
  - Peer HTTP 500 and peer timeout fall back to local shard file + `remote_queue = true` in `ShardStore`.
  - Leak-free execution under `std.testing.allocator`.

## Worktree
- Branch: `async-file-upload` (`.worktrees/async-file-upload`)

[[2026-12-26]] Sat 00:37
Implemented async per-shard upload and peer /status discovery in worktree .worktrees/async-file-upload (branch async-file-upload). Added std.Io.Mutex synchronization to ShardStore, configurable UploadOptions (global + per-peer semaphores, per-request timeouts), zero-copy streaming upload_shard, and loopback mock-HTTP tests. Verified 168/168 tests passing via zig build test.
