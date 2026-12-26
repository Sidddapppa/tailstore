---
id: 4
title: Node rebalancing and shard eviction
status: backlog
priority: medium
created: 2026-12-25T17:52:02.398401359-06:00
updated: 2026-12-25T17:52:02.398401359-06:00
tags:
    - storage
    - rebalancing
    - networking
class: standard
---

Implement node-initiated shard eviction and rebalancing when a node changes its allocated storage capacity or leaves the network.

## Overview

When a `tailstore` node changes its allocated storage capacity, the network adapts in two ways:

* **Node added / capacity expanded (lazy absorption):** No existing shards are migrated immediately. Because the placement algorithm prioritizes nodes with the lowest projected utilization, new uploads naturally flow to new or expanded nodes until utilization equalizes.
* **Capacity shrunk (node-initiated eviction):** When a node's quota drops below its current usage (`used_bytes > new_capacity_bytes`), the shrinking node actively initiates rebalancing by evicting shards until usage falls below its new quota (plus a small headroom buffer, e.g. 95% of `new_capacity_bytes`).

Because `tailstore` is purely peer-to-peer with no central coordinator, each file's **owner** is the source of truth for that file's shard map (`store.db`). A shrinking node holding an **unowned** shard (`owned = 0`) does not know where the file's other shards live, so it must coordinate with the owner before dropping or moving shards.

---

## Eviction Approaches

### 1. Owner-Directed 1-Hop Relocation (Preserves Redundancy, 1x Transfer)

Let **Node X** be the shrinking node, **Owner O** be the owner of the file being relocated, and **Peer Y** be the chosen destination.

#### Case A: Unowned Shard (`owned = 0`)
1. **Plan (`X -> O`):** Node X sends `POST /relocate/plan` containing `(file_hash, shard_idx, shard_size)` to Owner O.
2. **Select (`O`):** Owner O looks up the file's full shard placement in its local `store.db`, queries candidate peers' current capacity/health (excluding Node X), and selects the lowest-utilization valid Peer Y using tiered preference:
   * **Tier 1 (Ideal):** Preserves $f$-node fault tolerance ($\sum_{j=1}^f c_{(j)} \le m$) and at most 1 data shard per node ($d_Y \le 1$ if `shard_idx < data_count`).
   * **Tier 2 (Degraded, single-fault-safe):** On small clusters where all remaining peers already hold a shard of the file, allow `c_Y + 1 <= m` (minimizing `c_Y`, preferring `.high` availability) and flag the file `degraded = 1` on Owner O.
   * **Tier 3 (Last resort):** Never place `c_Y + 1 > m` (losing Peer Y alone would lose the file) unless explicitly forced.
3. **Reserve & Authorize (`O -> Y`, `O -> X`):** Owner O requests a short-lived space reservation on Peer Y (returning a `relocation_token`) and replies to Node X with `{ dest_peer: Y, relocation_token }`.
4. **Direct Transfer (`X -> Y`):** Node X streams the shard bytes directly to Peer Y (`POST /shards/upload` with `relocation_token`). Peer Y writes durably to disk, verifies integrity/size, records it in `ShardStore` (`owned = 0, owner_peer_id = O`), and returns a signed/authenticated receipt.
5. **Commit (`X -> O`):** Node X sends `POST /relocate/commit` with the receipt to Owner O. Owner O atomically updates `(file_hash, shard_idx) -> Y` in `store.db` and replies `ACK`.
6. **Delete (`X`):** **Only after receiving `ACK` from Owner O** does Node X delete the local shard file and its row in `store.db`.

#### Case B: Owned Shard (`owned = 1`)
Node X is already the owner (`X == O`), so it executes steps 2–6 locally: select Peer Y, reserve space, stream the shard to Y, update its own `store.db` URI from `file:...` to `peer-Y://...`, and delete the local file.

### 2. Drop-and-Degrade Eviction (Zero-Transfer Fast Shrink)

When Node X wants to reclaim space quickly (e.g., pulling 10 GB from a 30 GB quota) without streaming gigabytes out first:
1. **Candidate selection:** Prioritize files where Node X holds multiple shards (minimizing the number of affected files) until the target reclaim size is reached.
2. **Owner stability check & atomic drop:** Query each file's owner to verify whether the file is currently stable.
   * If stable, Owner O atomically marks Node X's shard(s) as dropped and flags the file as `degraded = 1` so Owner O can rebuild at its convenience (e.g., Wi-Fi/AC power). Node X then deletes its local shard(s) immediately (0x transfer on X).
   * If not stable (e.g., dropping would reduce fault tolerance below acceptable bounds or cause data loss), skip that file and move to the next candidate.
3. **Two-tier shrink limits:**
   * **Soft limit:** Reclaimable bytes from currently stable files that can be safely degraded while still retaining redundancy.
   * **Hard limit:** Additional reclaimable bytes from already-degraded / less-stable files that can still absorb a drop without crossing into data loss (`surviving_shards - dropped >= k`). Never allow dropping below `k` surviving shards.

#### Drop-and-Degrade Design Gaps & Guardrails
* **Offline owners gap:** If a file's owner is offline, Node X cannot verify whether the file is currently stable (another peer may have already dropped/lost a shard). Shards with offline owners cannot be counted in the soft/hard reclaimable limits and must be treated as blocked/deferred until the owner comes online (tracked in the `relocations` / pending eviction queue).
* **Concurrent shrink race:** Two nodes shrinking simultaneously could both see a file as stable if check and drop are separate calls. Owner O must check stability and commit the shard drop atomically in a single SQLite transaction (`POST /shards/evict_drop`) before Node X deletes locally.
* **Cost tradeoff (0x now vs kx later):** Drop-and-degrade frees space on Node X instantly (0x transfer), but shifts a kx repair download onto Owner O later when rebuilding missing shards. Consider using 1-hop when peers are online/on Wi-Fi and drop-and-degrade when fast local space reclamation is prioritized.
* **Multi-shard drop granularity:** Dropping all `c_X` shards of a multi-shard file on X reduces surviving shards by `c_X` at once; verify `m_remaining >= c_X` (or drop 1 shard at a time if full drop would breach the safety floor).

---

## Eviction Selection Policy (Node X)

When `used_bytes > target_bytes` (e.g., `0.95 * new_capacity_bytes`), Node X computes `excess = used_bytes - target_bytes` and ranks local shards for eviction:

1. **Tier 1 — Unowned shards from multi-shard files on X:** Evicting one shard of a file where X holds `> 1` shard immediately improves that file's fault tolerance (or reclaims more bytes per affected file).
2. **Tier 2 — Remaining unowned shards (`owned = 0`):** Relieves storage held on behalf of other peers first.
3. **Tier 3 — Owned shards (`owned = 1`):** Only evicted if unowned shards are insufficient to satisfy `excess`.

Within each tier:
* Prefer **online owners** first so evictions can complete immediately.
* Prefer **largest-first** (or best-fit to `excess`) to minimize the total number of network transfers and metadata commits.

---

## Required Infrastructure

### 1. Local Storage & SQLite Schema Extensions (`src/data/store.zig`)
* **Shard ownership & size tracking:**
  * `owner_peer_id TEXT` — Tailscale stable `NodeID` of the peer that owns the file (required for `owned = 0` rows so Node X knows who to contact).
  * `size_bytes INTEGER NOT NULL` — Byte size of the stored shard on disk (avoids `stat()`ing every shard file when computing `used_bytes` or ranking candidates).
  * `shard_hash BLOB` — Optional per-shard BLAKE3 digest so Peer Y can verify shard integrity during direct transfer without needing the file's keyed full-file hash.
* **File degradation tracking:**
  * `degraded INTEGER NOT NULL DEFAULT 0` on `files` so owners can surface reduced-redundancy files and rebuild them lazily.
* **Node quota & accounting state:**
  * Persistent local config/table storing `capacity_bytes` (user-configured storage quota) and a fast query/counter for `used_bytes` (sum of `size_bytes` for locally stored shards + active inbound reservations).
* **Pending eviction / relocation queue (`relocations` table):**
  * Tracks in-flight and deferred evictions `(file_hash, idx, state, dest_peer_id, attempts, next_retry_at, created_at)` so rebalancing survives app restarts, network drops, and offline owners.

### 2. Peer Capacity, Health & Identity Discovery (`src/net/client.zig`, `src/net/tailscale.zig`)
* **Stable Peer IDs:** Key peers by Tailscale's stable `NodeID` rather than transient IPs.
* **Extended `GET /health` endpoint:** Expand `HealthResponse` to report:
  ```json
  {
    "node_id": "...",
    "capacity_bytes": 100000000000,
    "used_bytes": 42000000000,
    "reserved_bytes": 104857600,
    "accepting_uploads": true,
    "low_battery": false,
    "on_cellular": false,
    "uptime_ms": 86400000
  }
  ```
* **On-demand querying (no polling):** Per `docs/streaming-power-management.md`, peers should not poll `/health` on a background timer; query on demand with short-lived in-memory caching during a burst.

### 3. Peer-to-Peer HTTP/RPC Server & Endpoints (`src/net/server.zig`)

| Endpoint | Caller -> Callee | Purpose |
| :--- | :--- | :--- |
| `GET /health` | Any -> Peer | Report capacity, used/reserved bytes, and power/cellular state. |
| `POST /shards/reserve` | Owner O -> Peer Y | Reserve `size_bytes` for a short TTL (e.g., 5 min) and return a `relocation_token`. |
| `POST /shards/upload` | Node X / Owner O -> Peer Y | Stream shard bytes (with optional `relocation_token` and `owner_peer_id`), write atomically (`temp file + rename`), persist DB row, return storage receipt. |
| `POST /relocate/plan` | Node X -> Owner O | Request a valid destination Peer Y and `relocation_token` for `(file_hash, idx)`. |
| `POST /relocate/commit` | Node X -> Owner O | Present Peer Y's receipt; Owner O updates `store.db` URI to Y and `ACK`s X so X can delete its copy. |
| `POST /shards/evict_drop` | Node X -> Owner O | Atomically verify file stability, mark shard(s) dropped, flag file `degraded`, and approve zero-transfer local delete on X. |
| `DELETE /shards/{file_hash}/{idx}` | Owner O -> Peer | Clean up orphaned shards if a relocation is aborted or a file is deleted. |

**Fail-fast status codes:** Return explicit structured errors (`InsufficientSpace`, `FaultToleranceViolation`, `OwnerOffline`, `BudgetExceeded`, `InvalidToken`) with optional `retry_after` timestamps rather than stalling connections.

### 4. Space Reservations, Concurrency & Crash Recovery
* **Leased reservations:** `POST /shards/reserve` increments `reserved_bytes` on Peer Y with an expiration timestamp. Effective free space is `capacity_bytes - used_bytes - reserved_bytes`. Expired reservations are reclaimed automatically on crash.
* **Atomic local writes:** Peer Y writes incoming shard bytes to a temporary file (`shards/.tmp_<id>`) and atomically renames it before committing the SQLite row.
* **Idempotent commit & delete:**
  * Crash on X before `ACK` -> shard still exists on X; on restart, X retries `/relocate/commit` (idempotent on O) or re-plans.
  * Crash on X after O commits but before local delete -> harmless duplicate on X, garbage-collected on next sync/reconciliation pass (no data loss).
* **Transfer authorization:** Peer Y verifies both the caller's Tailscale identity (`whois` / peer IP mapping) and that `relocation_token` is valid for `(file_hash, idx, size_bytes, owner_peer_id)`.

### 5. Offline Peers, Deferred Eviction & Pending Uploads
* **Soft quota enforcement:** Immediately set `accepting_uploads = false` while `used_bytes > new_capacity_bytes`, draining excess shards asynchronously as owners come online.
* **Persistent eviction queue:** Shards with offline owners remain in `relocations` with exponential backoff / reconnect triggers.
* **Power & cellular discipline:** Defer bulk shard transfers while on cellular/low battery unless the user explicitly forces an immediate shrink (`docs/streaming-power-management.md`).
* **Pending upload queue (`uploaded = 0`):** Shards staged locally for offline target peers consume local disk space and must be accounted for in `used_bytes` during quota checks and either pushed first or re-planned on shrink.
