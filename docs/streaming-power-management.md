# Streaming & Power Management (Always-On Tailnet)

## Overview

`tailstore` operates purely peer-to-peer using Tailscale (`libtailscale` / `tsnet.Server`) and the participating nodes—with **no additional infrastructure** (no external push relay, FCM/APNs server, or central coordinator).

To keep mobile nodes reachable on demand without external wakeups, Tailscale remains connected on both **Wi-Fi** and **Cellular**. Because transmitting a few kilobytes of shard data costs almost nothing on its own, battery optimization focuses on the actual sources of mobile drain:

1. **Cellular radio tail time** — Waking an LTE/5G modem for even a single small packet holds the radio in a high-power connected state for ~5–15 seconds afterward.
2. **Idle keepalive floor** — Carrier NAT (CGNAT) drops idle mappings aggressively (~30–120 seconds), forcing Tailscale's control-plane and DERP connections to send periodic keepalives (~every 60s) to stay reachable.
3. **Unnecessary peer & CPU wakeups** — App-level polling, persistent peer connections, tailnet peer churn, or held CPU wakelocks.
4. **Background work on cellular** — Serving trickled reads, repairs, or bulk transfers while on battery and cellular uplink.

---

## Baseline Always-On Optimizations

### 1. Keep the Listener Passive (No Start/Stop Control Packets)
When `tsnet` is already running, an idle shard listener blocked on `tailscale_accept()` and an idle SQLite `ShardStore` consume **~0% CPU and 0 radio packets**.
* Do not add "start/stop" control packets while `tsnet` is already up—they add handshake traffic without saving idle battery.
* Block passively on `poll()` / `tailscale_accept()` and wake worker threads only when an actual connection arrives.

### 2. Zero App-Level Heartbeats or Status Polling
* **Never poll peers** with periodic "are you alive?" pings over the tailnet.
* **Do not poll `get_status()`** ([`src/net/tailscale.zig`](../src/net/tailscale.zig)) on a background timer; only query status during connection setup or explicit UI inspection.
* Close peer connections promptly after a request burst finishes so Tailscale can let peer-to-peer WireGuard and `disco` paths go idle, leaving only the single home-DERP/control link active.

### 3. Scope the Tailnet with ACLs
Every time *any* visible peer on a tailnet comes online, goes offline, or rotates addresses, Tailscale's control plane pushes a `MapResponse` delta, waking mobile radios.
* Use **Tailscale ACLs** so mobile nodes only see the specific storage peers they actually communicate with rather than an entire tailnet of unrelated devices.

### 4. Persist Node State Across Network Transitions
Phones frequently transition between Wi-Fi and cellular (and between cell towers).
* Configure a persistent `state_dir` and avoid re-creating fresh ephemeral nodes on every reconnect so `tsnet` resumes with its existing node identity instead of repeating full auth/registration handshakes.

### 5. OS-Level CPU & Background Discipline
* **Android:** Run `tsnet` inside a **Foreground Service** so Doze mode does not freeze sockets, but **never hold a partial `WakeLock` while idle**. Let the Go/Zig event loops sleep in the OS kernel between packets.
* **iOS caveat:** iOS suspends normal backgrounded apps within ~30 seconds and reclaims sockets (see [`docs/libtailscale.md`](./libtailscale.md)). A pure embedded `libtailscale` node on iOS can only serve reliably while the app is in the foreground.
* **Avoid duplicate Tailscale engines:** If a device already runs the system Tailscale VPN app 24/7, running an embedded `libtailscale` node inside the app runs two separate Tailscale control/DERP connections and doubles keepalive wakeups.

---

## Traffic Shaping & Erasure-Coding Awareness

Because `tailstore` uses $k$-of-$n$ Reed-Solomon sharding ([`src/db/shard.zig`](../src/db/shard.zig)), clients rarely need to hit a cellular phone if healthier peers are available:

1. **Peer Selection Priority:** Clients should prefer peers in order:
   1. Desktop / always-on servers / LAN peers
   2. Mobile nodes on **Wi-Fi + charging**
   3. Mobile nodes on **Wi-Fi (battery)**
   4. Mobile nodes on **Cellular** (fallback only when needed to reach $k$ shards)
2. **Batch Reads ("Race to Idle"):** Coalesce chunk reads into single bursts instead of trickling small 4 KB requests spaced several seconds apart. Sending 100 KB in one burst pays the cellular radio tail once; trickling 4 KB every 10 seconds pins the modem at high power continuously.
3. **Defer Background Maintenance:** Never run shard repair, rebalancing, integrity sweeps, or non-urgent replication over cellular on battery. Defer these tasks until the device is on **Wi-Fi** or **charging**.

---

## Cellular Budgeting Limits

While keeping Tailscale connected, the app enforces local budgets on cellular connections to cap how much active work and radio tail time the phone spends serving peers.

### Configurable Policy Knobs
* **Active Request / Session Cap:** Maximum number of cellular serving windows or requests allowed per hour/day (e.g., `max_cellular_sessions_per_hour`, `max_cellular_requests_per_day`).
* **Coalescing Window (Burst Grace):** Once a request wakes the cellular modem, allow a short follow-up window (e.g., 10–30 seconds) so a client can pull all needed chunks for that file recovery under **one** radio tail before counting another session against the budget.
* **Data Cap:** Maximum bytes served over cellular per day or billing cycle (e.g., `max_cellular_bytes_per_day`).
* **Battery Floor & Power-Saver Gate:** Automatically pause cellular serving when battery drops below a threshold (e.g., `min_battery_percent = 25%`) or when OS Battery Saver / Low Power Mode is active.
* **Per-Request Size / Concurrency Limit:** Cap concurrent cellular transfers (e.g., 1–2 active streams) to prevent sustained high uplink Tx power and thermal throttling.

### Fail-Fast Budget Enforcement (Preventing Retry Storms)
When a cellular node exceeds its budget or battery floor:
* **Do not silently drop or stall connections.** Timeout retries from clients will repeatedly wake the cellular modem and burn even more battery.
* Return an explicit, lightweight rejection (e.g., `BudgetExceeded` / `BatteryLow` with a `retry_after` timestamp) and close the connection immediately so the client **immediately skips to another Reed-Solomon shard peer** and does not retry that phone until the cooldown expires.

---

## Policy Summary by Device State

| Device State | Tailscale (`tsnet`) | Inbound Shard Serving | Background Sync / Repair |
| :--- | :--- | :--- | :--- |
| **Wi-Fi + Charging** | Always on | Unlimited (batched) | Allowed |
| **Wi-Fi (Battery)** | Always on | Allowed (batched) | Allowed above battery floor |
| **Cellular (Above Battery Floor)** | Always on (idle, no app pings) | **Budgeted** (fallback peer, rate/byte/burst limits) | Deferred until Wi-Fi / Charging |
| **Cellular (Low Battery / Saver)** | Always on or user-paused | **Rejected fast** (`BudgetExceeded`) | Deferred |
