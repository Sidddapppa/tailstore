---
id: 5
title: Simulated integration tests with local tailnet and tc netem
status: review
priority: medium
created: 2026-12-25T23:42:37.128402542-06:00
updated: 2026-12-26T00:40:57.369554553-06:00
started: 2026-12-26T00:19:31.670505348-06:00
tags:
    - testing
    - networking
    - tailscale
    - benchmarks
class: standard
---

Build a local, realistic end-to-end integration testing and performance benchmarking environment using local OS processes on a single machine (no Tailscale account, internet, containers, or TUN devices required for baseline E2E), plus an optional Linux ip netns + tc netem harness for bottlenecked WAN/mobile simulation.

## 1. Local Control Plane Architecture

### Option A (Primary - Automated E2E): Standalone Go testcontrol Helper Process
- Build a small (~60-line) Go CLI compiled in build.zig against libtailscale's existing go.mod (zero new Go dependencies), using:
  - tailscale.com/tstest/integration/testcontrol
  - tailscale.com/derp/derpserver (local TLS DERP with InsecureForTests: true)
  - tailscale.com/net/stun (local UDP STUN)
  - Reference implementations already in repo: zig-pkg/.../libtailscale/tsnetctest/tsnetctest.go and tstestcontrol/tstestcontrol.go.
- Behavior: binds control, DERP, and STUN to ephemeral ports, prints control URL (e.g. http://127.0.0.1:<port> or http://10.200.0.1:<port>) to stdout, and exits cleanly on SIGTERM/SIGINT.
- Benefits: ~50ms startup, 100% ephemeral/in-memory, auto-approves nodes (no browser login or auth key), assigns real 100.64.0.x IPs, serves real MapResponse peer tables (tailscale_status_json), and runs real WireGuard tunnels over UDP/DERP.
- Why a separate child process (do NOT link tstestcontrol/libtstestcontrol.a):
  - Linking two Go c-shared/c-archive libraries (libtailscale.so + libtstestcontrol.a) into one process causes Go runtime collisions (signals, GC, globals).
  - Upstream tstestcontrol.go also has a variable-shadowing bug (control := ...) that breaks StopControl().
  - A standalone child process avoids both issues and allows multiple independent OS node processes to join the same tailnet.

### Option B (Optional - Manual Dev / Auth & ACL Testing): Local headscale Process
- Useful if we later need to test tailscale_set_authkey, ACL rules, MagicDNS, or interactive CLI inspection (headscale nodes list).
- Trade-off: heavier setup (YAML config, SQLite DB, preauth key provisioning, custom offline DERP map) and slower test teardown.

## 2. Codebase Prerequisites
1. Expose control_url (and optional auth_key) in src/net/tailscale.zig:
   - Add control_url: ?[:0]const u8 = null and auth_key: ?[:0]const u8 = null to tailscale.Config; call tailscale_set_control_url / tailscale_set_authkey in Node.init.
   - Update Node.connect to handle non-interactive startup cleanly: testcontrol nodes skip "NeedsLogin" and move straight to "Running" (fix the current branch that returns early on any state != "NoState"/"NeedsLogin", such as "Starting", before IPs/peers are ready; or expose tailscale_up).
2. Route peer HTTP through libtailscale (related: Task #1):
   - Embedded libtailscale has no kernel route for 100.64.0.0/10, so plain std.http.Client sockets cannot reach 100.* peer IPs.
   - Implement server accept via tailscale_listen + tailscale_accept (src/net/server.zig) and client dialing via tailscale_dial (src/net/client.zig) behind a Node transport abstraction (or via tailscale_loopback SOCKS5 proxy + shim).
3. Client testability & draft cleanup in src/net/client.zig:
   - Encapsulate module-level globals (config, ts_node, shard_store) into a Client struct so multiple instances/runs do not leak state.
   - Fix draft bugs: total_capacity = used_capacity assignment typo (-|), remote data shard branch storing parity_shards instead of data_shards, std.fs.path.join collapsing http:// in URLs, ignored upload_shard bool result, inverted if (config) check in up(), and get_status HealthResponse/NodeStatus mismatch.

## 3. Tier 1: Unprivileged Multi-Process E2E Suite (zig build test-e2e)
- Wire a test-e2e step in build.zig that builds the Go testcontrol helper alongside libtailscale.so and runs the E2E harness.
- Topology: 1 testcontrol process + N decentralized_nas child processes (or N in-process tailscale.Node instances for faster debugging), each with an isolated temp dir containing:
  - tsnet/ state directory (tailscale_set_dir)
  - config.json (heterogeneous capacity_bytes, .high/.low availability, fault_tolerance)
  - data/ (SQLite ShardStore + shards/)
  - unique hostname (node-0, node-1, ...)
- Convergence gate: after nodes reach BackendState == "Running", poll tailscale_status_json until every node sees N - 1 peers with Online == true and populated TailscaleIPs.
- Test scenarios:
  - End-to-end upload & round-trip reconstruction: discover peers via find_peers(), query /status, distribute & upload data+parity shards, verify disk files + SQLite records across all nodes, reconstruct file via shard.reconstruct(), and verify byte-for-byte identity + BLAKE3 hash.
  - Chaos / fault tolerance: SIGKILL f.high HA peers and f.low LA peers, verify download/reconstruction still succeeds; kill f + 1 peers and verify clean InsufficientShards failure.
  - Node restart persistence: restart a killed node with its existing tsnet/ and data/ dirs; verify it rejoins and serves previously stored shards.
  - Edge cases: 0-byte and unaligned files, 0-free-space peer exclusion, peer /upload_shard 500/507 failure handling, insufficient cluster capacity, and leak-free child-process + tmpdir cleanup on abort/timeout.
- Host netns caveat: on hosts also running system tailscaled, verify libtailscale can reach 127.0.0.1 (otherwise bind testcontrol to a non-loopback interface or use Tier 2 namespaces).

## 4. Tier 2: Bottlenecked Performance Benchmarks (ip netns + tc netem)
Implement a standalone Linux benchmark script (e.g. scripts/bench-netem.sh) requiring CAP_NET_ADMIN (sudo) for network setup while running decentralized_nas processes as $USER via sudo -u.

### Network Topology (Avoid throttling lo)
- Host bridge br-ts (10.200.0.1/24) hosting testcontrol + local DERP + STUN.
- Per simulated node: one network namespace (ts-nodeN) connected to br-ts via a veth pair (veth-nN on host bridge, eth0 = 10.200.0.1N/24 inside namespace).
- Advantages:
  - True asymmetric broadband/mobile speeds without ifb devices: tc shapes egress, so shaping host-side veth-nN controls node download, and shaping ns-side eth0 controls node upload.
  - Real non-loopback IPs (10.200.0.x) avoid loopback netns workarounds and exercise genuine STUN + direct WireGuard UDP.
  - Optional nft/iptables rule blocking direct UDP between two namespaces forces DERP relay fallback to compare direct vs. relayed shard transfer performance.
- Clean teardown: ip netns del ts-nodeN + ip link del br-ts destroys all veth pairs and qdiscs automatically.

### Target Device Profiles (One-way Delays Are Additive Across Peers)
- LAN / Fiber NAS (.high): 500mbit down / 500mbit up, delay 2ms 0.5ms, loss 0%.
- Home Cable NAS (.high): 100mbit down / 15mbit up, delay 15ms 3ms distribution normal, loss 0.05%.
- Remote Wi-Fi Laptop (.low): 30mbit down / 10mbit up, delay 25ms 8ms distribution normal, loss 0.3%.
- Mobile 4G LTE (.low): 25mbit down / 5mbit up, delay 45ms 15ms distribution normal, loss 0.8%.
(Example: Mobile -> Home Cable sees 45ms + 15ms = 60ms one-way, ~120ms RTT.)

### Tuning, Companion Throttling & Benchmark Realism
- Queue limit tuning: override netem default limit 1000 packets (which creates ~1-2s artificial bufferbloat at 5-15 Mbps); use limit 100 or chain netem -> tbf with explicit latency 50ms for realistic TCP/gVisor congestion behavior.
- Optional CPU/disk bottlenecks (cgroup v2): wrap nodes with systemd-run --scope -p CPUQuota=50% -p IOWriteBandwidthMax=... to mimic Raspberry Pi / mobile hardware during Leopard2 coding and SQLite writes.
- What is realistic to benchmark:
  - Application pipeline (Leopard2, BLAKE3, shard_split, SQLite WAL, HTTP framing).
  - Full embedded libtailscale userspace overhead (Zig -> Unix socketpair -> 64KB Go io.CopyBuffer -> gVisor netstack -> wireguard-go).
  - Relative A/B tuning: sequential vs. concurrent upload_shard, min_shard_size (currently 16KB) round-trip overhead on high-RTT links, HTTP keep-alive/connection reuse vs. dial-per-shard under packet loss, and slow-peer tail latency.
- Known non-realistic factors to keep in mind: shared host CPU/L3 cache/NVMe contention across all simulated nodes, and desktop AVX2/AVX-512 vs. ARM/mobile SIMD.

[[2026-12-26]] Sat 00:40
Implemented Story #5 in worktree .worktrees/e2e-integration-test (branch e2e-integration-test): standalone Go testcontrol helper (tools/testcontrol/main.go), tailscale control_url/auth_key + Transport/Listener/Conn wrappers, peer HTTP server (src/net/server.zig) + Client struct refactor with concurrent shard download & reconstruction (src/net/client.zig), multi-process decentralized_nas serve CLI (src/main.zig), Tier 1 multi-process E2E suite (zig build test-e2e, 3/3 passed in 10s), and Tier 2 netem benchmark script (scripts/bench-netem.sh, dry-run validated). All unit tests (zig build test) and E2E tests (zig build test-e2e) pass.
