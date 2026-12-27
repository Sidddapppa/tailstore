---
id: 7
title: Configure tsnet for double-registered devices and filter non-tailstore peers
status: backlog
priority: medium
created: 2026-12-27T11:28:44.264355343-06:00
updated: 2026-12-27T11:28:44.264355343-06:00
tags:
    - tailscale
    - networking
    - tsnet
class: standard
---

When a device already runs the OS Tailscale VPN client, embedded `tsnet` registers a second node on the same tailnet, and `Node.find_peers()` currently returns every online machine on the tailnet (including non-tailstore devices and the host's own OS `tailscaled` node).

## Goals
1. **Configure `tsnet` cleanly for double registration**:
   - Use a distinct naming convention (e.g. `<device>-tailstore`) and persistent `state_dir` so the storage node is clearly distinguishable from the host's OS Tailscale node in the admin console and retains a stable identity/IP.
   - Document/support Tailscale ACL tags (e.g. `tag:tailstore`) or node attributes so `tailstore` nodes can be scoped separately from personal devices.
2. **Filter out non-tailstore nodes on the tailnet**:
   - Update `Node.find_peers()` (`src/net/tailscale.zig`) and/or `fetch_peer_statuses()` (`src/net/client.zig`) to exclude non-tailstore peers (e.g. by ACL tag, hostname/DNS convention, or negative-caching peers that reject/refuse `GET /status` on the tailstore port) so we do not repeatedly dial unrelated tailnet devices or the host's own OS `tailscaled` node.
