---
id: 1
title: Reuse OS Tailscale connection with libtailscale fallback
status: archived
priority: medium
created: 2026-12-24T13:25:57.764315625-06:00
updated: 2026-12-25T23:55:32.34133575-06:00
started: 2026-12-25T23:55:32.341720176-06:00
completed: 2026-12-25T23:55:32.341720176-06:00
tags:
    - networking
    - tailscale
class: standard
---

Detect if OS tailscaled is running (BackendState == "Running" with a Tailscale IP) and reuse it via standard OS sockets, falling back to libtailscale (tsnet.Server) when unavailable.

Implementation notes:
- Avoid relying on the tailscale CLI in userspace.
- Cross-platform status check: expose a small C-exported helper in Go using tailscale.com/client/local (which already handles Linux/BSD Unix sockets, Windows named pipes, and macOS Tailscale.app), or implement OS-native LocalAPI IPC in Zig with libtailscale fallback.
- Abstract Node in src/net/tailscale.zig into .system (LocalAPI + OS sockets) and .embedded (libtailscale) backends.

Why std.http.Client dialing 100.x.x.x directly fails under embedded libtailscale:
- System tailscaled creates a kernel TUN interface (tailscale0/utun) and installs a 100.64.0.0/10 kernel route, so normal OS TCP sockets (including std.http.Client.fetch) reach peer 100.* IPs transparently.
- Embedded libtailscale (tsnet) runs its TCP/IP stack (gVisor netstack) and WireGuard tunnel privately in userspace with no OS interface or kernel route.
- Calling normal connect("100.64.x.y:port") from std.http.Client bypasses tsnet completely:
  - Without OS Tailscale running, the kernel sends packets to the default gateway where they are dropped/unreachable.
  - With OS Tailscale also running on the host, the kernel routes packets onto the host tailnet instead of the embedded tsnet node (breaking isolation / local test tailnets).
- Routing options for the .embedded backend:
  1. Preferred: tailscale_dial / tailscale_listen + tailscale_accept (returns Unix socketpair fds proxied into tsnet), exposed via a thin transport abstraction on Node alongside normal OS sockets for .system.
  2. Alternative: tailscale_loopback exposes a 127.0.0.1:<port> SOCKS5 proxy onto the tailnet (note: std.http.Client supports HTTP CONNECT proxies, not SOCKS5 natively, so a SOCKS5 handshake wrapper or local HTTP shim is still required).
