---
id: 1
title: Reuse OS Tailscale connection with libtailscale fallback
status: backlog
priority: medium
created: 2026-12-24T13:25:57.764315625-06:00
updated: 2026-12-24T13:25:57.764315625-06:00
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
