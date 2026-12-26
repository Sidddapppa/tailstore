---
id: 8
title: Minimize and centralize structs across modules
status: backlog
priority: medium
created: 2026-12-26T13:37:46.564563779-06:00
updated: 2026-12-26T13:37:46.564563779-06:00
tags:
    - refactor
    - architecture
class: standard
---

Audit and reduce the number of structs spread across modules, and centralize shared data types in a consistent way.

## Context
Public and internal structs are currently scattered across `src/data/shard.zig`, `src/data/shard_split.zig`, `src/data/store.zig`, `src/net/client.zig`, `src/net/tailscale.zig`, and `src/config.zig`, resulting in overlapping representations (e.g. node/peer info, shard metadata/records, allocation/layout types) and translation boilerplate between modules.

## Goals
- Audit structs across `src/data/` and `src/net/` to merge or eliminate redundant and overly granular types.
- Centralize shared domain structs (e.g. into a shared `types.zig` / `models.zig` module or a small set of consolidated definitions) to reduce cross-module coupling.

## Acceptance Criteria
- [ ] Redundant structs across modules are minimized/consolidated.
- [ ] Shared types live in a clear, centralized location.
- [ ] `zig build test` passes.
