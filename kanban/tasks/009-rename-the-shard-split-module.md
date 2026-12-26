---
id: 9
title: Rename the shard_split module
status: backlog
priority: medium
created: 2026-12-26T13:37:46.580484627-06:00
updated: 2026-12-26T13:37:46.580484627-06:00
tags:
    - refactor
    - architecture
    - storage
class: standard
---

Rename `src/data/shard_split.zig` to a clearer, more descriptive name.

## Context
`src/data/shard_split.zig` handles shard placement and distribution planning (`DistributionPlan`, `NodeAllocation`, `FaultTolerance`, etc.), while `src/data/shard.zig` handles actual erasure-coding and file sharding. The name `shard_split` is easily confused with `shard.zig`.

## Goals
- Rename `src/data/shard_split.zig` to an intent-revealing name (e.g. `placement.zig`, `distribution.zig`, or `planner.zig`).
- Update all `@import` statements, `src/root.zig` exports, tests, and any documentation references.

## Acceptance Criteria
- [ ] `src/data/shard_split.zig` is renamed.
- [ ] All imports, exports, tests, and docs are updated to the new name.
- [ ] `zig build test` passes.
