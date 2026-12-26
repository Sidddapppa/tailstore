---
id: 7
title: Centralize file writing
status: backlog
priority: medium
created: 2026-12-26T13:37:10.238291014-06:00
updated: 2026-12-26T13:37:46.54956465-06:00
tags:
    - refactor
    - architecture
    - storage
class: standard
---

Consolidate file and shard disk writing into a single centralized location — either in its own module (e.g. `src/data/io.zig` or `src/data/fs.zig`) or as part of `src/data/store.zig`.

## Context
Currently, shard/file writing is duplicated across modules (for example, both `src/data/store.zig` and `src/net/client.zig` directly create and write shard files via `std.Io.Dir.createFileAbsolute`).

## Goals
- Centralize all shard and file writing behind a single module or `ShardStore` API.
- Update callers (such as `src/net/client.zig`) to use the centralized writer instead of performing direct filesystem writes.
- Make it easy to enforce shared guarantees in one place (atomic temp-file + rename writes, consistent path construction, cleanup on failure).

## Acceptance Criteria
- [ ] All shard/file writing goes through a single centralized module or `src/data/store.zig`.
- [ ] No ad-hoc shard file creation remains in `src/net/client.zig` or other callers.
- [ ] `zig build test` passes.
