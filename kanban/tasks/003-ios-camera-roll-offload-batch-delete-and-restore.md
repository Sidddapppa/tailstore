---
id: 3
title: iOS Camera Roll offload, batch delete, and restore via PhotoKit
status: backlog
priority: medium
created: 2026-12-24T18:12:32.707214032-06:00
updated: 2026-12-24T18:12:32.707214032-06:00
tags:
    - ios
    - flutter
    - photokit
class: standard
---

Design and implement iOS Camera Roll offloading for the Flutter + Tailstore client:

- **Native packaging**: Compile Zig core, `leopard`, `sqlite`, and `libtailscale` (`GOOS=ios GOARCH=arm64`, `-buildmode=c-archive`) into a static library / `.xcframework` linked into the Flutter iOS Runner (iOS disallows spawning standalone binaries), accessed via Dart FFI / C ABI.
- **PhotoKit Swift bridge (MethodChannel)**:
  - **Upload**: Read original asset bytes and metadata via `PHAssetResourceManager`. Wrap single-file uploads in `UIApplication.beginBackgroundTask` (~30s grace period when locked).
  - **Bulk sessions**: Defer bulk uploads using `BGProcessingTaskRequest` (`requiresNetworkConnectivity = true`) with resumable progress in SQLite.
  - **Two-phase batch delete**: Record verified `localIdentifier` + `modificationDate`/hash in local DB after upload; trigger a single `PHAssetChangeRequest.deleteAssets` prompt in the foreground on next app open (note: items move to *Recently Deleted* for 30 days).
  - **Restore**: Reconstruct file to a sandbox temp path and import via `PHAssetCreationRequest`, preserving `creationDate`, location, and EXIF/QuickTime metadata for chronological placement in the Photos timeline. Track and re-apply album memberships and favorites separately (since `localIdentifier` changes and *Recents* sorts by date added).
