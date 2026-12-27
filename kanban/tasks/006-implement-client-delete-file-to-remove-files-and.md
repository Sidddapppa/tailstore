---
id: 6
title: Implement Client.delete_file to remove files and shards from network
status: backlog
priority: medium
created: 2026-12-27T10:25:59.972521994-06:00
updated: 2026-12-27T10:25:59.972521994-06:00
tags:
    - client
    - storage
    - networking
class: standard
---

Add a new `Client.delete_file` function in `src/net/client.zig` with the following behavior:

1. Delete the local shard that the owner has on disk and its entry in the `local_shards` table.
2. Delete the entry in the `files` table.
3. Send a `DELETE /shards/{file_hash}/{idx}` request to every peer node storing a shard (identified through the `remote_shards` table).
4. Update `download_file` to call `delete_file` to remove the file from the network after restoration.
