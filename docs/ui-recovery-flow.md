# UI Recovery Flow

## Overview

When a file is sharded, distributed across the network, and deleted from the starting node, recovering it requires deciding **where** it should be written and **how** to handle filesystem conflicts.

Rather than forcing a blind choice between a static recovery folder and restoring in-place, the recovery UI presents users with a tree of files to recover before any writes occur. Users can inspect destination paths, remap subtrees if needed, and configure per-subtree conflict policies (`fail`, `prompt`, `rename`, or `--force`).

---

## Recovery Target Trade-offs

### Static Recovery Folder
* **Pros:** Safe from accidental overwrites; works reliably across different nodes/OSes; predictable permissions; smaller security surface (avoids writing to arbitrary paths from metadata).
* **Cons:** Requires moving files back manually; potential basename collisions; breaks path-dependent workflows until moved.

### Original Location
* **Pros:** Seamless UX ("like it never left"); preserves directory hierarchy naturally.
* **Cons:** Risk of overwriting newer files; fragile across nodes with different paths/OSes; original parent directories may be missing, unmounted, or unwritable; requires strict path validation/sanitization.

---

## UI Design & Edge Cases

### 1. Pre-flight Conflict Detection
Because the UI reviews files before starting recovery, it can `stat` destination paths upfront and highlight:
* **Conflicts** — a file already exists at the destination path.
* **Missing parent directories** — directories that will need to be created (`mkdir -p`).
* **Invalid or unwritable paths** — permission errors or cross-OS path mismatches.

This lets users focus only on actual conflicts and improves the **`prompt`** policy: unresolved conflicts can be decided upfront before clicking Recover, rather than pausing a network transfer mid-flight.

### 2. View Mode & Policy Inheritance
The UI supports organizing files either by **Location** (directory tree) or by **Filetype**, with **only one view mode applicable at a time** (users do not mix or switch between both simultaneously for the same recovery session):
* Policy inheritance stays straightforward and unambiguous within the active tree—setting a policy on a parent node (a directory in Location view, or a filetype group in Filetype view) applies to its children unless explicitly overridden on a child node.
* If a parent node contains children with different overridden policies, display its policy state as `Mixed`.

### 3. Re-rooting / Remapping Subtrees (Cross-Node Recovery)
When recovering files that originated on another node (e.g., `/Users/alice/projects/...` recovered on `/home/bob/...`), the UI should allow remapping the destination root of the tree or any subtree:
* **Same-node recovery:** Defaults to the original path.
* **Cross-node recovery:** Falls back to a static recovery root (preserving the relative structure underneath), while allowing the user to remap individual subtrees to any target directory.

### 4. Deterministic `rename` Behavior
Define a consistent, deterministic naming convention for the `rename` policy (e.g., `file.txt` → `file (1).txt` or `file.recovered-YYYYMMDD.txt`) and preview the resulting filename directly in the tree before recovery begins.
