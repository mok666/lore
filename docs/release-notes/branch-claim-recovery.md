---
type: fix
---

<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

- `lore-revision`: Fixed an empty branch disappearing after another caller had already read it. If the store loses the reply to a name claim, branch creation checks the mapping before removing metadata. If that check also fails for an empty branch, creation returns the error and leaves its metadata in place. On the server, a new branch must use a different ID when replacing a name mapping whose metadata is missing. Reusing the stale ID returns `BranchAlreadyExists`.
