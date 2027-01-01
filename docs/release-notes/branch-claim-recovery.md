---
type: fix
---

<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

- `lore-revision`: Fixed an empty branch disappearing after another caller had already read it. If the store loses the reply to a name claim, branch creation checks the mapping before removing metadata. If that check also fails, creation keeps the metadata for empty branches and for server branches inheriting their first revision. A matching retry on the server can now finish creating a child branch and install its inherited revision. A delayed create releases a name reclaimed after an archive, even if the archived branch has no latest revision. On the server, a new branch must use a different ID when replacing a name mapping whose metadata is missing. Reusing the stale ID returns `BranchAlreadyExists`.
