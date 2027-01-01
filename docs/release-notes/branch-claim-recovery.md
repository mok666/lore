---
type: fix
---

<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

- `lore-revision`: Fixed an empty branch disappearing after another caller had already read it. If the store loses the reply to a name claim, branch creation checks the mapping before removing metadata. If that check also fails for an empty branch, creation returns the error and leaves its metadata in place.
