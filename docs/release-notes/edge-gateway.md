---
type: feature
---

<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

- `loreserver`: Set `LORE_EDGE_REPOSITORY` and `LORE_EDGE_STORE` together to serve one repository behind a trusted gateway. The isolated listener accepts binary gRPC-Web and file operations on port 41339. File requests share a receive budget. Listings and edits return 409 when a branch name still points to an archived or renamed branch. Repository discovery returns live default branches and branch restoration repairs file indexes. Set `LORE_EDGE_PORT` to change the port. The listener binds to all IPv4 interfaces and trusts delegation headers. Operators must [isolate the listener](https://github.com/mok666/lore/blob/v2/contrib/cloudflare/edge-gateway.md) so only the trusted proxy can reach it.
