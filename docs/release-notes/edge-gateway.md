---
type: feature
---

<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

- `loreserver`: Set `LORE_EDGE_REPOSITORY` and `LORE_EDGE_STORE` together to serve one repository behind a trusted gateway. The isolated listener accepts binary gRPC-Web and file operations on port 41339. Before the first clone, send `POST /edge/bootstrap` to initialize an empty repository. If only the original `main` name mapping remains, recovery claims the name with a stable recovery ID. Save all files through `begin`, `putPart` and `finish`. Use zero parts for an empty file. Check the branch revision with `expected`, the file hash with `expected_base`, or both. Listings and edits return 409 when a branch name still points to an archived or renamed branch. Repository discovery returns live default branches and branch restoration repairs file indexes. Set `LORE_EDGE_PORT` to change the port. The listener binds to all IPv4 interfaces and trusts delegation headers. Operators must [isolate the listener](https://github.com/mok666/lore/blob/v2/contrib/cloudflare/edge-gateway.md) so only the trusted proxy can reach it.
