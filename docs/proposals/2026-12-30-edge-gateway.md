---
lep: 2026-12-30-edge-gateway
title: Serve one repository behind an edge gateway
authors:
  - Lore contributors
status: Draft
created: 2026-12-30
updated: 2026-12-30
---

<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

# Serve one repository behind an edge gateway

## Summary

Let a trusted gateway delegate a call to a disposable Lore server. The gateway authenticates
the caller and provides durable HTTP storage. Lore owns the revision and file formats.

## Motivation

A container can disappear between a write and the next read. Its replacement needs to read
the same revision without a local volume or long-lived storage credentials. File readers
also need to locate the leaves of a committed file without running a Lore client.

## Goals / Non-Goals

### Goals

- Restrict each server to one repository and attribute changes to the delegated actor.
- Keep writes recoverable across restarts and expose complete file indexes.

### Non-Goals

- Repository administration, replication and cross-repository copies.
- Authenticating public traffic in the container.

## Proposed Design

The operator supplies LORE_EDGE_REPOSITORY and LORE_EDGE_STORE together. Only the gateway
can reach the listener. It replaces caller-supplied delegation headers with x-lore-repo,
x-lore-actor and x-lore-call. Lore checks repository references before dispatch. The store
checks the opaque handle and write permission on every operation. The gateway expires the
handle when the response ends.

Lore uploads immutable bytes and uses compare-and-swap for mutable state. An upload belongs
to one actor. A competing branch update returns a conflict. After Lore commits, Lore records each
leaf under the revision, path digest and ordinal, then publishes the file summary. Readers
ignore leaves without a summary. Retries can complete an interrupted publication.

### File operations and recovery

The gateway accepts a single opaque `x-lore-call` of up to 4096 bytes. Paths use
up to 1024 UTF-8 bytes with no empty, dot or parent components. `/edge/begin`
takes `parts` from 1 through 1024. Each part holds up to 8 MiB and the assembled
upload holds up to 64 MiB. `/edge/list` returns up to 100 files in path order,
strictly after the optional path cursor. Empty files have no leaves. Sparse
ranges read as zeros. The server refuses symbolic links and repository links
before a branch push can advance the latest revision.

`/edge/drawio` accepts up to 4 MiB of UTF-8 content, including an empty string.
It returns the new content hash in `base`, the branch in `ref` and the revision
in the `x-lore-revision` response header.

Before reading a file request, the listener reserves the route's body limit
from a shared budget of three maximum drawing bodies (each 24 MiB plus
16 KiB). Other file routes reserve 8 MiB each. Finish and drawing requests
acquire one of two assembly slots after receipt and release their byte
reservation after parsing. Other file requests keep their reservation
while holding the parsed body.
Exhausting either limit returns 429. A 60-second read timeout returns 408.

Repository discovery reports the live `main` branch or falls back to
`artifact/edit`. If neither exists, the default ID and name are empty.
Restoring a branch republishes its stored latest revision. A request with
a nonzero inherited revision can repair a missing pointer when the caller
and branch point match the stored metadata. A retry with the same ID and
name repairs publication of the current revision before returning
`ALREADY_EXISTS`.

A stale base returns 409. Retry an
interrupted edit with the same actor, path, base and content. The latest revision records
an operation digest. If it matches, the server repairs the completion record
and missing indexes and returns the same revision. The parent revision
distinguishes later repetitions of a previous edit. Uploads use the actor,
upload id, expected revision, path and content hash for recovery. Retry
`/edge/finish` with the same id and expected revision. Once its completion
record exists, a retry can restore the index even after another revision.

### Binary gRPC-Web methods

The listener accepts only these methods. It replaces the branch creator with
the delegated actor and rejects administration and copy requests.

| Service | Methods |
| --- | --- |
| StorageService | Get, GetMetadata, GetResolved, Query, Verify, MutableLoad, Put, PutResolved, MutableStore, MutableCompareAndSwap |
| RevisionService | BranchGet, BranchList, BranchMetadataGet, RevisionList, BranchPush, BranchCreate, BranchDelete, BranchMetadataSet |
| EnvironmentService | EnvironmentGet |
| RepositoryService | RepositoryGet, RepositoryList, RepositoryMetadataGet |
| RepositoryRegistryService | RepositoryList |
| UserService | UserGet, UserFind |

## Compatibility

- **Environment** — Set both `LORE_EDGE_REPOSITORY` and `LORE_EDGE_STORE`.
  Setting just one stops startup. `LORE_EDGE_PORT` overrides port 41339.

- **Wire format** — Keep Lore protobuf messages. Use binary gRPC-Web framing on the gateway listener.
- **Client/server protocols** — Port 41339 serves `GET /ready` and `POST /edge` operations for
  list, begin, putPart, finish and drawio. At `LORE_EDGE_STORE`, `POST /blobs` takes up to 8 MiB.
  Send raw bytes with `Content-Type: application/octet-stream`. Success returns
  `200 OK` with JSON `{ "sha256": "<lowercase hex>" }` in at most 1,024 bytes.
  `GET /blobs/{sha256}`
  returns bytes. `GET /state/{key}` returns JSON or null. POST compares expected and sets value
  in at most 100,000 bytes. Null deletes. Success returns 204 and conflict returns 409.
- **On-disk format** — No new local files.
- **CLI and public API** — Keep existing startup when the operator omits both settings.

## Non-Functional Considerations

- **Concurrency** — Conditional writes arbitrate competing writers.
- **Memory** — Bound each request, part and store response.
- **Statelessness** — Keep upload records in the gateway store.
- **Determinism** — The same bytes yield the same content hash. Lore hashes UTF-8
  paths with SHA-256 and numbers leaves in file order. Generated branch and file IDs
  and creation timestamps can give independent writes different revision IDs and
  histories. Retries recover the recorded revision instead of regenerating its ID.
- **Recovery** — Store the offset, ordinal and incremental digest of the completed
  prefix after each nonfinal leaf. A retry skips that prefix and checks for a leaf
  whose write succeeded just before interruption. Only a summary makes the file
  visible. Validate inherited and pushed file trees before changing a branch.

## Migration Plan

Start with an empty repository in an isolated container. Test a write, restart and read
before routing clients. If the replacement cannot read a committed revision, stop
routing calls and restore an earlier edge image compatible with the same store.
If none exists, preserve the store and leave routing disabled. Complete interrupted
publications by retrying the operation. Recovery requires the stored revision and blobs.

## Security Considerations

Block external egress. Allow only the configured store and disable redirects. Reject
ambiguous delegation headers, foreign repositories and unsupported methods.

## Privacy Considerations

Keep the handle in memory for one call. Never include it in logs, errors or durable records.
Repository readers can see paths and revision authors. Store operators can also see
upload records. The gateway controls retention and deletion of those records and blobs.

## Risks and Assumptions

**Assumptions**

- The gateway isolates the listener. *invalidated if:* clients can reach it directly.

**Risks**

- An interrupted index write can delay reads. *mitigation:* publish the summary last and retry by revision.

## Drawbacks

A file with many leaves needs many conditional writes.

## Alternatives Considered

### Local volume

A new container may lack access to the previous volume.

### Shared service credentials

A shared credential would let the server continue writing after the caller loses access.

## Prior Art

The [existing Lore server](../../lore-server/src/grpc/server.rs) dispatches storage and revision RPCs through tonic.
This listener reuses those handlers with the binary gRPC-Web transport and
binds their stores to a delegated call.

## Unresolved Questions

- How long should the gateway keep abandoned uploads?
