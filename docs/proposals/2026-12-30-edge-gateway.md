---
lep: 2026-12-30-edge-gateway
title: Serve one repository behind an edge gateway
authors:
  - Lore contributors
status: Draft
created: 2026-12-30
updated: 2027-01-02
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

- Administration beyond initializing the configured repository, replication and cross-repository copies.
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
takes `parts` from 0 through 1024. Each part holds up to 8 MiB and the assembled
upload holds up to 64 MiB. `/edge/list` returns up to 100 files in path order,
strictly after the optional path cursor. Empty files have no leaves. Sparse
ranges read as zeros. The server refuses symbolic links and repository links
before a branch push can advance the latest revision.

All file saves use the same chunk protocol. Start with `POST /edge/begin`
and a unique upload `id`, `path` and `parts`. For each nonempty chunk, upload
the bytes in the blob store and send `POST /edge/putPart` with the upload
`id`, zero-based `seq`, byte `size`, BLAKE3 `hash` and `sha256`. Finish
assembles chunks in sequence order. For an empty file use `parts: 0` and
skip part submission. File requests reject inline `content`.

Send `POST /edge/finish` with `id` and at least one condition. Use `expected`
for the latest revision of `artifact/edit`. If that branch does not exist,
use the latest revision hash of `main` or 64 zeroes for an empty history.
Read the file condition from the same branch. Use
`expected_base` for the file's BLAKE3 `hash` returned by `/edge/list` with
the required `ref` field.
This allows changes to other paths since listing. If both are
present, both must match. Missing or malformed conditions return 400.
A stale condition, a missing target under a file condition or a concurrent
branch update returns 409. An interrupted `/edge/finish` may have committed
a revision before recording completion. If another write advances the branch
before the retry, the retry returns 409. Check revision history before
starting a new upload to avoid applying the same edit twice.

Success returns JSON with `rev`, `base` (BLAKE3 of the complete file) and
`ref` (`artifact/edit`). The `x-lore-revision` response header matches `rev`.

The listener reserves one of three 8 MiB file request slots before reading.
Only a complete finish request acquires one of two assembly slots and
releases its receive slot after parsing. Other requests retain their slot
while holding the parsed body. Exhausting either limit returns 429.
A 60-second read timeout returns 408.

Without repository metadata, discovery reports the live `main` branch or falls back to
`artifact/edit`. If neither exists, the default ID and name are empty.
Restoring a branch republishes its stored latest revision. A request with
a nonzero inherited revision can repair a missing pointer when the caller
and branch point match the stored metadata. A retry with the same ID and
name repairs publication of the current revision before returning
`ALREADY_EXISTS`.

Retry an interrupted finish with the same actor, upload ID and conditions.
The upload records the selected parent revision and operation digest before
committing. The digest binds the upload, conditions, path and content hash.
A matching latest revision lets a retry repair the completion record without
creating another revision. Once that record exists, retries can repair missing indexes
and return the same result even after the branch advances.

### Initialize the configured repository

The gateway authorizes `RepositoryCreate` as a write and supplies the configured
name and partition ID. The [v1 handler](../../lore-server/src/grpc/repository/v1/repository_create.rs)
creates the default branch and publishes the repository metadata by conditional
write. The listener resolves the name from configuration, so it needs no access
to the global name table. A retry reads the winning metadata from the partition.

Before initialization, a live `main` with a different ID causes HTTP 409.
The listener preserves the branch. A caller using the first 16 bytes of
`BLAKE3("main")` should call `RepositoryGet` by repository name, verify that
the returned default is `main`, then retry `RepositoryCreate` with its
`default_branch_id`. Follow the [recovery steps](../../contrib/cloudflare/edge-gateway.md)
if the default differs or the conflict persists.

### Binary gRPC-Web methods

The listener accepts only these methods. It replaces the repository and branch creators with
the delegated actor and rejects administration and copy requests.

| Service | Methods |
| --- | --- |
| StorageService | Get, GetMetadata, GetResolved, Query, Verify, MutableLoad, Put, PutResolved, MutableStore, MutableCompareAndSwap |
| RevisionService | BranchGet, BranchList, BranchMetadataGet, RevisionList, BranchPush, BranchCreate, BranchDelete, BranchMetadataSet |
| EnvironmentService | EnvironmentGet |
| RepositoryService | RepositoryCreate, RepositoryGet, RepositoryList, RepositoryMetadataGet |
| RepositoryRegistryService | RepositoryList |
| UserService | UserGet, UserFind |

## Compatibility

- **Environment** — Set both `LORE_EDGE_REPOSITORY` and `LORE_EDGE_STORE`.
  Setting just one stops startup. `LORE_EDGE_PORT` overrides port 41339.

- **Wire format** — Keep Lore protobuf messages. Use binary gRPC-Web framing on the gateway listener.
- **Client/server protocols** — Port 41339 serves `GET /ready` and `POST /edge` operations for
  list, begin, putPart and finish. Older listeners reject `RepositoryCreate`.
  After initialization, `RepositoryGet` reports the stored default branch.
  Existing edits stay on `artifact/edit`. At `LORE_EDGE_STORE`, `POST /blobs` takes up to 8 MiB.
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
