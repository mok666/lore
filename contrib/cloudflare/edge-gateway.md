<!-- Copyright 2026 Lore contributors -->
<!-- SPDX-License-Identifier: MIT -->

# Run the edge gateway listener

Use this mode only on an isolated network. Give the authentication proxy exclusive
access to the listener, disable external egress and route the configured HTTP store
origin to the proxy. The listener trusts delegation headers. Do not expose it to clients.

Set both `LORE_EDGE_REPOSITORY` and `LORE_EDGE_STORE` on the existing server image.
The first names one repository. The second is the origin of the storage proxy.
The server listens on TCP port 41339 unless `LORE_EDGE_PORT` sets another port.
Without both settings, leave both unset to use the normal server configuration.

The proxy should wait for `GET /ready` to return 204. On every POST it must overwrite
`x-lore-repo`, `x-lore-actor` and `x-lore-call`, check the actor's permission for
the method and keep the opaque call handle valid until the response ends.
The store must recheck the handle on every operation and isolate keys by repository.
The server disables HTTP redirects and system proxies for storage requests.

Repository discovery returns the configured UUID as 16 bytes. For a name that
does not parse as a UUID, the server takes the first 16 bytes of its UTF-8 BLAKE3
digest. Both binary repository headers, when present, must encode that identifier.
The server accepts binary gRPC-Web and rejects Copy and administration methods.

Use `POST /edge/begin` with a path, upload id and part count. Stage each nonempty
part through the proxy before calling `/edge/putPart` with its zero-based sequence
number, byte size, BLAKE3 hash and SHA-256 digest. Call `/edge/finish` with the id
and expected revision. Use 64 zeroes for an empty history. The server writes
`artifact/edit`. Use `/edge/list` with a ref and path cursor, and `/edge/drawio`
with a path, base content hash and replacement text. A stale base returns 409.

For example, upload the three bytes `abc` to a new repository. Send each body
as `application/json` with the same actor and upload id.

1. Send `POST /edge/begin`.

   ```json
   {"id":"upload-1","path":"notes.txt","parts":1}
   ```

2. Stage the raw bytes through the proxy, then send `POST /edge/putPart`.

   ```json
   {
     "id":"upload-1",
     "seq":0,
     "size":3,
     "hash":"6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85",
     "sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
   }
   ```

3. Send `POST /edge/finish`. Both `id` and `expected` are required.
   For a later upload, use the latest revision in `expected`.

   ```json
   {"id":"upload-1","expected":"0000000000000000000000000000000000000000000000000000000000000000"}
   ```

Each blob holds at most 8 MiB. A mutable key type shares one snapshot, so its
serialized map must fit in one blob. The server assembles at most 64 MiB per
upload. A successful finish publishes each file summary after its numbered leaves.
Retry finish with the same id and expected revision to complete interrupted indexing.

## File operations and recovery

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
File listings and edits return 409 if a branch name still points to an
archived or renamed branch. Complete the interrupted branch operation
before retrying the request.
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

## Binary gRPC-Web methods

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
