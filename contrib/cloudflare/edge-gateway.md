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

Before you clone an empty repository, have the trusted proxy send
`POST /edge/bootstrap` with write permission and an empty body or `{}` (up to
1024 bytes). Other bodies return 400. The server creates the missing `main`
branch and repository metadata without creating a revision. It uses the delegated
actor as the creator. Retry an interrupted request with the same headers and
a fresh call handle. Existing branches and metadata stay unchanged.
If only the original `main` name mapping remains, bootstrap claims the name
with a stable recovery ID so an older request cannot replace the recovered branch.

If the repository already has metadata, bootstrap checks that its name and
default branch match repository discovery. It returns 409 for a mismatch
and 502 if it cannot read the metadata. Bootstrap never restores an archived
branch. Without repository metadata, bootstrap returns 409 if an archived
branch occupies the initial `main` ID or if `main` has a parent. A child
branch can be deleted while bootstrap is in progress.

On success, HTTP 200 returns JSON with the hexadecimal branch ID in
`default_branch`, the hexadecimal metadata hash in `metadata` and a Boolean
`initialized` that is true if this call created either record.

Use `/edge/list` with a ref and optional path cursor to read file hashes.
Save files through `/edge/begin`, `/edge/putPart` and `/edge/finish`.

For example, upload the three bytes `abc` to a new repository. Send each
`/edge/` request as `application/json` with the same actor and upload id.

1. Send `POST /edge/begin`.

   ```json
   {"id":"upload-1","path":"notes.txt","parts":1}
   ```

2. Send the raw bytes `abc` to the trusted authentication proxy's upload
   endpoint. The deployment defines this endpoint. The proxy authorizes the
   upload and sends the bytes to the internal store with `POST /blobs` and
   `Content-Type: application/octet-stream`. It then uses the returned
   `sha256` to call `POST /edge/putPart` as shown below. Keep the store
   inaccessible to untrusted clients.

   ```json
   {
     "id":"upload-1",
     "seq":0,
     "size":3,
     "hash":"6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85",
     "sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
   }
   ```

3. Send `POST /edge/finish`. This first upload checks the empty revision.
   For a later upload, use the latest revision in `expected`.

   ```json
   {"id":"upload-1","expected":"0000000000000000000000000000000000000000000000000000000000000000"}
   ```

Each blob holds at most 8 MiB. A mutable key type shares one snapshot, so its
serialized map must fit in one blob. The server assembles at most 64 MiB per
upload. A successful finish publishes each file summary after its numbered leaves.
To truncate the same file while checking only its previous content, send
these two bodies to `/edge/begin` and `/edge/finish`, respectively.

```json
{"id":"upload-2","path":"notes.txt","parts":0}
```

```json
{"id":"upload-2","expected_base":"6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"}
```

## File operations and recovery

The gateway accepts a single opaque `x-lore-call` of up to 4096 bytes. Paths use
up to 1024 UTF-8 bytes with no empty, dot or parent components. `/edge/begin`
takes `parts` from 0 through 1024. Each part holds up to 8 MiB and the assembled
upload holds up to 64 MiB. `/edge/list` returns up to 100 files in path order,
strictly after the optional path cursor. Empty files have no leaves. Sparse
ranges read as zeros. The server refuses symbolic links and repository links
before a branch push can advance the latest revision.

All file saves use the same chunk protocol. Start with `POST /edge/begin`
and a unique upload `id`, `path` and `parts`. For each nonempty chunk, the
proxy stores the bytes and sends `POST /edge/putPart` with the upload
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

Repository discovery reports the live `main` branch or falls back to
`artifact/edit`. If neither exists, the default ID and name are empty.
File listings and edits return 409 if a branch name still points to an
archived or renamed branch. Complete the interrupted branch operation
before retrying the request.
Restoring a branch republishes its stored latest revision. If a child branch
creation stops after claiming the name but before storing the inherited
revision, retry the original request with the same ID and actor. The server
checks the name, creator, category, scope and branch points before it installs
the missing revision and publishes the index. This retry returns success.
Once the branch has a latest revision, a replay with the same ID and name
repairs publication of the current revision before returning `ALREADY_EXISTS`.

Retry an interrupted finish with the same actor, upload ID and conditions.
The upload records the selected parent revision and operation digest before
committing. The digest binds the upload, conditions, path and content hash.
A matching latest revision lets a retry repair the completion record without
creating another revision. Once that record exists, retries can repair missing indexes
and return the same result even after the branch advances.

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
