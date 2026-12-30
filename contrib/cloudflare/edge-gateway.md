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

Each blob holds at most 8 MiB. A mutable key type shares one snapshot, so its
serialized map must fit in one blob. The server assembles at most 64 MiB per
upload. A successful finish publishes each file summary after its numbered leaves.
Retry finish with the same id and expected revision to complete interrupted indexing.
