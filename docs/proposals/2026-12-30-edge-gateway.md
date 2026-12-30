---
lep: 2026-12-30-edge-gateway
title: Serve one repository behind an edge gateway
authors:
  - Lore contributors
status: Draft
created: 2026-12-30
updated: 2026-12-30
---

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
to one actor. A competing branch update returns a conflict. After commit, Lore records each
leaf under the revision, path digest and ordinal, then publishes the file summary. Readers
ignore leaves without a summary. Retries can complete an interrupted publication.

## Compatibility

- **Wire format** — Keep Lore protobuf messages. Use binary gRPC-Web framing on the gateway listener.
- **Client/server protocols** — Port 41339 serves GET /ready and POST /edge operations for
  list, begin, putPart, finish and drawio. POST /blobs takes up to 8 MiB. GET /blobs/{sha256}
  returns bytes. GET /state/{key} returns JSON or null. POST compares expected and sets value
  in at most 100,000 bytes. Null deletes. Success returns 204 and conflict returns 409.
- **On-disk format** — No new local files.
- **CLI and public API** — Keep existing startup when the operator omits both settings.

## Non-Functional Considerations

- **Concurrency** — Conditional writes arbitrate competing writers.
- **Memory** — Bound each request, part and store response.
- **Statelessness** — Keep upload records in the gateway store.
- **Determinism** — Hash UTF-8 paths with SHA-256 and number leaves in file order.

## Migration Plan

Start with an empty repository in an isolated container. Test a write, restart and read
before routing clients. Stop routing calls before rolling back.

## Security Considerations

Block external egress. Allow only the configured store and disable redirects. Reject
ambiguous delegation headers, foreign repositories and unsupported methods.

## Privacy Considerations

Keep the handle in memory for one call. Never include it in logs, errors or durable records.

## Risks and Assumptions

**Assumptions**

- The gateway isolates the listener. Direct client access invalidates delegation.

**Risks**

- An interrupted index write can delay reads. Publish the summary last and retry by revision.

## Drawbacks

A file with many leaves needs many conditional writes.

## Alternatives Considered

### Local volume

A new container may lack access to the previous volume.

### Shared service credentials

A shared credential would let the server continue writing after the caller loses access.

## Unresolved Questions

- How long should the gateway keep abandoned uploads?
