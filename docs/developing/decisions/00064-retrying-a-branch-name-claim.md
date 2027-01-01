---
status: accepted
date: 2027-01-02
---

# ADR-00064: A server keeps the branch point across a failed name claim

## Context and Problem Statement

A server stores branch metadata, claims the name and then stores the inherited revision. Each write has its own compare-and-swap. If the claim succeeds but the server loses both the reply and the verification read, undoing the metadata leaves a name with no branch point. A delayed refusal can also arrive after a retry has claimed the name and published the revision. Both requests use the same metadata hash, so a conditional undo can erase the successful branch.

## Decision Drivers

- A caller can retry the same child creation with the same ID.
- A stale mapping alone cannot establish who created a branch or which revision it inherited.
- A delayed write must preserve a completed create or archive.

## Considered Options

- Undo the metadata on every refusal and retry from a fresh ID.
- Keep the metadata needed to finish the original create.

## Decision Outcome

We keep the metadata. This supersedes [ADR-00046](00046-records-named-like-branches-share-the-name-claim-protocol.md) only for the rollback of branch creation. Its shared operations, ordering, mapping format and rules for other records still apply.

A server creating a child with a nonzero inherited revision keeps its metadata even on a refused claim. An empty branch keeps its metadata when the outcome is uncertain. An unconfirmed claim returns an error. A server refuses to fill a stale mapping with its own ID.

A retry of an unfinished child checks the stored identity, creator, name, category, scope and branch points. It claims the name only from the observed mapping. After claiming the name, both the initial create and a retry read the current metadata hash. If it changed, they check the name in the new metadata. An archive can already have released the name even when the latest revision is still zero. The writer installs the inherited revision only if the metadata holds the name and the latest revision is zero. If either check fails, the writer releases any claim the metadata no longer holds and reports that the branch already exists. If the metadata read fails, the writer tries the same conditional release before returning the read error.

### Consequences

- A matching retry can finish the create with the original creator and creation time.
- A losing child can leave metadata without a name. Its ID stays reserved for that request. A different child needs a new ID.
- A competing live owner keeps the name. The original request can retry when the name becomes free.
