# ADR-072: Guarded evidence enrichment of persisted MemoryCells

**Status:** Proposed — experimental implementation for review; no upstream acceptance.

## Context

Two independent Native clients may fetch the same MemoryCell and each explicitly upsert the union of its existing evidence and new refs. The second upsert can erase the first acknowledged evidence or even restore obsolete content after a correction. The current replacement semantics are intentional, not an incorrect implementation of compare-and-set. Kubernetes clients already have conditional writes, Native callers do not.

A public synthetic [experiment](https://github.com/dstekanov/agent-engineering-from-scratch/blob/937ab1d4ffea0ec65d9d3b5b120231e95518876a/research/memory-quality/experiments/002-evidence-preservation/RESULTS.md) against unmodified v2.19.3 found E07 lost an acknowledged and persisted evidence ref in 3/3 stores, E08 stale writes undid an in-place correction in 3/3, and E10 persisted timestamps collided across distinct writes in 3/3. Kubernetes resourceVersion rejected stale administrative updates in 3/3 controls. These observations do not imply that independently supplied evidence is semantically valid.

The v2.22.2 Native handler still acknowledges before asynchronous CellSyncer.Persist; the new notes-map write guards belong to a different server (`serve-snapshots`). A local mutex or timestamp cannot provide a durable revision precondition across serving replicas.

## Proposed first slice

- An opt-in `fetch_memory` argument `persisted_revision: true` reads the authoritative CR through the manager's uncached API reader. It returns an opaque revision derived from the object's UID and resourceVersion alongside the exact persisted view. It omits unsupported targets and fails explicitly without Kubernetes. The ordinary in-memory fetch and all ordinary writes remain unchanged.
- `append_memory_evidence(id, expected_revision, evidence_refs)` is update-only: append absent refs to an **active public derived** persisted cell named by the canonical authored-cell resource name. No change to title, content, kind, scope, subject, origin, links, deadlines, or lifecycle. Repeated supplied refs add no duplicate. A stale revision or API-server Conflict yields `revision_conflict`, with no automatic retry or fuzzy dedup; an absent ID cannot create. A current revision of a retired cell is also refused. A storage error does not report success; a transport failure may have an ambiguous outcome, so reread.
- The operation requires full memory-write scope; member write-own tokens cannot invoke it. Human, observed, verified, private and server-managed cells are deliberately outside this initial proposal. The caller is responsible for verifying that evidence actually supports the claim; this is no semantic judge and existing refs retain the documented derivation/refutation meaning.
- The API server's conditional Update is the persistence linearization point. No speculative local mutation precedes it. A no-op linearizes at the authoritative read. Ordinary cache/mirror/index reconciliation remains asynchronous, and an explicit persisted read provides the new durable snapshot without waiting for it. The revision is cluster/object scoped and may conservatively conflict on unrelated CR metadata/status changes. It is not a portable identity across backup/restore or a timestamp.

## Boundaries and alternatives

This first slice protects competing guarded updates to the persisted object. An unguarded write (including delayed asynchronous Persist) can still overwrite the result. This is not a global write protocol or a promise that a pending, unpersisted correction has been observed. Do not describe it as such. Re-evaluate whether a shared conditional exact-ID update is preferable once maintainers decide how to handle all write surfaces (voice, lifecycle, legacy MCP and replicas). ADR-005, ADR-068 and ADR-071 apply. In-memory-only deployments currently return unavailable rather than pretending to offer durable CAS. No CRD schema changes or storage migrations.

Generic `expected_revision` on `upsert_memory` would provide wider utility but needs a shared mutation/persistence pipeline and compatibility decisions beyond the independently reproduced evidence operation. Atomically unioning through fuzzy dedup or adding refs unconditionally could misattribute evidence across corrected or conditionally distinct claims; these alternatives are rejected by the experiment.

## Acceptance and tests

- `TestNativeEvidenceCAS_Fake`, `TestNativeEvidenceCAS_Envtest`: two separate Native handlers using the Go SDK, stale conflict, concurrent winner, re-read/retry, no-op, correction, retired and missing target. Envtest is opt-in via `KUBEBUILDER_ASSETS` and uses actual Kubernetes/etcd.
- `TestNativeEvidenceCAS_UnsupportedTargets`, `TestNativeEvidenceCAS_PersistFailure`, `TestMCPMember_WriteToolsAreScopeGated`: incompatible origin/scope, failed update, member denial.
- Full native deployments with watch reconciliation, replica rollout, mixed guarded/unguarded writers, and restoration remain further acceptance work before stronger guarantees or an upstream merge.
