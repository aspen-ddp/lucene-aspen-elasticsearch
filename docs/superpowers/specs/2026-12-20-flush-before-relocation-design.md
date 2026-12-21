# Flush before a primary relocation freezes writes

`Todo.txt` item 1. A short design: a small change.

## Intent

A copy-free primary relocation (`TransportAspenPrimaryRelocationAction`) calls `IndexShard.relocated` on the source at
once, so `AspenPrimaryEngine.prepareForHandoff` flushes everything indexed since the last flush, refreshes and publishes
with every operation permit held: the index takes no writes for all of it. Every move (rebalancing, exclusion filters,
node replacement, tier migration) pays that pause. Elasticsearch's stateless relocation flushes once before taking the
permits, so the flush under the block covers only what arrived meanwhile. Do the same.

- Goal: the write pause of a primary move no longer grows with the amount indexed since the last flush.
- Non-goals: the whole-index warm of the source's new search engine inside the pause (`Backlog.txt` item 3);
  prewarming the target before the hand-off; repeated pre-flushes until the remainder is small.
- Anti-goal: weakening the checks under the block. The source must still never swap its engine with a point its
  replicas and the target cannot see.
- Constraints: no fork change; the abort and failure behaviour of `docs/Design.md`, "Aborted relocations and failover",
  stays as it is.

## Approaches

- **A pre-flush in the relocation action's `start` (chosen).** Before `relocated`, on the generic thread the start
  already runs on. Local to the plugin, mirrors the stateless source.
- A pre-flush driven by Elasticsearch (a fork hook before `relocated` takes permits): a fork change for something the
  plugin's own handler already controls. Rejected.
- Repeated pre-flushes until the uncommitted remainder is under a threshold (the stateless source has a threshold on its
  upload queue): more moving parts for a gain one pre-flush mostly gets already. Rejected for now.

## Design

- `AspenPrimaryEngine.prepareForRelocation()`: flush (not forced), refresh, which publishes, and warms as any refresh
  does, since nothing is blocked. It does not check the publish: `prepareForHandoff` still does, under the block.
- `TransportAspenPrimaryRelocationAction.start`: after the routing check and the `beforeRelocated` hook, calls it
  through `shard.withEngine` (an engine other than `AspenPrimaryEngine` fails as `handOff` does). An exception aborts
  the relocation before anything was blocked or released; Elasticsearch retries it.
- `prepareForHandoff` and `prepareForEngineReset` are unchanged: their forced flush, refresh and publish check now find
  little to do.
- One debug log line on the source when the hand-off completes or fails: the time spent in the pre-flush, waiting for
  permits, the flush under the block, the swap, and the hand-off's reply.

## Tests

- `AspenMoveSuite`, permanent: index a batch with `refresh_interval: -1` and no flush, move the primary, assert the
  translog had no uncommitted operations when `prepareForHandoff` began (a test hook records it). Every document is
  found on the target afterwards.
- A one-time measurement, not an assertion (timings are flaky with suites running in parallel): the write pause of a
  move under a continuously indexing client, with the pre-flush skipped by a test hook and with it, reported in this
  spec's "Results" and in `docs/Design.md`.
- The existing relocation suites (`AspenMoveSuite`, `AspenRelocationFailureSuite`, `AspenEngineSwapSuite`) pass.

## Docs

`docs/Design.md`: "Primary relocation" and "The hand-off's source" describe the pre-flush; `Todo.txt` drops item 1.
`docs/ElasticsearchForkDesign.md` is unchanged (no fork change).

## Left to the builder

The hook names and where they sit; how the measurement drives the indexing client and reads the pause.

## Results

To be filled in with the measurement.
