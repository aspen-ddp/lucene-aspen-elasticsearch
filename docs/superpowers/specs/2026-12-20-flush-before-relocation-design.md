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

`AspenMoveSuite`, "measure: the write pause of a move with and without the pre-flush", run with
`ASPEN_MEASURE_RELOCATION=true` (an environment variable: the tests run in a forked JVM). Two nodes, in-memory Aspen,
one-shard index, `refresh_interval: -1`, 20,000 documents indexed unflushed, then moved; 3 runs per mode, each on a
fresh index deleted afterwards (with several indices the balancer undid the next move). Medians:

| | hand-off flush (under the block) | write pause | pre-flush (nothing blocked) |
|---|---|---|---|
| without the pre-flush | 490 ms | 564 ms | - |
| with the pre-flush | 11 ms | 63 ms | 215 ms |

The write pause is from `relocated` blocking new operations to the target's reply (permit wait, hand-off flush, swap,
reply). What remains with the pre-flush is mostly the swap (the source's new search engine warming its first reader,
`Backlog.txt` item 3) and the hand-off's round trip. A real Aspen system's absolute numbers are larger; the ratio is the
point. The runs without the pre-flush ran first, in a cold JVM, which flatters the change somewhat: their fastest run
(248 ms flush) still far exceeds the slowest with it (16 ms).

Choices made in building, beyond the design above: the tests check "nothing left to commit" as the last commit's local
checkpoint equal to the processed one (the translog's uncommitted-operations count is measured from the safe commit,
which the global checkpoint holds back); the measurement is gated by an environment variable rather than a system
property.

Under the whole test run's load, three relocation tests that keep an indexer writing through the move timed out
(30 s): the pre-flush, now concurrent with the indexer, took 22 to 24 s to flush and 11 to 14 s to refresh. Isolated on
the engine, a flush of 30 unrefreshed documents takes about 150 ms alone or with scheduled refreshes, and 0.7 to 1.3 s
with an indexer writing every 10 ms. lucene-aspen's retry loops counted no transaction conflicts in either case, nor
more than a handful across the whole test run: the in-memory Aspen system runs on its suite's single thread, and the
pre-flush's operations queue behind the indexer's translog syncs. The tests' bound for a move made while indexing is
now 90 s (`MoveWhileIndexingTimeout`); a real Aspen system runs these operations in parallel.
