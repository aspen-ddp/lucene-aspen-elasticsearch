# Stage 3, first part: no Aspen I/O on the applier thread, and restores that keep the store type

Small change. Follows two Important findings of stage 2's final review, recorded in `docs/Design.md` ("Known gaps")
and `Todo.txt` item 3. The rest of stage 3 (copy-free replicas, relocation, failover) gets its own spec.

## Intent

- **Applier thread.** `AspenDirectoryFactory.newDirectory` runs on the cluster applier thread and waits up to 2 s
  for the node's Aspen connection and 10 s for the open, per shard, one shard after another. A node given many Aspen
  shards while Aspen is slow or unreachable can hold its applier past `cluster.follower_lag.timeout` (90 s) and be
  removed from the cluster, with every other index on it. Goal: `newDirectory` does no Aspen I/O and never waits.
- **Restore.** A restore whose `index_settings` change an Aspen snapshot's `index.store.type` gives a red index: no
  plugin code runs on a restore until each shard is created, and the settings check then fails it. Goal: such a
  restore is refused up front, with a clear error, before anything changes.

Non-goals: replica and auto-expand restores (stage 3 lifts those refusals, so they need no restore check);
changing how lucene-aspen opens a directory.

Correction: `docs/Design.md` and `Todo.txt` say the lazy open is done "as lucene-aspen-opensearch does". It is not:
the OpenSearch plugin opens on the applier thread with the same 2 s and 10 s bounds. Both are corrected.

## Approaches

Applier thread:
1. **Start the open in the background, wait on first use** (chosen). The open gets a head start; the first user
   (the shard's recovery, on the generic pool) waits for it.
2. Open only on first use. Simpler, but no head start, and a node receiving many shards opens them serially.

Restore:
1. **A general fork hook letting plugins validate restored index metadata** (chosen). Behaves as before for every
   index no plugin objects to; proposable upstream; `RestoreService` already special-cases searchable snapshots in
   the same place.
2. Run Elasticsearch's setting validators on restored settings. A smaller fork change, but it validates every
   restore, so some restores accepted today would be refused: other indices would not behave as before.

## Design

### Directory opened off the applier thread (plugin)

- `newDirectory(indexSettings, shardPath, routing)` keeps its synchronous checks (a replica routing is refused until
  later in stage 3; the node has an Aspen client config), then starts the open on the factory's opener threads and
  returns at once: the node's connection (waiting up to 30 s for it, off the applier), open or create the index, open
  the directory, set its lock token to the shard's primary term (as now, from the index metadata the shard was
  created with). If any step fails, the directory, if opened, is closed.
- The returned directory is still an `AspenShardDirectory` (a `ByteSizeDirectory`), now over a pending directory:
  a `Directory` whose methods wait for the open and delegate to it. A failed open surfaces as an `IOException` from
  the first call that needs it, which fails the shard's recovery exactly as a failing directory does today, so
  allocation retries and `index.allocation.max_retries` work as now. The first-use wait is bounded by Aspen's own
  `ioTimeout` per step plus the 30 s connection wait, not by the applier's 2 s and 10 s, which go away.
- Size calls never wait: `estimateSizeInBytes` is 0 as now, and `estimateDataSetSizeInBytes` is 0 until the open
  completes (stats run on management threads, which must not block on Aspen).
- Closing the shard before the open completes closes the directory when it does, releasing its lease; closing after
  closes it at once. A failed or abandoned open leaves nothing that needs a local file (crash-only: a lease left
  behind expires on its own).
- `AspenTranslogProvider.aspenDirectoryOf` (and anything else that unwraps the store's directory to reach the
  `AspenDirectory`) waits for the pending open the same way.
- Tests: no thread named for the cluster applier ever reaches Aspen through a shard's directory (an assertion on the
  thread name in the test system's open and lock paths, as the OpenSearch plugin's restart tests check);
  `newDirectory` returns within a short bound while the test Aspen system holds every open; a node given many Aspen
  shards while opens hang keeps applying cluster states and stays in the cluster; a failed open fails the shard and
  its allocation is retried; a shard closed while its open is pending releases the directory once it opens. Existing
  suites (restart, lost primary, deletion, snapshots) keep passing.

### Restore validation hook (fork)

- A plugin extension point, called by `RestoreService` for each index being restored, after `index_settings` and
  `ignore_index_settings` are applied and before the cluster state changes: it receives the snapshot, the index
  metadata as snapshotted and as it would be restored, and throws to refuse. A refusal fails the restore request
  with a `SnapshotRestoreException` naming the index and the plugin's reason, and changes nothing. With no plugin
  registering one, `RestoreService` behaves exactly as before.
- Shape (my call): a functional interface supplied by a new default method on `ClusterPlugin`, collected in node
  construction and passed to `RestoreService`, following the precedent of `RepositoryPlugin`'s pre-restore version
  checks. Javadoc on the new API; tests in `RestoreServiceTests` (or its nearest suite): no validator, a validator
  accepting, a validator refusing leaves the state unchanged.
- The plugin registers one that refuses, for an index whose snapshot has `index.aspen.enabled`, a restored
  `index.store.type` other than `aspen`. Tested in the snapshot suite (a restore changing the store type is refused
  with the reason and creates no index; the existing restore tests still pass) and by
  `scripts/check-plugin-aspen.sh` against a real Aspen system.
- `docs/ElasticsearchForkDesign.md` gains the change (problem, change, why this way, compatibility);
  `docs/Design.md` drops the red-index gap for the store type and the applier-thread gap.

## Left to the builder

The pending directory's class name and where the wait lives; the exact names of the fork interface and method; how
the tests hold opens in the in-memory Aspen system.
