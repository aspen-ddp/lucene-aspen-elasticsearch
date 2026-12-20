# Caches and warming: design

Status: implemented (Todo.txt item 4, stage 4); docs/Design.md, "Caches and warming", is current

## Intent

Parity with lucene-aspen-opensearch's caches and warming (its
`docs/superpowers/specs/2026-12-14-caches-and-prewarming-design.md` and docs/Design.md, "Caches and warming"): a
per-node off-heap block cache with an optional disk tier under the data path, and the primary warming each refresh's
new segments before searches see them, as replicas already do. A port, not a redesign: same setting names, defaults
and behaviour, adapted only where Elasticsearch differs.

## Today

- Every Aspen shard reads through lucene-aspen's JVM-wide `BlockCache.shared` (256 MiB off-heap, memory only).
  `AspenNode.directoryOptions(nodeId)` sets no cache or prewarm options.
- Search replicas already warm: `AspenSearchEngine` reads through `AspenNrtReaderManager`, which warms every new reader
  with the directory's `PrewarmOptions` (lucene-aspen's defaults).
- The primary does not warm (`AspenPrimaryEngine` ported publishing only).
- The entitlement policy grants no file access.

## Goals

- Node settings for the block cache and warming limits.
- The primary warms new segments before searches see them.
- A node without the new settings behaves exactly as today.

## Non-goals

- Cache statistics in `_nodes/stats`; dynamic settings (all static node settings, as in OpenSearch).
- Mirror mode and tiers (stage 5).
- Changes to lucene-aspen or to the Elasticsearch fork.

## Anti-goals

- A misconfigured cache found at the first search rather than at node startup.
- A primary refresh blocked on warming beyond `aspen.prewarm.timeout`; flushes, realtime gets, recoveries, promotions
  and relocation hand-offs waiting for a warm.

## Approaches

- **A. Port OpenSearch's design (chosen).** Node cache built once from settings; the primary warms from a listener on
  its internal reference manager, only within refreshes of the external one. Elasticsearch's `InternalEngine` has the
  same structure (`ExternalReaderManager.refreshIfNeeded` refreshes the internal manager on the same thread, then
  swaps its reader in), and `getReferenceManager` is `protected final`, so no fork change is needed.
- **B. Warm through `InternalEngine`'s external refresh warmer listener.** It already receives the previous reader,
  but `RefreshWarmerListener` and its construction are private: a fork change for no gain over A. Rejected.
- **C. Defaults only.** Replicas already warm; leave the cache fixed and the primary cold. Rejected: no parity.

## Design

### Node settings

In `AspenNodeSettings`, `NodeScope`, static, registered with the others:

| Setting | Default | Meaning |
|---|---|---|
| `aspen.cache.memory_size` | `256mb` (`BlockCache.DefaultMaxBytes`), must be > 0 | the block cache's off-heap memory |
| `aspen.cache.disk_size` | `0b` (no disk tier) | the disk tier's bound |
| `aspen.prewarm.max_bytes` | `64mb` | `PrewarmOptions.maxBytes` per warm |
| `aspen.prewarm.timeout` | `5s` | `PrewarmOptions.timeout`; either at zero disables warming |

Defaults reference lucene-aspen's own values where the setting API allows. The prewarm extension list stays
lucene-aspen's.

### One block cache per node

- Ported `AspenNodeCache.build`: with neither cache setting set (`Setting.exists`), `None`, so `BlockCache.shared` as
  today (test clusters' nodes in one JVM keep sharing it). Otherwise the node's own `BlockCache`.
- Built once in `AspenPlugin.createComponents` on a node with `aspen.client.config` set, before the connection
  starts, not in `newAspenNode` (rerun on each connection retry, which would find the disk tier's lock held). It
  reaches every `AspenNode`, whose `directoryOptions` carry it and the prewarm options to every shard directory.
- Disk tier at `<first data path>/aspen-cache` (Elasticsearch's data path has no `nodes/0` level), only on nodes with
  the data role; elsewhere `aspen.cache.disk_size` is logged at info as ignored.
- Startup checks fail node startup with an `IllegalArgumentException` naming the setting: memory size over the JVM's
  direct memory limit (the JDK's `HotSpotDiagnosticMXBean` option `MaxDirectMemorySize`, as `JvmInfo` reads it:
  `JvmInfo.Mem` has no getter for it, and a failed read counts as an unknown limit; Elasticsearch's `JvmErgonomics` defaults it to half the heap, shared with Netty);
  over half that limit is a warning; an unknown limit (0) skips the check, logged at debug. A disk tier that cannot be
  opened (`DiskCacheInUse`, `IOException`) fails startup naming `aspen.cache.disk_size` and the path.
- The plugin's `close` closes its own cache best-effort after the connection; `BlockCache.shared` is never closed.
  Crash-only: nothing depends on the close.

### Entitlement

The disk tier needs file access Elasticsearch does not grant by default. The policy gains a `files` entitlement,
read-write, `relative_path: aspen-cache`, `relative_to: data`, with its reason beside it (the disk tier writes there).
Narrower than the whole data path. `scripts/check-plugin-aspen.sh` runs with a disk tier to show it suffices; if an
observed `NotEntitledException` shows otherwise, the grant is adjusted to what is observed.

The plan checks that Elasticsearch's `NodeEnvironment` start-up checks and `elasticsearch-node repurpose` leave an
`aspen-cache` folder alone, and records the answer in docs/Design.md.

### Primary warming

Ported from lucene-aspen-opensearch's `AspenPrimaryEngine` as it stands after its final review:

- Registered only when the directory's `prewarm.enabled`. A thread-local marks refreshes of the EXTERNAL reference
  manager; a listener on the INTERNAL manager, added after the publishing listener (so replicas are not held up),
  warms only inside those, and not while stopping or while translog recovery is pending.
- Each warm calls `Prewarm.warm` on `FilterDirectoryReader.unwrap` of the new and last-warmed readers
  (Elasticsearch's soft-deletes and `ElasticsearchDirectoryReader` wrappers hide `SegmentReader`s otherwise).
- The engine keeps a reference to the last reader warmed until replaced or the engine stops.
- The first warm (whole index) runs in the background on daemon threads holding its own reader reference, so the
  engine swap in a promotion or relocation hand-off never waits for it.
- Failures: `Prewarm` logs its own; an interrupted warm keeps the interrupt and is skipped; any other failure from a
  warm in the refresh (`AlreadyClosedException`) releases the reader and fails the refresh; the background warm's
  failures are logged at debug.

### Docs

- docs/Design.md: a "Caches and warming" section (settings, one cache per node, disk tier location and entitlement,
  startup checks, primary warming and its cost), operational requirements (direct memory, disk-tier space), stage 4
  marked implemented.
- docs/ElasticsearchForkDesign.md: that stage 4 needed no fork change, and why (`getReferenceManager`).
- Todo.txt: item 4 marked done.

## Tests

Ported from the OpenSearch suites:

- Settings: defaults, parsing, bounds; `0b` disk gives no tier.
- Node cache: with settings set, shard directories carry one `BlockCache` of the configured size, its disk tier under
  `<data path>/aspen-cache`, the same instance across connection retries; memory over the direct-memory limit fails
  startup; no settings gives `BlockCache.shared`; a non-data node gets no disk tier.
- Primary warming on a real `AspenPrimaryEngine`: a refresh's new segment's blocks are cached before a search;
  warming disabled registers no listener; a refresh adding no segment warms nothing; the first warm after open covers
  existing segments, in the background; no warms during translog recovery; flushes and realtime gets do not warm.
- `scripts/check-plugin-aspen.sh` with `aspen.cache.disk_size` set: the tier folder gets block files, no entitlement
  errors.

## Left to the builder

- How the cache reaches `newAspenNode` (a constructor parameter or a `directoryOptions` argument) and the tests'
  override.
- Where the listener lives in `AspenPrimaryEngine`, and test fixtures.
