# Hot and warm tiers: mirrored shards on hot nodes (stage 5)

**Status:** implemented (`Todo.txt` item 5). `docs/Design.md`, "Hot and warm tiers", is current. Differences from this
text: lucene-aspen gained one option (`MirrorOptions.usableSpace`, its commit `9f1ada2`), because Elasticsearch does not
let a plugin read file-system space (`read_store_attributes` cannot be granted), so the plugin reads it through
`Environment`; the entitlements are `files` on `indices` and `aspen-mirror-trash` (read-write, relative to `data`); the
serve-first-off wait sits in the plugin's two recovery actions, and with it off a `refresh=wait_for` write waits for hot
replicas' downloads; Elasticsearch never promotes search replicas, so "promotion" is a lost primary placed again;
in-process tests move indices with allocation filters (`DataTierAllocationDecider` is x-pack), and the check script by
`_tier_preference` and `require._name`; the warm-to-hot under-charge was checked and cannot be closed without a fork
change.

## Intent

Elasticsearch runs data in tiers. Nodes carry data-tier roles (`data_content`, `data_hot`, `data_warm`, `data_cold`,
`data_frozen`), and an index sits on a tier through its `index.routing.allocation.include._tier_preference`, which
`DataTierAllocationDecider` enforces. ILM's `migrate` action, run on its own at each phase change, rewrites that
preference as an index ages, so the index moves between tiers by ordinary relocations. Hot nodes serve from local disk;
warm and cold nodes trade latency for capacity.

Aspen shards today serve every copy in lucene-aspen's remote mode, through the node's block cache and its optional
disk tier (stage 4): the counterpart of a warm tier. This stage adds the hot tier. On a hot node every Aspen shard copy,
primary or replica, also keeps a full local copy of its index (lucene-aspen's mirror mode, read through
`MMapDirectory`), while Aspen stays the only source of truth: the local copy is a cache, never read by recovery and
never needed.

Why: parity with lucene-aspen-opensearch, whose hot and warm tiers are built (its `docs/Design.md`, "Hot and warm
tiers"; its spec `docs/superpowers/specs/2026-12-14-hot-tier-design.md`), so that an operator's hot/warm lifecycle
carries over to Aspen indices on Elasticsearch. There is no measured latency problem behind it. That design is the
reference for behaviour and tests; this document states what it decides here and where Elasticsearch differs.

## Goals

- A node is hot or warm. Its tier defaults from its data-tier roles, and the node setting `aspen.node.tier` overrides
  it. On a hot node every Aspen shard copy of an open index is mirrored locally; on a warm node it is served in remote
  mode, as today.
- Moving an index between tiers is Elasticsearch's own allocation (`_tier_preference`, ILM's `migrate`, allocation
  filters, reroute): a relocation, which stays stage 3's copy-free hand-off. No new API.
- **Serve first, by default.** A hot copy serves reads and writes as soon as it opens, reading remotely what is not
  yet local while its local copy downloads in the background; reads move to local files as they arrive, readers
  already open included. `aspen.mirror.serve_first: false` makes new replicas and relocation targets wait for their
  local copy, bounded, before they serve.
- The local copy is a cache: crash-only, never needed to recover, removed when the shard leaves the node or its index
  is deleted, reused when the shard comes back to the node.
- A hot shard's local bytes count in Elasticsearch's disk accounting, and mirroring stops before a node reaches the
  high disk watermark (best effort).

## Non-goals

- A tier per index on one node. The tier is the node's.
- Tiers beyond hot and warm in the plugin: cold and frozen nodes are warm (remote) for Aspen shards. Elasticsearch's
  frozen tier and the `searchable_snapshot` ILM action are x-pack features over snapshots, not over Aspen.
- A size-limited ("hybrid") mirror; warm nodes with a disk tier serve that need.
- Making ILM's `shrink` work (item 8) or refusing ILM policies that use `shrink` or `searchable_snapshot`. Their
  effect on Aspen indices (a stalled policy step) is documented, not prevented.
- Mirror mode for anything but Aspen shards.

## Anti-goals

- A hot copy that blocks the cluster applier thread, a recovery or a relocation hand-off on a download (except
  new replicas and relocation targets under serve-first off, and never the applier thread).
- Any local file a shard needs to recover. Losing the mirror folder, or the node, loses nothing.
- Full-shard downloads filling a node's disk until Elasticsearch blocks writes (flood stage).
- Elasticsearch-specific code or wording in lucene-aspen. A changed default for nodes that set no tier roles: they
  stay warm.

## Constraints

- `CLAUDE.md` applies: fork changes only where Elasticsearch keeps an internal from plugins (none expected),
  entitlements only for an observed need, both design documents updated in the same change, crash-only.
- lucene-aspen's serve-first mirror mode is already built and published (`MirrorOptions(path, downloadParallelism,
  waitOnOpen, showBeforeLocal, minFreeBytes)`, `localBytes`, `waitUntilLocal`, inputs that switch, no local writes
  after close; lucene-aspen's `docs/Design.md`, "Local mirror mode"), and tested on Lucene 10.5.2. Nothing new is
  expected from it. Mirror mode is supported on Linux only, one mirror directory per (path, index) per JVM
  (`MirrorInUse`).
- `newDirectory` runs on the applier thread and already opens on the plugin's own threads behind
  `AspenPendingDirectory` (`docs/superpowers/specs/2026-12-18-applier-and-restore-design.md`): the mirror's open goes
  there too.
- Test clusters run several nodes in one JVM, each with its own data path.

## Approaches

Considered in the conversation, first for how a node learns its tier:

- **A. `aspen.node.tier` only, default `warm`**, as on OpenSearch: the operator keeps it in step with the node's roles.
- **B. Default from the node's roles, the setting overriding (chosen).** No second setting to keep in step on the
  common layout, and nodes with default roles keep today's behaviour.
- **C. Roles only, no setting**: no way to make a hot-role node remote, nor a warm-role node hot.

Then for how much of lucene-aspen-opensearch's design to port:

- **1. All of it (chosen):** serve-first by default, the serve-first-off wait and its bound, the free-space floor
  from the high watermark, the mirror under the shard folder with a trash for leftovers, local size in disk
  accounting. Parity is the goal.
- **2. Serve-first only**, without `aspen.mirror.serve_first: false` and its wait: about a third less code and tests,
  but an OpenSearch operator relying on "a relocation hands off once the copy is local" would lose it here.
- A node-level mirror folder outside the shard folders was dropped: Elasticsearch would no longer clean it up, and the
  plugin would need its own deletion.

## Design

### The node's tier

- `aspen.node.tier`: `hot` or `warm`, node-scoped, not dynamic; any other value fails node startup. Unset, the tier
  comes from the node's roles (`DiscoveryNode.getRolesFromSettings`): **hot when the roles include `data_hot` and none
  of `data`, `data_warm`, `data_cold`, `data_frozen`; warm otherwise.** So `[data_hot]` and `[data_hot, data_content]`
  are hot; a node with default roles (which carries `data`, a member of every tier: `DataTier.isHotNode` and
  `isWarmNode` both accept it), a warm or cold node, or a `data_content`-only node is warm.
- `aspen.mirror.serve_first` (default `true`) and `aspen.mirror.wait_timeout` (default `20m`), node-scoped, not
  dynamic, as on OpenSearch.
- On a node without `aspen.client.config` the three settings have no effect, and the startup warning that already
  names the cache settings set there names these too. A node that resolves to hot logs its tier at info at startup,
  saying whether it came from the setting or the roles.
- A node's tier may change across a restart (a setting or a role change): hot to warm moves each shard's mirror out as
  the shard opens, warm to hot downloads, serving first.

### Mirrored shards

Ported from lucene-aspen-opensearch's `AspenMirrors` and directory factory:

- **The folder.** `<shard data path>/aspen-mirror`, beside the shard's `_state` (lucene-aspen keeps the index in a
  subfolder named by its registry UUID). On a hot node, for an open index, `newDirectory` opens the shard's directory
  (behind `AspenPendingDirectory`, as today) with `MirrorOptions` on that folder, `waitOnOpen = false` whatever the
  setting, `showBeforeLocal` from `aspen.mirror.serve_first`, the free-space floor below, and the node's block cache
  for remote reads. Being under the shard folder, the mirror is Elasticsearch's to clean up: `IndicesStore` deletes a
  relocated-away or no-longer-assigned copy's shard folder once the shard is active elsewhere, and index deletion
  removes the index's folders on every node. A shard that comes back to a node whose folder is still there reuses its
  complete files. Checked against the fork: `IndicesStore` ends in `NodeEnvironment.deleteShardDirectoryUnderLock`,
  which removes the whole shard folder (`IOUtils.rm`) and its custom-data-path location too; index deletion removes
  the index's folders likewise (both tested end to end below). Deleting files a closed mirror's downloads might still
  write is safe: lucene-aspen's mirror makes no local writes after close.
- **Which shards mirror.** `newDirectory` reads the tier once (node startup) and the index's state from
  `indexSettings.getIndexMetadata.getState` (current when the shard is created; closing or opening an index recreates
  its shards); the folder is `shardPath.getDataPath.resolve("aspen-mirror")`.
- **Warm nodes, closed indices and leftovers.** Shards on warm nodes, and a closed index's shards on any node
  (`IndexMetadata.State.CLOSE`: they serve no searches), open remote. A shard that opens remote moves a leftover
  `aspen-mirror` out of its shard folder with one atomic rename, under the shard's lock, never while a mirror in that
  folder is open in this JVM, into `<the shard path's root data path>/aspen-mirror-trash/<index UUID>-<shard>-<random>`
  (`ShardPath.getRootDataPath`: the node data path, or the custom `index.data_path` root, so the rename never crosses
  file systems). A daemon thread (`aspen-mirror-delete`) empties the trash at node start for each node data path and
  at each shard open for that shard's root data path. A failed move or delete is logged at debug and retried later. The move runs where the open does,
  off the applier thread.
- **Serve first.** Nothing waits for a download: not the open, not recovery, not a hand-off, not a replica's refresh.
  The primary's own new files are local at once (write-through). `Prewarm` (stage 4) skips files that are not local in
  mirror mode, so a refresh's new files on a hot replica are read cold from Aspen until they arrive; a hot primary's
  warming (stage 4) finds its new files local.
- **Serve-first off.** `showBeforeLocal = false`, and a wait (`AspenServeFirstWait`) for every peer recovery target
  of an Aspen index on a hot node with serve-first off: a new replica, or a relocation target, replica or primary;
  never a primary's own store recovery, a restore or a promotion. Every Aspen peer recovery already runs through one of
  the plugin's two actions, as Aspen copies are never recovered by file copy: `TransportAspenReplicaRecoveryAction`
  (every search replica, `StatelessUnpromotableRelocationAction`) and `TransportAspenPrimaryRelocationAction`
  (`StatelessPrimaryRelocationAction`). Checked against the fork: neither path goes through Elasticsearch's own
  `preRecovery` call in `PeerRecoveryTargetService`, and the plugin runs the shard's pre-recovery listeners itself.
  **The wait sits in those actions, not in an `IndexEventListener` as on OpenSearch:**
  - replica recovery: before it opens the engine (it contacts no source);
  - primary relocation: on the target, in `doExecute`, before it sends `StartAction` to the source. Not later: the
    target runs its pre-recovery listeners only after the source has swapped its engine to a search engine that
    refuses writes, so a wait there would block the index's writes for its whole length.

  The wait holds no thread: it polls `waitUntilLocal` in short steps on a scheduler (or the generic pool, without
  blocking it between steps) and continues the action's listener, ending early if the recovery is cancelled or the
  shard closed. It is at most `min(aspen.mirror.wait_timeout, indices.recovery.recovery_activity_timeout - 1 minute)`,
  at least 0, the activity timeout read at each wait (it is dynamic). At the limit, or as soon as the floor holds the
  download back, the copy serves anyway with one warning naming the shard, how many bytes are still remote and why:
  never a failed recovery. No fork change.
- **Serve-first off is a preference, not a guarantee.** The bounded wait, serving rather than failing at the limit,
  and never waiting on promotion or a primary's recovery, with OpenSearch's reasons (its `docs/Design.md`, the section
  of that name), are stated in `docs/Design.md`, the README and the setting's scaladoc.
- **Promotion on a hot node.** The replica's mirror is filling or full; taking `write.lock` shows the newest commit,
  local or not, so the new primary engine starts from the newest commit's sequence numbers. Never waits.

### Disk

- **Local size.** `AspenShardDirectory.estimateSizeInBytes` reports the mirror's `localBytes` on a hot shard (0 for
  a remote shard, and while the open is pending, as stats never wait on Aspen). Elasticsearch reads it for store stats
  and `ClusterInfo`'s shard sizes, so `DiskThresholdDecider` sees a hot node's real use: **no fork change**, where
  OpenSearch needed one. The data-set size stays the index's size. In-flight download bytes count. Known gap, as on
  OpenSearch: a shard moving from a warm node to a hot one is charged its source copy's local size, 0, so the decider
  admits it without counting the download; the floor keeps the node safe, and the decider sees the real size once it
  is local. The builder checks whether Elasticsearch's expected-shard-size estimate offers a way to charge the
  data-set size without a fork change; if not, the gap stands.
- **The free-space floor.** `minFreeBytes` follows `cluster.routing.allocation.disk.watermark.high` through a
  `DiskThresholdSettings` built from the cluster service's settings and tracking their updates, read at every check:
  `getFreeBytesThresholdHighStage(total)` of the mirror's file system (which also applies Elasticsearch's
  `max_headroom`). No floor with `cluster.routing.allocation.disk.threshold_enabled: false`. Best effort, with
  Elasticsearch's watermarks as the backstop; a held copy becomes local on its own once space frees.

### Entitlements

The mirror and the trash write under the data path outside `aspen-cache`. Following the rule, the grants
(`files`, read-write, relative to `data`: expected `indices` and `aspen-mirror-trash`, and the shared data path if a
custom `index.data_path` is used) are added when a test or `scripts/check-plugin-aspen.sh` shows the
`NotEntitledException`, each with its reason. In-process tests do not enforce entitlements, so the real-system check
is where the need is observed.

### ILM and tiers, as operators meet them

- `migrate` (implicit in every phase after hot) works: each shard relocates copy-free, and the hot target serves at
  once while its copy fills.
- `shrink` is refused for Aspen indices (item 8) and `searchable_snapshot` mounts a snapshot as a new, non-Aspen
  index (x-pack): a policy using either stalls at that step. Documented in `docs/Design.md` with the advice to leave
  them out of Aspen indices' policies; `forcemerge`, `readonly`, `rollover`, `delete` and the rest work.

### Behaviour, end to end

As on OpenSearch: warm to hot (the target serves at once, its copy fills, one full download per hot copy); hot to
warm (the source's shard folder, mirror included, is deleted once the move is done); promotion; a restart reusing
complete files; moving away mid-download (no local writes after close, then Elasticsearch removes the folder); index
deletion.

## Tests

- **`AspenHotTierSuite`**, on the in-process cluster with hot and warm nodes, ported from lucene-aspen-opensearch's:
  a hot node mirrors under the shard folder and a warm one does not; a `_tier_preference` change from warm to hot
  hands off without waiting and its reads end local; hot to warm and index deletion remove the mirror folder, a move
  mid-download included; a restarted hot node reuses its files; a node restarted from hot to warm moves its leftover
  mirror out; the cluster info records a mirrored shard's local size; serve-first off: a relocation to a hot node
  hands off only once the copy is local, serves at the limit with a warning, follows a dynamic update of the recovery
  activity timeout, never delays a promotion, and a replica promoted while the newest commit's download is held keeps
  every acknowledged write; a hot replica held back by the floor keeps showing new writes and becomes local on its own
  once the floor lifts.
- **The tier from roles:** `[data_hot]` and `[data_hot, data_content]` hot; default roles, `[data_warm]`,
  `[data_content]` warm; the setting overriding both ways; an invalid value failing startup. An ILM-free check that a
  `migrate`-style `_tier_preference` update moves an index both ways (ILM itself is x-pack and not in the test
  cluster).
- **`AspenDirectoryFactorySuite`, `AspenMirrorsSuite`, `AspenServeFirstWaitSuite`** as on OpenSearch: the open on a
  hot node returning while its download is held; leftover mirrors moved out (warm node, closed index), never while
  open; the trash swept; `estimateSizeInBytes` through the store's wrappers; the floor from each watermark form and
  its update; which recoveries wait, and that the wait holds no thread; a primary relocation's wait happens before
  the source swaps its engine (the source keeps taking writes throughout).
- **`scripts/check-plugin-aspen.sh`**: the data node runs hot (by role), and requires mirror files under its shard
  folders, none on the warm node, and no entitlement denial.

## Docs

`docs/Design.md`: a "Hot and warm tiers" section (the tier and its default, settings, the folder, serve-first and
its off mode as a preference, disk, ILM, behaviour, tests, known limitations); the route table's tier rows; the
plugin's status line and stage 5 marked implemented; the entitlements in "Packaging"; operational requirements (hot
nodes need local disk for their shards' full size, below the high watermark). `docs/ElasticsearchForkDesign.md`: a
note that stage 5 needed no fork change, and why (`ByteSizeDirectory`). README: the tiers. `Todo.txt`: item 5 done.

## Calls made (mine, to confirm)

- Hot iff `data_hot` and none of `data`, `data_warm`, `data_cold`, `data_frozen`; `data_content` does not count
  either way. Cold and frozen nodes are warm.
- The three settings, their defaults and the 20-minute wait bound are OpenSearch's, unchanged.
- The serve-first-off wait sits in the plugin's two recovery actions, for a primary relocation before the source is
  contacted (found in the review: Elasticsearch's own pre-recovery hook runs after the source's swap there), without
  blocking a thread.
- The trash sits under the shard's root data path, so a custom `index.data_path` works.
- ILM steps that cannot run on Aspen indices are documented, not refused.
- Entitlements for the mirror are added when the real-system check shows them.

## Left to the builder

Class and method names; how the wait schedules its polls; test fixtures for slow and held downloads; whether the
expected-shard-size gap can be closed without a fork change; the exact entitlement paths observed.
