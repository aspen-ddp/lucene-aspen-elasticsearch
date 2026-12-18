# lucene-aspen-elasticsearch: design

Date: 2026-12-17. Status: accepted (2026-12-17).

## Intent

An open-source enhancement to Elasticsearch, usable by anyone, that stores each shard's Lucene index and translog in
Aspen through lucene-aspen, as `../lucene-aspen-opensearch` does for OpenSearch. A shard's data exists once, in Aspen.
Every copy of a shard opens that one index in place; a node's local disk holds at most a cache. Acknowledged writes
survive the loss of every Elasticsearch node. Recovering, relocating or adding a copy of a shard opens it rather than
copying it.

It has two parts, following the OpenSearch project's model exactly:

- **The plugin**, `lucene-aspen-elasticsearch`: a Scala 3 classic Elasticsearch plugin in a new repository at
  `/home/rakis/devel/lucene-aspen-elasticsearch`, LGPL-2.1 like the OpenSearch plugin, consuming lucene-aspen (and
  Aspen) as libraries published locally.
- **The fork**: changes to Elasticsearch on branch `lucene-on-aspen` of the checkout at `../elasticsearch` (now
  upstream `elastic/elasticsearch` main, 9.7.0-SNAPSHOT), each written as a general extension point fit to propose
  upstream. Pushing it to a GitHub fork (for example `aspen-ddp/elasticsearch`) is the owner's step; until then the
  branch is local.

"Open-source enhancement anyone can use" sets the bar for both parts: every fork change meets Elastic's contribution
standards and is proposable as is, and the plugin never copies Elastic License 2.0 code (`x-pack/`, including
`x-pack/plugin/stateless`, which is read as a reference only).

## Goals

- Parity with what lucene-aspen-opensearch offers today (its README and `docs/Design.md`), in Elasticsearch's terms:
  - a translog in an `AspenLog`, with **no local translog files**, fenced, replayed by the next writer;
  - an `aspen` store type: an `AspenDirectory` per shard over one Aspen client per node; restarts reopen the shard's
    Aspen index; deleting an index deletes its Aspen data;
  - copy-free replicas that read the primary's index in place and receive no operations or files;
  - copy-free primary relocation (a hand-off of `write.lock`);
  - a lost primary allocated on any node at once, with writer failover in seconds (takeovers ordered by primary term);
  - node-level caches and warming; hot and warm tiers (mirror or remote reads), with disk accounting that charges a
    node only what it holds locally;
  - snapshots and restores of Aspen indices working as for any index: a snapshot reads the primary's commit from
    Aspen; a restore writes into the shard's Aspen index under `write.lock`, its new translog history created through
    the translog provider (stage 2 tests both, as `check-plugin-aspen.sh` does for OpenSearch).
- **The primary serves searches and replicas are optional**: an Aspen index with zero replicas is searchable, as in
  OpenSearch. Replicas add search capacity.
- Indices opt in one by one (`index.aspen.enabled`); every other index, system indices included, behaves exactly as in
  stock Elasticsearch.
- Two maintained documents, as in the OpenSearch project: `docs/Design.md` (the design as built, parts not yet built
  marked planned) and `docs/ElasticsearchForkDesign.md` (a reviewer's guide to the fork), plus `README.md`,
  `CLAUDE.md`, `Todo.txt`, and a dated spec and plan per stage in `docs/superpowers/`.

## Non-goals

- Promotable read-only replicas (the OpenSearch fork's largest part). In Elasticsearch, replicas of Aspen indices are
  search-only and never promoted; a lost primary is allocated afresh on any node. With Aspen this is as fast as
  promotion: nothing is copied, and the new primary's higher term takes `write.lock` at once.
- Running inside Elasticsearch's stateless (serverless) mode, or alongside the x-pack stateless module.
- Elasticsearch features that assume each copy owns its files and that the OpenSearch plugin also refuses: shrink,
  split and clone of Aspen indices; auto-expanded replicas; resharding. Refused clearly at index creation or on the
  request, listed in `Todo.txt` where support may come later.
- Cross-cluster replication, searchable snapshots and frozen tier for Aspen indices (they have their own storage
  models).
- Changing lucene-aspen's or Aspen's behaviour for this project's sake beyond general library features.

## Anti-goals

- A fork change that alters behaviour for an index that does not opt in.
- Any local file a shard needs to recover, including scratch translog files.
- A shard with two writers, or a write to the shared index without holding `write.lock`.
- Work-arounds for Elasticsearch internals (reflection, copying server code, faking files): change the fork instead.
- Copying code from `x-pack/`.

## Constraints

- **Which Elasticsearch.** The fork tracks Elasticsearch main (now 9.7.0-SNAPSHOT), rebased as main moves, because
  its changes are meant to be proposed upstream; the plugin is built for the version the fork carries. Builds for
  released 9.x versions (a back-ported branch and a plugin per version) are not planned yet: `Todo.txt` lists them,
  to do once the upstream proposals settle what they need. (Builder's call, 2026-12-17.)

- **Lucene.** Elasticsearch main is on Lucene 10.5.2; lucene-aspen builds against 10.6.1. Elasticsearch's
  `lucene_snapshot` branch is already on 10.6.0, so main is expected to move soon. Until then lucene-aspen stays on
  10.6.1 and runs on Elasticsearch's 10.5.2: its only 10.6 API use is an override of `IndexInput.isEfficientFor`,
  which 10.5.2 never calls. Stage 0 verifies this by running lucene-aspen's test suite with Lucene 10.5.2 on the
  runtime classpath; if it fails, the fallback is a general, version-tolerant change in lucene-aspen. The plugin zip
  never carries Lucene.
- **Build.** The fork is built with JDK 21 (`ES_BUILD_JAVA=openjdk21`). `./gradlew publishToMavenLocal` publishes
  `org.elasticsearch:elasticsearch` and `org.elasticsearch.test:framework` (both apply `elasticsearch.publish`), and
  `./gradlew localDistro` builds a distribution for the load checks. The plugin builds with sbt against those
  SNAPSHOT jars, `Provided`.
- **Plugin loading.** A classic plugin is built for the exact Elasticsearch version and loads in the unnamed module; it
  can use every package `org.elasticsearch.server` exports unqualified (`index.engine`, `index.shard`, `index.store`,
  `index.translog`, `index.seqno`, `indices.recovery`, `cluster.routing.allocation`, `gateway`, `plugins`), but not
  `plugins.internal`. Jar hell is checked against Elasticsearch's own small `lib/`; shading is added only for clashes
  the load check finds.
- **Entitlements** replace the security manager. The zip carries an `entitlement-policy.yaml` granting `ALL-UNNAMED`:
  `outbound_network`, `manage_threads` (Aspen's and Scala's threads), `load_native_libraries` (zstd-jni, Netty's
  native transports); `files` read-write relative to the data path (mirrors and the cache's disk tier) is added with
  stages 4 and 5, which write there (amended 2026-12-17: no grant before its need).
- **Licences.** Fork changes are Elasticsearch server code and carry its licences (AGPL-3.0 / SSPL-1.0 / Elastic
  License 2.0); proposing them upstream needs Elastic's contributor agreement. The plugin is LGPL-2.1.
- **Crash-only**, as in the OpenSearch plugin: no clean-shutdown step is relied on; anything released on close also
  expires on its own.
- lucene-aspen stays agnostic of Elasticsearch; needs go there as general features (with its tests and Design.md),
  published locally.

## Approaches

Three were considered (the comparison is in the conversation of 2026-12-17):

1. **Plugin only**, following Elastic's stateless design: no fork. Every index must live in Aspen (the shard role
   strategy is cluster-wide), primaries do not search, every index needs a replica, and the translog keeps local
   scratch files written twice.
2. **Plugin plus a small fork (chosen).** The fork generalises a handful of hooks Elasticsearch already maintains for
   its stateless mode, so that one index can opt in, its primary can search, and the translog lives only in Aspen.
3. **Full parity with the OpenSearch fork**, promotable read-only replicas included: about as large as the whole
   OpenSearch fork (3–4k lines in `IndexShard`, `ReplicationTracker` and recovery), against the grain of how
   Elasticsearch is built, for little gain once takeovers are ordered by primary term.

Option 2 was chosen: it meets every goal above, and each fork change reads as a generalisation of existing
Elasticsearch code, which is what makes it proposable.

## How Elasticsearch's model maps onto the OpenSearch plugin's

Elasticsearch already has, for stateless, most of what the OpenSearch fork had to add (verified in the code on
2026-12-17):

| Need | OpenSearch fork | Elasticsearch |
|---|---|---|
| replicas receive no writes | `SHARED_STORE` replication type, ~20 `IndexShard` gates | shard roles: `SEARCH_ONLY` replicas are unpromotable, and `ReplicationGroup` leaves unpromotable copies out of the write path, checkpoints and leases |
| replicas see refreshes | polling at the refresh interval | the primary's refresh sends `indices:admin/refresh/unpromotable` with (primary term, generation); the replica's engine completes `addPrimaryTermAndGenerationListener` |
| realtime get | routed to the primary | already routed to the primary for unpromotable copies (`TransportGetFromTranslogAction`) |
| copy-free replica recovery | new source handler | `StatelessUnpromotableRelocationAction`, handled by any plugin |
| copy-free primary relocation | `IndexShard.relocated` changes | `StatelessPrimaryRelocationAction`, handled by a plugin, on public `IndexShard.relocated` / `resetEngine` / `activateWithPrimaryContext` |
| lost primary on any node; no replica delay or store matching | `PrimaryShardAllocator` / `ReplicaShardAllocator` changes | a plugin's `ExistingShardsAllocator`, chosen per index by `index.allocation.existing_shards_allocator` |
| store listing not needed | `isDataRemote` | never fetched when the gateway allocator is not used |
| local size for disk accounting | `StoreStats` local size | `ByteSizeDirectory`: `estimateSizeInBytes` (local) vs `estimateDataSetSizeInBytes` (full) |
| translog without local files | `TranslogProvider` | **missing**: the fork adds it |

## The fork

Each change is opt-in (keyed on something only a plugin turns on), behaves exactly as before otherwise, has
javadoc on all new API (Elasticsearch has no `@ExperimentalApi`; new plugin API says in its javadoc that it may
change), is spotless-formatted, tested in Elasticsearch's own suites, and is
its own commit with a message that stands alone. `docs/ElasticsearchForkDesign.md` explains each (problem, change, why
this way, compatibility), as `OpenSearchForkDesign.md` does.

1. **Translog provider** (the largest change; stage 1; its shape as built is in
   `2026-12-18-translog-design.md` and `docs/ElasticsearchForkDesign.md`, section 5). `InternalEngine` uses the
   concrete, file-based `Translog` directly, and shard-level code reads and creates local translog files outside the
   engine. The fork:
   - extracts the operations `InternalEngine` needs from `Translog` (add, sync and ensure-synced, read by location,
     snapshots, roll and trim by generation, deletion-policy queries, stats, last synced global checkpoint,
     translog UUID, tragic exception) into an interface, implemented by the existing `Translog` unchanged in
     behaviour; `Translog.Location` stays the location type, opaque to the engine except for ordering;
   - adds `EnginePlugin.getTranslogProvider(IndexSettings)` (`Optional`), resolved like `getEngineFactory` (two
     providers for an index is an error) and carried on `EngineConfig`; indices without one get a local provider
     holding the code the call sites run today, moved rather than rewritten;
   - routes every shard-level local translog call through the provider: `Store.trimUnsafeCommits` (takes the
     checkpoint; the `Path` overload stays, deprecated), `IndexShard.readGlobalCheckpointForRecovery` (its three
     callers), the three empty-history creations (`StoreRecovery` empty store and `bootstrap`, `RecoveryTarget`
     bootstrap), and the translog stats and trimming of `ReadOnlyEngine` and the closed index's `NoOpEngine`
     (`IndicesService` hard-codes `NoOpEngine` for closed indices, so the provider reaches it through
     `EngineConfig`);
   - refuses a plugin provider where its meaning is undefined: stateless nodes, indices without a translog
     (`hasTranslog() == false`: searchable snapshots, archive indices).
   The interface's exact shape (its name, whether `InternalEngine` gets a protected factory method, how much of the
   generation model it keeps) is decided in stage 1's spec, with the rule that `InternalEngine` stays the engine the
   plugin uses for primaries, unsubclassed where possible.
2. **Per-index shard roles** (stage 3). `ShardRoutingRoleStrategy` gains overloads taking the `IndexMetadata`
   (defaults delegate to today's methods); its four call sites (`IndexRoutingTable`, `RoutingTable`) pass it. The
   plugin's strategy gives Aspen indices a `DEFAULT` (searchable, promotable) primary and `SEARCH_ONLY` replicas, and
   every other index `DEFAULT` copies, as today.
3. **Copy-free primary relocation for a searchable primary** (stage 3). `PeerRecoveryTargetService` sends a primary
   relocation to `StatelessPrimaryRelocationAction` only when the primary is not searchable. The fork keys that on an
   explicit per-index declaration (decided in stage 3's spec: an index-metadata flag the plugin's settings provider
   sets, or the shard's store declaring its copies shared, validated against each other as in the OpenSearch fork) so
   a `DEFAULT` primary of an Aspen index relocates copy-free too.
4. **Generalised stateless-only checks** (stage 2 and 3), each a few lines: the `IndexMetadataUpdater` assertion that
   accepts an in-sync reset only for the allocator named `stateless` (a third-party allocator's lost-primary path
   trips it under `-ea`); realtime term vectors on unpromotable copies, today gated on `stateless.enabled`, gated on
   the copy's role instead; `Engine.getSegmentInfo` made `protected final` so a plugin engine reports segments
   through Elasticsearch's own code.
5. **Keep search replicas serving while a lost primary is reallocated** (stage 3, *conditional*). Today
   `RoutingNodes.unassignPrimaryAndPromoteActiveReplicaIfExists` unassigns every unpromotable copy when a primary with
   no promotable replica fails. For copy-free replicas that costs only a reopen, but searches on the shard fail until
   the new primary starts. Stage 3's spec decides whether keeping them assigned (per index, through the role
   strategy) fits Elasticsearch's routing invariants; if it does not, this change is dropped and the brief search
   outage documented as a limitation.
6. **Non-blocking engine reset** (*probably unneeded*). `IndexShard.resetEngine` creates the new engine under
   `engineMutex`; an engine waiting for `write.lock` would block shard close and the cluster applier. With takeovers
   ordered by primary term, a new primary never waits, and a relocation target takes a lock its source has already
   released; only an aborted hand-off can wait. Stage 3 confirms this and adds the change only if a real wait remains.

## The plugin

Package `io.github.aspen_ddp.lucene.elasticsearch`. Ported from lucene-aspen-opensearch wherever Elasticsearch's
types allow; the OpenSearch plugin is the reference for behaviour and tests, `x-pack/plugin/stateless` for how
Elasticsearch's hooks are meant to be used.

- **Opting in.** `index.aspen.enabled` (index setting). The plugin's `IndexSettingProvider` sets, for those indices:
  `index.store.type: aspen`, `index.allocation.existing_shards_allocator: aspen`,
  `index.unassigned.node_left.delayed_timeout: 0`. It refuses, for Aspen indices, auto-expanded replicas and resize
  targets, as the OpenSearch plugin does.
- **Store.** An `IndexStorePlugin` `aspen` directory factory: one `AspenClient` per node (node settings as in the
  OpenSearch plugin), an `AspenDirectory` per shard, chosen as writer or reader by the shard's routing
  (`newDirectory(IndexSettings, ShardPath, ShardRouting)`). The directory extends `ByteSizeDirectory`: local size 0
  on warm nodes, the mirror's local bytes on hot nodes; data-set size the index's full size. An unreachable Aspen
  system fails only Aspen shards, never node start. Deleting an index deletes its Aspen index (the index cleaner,
  run by the elected master, surviving master failover), ported with Elasticsearch's per-project metadata.
- **Translog.** `AspenTranslogProvider` and the translog over an `AspenLog` (records, locations over log positions,
  trim markers, oversized-op chunks, the global-checkpoint record), ported from the OpenSearch plugin onto the
  fork's interface. `createNewHistory` and the primary engine set the directory's lock token to the primary term.
- **Takeovers and primary terms.** Elasticsearch raises a shard's primary term every time a primary is initialized
  from unassigned (`IndexMetadataUpdater.shardInitialized`), which covers a crashed node, a restarted node and a
  full-cluster restart, and when a primary fails. So every new primary of those kinds holds a higher term than the
  previous writer and takes `write.lock` at once by lucene-aspen's token rule (a higher token takes over even from a
  live holder, which is fenced). Only a relocation keeps the term: its source releases the lock before the hand-off,
  and an aborted hand-off whose source still holds it waits for the lease (equal tokens follow the lease rules), as
  in the OpenSearch plugin.
- **Primary engine.** Elasticsearch's `InternalEngine` with the Aspen translog, publishing each refresh through
  `AspenNrtPublisher`, fencing other writers at construction by its primary term.
- **Search engine.** For unpromotable copies (`EngineConfig.isPromotableToPrimary() == false`): a read-only engine
  over `AspenNrtReaderManager` that opens published points. It completes `addPrimaryTermAndGenerationListener` by
  opening the newest published point: Elasticsearch's generation there is a commit generation, which Aspen's
  published refreshes do not advance, and the primary has published its refresh before the unpromotable refresh is
  sent. Stage 3's spec confirms that ordering, or adds a fork change carrying a plugin-defined point id.
- **Replica recovery and primary relocation.** Handlers for `StatelessUnpromotableRelocationAction` (open the search
  engine; hand off point-in-time contexts on a relocation) and `StatelessPrimaryRelocationAction` (source: block
  operations through `relocated`, flush, swap to a read-only engine with `resetEngine` releasing `write.lock`, hand
  off; target: open the writer, which takes the lock and replays the translog past the flush, then
  `activateWithPrimaryContext`; on a failed hand-off the source reopens a writer or fails the shard).
- **Allocation.** An `ExistingShardsAllocator` named `aspen` that declines every shard (`NOT_TAKEN`), so the balancer
  places lost primaries and replicas on any eligible node at once, under every decider (a lost primary is never
  force-allocated: the same documented trade-off as the OpenSearch fork's).
- **Caches, warming, tiers.** Ported from the OpenSearch plugin: `aspen.cache.*` (off-heap block cache, optional disk
  tier under the data path), warming new segments before searches see them, and `aspen.node.tier: hot | warm`
  (default warm) with lucene-aspen's serve-first mirror mode on hot nodes. Indices move between tiers with
  Elasticsearch's own data-tier allocation (`_tier_preference`, ILM) as copy-free relocations. Whether
  `aspen.node.tier` defaults from the node's data-tier roles (`data_hot`, `data_content` → hot) is decided in that
  stage's spec; the explicit setting always wins.

## Stages

Each stage has its own dated spec and plan in `docs/superpowers/`, updates `docs/Design.md`,
`docs/ElasticsearchForkDesign.md` and `Todo.txt`, and ends tested. The order follows the OpenSearch project's, which
proved workable:

0. **Skeleton.** The repository's `README.md`, `CLAUDE.md`, `docs/Design.md`, `docs/ElasticsearchForkDesign.md`,
   `Todo.txt`; the sbt build against the fork's published jars; a plugin zip with its descriptor and entitlement
   policy; `scripts/check-plugin-loads.sh` (installs the zip into the fork's local distribution, starts a node,
   checks it loads, with entitlements enforced). The Lucene 10.5.2 check of lucene-aspen. A test harness: an
   in-process cluster of `MockNode`s over the in-memory Aspen system, as `TestCluster` does for OpenSearch (stage 0
   confirms Elasticsearch's test framework runs this way outside its randomized runner).
1. **Translog.** Fork change 1; the plugin's translog and engine plugin; engine-level tests (crash, takeover,
   acknowledgements waiting for durability), ported from the OpenSearch suites.
2. **Store.** The `aspen` store type, node client, settings provider, the `aspen` allocator, fork change 4's
   assertion, restarts, index deletion; in-process cluster tests; `scripts/check-plugin-aspen.sh` against a real
   Aspen system.
3. **Copy-free replicas, relocation and failover.** Fork changes 2, 3, the rest of 4, and 5 and 6 as their specs
   decide; the search engine, both recovery handlers, failover by primary term; tests for replicas, relocation, lost
   primaries and failover.
4. **Caches and warming.**
5. **Hot and warm tiers**, with disk accounting through `ByteSizeDirectory`.

`Todo.txt` then lists what is left, starting with proposing the fork's changes upstream.

## Testing

As in the OpenSearch project: `sbt test` against an in-memory Aspen system (Aspen's test fixtures), unit suites for
the translog and engines, in-process cluster suites for store, replicas, relocation, failover, restarts and tiers;
the two scripts for the real distribution and a real Aspen system. Fork changes are tested in Elasticsearch's own
suites (`InternalEngineTests`, `IndexShardTests`, `ShardRoutingRoleIT`-style integration tests, allocation tests),
with the old path tested beside the new.

## Left to the builder

- The exact names and signatures of the fork's new API, within the shapes above.
- The order of commits within a stage, and how ported OpenSearch code is restructured for Elasticsearch's types.
- Settings names beyond `index.aspen.enabled`, `aspen.node.tier` and `aspen.cache.*`, which keep the OpenSearch
  plugin's names.
- Which OpenSearch plugin tests carry over unchanged and which need Elasticsearch-specific counterparts.
