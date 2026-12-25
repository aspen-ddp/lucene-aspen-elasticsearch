# Separated Indexing and Search Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An Aspen index can opt into a primary that only indexes and replicas that only search, placed on the nodes an
operator set aside for each.

**Architecture:** `index.aspen.primary_searchable: false` makes `AspenRoleStrategy` give the primary the `INDEX_ONLY`
role. A node setting, published as a node attribute, drives a strict allocation decider for those indices. The engine
stays `AspenPrimaryEngine`; its directory opens without warming or a mirror, and it answers Elasticsearch's flush
listener at once. One fork change keeps Elasticsearch's search warmers off unsearchable copies.

**Tech Stack:** Scala 3, ScalaTest via `sbt`; Java 21 and Gradle for the fork (Elasticsearch 9.7.0-SNAPSHOT, branch
`lucene-on-aspen`); lucene-aspen unchanged.

**Spec:** `docs/superpowers/specs/2026-12-25-separated-indexing-and-search-design.md`

## Global Constraints

- "Separated" means `index.aspen.enabled: true` and `index.aspen.primary_searchable: false`. No other index, Aspen or
  not, changes behaviour.
- `index.aspen.primary_searchable`: boolean, default `true`, index scope, final, **not** `UnmodifiableOnRestore`.
- Provider defaults for a separated index, only when neither request nor template names them:
  `index.number_of_replicas: 1`, `index.write.wait_for_active_shards: 0`. An explicit 0 replicas is refused.
- `aspen.node.copies`: `all` (default), `index` or `search`; static, node scope. Node attribute: `aspen_copies`,
  published only when not `all`; absent means `all`.
- No reflection, no copied server code, nothing copied from `x-pack/`, no lucene-aspen change.
- Code under `io.github.aspen_ddp.lucene.elasticsearch`, Scala 3 quiet syntax, indented `if/then/else`, scaladoc on new
  classes and members in the project's style. No new entitlement.
- Commits here: on `main`, ending `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`. Commits on the fork: on
  `lucene-on-aspen`, summary of at most 50 characters, **no** AI attribution, following its `AGENTS.md`.
- One suite: `sbt 'testOnly *SuiteName'`; everything: `sbt test`.

Paths below: `MAIN` = `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch`, `TEST` = the same under `src/test`.

## Review Focus

1. `refresh=wait_for` while no replica is assigned: the write completes and is acknowledged rather than hanging
   (Task 5).
2. `number_of_replicas` lowered to 0 on a live separated index: refused, naming both settings, the index unchanged
   (Task 2).
3. A separated index made through a template that names only the two Aspen settings: the template is accepted and the
   index gets the defaults (Task 2).
4. A search sent to an ingest node with `preference=_local`: served by a replica, never by the local primary (Task 4).
5. An operator's reroute `move` of a primary onto a `search` node: refused with an explanation naming
   `aspen.node.copies`, and the shard stays (Task 3).

---

### Task 1: Fork: no search warmers on an unsearchable copy

**Files** (in `../elasticsearch`, branch `lucene-on-aspen`):
- Modify: `server/src/main/java/org/elasticsearch/index/IndexWarmer.java` (`warm`)
- Test: `server/src/test/java/org/elasticsearch/index/IndexWarmerTests.java`
- Modify (this repository): `docs/ElasticsearchForkDesign.md`

**Interfaces:**
- Produces: `IndexWarmer.warm(reader, shard, settings)` runs no listener and records no warmer stats when
  `shard.routingEntry().isSearchable()` is false. Signature unchanged.

- [ ] **Step 1: Write the failing test** `testWarmsOnlySearchableCopies` in `IndexWarmerTests`: build an `IndexWarmer`
  with a recording `IndexWarmer.Listener` (returns `TerminationHandle.NO_WAIT`), and a mocked `IndexShard` whose
  `state()` is `STARTED`, `warmerService()` a real `ShardIndexWarmerService`, and `routingEntry()` a started routing of
  each role (`TestShardRouting`). Assert, after one `warm` per role:

```java
assertEquals(role.isSearchable() ? 1 : 0, listenerCalls.get());
assertEquals(role.isSearchable() ? 1 : 0, warmerService.stats().total());
```

- [ ] **Step 2: Run** `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew :server:test --tests '*IndexWarmerTests'`.
  Expected: FAIL for `INDEX_ONLY` (1 call, expected 0).
- [ ] **Step 3: Implement**: an early return in `warm`, after the `CLOSED` check, with a comment saying why: only
  searches use what the listeners load.
- [ ] **Step 4: Run** the same command, then `:server:internalClusterTest --tests '*ShardRoutingRoleIT' --tests
  '*FieldDataLoadingIT'` and `:server:spotlessJavaCheck`. Expected: all PASS.
- [ ] **Step 5: Commit** on the fork: `Skip search warmers on unsearchable shards`, with a body giving the problem, the
  change, what stays the same (stateless mode already skips both warmers on indexing nodes) and the tests.
- [ ] **Step 6: Publish**: `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew publishToMavenLocal localDistro`.
  Expected: `BUILD SUCCESSFUL`.
- [ ] **Step 7: Document** in `docs/ElasticsearchForkDesign.md`: a new section 16, "No search warmers on an unsearchable
  copy", with the sections the others have (problem, change, why this way, compatibility, tests). Renumber the later
  sections, and update the contents, the map in section 3 and the count of changes in "Status".
- [ ] **Step 8: Commit** here: `docs: fork change, no warmers on unsearchable copies`.

### Task 2: The index setting, its defaults and refusals

**Files:**
- Modify: `MAIN/AspenStoreSettings.scala`, `MAIN/AspenPlugin.scala` (`getSettings`, `onIndexModule`)
- Test: `TEST/AspenStoreSettingsSuite.scala`, `TEST/AspenSettingsClusterSuite.scala`, `TEST/AspenSnapshotSuite.scala`

**Interfaces:**
- Produces, in `AspenStoreSettings`:
  - `val PrimarySearchable: Setting[java.lang.Boolean]`
  - `def isSeparated(settings: Settings): Boolean`: `Enabled` true and `PrimarySearchable` false
  - `def checkReplicas(replicas: Int): Unit`: throws `IllegalArgumentException(SeparatedWithoutReplicasMessage)` for 0
  - `val SeparatedWithoutReplicasMessage: String`, naming `index.aspen.primary_searchable` and
    `index.number_of_replicas`; `val SeparatedWithoutAspenMessage: String`, naming `index.aspen.primary_searchable` and
    `index.aspen.enabled`

- [ ] **Step 1: Write the failing unit tests** in `AspenStoreSettingsSuite`, with
  `val separated = "index.aspen.primary_searchable" -> false`:

```scala
test("index.aspen.primary_searchable defaults to true, is final, and a restore may change it"):
  val s = AspenStoreSettings.PrimarySearchable
  assert(s.get(Settings.EMPTY) && s.hasIndexScope && s.isFinal)
  assert(!s.getProperties.contains(Setting.Property.UnmodifiableOnRestore))
  assert(AspenPlugin().getSettings.contains(s))

test("the provider gives a separated index 1 replica and no wait for active shards"):
  val p = provided(settings(enabled, separated))
  assert(p.get("index.number_of_replicas") == "1")
  assert(p.get("index.write.wait_for_active_shards") == "0")

test("the provider overrides neither default of a separated index"):
  val p = provided(settings(enabled, separated, "index.number_of_replicas" -> 2,
    "index.write.wait_for_active_shards" -> 1))
  assert(p.get("index.number_of_replicas") == null)
  assert(p.get("index.write.wait_for_active_shards") == null)

test("the provider sets no wait_for_active_shards on an Aspen index that is not separated"):
  assert(provided(settings(enabled)).get("index.write.wait_for_active_shards") == null)

test("check refuses a separated index without Aspen or with 0 replicas, and accepts an unset count"):
  assert(refused(settings(separated)) == AspenStoreSettings.SeparatedWithoutAspenMessage)
  assert(refused(settings(enabled, separated, noReplicas)) == AspenStoreSettings.SeparatedWithoutReplicasMessage)
  AspenStoreSettings.check(settings(enabled, separated))
  AspenStoreSettings.check(settings(enabled, separated, "index.number_of_replicas" -> 1))

test("checkRestore accepts separating an index with a replica and joining it again, and refuses 0 replicas"):
  val one = "index.number_of_replicas" -> 1
  AspenStoreSettings.checkRestore(metadata(enabled, aspenStore), metadata(enabled, aspenStore, separated, one))
  AspenStoreSettings.checkRestore(metadata(enabled, aspenStore, separated, one), metadata(enabled, aspenStore))
  val m = intercept[IllegalArgumentException](AspenStoreSettings.checkRestore(metadata(enabled, aspenStore),
    metadata(enabled, aspenStore, separated))).getMessage
  assert(m == AspenStoreSettings.SeparatedWithoutReplicasMessage)

test("checkRestore refuses separating a plain index"):
  intercept[IllegalArgumentException](AspenStoreSettings.checkRestore(metadata(), metadata(separated)))
```

  Extend "the provider declares every setting it adds" to a separated index too.
- [ ] **Step 2: Write the failing cluster tests**, following each suite's own helpers:
  - `AspenSettingsClusterSuite`, `"Review Focus 2: a separated index refuses 0 replicas, at creation, open and closed"`:
    creation with an explicit 0 fails with `SeparatedWithoutReplicasMessage`; on a green index, updating
    `index.number_of_replicas` to 0 fails with it, open and then closed; `index.number_of_replicas` is still 1 after
    each; an update to 2 is accepted.
  - `AspenSettingsClusterSuite`, `"Review Focus 3: a template naming only the two Aspen settings makes separated
    indices"`: a composable index template with `index.aspen.enabled: true` and `index.aspen.primary_searchable: false`
    is acknowledged, and an index created from it has 1 replica and `index.write.wait_for_active_shards` `0`.
  - `AspenSnapshotSuite`, `"a restore that separates a 0-replica index is refused and creates nothing"`: restoring with
    only `index.aspen.primary_searchable: false` fails with `SeparatedWithoutReplicasMessage`, and the cluster's indices
    are still just the source.
- [ ] **Step 3: Run** `sbt 'testOnly *AspenStoreSettingsSuite *AspenSettingsClusterSuite *AspenSnapshotSuite'`.
  Expected: compile failure (no `PrimarySearchable`).
- [ ] **Step 4: Implement** the interface above.
  - `provider` and `affectedSettings` gain the two defaults.
  - `check` calls `checkReplicas` only when the replica key is present.
  - `checkRestore` first refuses a restored index that sets `PrimarySearchable` false without `Enabled`, then calls
    `checkReplicas(restored.getNumberOfReplicas)` for a separated one.
  - `onIndexModule` registers, for a separated index only, an update consumer on
    `IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING` whose validator is `checkReplicas`, beside the auto-expand one.
- [ ] **Step 5: Run** the same suites. Expected: PASS.
- [ ] **Step 6: Commit** `feat: index.aspen.primary_searchable, defaults and refusals`.

### Task 3: The node setting and placement

**Files:**
- Modify: `MAIN/AspenNodeSettings.scala`
- Modify: `MAIN/AspenPlugin.scala` (constructor, `additionalSettings`, `createAllocationDeciders`)
- Create: `MAIN/AspenCopiesDecider.scala`
- Modify: `TEST/TestAspenPlugin.scala` and any other `AspenPlugin` subclass (pass `Settings` through)
- Test: `TEST/AspenNodeSettingsSuite.scala`; create `TEST/AspenCopiesDeciderSuite.scala` and
  `TEST/AspenPlacementSuite.scala`

**Interfaces:**
- Consumes: `AspenStoreSettings.isSeparated`.
- Produces:
  - `AspenNodeSettings.NodeCopies: Setting[String]` (`aspen.node.copies`), included in `all` and
    `clientOnlySettingsSet`; `AspenNodeSettings.CopiesAttribute = "aspen_copies"`;
    `AspenNodeSettings.copiesAttribute(settings: Settings): Settings`, the additional settings to publish
  - `class AspenPlugin(nodeSettings: Settings = Settings.EMPTY)`: exactly one public constructor, as Elasticsearch's
    `PluginsService.loadPlugin` requires
  - `final class AspenCopiesDecider extends AllocationDecider`, with `AspenCopiesDecider.Name = "aspen_copies"` and
    `AspenCopiesDecider.allowed(primary: Boolean, copies: Option[String]): Boolean`

- [ ] **Step 1: Write the failing unit tests.**
  - `AspenNodeSettingsSuite`: `NodeCopies` defaults to `all`; accepts `index` and `search`; `both` throws
    `IllegalArgumentException` naming `aspen.node.copies`; `clientOnlySettingsSet` lists it when set.
    `copiesAttribute` is empty for unset and for `all`, holds only `node.attr.aspen_copies -> index` for `index`, and
    throws an `IllegalArgumentException` naming `aspen.node.copies` when `node.attr.aspen_copies` is already set.
  - `AspenPluginSuite`: `AspenPlugin(settings).additionalSettings` equals `copiesAttribute(settings)` for `search`.
    Change the "constructs" test to construct through the one public constructor with `Settings.EMPTY`.
  - `AspenCopiesDeciderSuite`: `allowed` over the full table:

```scala
for (copies, primary, replica) <- Seq((None, true, true), (Some("all"), true, true),
    (Some("index"), true, false), (Some("search"), false, true)) do
  assert(AspenCopiesDecider.allowed(primary = true, copies) == primary, copies)
  assert(AspenCopiesDecider.allowed(primary = false, copies) == replica, copies)
```

- [ ] **Step 2: Write the failing cluster tests** in `AspenPlacementSuite` (`withAspenCluster`, each node's
  `aspen.node.copies` from `nodeSettings`):
  - `"primaries go to index nodes and replicas to search nodes"`: 4 nodes (`index`, `index`, `search`, `search`), a
    separated index of 4 shards: every primary is on node 0 or 1, every replica on 2 or 3, and still so after
    `waitForSettled`.
  - `"other indices ignore aspen.node.copies"`: on 2 nodes (`index`, `search`), an Aspen index of 4 shards and 0
    replicas that is not separated, and a plain index of 4 shards and 0 replicas, each go green with primaries on both
    nodes.
  - `"without a search node a replica stays unassigned, explained, until one joins"`: 2 nodes, both `index`; the index
    turns yellow; allocation explain for the replica has a NO from `aspen_copies` whose text contains
    `aspen.node.copies`; restarting one node as `search` turns the index green.
  - `"without an index node the primary stays unassigned"`: 2 nodes, both `search`; the index is red.
  - `"Review Focus 5: a primary is never moved to a search node"`: nodes `index`, `search`, `search`; `move` onto the
    `search` node that holds no copy fails with a message containing `aspen.node.copies`; the primary stays.
  - `"a node restarted with another value gives up the copies it may no longer hold"`: nodes `index`, `search`, `all`;
    restart node 0 as `search`; after `waitForSettled` the primary is on node 2.
- [ ] **Step 3: Run** `sbt 'testOnly *AspenNodeSettingsSuite *AspenPluginSuite *AspenCopiesDeciderSuite
  *AspenPlacementSuite'`. Expected: compile failure.
- [ ] **Step 4: Implement** the interface.
  - The decider overrides `canAllocate(ShardRouting, RoutingNode, RoutingAllocation)` and `canRemain(IndexMetadata,
    ShardRouting, RoutingNode, RoutingAllocation)` only, reads the index through
    `allocation.metadata.indexMetadata(shard.index)`, and decides from `ShardRouting.primary`.
  - Its NO text: `this node takes only [%s] copies of indices with [index.aspen.primary_searchable: false]
    ([aspen.node.copies: %s]), and this copy is a [%s]`, the last argument `primary` or `search replica`.
- [ ] **Step 5: Run** the same suites. Expected: PASS.
- [ ] **Step 6: Commit** `feat: aspen.node.copies places a separated index's copies`.

### Task 4: The index-only primary

**Files:**
- Modify: `MAIN/AspenRoleStrategy.scala`, `MAIN/AspenDirectoryFactory.scala` (`newDirectory`),
  `MAIN/AspenServeFirstWait.scala` (`waits`), `MAIN/AspenPrimaryEngine.scala`
- Test: create `TEST/AspenRoleStrategySuite.scala` and `TEST/AspenSeparatedSuite.scala`; modify
  `TEST/AspenDirectoryFactorySuite.scala`, `TEST/AspenServeFirstWaitSuite.scala`, `TEST/AspenPrimaryEngineSuite.scala`

**Interfaces:**
- Consumes: `AspenStoreSettings.isSeparated`, `aspen.node.copies`, the fork's `IndexWarmer` change.
- Produces: `AspenPrimaryEngine.addFlushListener(location: Translog.Location, listener:
  ActionListener[java.lang.Long]): Unit`, overriding `InternalEngine`'s. No other new API.

- [ ] **Step 1: Write the failing unit tests.**
  - `AspenRoleStrategySuite`: for a separated index, `newEmptyRole(0, md)` and `newRestoredRole(0, md)` are
    `INDEX_ONLY`, `newEmptyRole(1, md)` and `newReplicaRole(md)` are `SEARCH_ONLY`; for an Aspen index that is not
    separated, `DEFAULT` and `SEARCH_ONLY`; for a plain index, `DEFAULT` throughout.
  - `AspenDirectoryFactorySuite`, `"an index-only primary's directory opens without warming or a mirror, on a hot node
    too"`: open with an `INDEX_ONLY` primary routing on `hotNode()`, capturing the options as the mirror test does:
    `prewarm.enabled` is false, `mirror` is `None`, a leftover mirror folder is gone, and
    `AspenMirrors.inUse(AspenMirrors.folder(path))` is false. The same open with a `DEFAULT` routing has both.
  - `AspenServeFirstWaitSuite`: `waits` is false for an `INDEX_ONLY` relocation target and true for a `DEFAULT` one.
  - `AspenPrimaryEngineSuite`, `"a flush listener completes at once with the last commit's generation, flushing
    nothing"`: index a document, call `addFlushListener` with its translog location; the listener has completed with the
    generation of `getLastCommittedSegmentInfos`, unchanged from before the write. On a closed engine it fails with
    `AlreadyClosedException`.
- [ ] **Step 2: Write the failing cluster tests** in `AspenSeparatedSuite`: 3 nodes (`index`, `index`, `search`), a
  separated index of 1 shard with `index.translog.flush_threshold_size: 1gb` unless noted.
  - `"the primary is INDEX_ONLY, its replica SEARCH_ONLY, and only the replica searches"`: the roles from the routing
    table; after `indexDocs` and 10 searches, the primary shard's `searchStats().getTotal.getQueryCount` is 0 and the
    replica's is at least 10.
  - `"Review Focus 4: a search through an ingest node with preference _local is served by the replica"`: every document
    is found through each node's client; the primary's query count is 0.
  - `"refresh=wait_for and refresh=true complete without a flush, and the replica finds the document"`: each returns
    within `TestCluster.Timeout`, the next search finds its document, and the primary's `flushStats().getTotal` has not
    changed.
  - `"realtime get, multi-get, term vectors and _update see an unrefreshed document"`, with
    `index.refresh_interval: -1`.
  - `"no warming runs on the primary"`: a keyword field mapped with `eager_global_ordinals: true`; after refreshes with
    new documents, the primary's `warmerStats().total` is 0 and the replica's is above 0; the primary's `AspenDirectory`
    has `options.prewarm.enabled` false, and the replica's true.
  - `"a primary moves between ingest nodes while a client indexes"`: `move` from its node to the other `index` node
    under `indexing`, within `MoveWhileIndexingTimeout`; then `verify()`; its role is still `INDEX_ONLY`, and the
    target's directory has warming disabled.
  - `"_forcemerge, close and reopen, and deletion work"`: `_forcemerge` to 1 segment fails no shard and the replica
    shows 1 segment; after close and reopen the index is green and every document is found; after deletion no Aspen
    index is left (as `AspenReplicaSuite`'s deletion test checks).
- [ ] **Step 3: Run** `sbt 'testOnly *AspenRoleStrategySuite *AspenDirectoryFactorySuite *AspenServeFirstWaitSuite
  *AspenPrimaryEngineSuite *AspenSeparatedSuite'`. Expected: the new tests FAIL (the primary is `DEFAULT`), others PASS.
- [ ] **Step 4: Implement.**
  - `AspenRoleStrategy.newEmptyRole(copyIndex, md)`: `INDEX_ONLY` for copy 0 of a separated index.
  - `newDirectory`: when `!shardRouting.isSearchable`, `mirrored` is false and the node's options are copied with
    `prewarm = PrewarmOptions(maxBytes = 0)`.
  - `AspenServeFirstWait.waits`: also requires `routing.isSearchable`.
  - `addFlushListener`: `ensureOpen()`, then complete with the last commit's generation; any exception fails the
    listener. Scaladoc: its only caller is `PostWriteRefresh`, for an unsearchable primary, once the location has been
    refreshed and so published; replicas ignore the generation.
- [ ] **Step 5: Run** the same suites. Expected: PASS.
- [ ] **Step 6: Commit** `feat: index-only primaries for separated indices`.

### Task 5: Failures and conversion by restore

**Files:**
- Test: create `TEST/AspenSeparatedFailureSuite.scala`; modify `TEST/AspenSnapshotSuite.scala`
- Modify: only what a failing test shows to be wrong

**Interfaces:**
- Consumes: everything above. Produces nothing new.

- [ ] **Step 1: Write the tests** in `AspenSeparatedFailureSuite`. Node 0, the master in each, is never the one stopped:
  - `"Review Focus 1: with no search node, an index takes writes, wait_for included, and searches fail"`: 2 `index`
    nodes; creation is acknowledged and the index turns yellow; writes with `NONE`, `WAIT_UNTIL` and `IMMEDIATE` each
    succeed within 30 s; a search fails with `SearchPhaseExecutionException`; restarting node 1 as `search` turns the
    index green, and every document is found.
  - `"an explicit wait_for_active_shards of 1 refuses a write while no replica is active"`: the same cluster, the index
    created with the setting at 1 (the create request itself waiting for `ActiveShardCount.NONE`); a write with a 1 s timeout fails with `UnavailableShardsException`.
  - `"losing the search node stops searches, not writes"`: nodes `index`, `search`, `search`, 1 replica. `crashNode` on
    the replica's node under an `Indexer` with `stopOnFailure = true`: no write fails, the replica starts on the other
    `search` node, and `verify()` passes.
  - `"losing the ingest node loses no acknowledged write"`: nodes `search`, `index`, `index`. `crashNode` on the
    primary's node under an `Indexer` with `stopOnFailure = false`: the primary starts on the other `index` node at a
    higher term, still `INDEX_ONLY`; the replica searches again; `verify()` passes.
- [ ] **Step 2: Write the restore test** in `AspenSnapshotSuite`, `"a restore separates an Aspen index, and joins it
  again"`: 2 nodes, both `all`. An index that is not separated is restored under a new name with
  `index.aspen.primary_searchable: false`, `index.number_of_replicas: 1` and `index.write.wait_for_active_shards: 0`:
  green, primary `INDEX_ONLY`, every document found, writable. That index, snapshotted and restored over its closed
  original with `index.aspen.primary_searchable: true`: primary `DEFAULT`, every document found.
- [ ] **Step 3: Run** `sbt 'testOnly *AspenSeparatedFailureSuite *AspenSnapshotSuite'`. Expected: PASS. For a failure,
  use superpowers:systematic-debugging, and fix the cause in the class that owns it. If the cause contradicts the spec,
  stop and report it.
- [ ] **Step 4: Run** `sbt test`. Expected: every suite PASS.
- [ ] **Step 5: Commit** `test: separated indices under failures and restores`.

### Task 6: The real-Aspen check and the documentation

**Files:**
- Modify: `scripts/check-plugin-aspen.sh`, `docs/Design.md`, `Todo.txt`, `Backlog.txt`, the spec's status line

- [ ] **Step 1: Extend the script.** Start `check-node` with `-Easpen.node.copies=index` and `check-node-2` with
  `-Easpen.node.copies=search`; the existing checks use indices that are not separated, so they must pass unchanged.
  After the replica index is deleted, add a check of an index `aspen-separated` (1 shard, only the two Aspen settings):
  it goes green; `_cat/shards` shows `p STARTED check-node` and `r STARTED check-node-2`; 10 documents indexed by one
  bulk with `refresh=wait_for` return within 60 s with `"errors":false`; `count aspen-separated` is 10;
  `no_local_folders` holds; the index is deleted. Describe it in the script's header comment.
- [ ] **Step 2: Run** `sbt pluginZip`, `scripts/check-plugin-loads.sh ../elasticsearch` and
  `scripts/check-plugin-aspen.sh ../elasticsearch ../aspen`. Expected: both scripts exit 0.
- [ ] **Step 3: Update `docs/Design.md`** to describe what was built: the fork list; roles; the index setting, defaults
  and refusals; a "Separated indexing and search" part (node setting, attribute, decider, no warming, no mirror, block
  cache, `wait_for`, conversion by restore); hot and warm tiers; "Testing"; and these limits in "Key trade-offs":
  - losing an ingest node interrupts searches on its shards;
  - one data node cannot search a separated index;
  - an ILM `allocate` step to 0 replicas fails;
  - a search right after creation may fail;
  - an explicit or reset `wait_for_active_shards` of 1 stops writes while no replica is active;
  - a converting restore must set it to 0 itself;
  - `DesiredBalanceComputer`'s simulation does not find a moved copy's source, as for today's replicas.
- [ ] **Step 4: Update the lists.** Remove item 1 from `Todo.txt`, renumber the rest, add this feature to its opening
  paragraph, and correct every reference to a `Todo.txt` item number (`grep -rn "Todo.txt" docs/Design.md
  docs/ElasticsearchForkDesign.md Backlog.txt src`). In `Backlog.txt` item 1, note that a separated index makes that
  change more valuable. Set the spec's status to implemented, with the commit range.
- [ ] **Step 5: Run** `sbt test` once more. Expected: every suite PASS.
- [ ] **Step 6: Commit** `docs: separated indexing and search implemented`.
