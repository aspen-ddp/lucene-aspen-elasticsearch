# Cluster state in Aspen: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** an opt-in mode in which cluster state and every index live in Aspen, so new nodes can recover a cluster that lost all its nodes.

**Architecture:** a term record in Aspen elects the master. The master writes Elasticsearch's own cluster state index through an `AspenDirectory` locked at its term. The plugin puts every index in Aspen.

**Tech stack:** Scala 3, our Elasticsearch 9.7.0-SNAPSHOT fork (Java), lucene-aspen, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-26-cluster-state-in-aspen-design.md`

**How to run it:** I recommend one subagent per task with a review after each. A mistake in tasks 4 to 6 could lose a cluster's metadata, so an early independent review is worth its cost. The alternative is that I do every task in this session, with one review at the end.

## Two places the work may stop

- **Task 1, commit speed:** the median incremental commit of a 1,000-index state takes over 500 ms.
- **Task 1, Kibana:** its upgrades clone saved-object indices.

Either one comes back to you before anything else is built.

## Global constraints

- With `aspen.cluster_state.enabled` false (the default), behaviour is unchanged.
- "Unreachable" is never treated as "no state". A failed read is a failed election.
- Take `write.lock` at the new term before reading the state.
- A writer lives for one term and is never reused after a failure.
- One whole state write fails within 20 s. No Aspen failure may exit the process.
- Never copy from `x-pack/`, use reflection, or put Elasticsearch specifics in lucene-aspen.
- Plugin commits go on `main`; fork commits go on `lucene-on-aspen` and follow its `AGENTS.md`.
- After fork changes, run `publishToMavenLocal localDistro` there before building the plugin.
- Plugin code is in `src/main/scala/io/github/aspen_ddp/lucene/elasticsearch/`, with tests in the same package under `src/test`.

## Review focus

Cases the spec implies but doesn't list. Each is tested in the task named.

- The whole cluster restarts with its data paths intact: same cluster, same node IDs (Task 6).
- The first master dies after claiming a term but before writing any state: the next one starts the cluster (Task 5).
- Aspen comes back after a long outage: a master is elected without restarting any node (Task 6).
- An index template sets `index.aspen.enabled: false`: creating the index fails, and the message names the mode (Task 7).
- An old master returns after the cluster was rebuilt: it joins as a follower and changes nothing (Task 8).

## Task 1: Answer the two stop questions

**Files:** none kept; the spike stays in the scratchpad.

- [ ] Commit the approved spec, this plan (as `docs/superpowers/plans/2026-12-26-cluster-state-in-aspen.md`) and the pending README comparison.
- [ ] Time full and incremental commits through `PersistedClusterStateService.Writer` over an `AspenDirectory` on a real one-host Aspen system, set up as `check-plugin-aspen.sh` does.
- [ ] Use states of 10, 1,000 and 5,000 indices, with 50 incremental commits each. Report median and p99 beside local disk.
- [ ] Read Kibana's saved-object migration source for the matching version, and record whether an upgrade calls `_clone`.
- [ ] Add both results to the spec. Stop if either condition above is met.

## Task 2: Fork changes

**Files:** `ClusterCoordinationPlugin.java`, `DiscoveryModule.java`, `PersistedClusterStateService.java`; tests in `DiscoveryModuleTests` and `PersistedClusterStateServiceTests`.

**Produces:**
- `ClusterCoordinationPlugin.getElectionStrategyName(): Optional<String>`, empty by default. It wins over `cluster.election.strategy`.
- `Writer.writeIncrementalStateAndCommit` and `writeLegacyNodeMetadata` made public.
- `protected RuntimeException onCommitFailure(IOException e)` on the service. The default throws `IOError`, as now.

- [ ] Write failing tests: the named strategy wins; two plugins naming one throws `IllegalStateException`; an unknown name fails startup; by default a failed commit is still an `IOError`; an override's exception is thrown instead, and the writer is closed.
- [ ] Implement, then run both test classes, `AtomicRegisterCoordinatorTests` and `spotlessJavaCheck`.
- [ ] Add a section for each change to `docs/ElasticsearchForkDesign.md`. Commit in both repositories.

## Task 3: The term record

**Files:** create `AspenTermRecord.scala` and `AspenTermRecordSuite.scala`.

**Produces:**
- `case class TermState(term: Long, owner: String, heartbeatTerm: Long, heartbeatMillis: Long)`
- `AspenTermRecord.openOrCreate(node: AspenNode, clusterName: String): Future[AspenTermRecord]`. It creates the state index `elasticsearch-cluster/<cluster name>` first, then the record.
- `read(): Future[TermState]`
- `claim(proposed: Long, owner: String): Future[Long]`. The term granted is `max(proposed, stored + 1)`.
- `heartbeat(term: Long, millis: Long): Future[Unit]`. It fails with `TermSuperseded` if the stored term differs.

- [ ] Write failing tests:
  - 20 concurrent claims are granted distinct, rising terms.
  - A heartbeat at an old term fails and changes nothing; one racing a claim never undoes the claim.
  - A claim of unknown outcome is settled by reading the record.
  - A record without its state index fails with `ClusterStateMissing` and creates nothing.
  - An unreachable Aspen fails the call and creates nothing.
- [ ] Implement with revision-checked transactions. Run the suite and commit.

## Task 4: Election strategy and heartbeats

**Files:** create `AspenElectionStrategy.scala`, `AspenHeartbeatStore.scala` and `AspenElectionSuite.scala`.

**Consumes:** `AspenTermRecord`. **Produces:**
- `AspenElectionStrategy(record: () => Future[AspenTermRecord])`, named `aspen`.
- `AspenHeartbeatStore(record)`, for the server's `StoreHeartbeatService`.

- [ ] Write failing tests:
  - `onNewElection` returns the term granted.
  - Only the node's own vote is needed.
  - `beforeCommit` fails once another term is claimed.
  - No call blocks its caller while Aspen hangs.
  - A transient heartbeat failure is retried within the interval.
- [ ] Implement, with Aspen work on the plugin's pool. Run the suite and commit.

## Task 5: The persisted state

**Files:** create `AspenClusterStateService.scala` (extends `PersistedClusterStateService`), `AspenPersistedState.scala` and `AspenPersistedStateSuite.scala`.

**Consumes:** Task 2's hooks and Task 3's state index. **Produces:** `AspenPersistedState`, a `CoordinationState.PersistedState`.

- [ ] Write failing tests:
  - A new master's lock comes before its read: an old master's later write fails, and its last durable write is adopted.
  - Only the elected master writes; followers keep their state in memory.
  - A term's first write is full and later ones are incremental; a reader sees the old commit until the new one completes.
  - A crash between the claim and the first write leaves a cluster that the next master can start.
  - After a failed or unknown commit the writer is closed, that term writes nothing more, and no `IOError` is thrown.
  - A write against a hung Aspen fails within 20 s.
  - A corrupt index and a state from a newer version are both refused.
  - Unknown settings are archived.
- [ ] Implement `getLatestStoredState(term)` in this order: set the lock token, take the lock, check the index, read, prepare.
- [ ] Run the suite and commit.

## Task 6: Settings, guards and wiring

**Files:** modify `AspenNodeSettings.scala`, `AspenPlugin.scala` and `TestCluster.scala`; create `AspenClusterStateGuards.scala` and `AspenClusterStateSuite.scala`.

**Produces:** the three `aspen.cluster_state.*` settings (`enabled`, `heartbeat_frequency` 15 s, `max_missed_heartbeats` 2), and `TestCluster.wipeNode(i)`, which deletes a stopped node's home.

- [ ] Write failing guard tests:
  - Startup is refused without `aspen.client.config` or the allocators, with the `voting_only` role, or with `cluster.system_indices.auto_expand_replicas` set.
  - A node with stock cluster state on disk won't start with the mode on; one that ran in the mode won't start with it off.
  - Joins between the two kinds of cluster are refused in both directions.
- [ ] Write failing cluster tests, with no `cluster.initial_master_nodes`:
  - One node forms a cluster, and so do three.
  - One survivor of three takes over.
  - Nodes start while Aspen is unreachable, then elect once it returns.
  - An outage during a publication ends no process, and the cluster recovers.
  - A full restart keeps the cluster UUID and the node IDs.
- [ ] `AspenPlugin` implements `ClusterCoordinationPlugin`, and returns nothing from its hooks when the mode is off.
- [ ] Run the new suite, then the full `sbt test`. Commit.

## Task 7: Every index in Aspen

**Files:** modify `AspenStoreSettings.scala` and `AspenPlugin.scala`; create `AspenEveryIndexSuite.scala`.

**Produces:** a second setting provider, active only in the mode, that overrules templates and requests. It writes `index.aspen.enabled: true` and `index.auto_expand_replicas: false`.

- [ ] Write failing tests:
  - Plain, templated, data stream and system indices are all Aspen indices, with 0 replicas unless a count is set.
  - `index.aspen.enabled: false` or another store type is refused, naming the mode.
  - Refused: restoring a non-Aspen snapshot, importing a dangling index, split and clone. Restoring an Aspen snapshot works.
  - An `auto_expand_replicas: 0-all` update that preserves existing values keeps `false` and applies its write block, as enrich needs.
- [ ] Implement: restores through the existing validator, dangling imports through an `ActionFilter`.
- [ ] Run the suite with `*AspenStoreSettingsSuite`, `*AspenSnapshotSuite` and `*AspenShrinkSuite`. Commit.

## Task 8: Losing everything

**Files:** create `AspenClusterRecoverySuite.scala`.

- [ ] Test with three nodes, then with one: index documents, some unflushed; add a template, a cluster setting and a system index; crash and wipe every node; start new ones.
- [ ] Assert the same cluster UUID, every acknowledged document, all the metadata, new node IDs, and primary terms no lower than before.
- [ ] Test an old master cut off while the cluster is rebuilt: its writes are refused, and it rejoins as a follower.
- [ ] Prove the suite: read before taking the lock, see a test fail, then restore the order.
- [ ] Run the full `sbt test`. Commit.

## Task 9: Real system and documentation

**Files:** `scripts/check-plugin-aspen.sh`, `docs/Design.md`, `README.md`, `Todo.txt`.

- [ ] Add a run in the mode with security on: create a user and an index, kill both nodes, delete their data, start new ones, log in as that user and find every document.
- [ ] In the same run, execute an enrich policy and use it from the node that doesn't hold its primary.
- [ ] Run `sbt pluginZip`, then both check scripts. They pass with no entitlement errors and with the voting-only plugin present.
- [ ] Document the mode, what to back up, the recovery steps and the costs. Correct the README's drawback about cluster state.
- [ ] Commit.
