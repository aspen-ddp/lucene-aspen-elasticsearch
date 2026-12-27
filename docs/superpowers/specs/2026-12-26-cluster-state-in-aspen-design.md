# Cluster state in Aspen (design)

Status: approved 2026-12-26; section 9 (small files in lucene-aspen) added and approved the same day, after the timing
spike. Not yet built.

## Intent

Today an Aspen index survives the loss of every Elasticsearch node, but the cluster around it does not: the metadata
that names the indices, and the primary terms that fence their writers, are on the master-eligible nodes' disks, and
system indices are on data nodes' disks. The user wants the whole cluster to be recoverable by itself: lose every
Elasticsearch node, start new ones with the same configuration, and have the same cluster back.

"Recoverable" assumes Aspen's own data survives. Where Elasticsearch nodes also host Aspen's storage, Aspen's
redundancy must outlive the machines lost.

## Goals

- An opt-in mode, chosen when a cluster is first created, in which cluster state and every index are in Aspen.
- After losing every node, new nodes (new node IDs, empty data paths) recover every acknowledged document, all
  metadata, and system indices (users, API keys, Kibana's saved objects), with no manual step but starting them.
- Any one master-eligible node is enough to run the cluster. No quorum, no `cluster.initial_master_nodes`.
- At most one master can change cluster state at a time, enforced by Aspen, whatever clocks or networks do.
- A cluster without the setting behaves exactly as today.

## Non-goals

- Moving an existing cluster into or out of the mode, and compatibility with one (there are no deployments).
- Storing what a node needs before it reaches Aspen, or keeps only in files: `elasticsearch.yml`, the keystore,
  certificates, file-realm users and roles, the Aspen client config. Operators back these up; the docs list them.
- Keeping the cluster manageable while Aspen is unreachable. In this mode that means no master, and every index is in
  Aspen anyway.
- A tool to delete a dead cluster's state from Aspen. It stays until removed by hand.
- Voting-only nodes, voting configuration exclusions and the `elasticsearch-node` tool, which have no meaning here.

## Anti-goals

- Two masters writing, or an acknowledged cluster state change lost.
- A cluster that starts empty because its state could not be read. "Absent" and "unreachable" must never be confused.
- Primary terms going backwards: shard fencing depends on them.
- An index that quietly stays on local disk.
- An Aspen outage, or losing an election, killing a node's process.

## Constraints

- `CLAUDE.md`'s rules: no reflection or copied server code (change the fork); never copy from `x-pack/`; lucene-aspen
  stays agnostic of Elasticsearch; crash-only.
- No code from `x-pack/plugin/stateless`. The election pieces in the server module's
  `cluster/coordination/stateless` package are ordinary server code and are used as they are.

## Approaches

In all three a small Aspen record holds the current term and the heartbeat, and a node becomes master by claiming the
next term in a conditional transaction.

- **A, picked by the user: write directly to Aspen.** Elasticsearch's own cluster state index (Lucene, written by
  `PersistedClusterStateService`) in an `AspenDirectory`, with `write.lock` taken at the master's term. Least new code,
  no local copy, existing fencing. Each update is a Lucene commit over the network.
- B: local, then uploaded, as stateless mode does. Fast local reads, but two copies to keep consistent and more
  cleanup.
- C: our own format, a full state plus a log of changes in an `AspenLog`. Probably the fewest transactions per update,
  but we would own the format, its compaction and its upgrades. The fallback if A's commits prove too slow.

## Decided by the user

- Approach A; opt-in; no migration or backward compatibility.
- The whole cluster must be recoverable, so in this mode every index is an Aspen index, system indices included, and
  creating one outside Aspen is refused. Split, clone and restores of non-Aspen snapshots are therefore refused.

Everything below is a proposal, with the builder free to change details that keep the goals.

## Design

### 1. Settings

- `aspen.cluster_state.enabled` (node scope, default false). It must be the same on every node, of every role, and
  requires `aspen.client.config` and the index allocators; a node missing them fails startup, as does one with the
  `voting_only` role.
- `aspen.cluster_state.heartbeat_frequency` (15 s) and `aspen.cluster_state.max_missed_heartbeats` (2).
- The state is found by `cluster.name`. Two clusters sharing an Aspen system need different names. A second cluster
  with a live one's name cannot elect a master while the first heartbeats.
- **Mixed clusters are refused.** The setting is published as a node attribute, and the join validator refuses a node
  or a cluster that disagrees.
- **Switching a used node is refused.** Enabled, a node whose data path holds a stock cluster state does not start.
  A node that has run in the mode leaves a marker in its data path, and does not start with the setting off, which
  would otherwise form a new, empty cluster.

### 2. What is in Aspen

- **The state index**: one Aspen index, `elasticsearch-cluster/<cluster name>`, on the configured allocators.
- **The term record**: one key-value object, registered by name, holding the term, the node that claimed it and the
  last heartbeat. Every write to it requires the revision read, so claims and heartbeats cannot overwrite each other.

The state index is created before the term record. A record without its index is therefore damage, and the node refuses
to elect rather than start empty. An index with no commit is a new cluster. Any failure to read is a failed election,
retried by Elasticsearch, never "no state".

### 3. Becoming master

1. While there is no master, a candidate reads the heartbeat (`AtomicRegisterPreVoteCollector`) and stands only once it
   is older than frequency times misses. This affects how soon an election runs, never safety, so clock skew can only
   delay or hasten one.
2. `onNewElection` claims `max(proposed, stored + 1)` in one transaction. Each term is granted once. An outcome that is
   unknown is resolved by reading the record, or treated as lost.
3. The node needs only its own vote (`SingleNodeReconfigurator` keeps the voting configuration to the master).
4. `getLatestStoredState(term)` opens the state index with lock token = term and **takes `write.lock` before reading
   the last commit**. lucene-aspen gives a higher token the lock at once and fences the old holder, so no earlier
   master can commit after this read. The state read is then the newest there can be, including one the old master
   wrote but had not announced; adopting it is what Elasticsearch does with any accepted state.
5. The node checks the index's checksums, as stock Elasticsearch does, refuses a state written by a newer version, and
   prepares it as Elasticsearch prepares a loaded state (unknown settings archived, blocks recovered,
   state-not-recovered block set). With no commit, it starts a new cluster with a new UUID.

If any step fails, the node becomes a candidate again.

### 4. Writing state

- Only the elected master writes. Every other node keeps its accepted state in memory only, and starts with term 0 and
  no state, learning both from the master. Node startup therefore never waits for Aspen.
- The master's first write of a term is the full state; later ones are incremental, as today. The previous commit
  stays until the new one completes.
- A state is durable in Aspen before it is committed to the cluster. `beforeCommit` also checks that the term record
  still holds this term, so a deposed master stops early; the fence is what makes it safe.
- **A writer lives for one term and is never reused after a failure.** Any failed or unknown write closes it, fails the
  publication and makes the node a candidate; the next master reads what Aspen really holds.
- Aspen calls for elections and reads run on the plugin's threads, not Elasticsearch's coordination threads. A state
  write does block the coordination thread, as a disk write does today, so one write, whole, must fail within 20 s
  (under the 30 s publication timeout), however many Aspen calls it makes.
- `StoreHeartbeatService` writes heartbeats. A failed one makes the master stand down (Elasticsearch's behaviour), so a
  heartbeat write retries transient failures within its interval.

### 5. Node identity

Node IDs stay local, so a restarted node keeps its ID and a new machine gets a new one. Nothing else in the data path
matters to recovery. The plugin's persisted state writes the node metadata file that stock Elasticsearch would.

### 6. Every index in Aspen

In the mode:

- The index setting provider sets `index.aspen.enabled: true` on every new index, system indices and data stream backing
  indices included. An explicit `false`, or another store type, is refused with a message naming the mode.
- `index.auto_expand_replicas: false` is written on every new index, whatever a template, request or system index
  descriptor asks for, and the replica count is Aspen's default, 0, unless one is set. This loses no availability:
  Aspen replicas are search copies, and a lost primary restarts on another node at once. Writing it always, not only
  over another value, keeps enrich policies working: each run updates its index to `0-all` but keeps existing values,
  so the `false` stands. Turning auto-expansion on later by a plain update stays refused, as today, including through
  the security and Watcher settings APIs.
- `cluster.system_indices.auto_expand_replicas` set by an operator overrides the provider in Elasticsearch, so it is
  refused at startup; set dynamically, it makes system index creation fail with the existing message.
- Refused: restoring a non-Aspen snapshot, which includes mounting a searchable snapshot and following another
  cluster's index; importing a dangling local index; split and clone (as today). Snapshots themselves work as before.

Clone is refused although Kibana may use it in some version upgrades. The build must check whether the fork's matching
Kibana does so for its saved object indices; if so, stop and bring it back as a scope question.

### 7. Recovery after losing everything

New nodes start with the same `cluster.name`, Aspen client config, allocators, keystore and certificates. One waits for
the old heartbeat to expire (30 s), claims a term, reads the state and becomes master. Elasticsearch's gateway recovers
the indices, and the `aspen` allocator places every primary on any eligible node at a raised term. Old nodes that
return afterwards join as ordinary nodes; an old master that was only cut off is fenced.

An index filtered to nodes that no longer exist (by name, ID or attribute) stays unassigned until the filter is changed,
as in any cluster.

### 8. Fork changes expected

Each general, opt-in, with tests and its own section in `docs/ElasticsearchForkDesign.md`:

1. **A plugin's election strategy winning over the setting.** Both this plugin and x-pack's voting-only plugin would
   set `cluster.election.strategy`, and Elasticsearch refuses two plugins setting one key. `ClusterCoordinationPlugin`
   gains an optional way to name the strategy in use.
2. **Cluster state writer usable by a plugin.** The incremental write and the node metadata write are package-private.
3. **How a failed commit surfaces.** `PersistedClusterStateService.Writer` throws `IOError` when a commit fails, which
   kills the process. That suits a disk, but not a fenced or cut-off master. The service gets a hook to throw an
   ordinary exception instead; the default is unchanged.

The build may find more, for example in health reporting or in opening the writer without a local path. lucene-aspen
needs the general feature in section 9.

### 9. Small files in lucene-aspen

Measured (below), a plain `AspenDirectory` is too slow for this: a commit of about 10 KB takes some 88 transactions one
after another, and opening 160 small files takes a reader registration and its removal each. An optional feature,
`DirectoryOptions.smallFiles` (off by default), changes how files up to a size limit are stored and read. It uses only
Lucene's `Directory` contract and knows nothing of Elasticsearch.

- **Grouped writes.** A small file is held in memory until `sync`, which writes every closed one still in memory, with its
  directory entry, in as few fenced transactions as Aspen's limits allow. A larger file takes today's path. `sync`
  returns only once everything it names is durable, so the publishing rename still comes strictly after its data.
- **Deletes** of files that never reached Aspen cost nothing. The rest are hidden at once and go in groups in the
  background, fenced, after the commit that made them unnecessary.
- **An index's first group** can't fill two empty trees in one transaction (`RootAlreadyModified`). It is handled inside the
  feature and never surfaces.
- **After the lock is released or lost** nothing is written: unsynced files are dropped, as in a crash.
- **Reads.** A complete small file is read whole into memory, which needs no registration: its content never changes,
  and a file reclaimed meanwhile is `NoSuchFileException`. `preload` reads many in parallel. Memory is bounded. Content is
  served by name only under `write.lock`; otherwise the entry is looked up and its file id must match.
- **Reclaiming** frees several files in one transaction.
- Durability moves from an output's `close` to `sync`. Whatever relies on `close` (the NRT publisher) syncs first. Mirror
  mode doesn't support the feature and refuses it.

## Order of work

1. **Measure first.** A throwaway spike times full and incremental state commits through `AspenDirectory` on a real
   Aspen system, with small and large states (for example 10, 1,000 and 5,000 indices), against local disk. If the
   median incremental commit of the 1,000-index state is over 500 ms, stop and bring the numbers back, with C as the
   alternative.
2. Small files in lucene-aspen, and its measurement. If loading a 1,000-index state after 50 commits (lock, check, read)
   takes over 2 s on the same drive, stop and bring the numbers back.
3. The fork changes. 4. The term record and election strategy. 5. The persisted state. 6. Every index in Aspen.
7. The guards, documentation and the real-system script.

### Results of the spike (2026-12-26)

One Aspen host with three replicas on one NVMe drive (Samsung 990 PRO, 7.6 ms per fdatasync), on a shared machine. Median
incremental commit, in ms:

| Indices | Local | Plain | In `NRTCachingDirectory` | Small files grouped (prototype) |
|---|---|---|---|---|
| 10 | 64 | 3,836 | 2,455 | 130 |
| 1,000 | not measured | 3,822-3,881 | 1,989-2,473 | 137-229 (p99 at most 295) |
| 5,000 | 81 | 4,103 | 2,920 | 226 |

The prototype takes two transactions on the commit path and one in the background, against 88. 600 commits in a row
had a median of 248. After each of 40 `kill -9` mid-commit the index held a full, correct commit, and a writer taken over at
four points could neither commit nor delete. Loading 1,000 indices still took 11-18 s, nearly all of it opening files.
Not covered: several Aspen hosts, host failures, files over 4 MiB, readers on other nodes, paced commits.

Kibana: its main branch's saved-object migrations don't clone indices (read from the source, not run; other Kibana
callers of clone were not searched), so refusing clone stands.

### Results of the built feature (2026-12-26)

lucene-aspen `7a06896`, same machine, small files on, 50 incremental commits a run. Both limits hold.

| Indices | Commit, median / p99 (ms) | Whole load by a new master, median (s) |
|---|---|---|
| 10 | 116 / 171 | 0.7 |
| 1,000 | 117 / 191 (limit 500) | 1.1 (limit 2) |
| 5,000 | 117 / 165 | 1.7 |

A load excludes connecting to Aspen and opening the directory, about 1 s together in a fresh process.

- **Kills:** after 21 `kill -9` of the writer, 20 of them mid-commit, every load was correct. A reader in a second process
  opened 2,044 times during 400 commits without an error or a wrong state.
- **Commits in a row** first filled the Aspen host's heap (2 GB after about 600 commits, 6 GB after 800), as did two of three
  hosts failing while files were being freed. Aspen ran the removals of deleted objects from a pool's allocation tree
  without a limit, each reading the whole node. Fixed in Aspen (`2c9a8ebb`). Since then 1,076 commits in a row leave the
  heap level below 300 MB and the files waiting to be freed level at about 1,450. Commits slow from about 120 to 270 ms
  while files are being freed. Aspen's `Todo.txt` lists how to make removals cheaper.
- **One of three hosts down:** no commit failed, the longest took 12 s. After a host returns, Aspen repairs what it
  missed, which took from 4 to 13 minutes. A second host failing in that time can stop commits and loads.
- **Two of three hosts down:** commits fail or wait, and work again within seconds of the hosts' return. The state loaded
  afterwards was the last acknowledged one.
- **A failed commit** blocked for up to 450 s at the default 60 s `ioTimeout`, because closing the writer waits again at each
  step. The 20 s limit of section 4 therefore needs a deadline over the whole write and a shorter `ioTimeout`.

Not covered: machines with their own disks and network, files over 4 MiB, an old commit held open while its files are
freed.

## Testing

- **Coordination, in the in-memory system:** two candidates racing for a term; an old master writing after a new one
  took the lock; a crash between claim and first write, and between write and commit; unknown outcomes of claims and
  commits; Aspen unreachable at startup, during an election and during a publication (no process exit, then recovery).
- **Whole-cluster:** several nodes, all killed, all data paths deleted, new nodes started: same cluster UUID, every
  acknowledged document, templates, settings and a system index present, primary terms not lower. The same with a single
  node, and one master-eligible node of three surviving.
- **Enrich:** a policy runs, and an ingest pipeline and a search on another node than its index's primary use it.
- **Refusals:** each one in sections 1 and 6, and a missing state index beside a term record.
- **Unchanged default:** the existing suites, with the setting off.
- **Real system:** `check-plugin-aspen.sh` gains a run in the mode with security on: create a user and an index, kill
  both nodes, delete their data, start new ones, log in as that user and find every document. `check-plugin-loads.sh`
  passes with the full default distribution, voting-only plugin included.

Elasticsearch's own coordination suite (`AtomicRegisterCoordinatorTests`) already covers the server pieces used here.

## Documentation

`docs/Design.md`, `docs/ElasticsearchForkDesign.md`, and `README.md`: the mode, what to back up, the recovery steps, and
the comparison with stateless mode, whose "Cluster state is not in shared storage" drawback becomes true only without
the mode.

## Costs accepted

- An Aspen outage stops the whole cluster in this mode.
- Each cluster state update waits for Aspen.
- Master failover after a crash takes at least the heartbeat's expiry, 30 s by default.
- Cluster state has one logical copy, protected by Aspen's redundancy, instead of one per master-eligible node.
  Snapshots remain the protection against logical damage.

## Left to the builder

Class and file layout, the term record's encoding and names, thread pools, how the write deadline is enforced, log
messages, and the exact shape of each fork hook.
