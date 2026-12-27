# lucene-aspen-elasticsearch

An Elasticsearch plugin that stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store, through the [lucene-aspen](../lucene-aspen) library. Each shard's data
exists once, in Aspen, which erasure codes or replicates it across its own disks, hosts and sites. Elasticsearch nodes
are the compute that indexes and searches it: every copy of a shard (the primary, its search replicas, a relocation
target) opens that one index in place. A node's local disk holds, at most, a cache. Acknowledged writes survive the
loss of every Elasticsearch node.

It is the Elasticsearch counterpart of [lucene-aspen-opensearch](../lucene-aspen-opensearch), an open-source
enhancement that anyone can use, and runs on a fork of Elasticsearch whose changes are written as general extension
points, meant to be proposed upstream. [The fork's design guide](docs/ElasticsearchForkDesign.md) explains each of them
for reviewers; [the design document](docs/Design.md) describes what is built, its constraints and packaging.

**Status:** all five stages are built. An index created with `index.aspen.enabled: true` keeps each shard's Lucene index
and translog in Aspen, with no local shard files: the `aspen` store, one Aspen client per node, restarts and lost nodes
recovered from Aspen at once, deletion of the Aspen indexes with their index, snapshots and restores, tested in process
and against a real Aspen system (`scripts/check-plugin-aspen.sh`). Stage 3's copy-free search replicas are built: each
replica opens its primary's Aspen index in place, copying nothing, and moves the same way. So are copy-free primary
relocations: a primary moves (a reroute, an exclusion, a rebalance) by handing its writer role to the target, which
opens the same Aspen index and copies nothing. Stage 4's caches and warming are built: a node's block cache
(`aspen.cache.memory_size`, and an optional disk tier, `aspen.cache.disk_size`) and primaries warming new segments
before searches see them, as replicas do (`aspen.prewarm.*`). Stage 5's hot and warm tiers are built: a node is hot or
warm (`aspen.node.tier`, which defaults from its data-tier roles: `data_hot` without `data` is hot, anything else warm).
A hot node keeps a local mirror of each Aspen shard it hosts, under the shard's folder, serving at once while it fills
(`aspen.mirror.serve_first`; set off, new hot copies wait for their download, up to `aspen.mirror.wait_timeout`: a
preference, not a guarantee), and counts it in Elasticsearch's disk accounting; a warm node reads from Aspen through the
block cache. An index moves between tiers by `_tier_preference` (ILM's `migrate`) as an ordinary copy-free relocation. A
hot node needs local disk for its shards' full size, below the high watermark. An Aspen index can be shrunk (so ILM's
`shrink` works), copying its data; split and clone are refused. A cluster can also keep its state in Aspen, so that it
comes back after losing every Elasticsearch node and disk: see
[Keeping the whole cluster in Aspen](#keeping-the-whole-cluster-in-aspen). Ideas for what may come next are in
[Backlog.txt](Backlog.txt). Everything below the next heading describes what those stages build, the same as
lucene-aspen-opensearch offers on OpenSearch today.

## Why this exists

### How Elasticsearch deployments are protected today

In stock Elasticsearch a shard's data lives on the local disks of the nodes that serve it. A production deployment
builds its protection against data loss, and its scale and availability, out of full copies on those disks:

- **Replicas, for durability and availability.** Each replica is a full copy of its shard on another node, kept in
  step by re-indexing every operation. One or two replicas are usual in production: two or three full copies of
  everything.
- **Allocation awareness, for zones and racks.** To survive the loss of an availability zone, copies are spread by
  `cluster.routing.allocation.awareness.attributes`, which takes a full copy per zone.
- **RAID, or not, under the copies.** Striped disks lose every shard on a node to one failed drive, each then rebuilt
  by copying from other nodes; mirrored disks double the raw capacity again.
- **Headroom on every disk.** Disk-based allocation stops placing shards on a node at the low watermark (85% by
  default), moves shards off it at the high watermark (90%), and blocks writes to its indices at the flood stage (95%).
- **Snapshots, for everything else.** Replicas share every mistake, so backups go to a snapshot repository.

So most of what a cluster does besides indexing and searching is moving bytes between nodes: a lost replica is
rebuilt by copying the whole shard, a relocation copies the whole shard, draining or rebalancing copies every shard it
moves, and adding search capacity means adding full copies. Searchable snapshots and the frozen tier move older data
to an object store, but each mounted copy still caches it per node, and they are read-only.

### What Aspen changes

Aspen's storage pools replicate or erasure-code their objects across Aspen's own hosts, and move them between drives,
machines and data centers while the system runs. Its `RandomAccessReedSolomon` pools let an erasure-coded object be
appended to and read by byte range, so Lucene files and the translog can be written to erasure-coded storage as they
are produced. lucene-aspen builds a Lucene `Directory` on it with one fenced writer on any host, any number of readers
on any hosts that see each refresh, and a durable, fenced operation log. That makes an Elasticsearch shard a *serving
role* rather than a pile of local files: durability, redundancy and placement become properties of the storage layer,
and recovering, relocating or adding a copy of a shard is a matter of opening it, not copying it.

## What it will offer an Elasticsearch deployment

- **Less disk for the same failure tolerance.** An erasure-coded pool of width 6 with `k` 4 survives the loss of any 2
  of its stores at 1.5 times the data's size, where two replicas on striped disks take 3 times, plus headroom.
- **No RAID on Elasticsearch nodes, and no full local copies required.** A warm node holds nothing a shard needs; a
  hot node's local copy is a cache that recovery never reads.
- **Running out of local disk degrades performance; it does not fail.**
- **One writer per shard, enforced by the storage.** A shard's `write.lock` token is its primary term, so a new
  primary takes over at once and a stale one fails at its next write: a split never forks the data.
- **Durability without replicas.** Each acknowledged write (`index.translog.durability: request`) is a fenced append
  to the shard's log in Aspen.
- **Replicas for search capacity only.** A replica opens the primary's index read-only and serves searches; it holds
  no data, receives no writes and copies no files. Replicas are optional: the primary searches too.
- **Failover in seconds, and moves without copying.** A lost primary is allocated on any node at once; relocations
  hand the writer role over without copying data.
- **A cluster that outlives its nodes**, if you choose: with its state in Aspen too, new, empty nodes bring back the
  whole cluster.

The costs are reads that may go over the network, an Aspen transaction per durable write, another system to run, and a
fork of Elasticsearch. [The design document](docs/Design.md), "Key trade-offs", has the details.

## Keeping the whole cluster in Aspen

By default an Aspen index survives the loss of every node, but the cluster around it does not: its metadata is on the
master-eligible nodes' disks. With `aspen.cluster_state.enabled: true` the cluster state is in Aspen as well, and so is
every index, system indices included. After losing every node, start new ones with the same configuration, and they
recover the cluster by themselves: its documents, templates, settings, users and API keys.

Turn it on when you create the cluster, in `elasticsearch.yml` on every node, whatever its roles. An existing cluster
cannot be moved into or out of it.

```yaml
cluster.name: my-cluster                          # finds the state in Aspen: unique there, and never changed
aspen.client.config: aspen-client.yaml            # in the config directory
aspen.index.metadata_allocator: "pool:<pool id>"
aspen.index.content_allocator: "pool:<pool id>"
aspen.cluster_state.enabled: true
```

`cluster.initial_master_nodes` is not needed, and any one master-eligible node can run the cluster. Back up what is not
in Aspen, the whole config directory of a node: `elasticsearch.yml`, the keystore, the certificates, the Aspen client
config, file-realm users and roles, and the word lists and dictionaries that analyzers read from files. Note the other
plugins the cluster uses too, with their versions: new nodes need every one of them installed again.

Aspen, and the client config that reaches it, now hold the security indices, the cluster state and the record that
elects the master, so protect them as you would a master node's disk.

What it costs:

- **While Aspen is unreachable the cluster can lose its master**, and changes to it fail. Its indices are all in Aspen
  anyway.
- **Each change of the cluster state waits for Aspen**: about 0.12 s at the median, measured on one machine.
- **A lost master is replaced more slowly**, once its last heartbeat is 30 s old by default, or 45 s if every
  node that could replace it has just started.
- **A new master without the cluster state restarts every shard**, though the data nodes never stopped. No data is lost,
  but each shard is away while it opens again from Aspen: about 1 s if idle, 9 to 27 s with operations to replay, four
  at a time on each node. A node that has just started has no state, so it waits 15 s longer by default before it stands
  for election, and a node that has the state normally wins. Run three master-eligible nodes: if the only one restarts,
  every shard does.
- **The clocks of master-eligible nodes must agree**, to a second or so. One that is ahead by more than half the
  heartbeat's expiry (30 s by default) can depose a healthy master when it loses touch with it, and one ahead by more
  than the whole of it when it starts.
- **No index can be on local disks.** Restores of snapshots of other indices, searchable snapshots and followers in
  cross-cluster replication are refused, and `auto_expand_replicas` is always false.
- **The state has one logical copy**, protected by Aspen's redundancy. That must outlive the machines you may lose, if
  they also host Aspen. Snapshots remain the protection against mistakes.
- **During a rolling upgrade, an upgraded master-eligible node must stay up**, as older ones cannot take over from it.

[The design document](docs/Design.md), "Cluster state in Aspen", has the recovery steps and the details.

## How this compares with Elasticsearch's stateless mode

Elasticsearch has its own answer to the same problem: stateless mode, the architecture behind Elastic Cloud Serverless,
which keeps shards in an object store. Its code is in Elasticsearch's repository, whose comments speak of self-managed
deployments as well as Elastic's service. This plugin reuses many of the hooks Elasticsearch maintains for it. The two
agree on what an Elasticsearch node should be. They differ mainly in what sits underneath: stateless mode hands storage
to an object store, while this plugin uses Aspen, a storage system you run, shape and move yourself. Most of the
advantages below, and several of the drawbacks, follow from that.

This describes stateless mode as its source stands in the fork's tree (9.7.0-SNAPSHOT). No side-by-side benchmarks
have been run, so nothing here claims that one is faster.

### What is the same

- **The data exists once, in shared storage.** Durability comes from the storage layer, not from replicas, and local
  disks hold only what can be fetched or replayed again.
- **Acknowledged writes are in shared storage first.** With the default request durability, losing a node loses none.
- **Replicas only search.** They receive no writes, copy no shard, and are told by the primary when there is something
  new to show.
- **Shards move and recover without being copied.** A relocation hands over the writer role, and a lost primary starts
  on another node from shared storage.
- **Indexing and search can be separated**, on different nodes. Stateless mode always does this; here it is a choice per
  index (`index.aspen.primary_searchable: false`).
- **Refreshes default to every 5 seconds**, because each one costs work in shared storage.

### What is different

| | Stateless mode | This plugin |
|---|---|---|
| Storage | A bucket in S3, Google Cloud Storage or Azure (or a shared file system) | Aspen pools on drives and machines you choose, which can be the Elasticsearch machines |
| Redundancy | Set by the object store and its storage class | Set per pool: replication or erasure coding, its width and its thresholds |
| Scope | The whole cluster; data nodes are either `index` or `search` nodes | Per index (`index.aspen.enabled`), beside ordinary indices in the same cluster; or the whole cluster, with its state in Aspen (`aspen.cluster_state.enabled`) |
| Smallest searchable index | A primary and a search replica, on two nodes | A primary alone, which also searches |
| Making a write durable | Each node batches its shards' operations into one upload, every 200 ms or 16 MB by default | Each shard appends to its own log in Aspen, one transaction per batch; no local translog |
| Showing a refresh to replicas | The primary announces a commit; replicas read what is not uploaded yet from the indexing node | The primary publishes the refresh to Aspen; replicas read it there |
| Refresh interval | At least 5 s for ordinary indices | 5 s by default; 1 s is allowed |
| Local copies | A shared block cache | A block cache on warm nodes; a full local mirror of each searchable shard on hot nodes |
| Cluster state | In the object store too | On the master-eligible nodes, as in stock Elasticsearch, or in Aspen (`aspen.cluster_state.enabled`) |
| Licence | Elastic License 2.0 code that needs an Enterprise licence | LGPL-2.1 plugin; the fork's changes are under Elasticsearch's own licences |

### What Aspen's operational model adds

**The nodes can be their own storage system.** Stateless mode needs an object store: a cloud provider's, or a compatible
one you deploy as a separate system. Aspen's storage hosts are ordinary processes serving ordinary drives, so they can
run on the same machines as Elasticsearch. A handful of servers can then form a complete deployment with shared,
erasure-coded storage, on premises, at an edge site or with no internet connection, with no external storage service or
RAID. The two remain separate processes with separate lifecycles: restarting Elasticsearch takes no storage offline.
Give Aspen whole drives of its own on each machine, as it treats a drive as one unit.

```
 machine 1               machine 2               machine 3  ...
┌─────────────────────┐ ┌─────────────────────┐ ┌─────────────────────┐
│ Elasticsearch node  │ │ Elasticsearch node  │ │ Elasticsearch node  │  shards open on any node
├─────────────────────┤ ├─────────────────────┤ ├─────────────────────┤
│ Aspen host + drives │ │ Aspen host + drives │ │ Aspen host + drives │  pools span the machines
└─────────────────────┘ └─────────────────────┘ └─────────────────────┘
```

**That choice is not permanent.** Aspen keeps a pool's data in logical stores that move between drives, machines and
sites while the system runs. The pool keeps its identity, so Elasticsearch's settings do not change, no shard relocates
and nothing is reindexed:

- **Start together, separate later.** Run Aspen on the Elasticsearch nodes, then add dedicated storage machines and move
  the pools to them with `aspen migrate-pool <pool> <device-set>`. The same works in the other direction.
- **Replace hardware, or change its kind.** Move a pool from hard drives to NVMe, or from old servers to new ones, with
  the same command.
- **Grow a drive at a time.** Add a drive or a host to a device set, and Aspen rebalances its stores onto it. Sizes need
  not match.
- **Carry a drive to another machine.** A drive holds everything it needs, including its transactions in flight.
  Mounted in another Aspen host, it is adopted within about ten seconds, which also rescues the drives of a dead server.
- **Place data by geography.** Device sets can describe racks or sites, so a pool can stay at one site or span several.

A store is offline while it is copied, so Aspen starts only as many transfers at once as the pools' redundancy allows.
The copying uses network and disk bandwidth.

**Compute and storage scale independently, even on shared machines.** Elasticsearch decides where a shard is served and
Aspen decides where its bytes live. Draining an Elasticsearch node moves no stored data, and moving stored data
relocates no shards. Stateless mode also separates the two, but storage placement there belongs to the object store.

### Advantages over stateless mode

- **No dependency on a cloud object store**, its request charges or its availability, and full control over where data
  is kept and how it is protected.
- **Storage that can be reshaped while it runs**, as above.
- **Adoption one index at a time**, in an existing kind of cluster with its usual node roles, data tiers and local
  indices.
- **Small deployments.** One searchable copy per shard is enough, and no separate storage or search tier is required.
- **No batching delay built into writes.** A write need not wait for a periodic upload, only for its Aspen transaction,
  whose latency depends on your own network and drives.
- **Local-disk reads where they matter.** A hot node's mirror serves searches locally once it is filled, for the cost of
  the disk it takes.
- **Writers fenced by the storage itself.** A stale primary is refused by Aspen at its next write.

### Drawbacks compared with stateless mode

- **You operate the storage.** An object store is usually someone else's job. Aspen needs capacity planning, monitoring,
  clocks kept in sync, and an operator to declare a dead drive failed before its data is rebuilt elsewhere. Today that
  is done by hand, through a command line.
- **Maturity.** Elastic runs stateless mode in production as a service. Aspen describes itself as late alpha to early
  beta, and this plugin is new and runs only on a fork of Elasticsearch.
- **Capacity is finite.** You buy, fill and extend drives; an object store grows on demand.
- **Sharing machines shares failures and resources.** Losing a machine takes away an Elasticsearch node and some of the
  storage together, and both compete for its CPU, memory, disk and network. Pools must be wide enough, across enough
  machines, to tolerate that: a small cluster limits how efficient its erasure coding can be. Reads also normally
  cross the network, as a pool's data is spread over its machines.
- **Many small writes to many shards cost more transactions.** Stateless mode batches the translog per node; here
  each shard writes its own.
- **Cluster state is not in shared storage by default.** Shard data survives the loss of every Elasticsearch node, but
  without `aspen.cluster_state.enabled` the cluster's metadata still depends on a quorum of master-eligible nodes, their
  disks, and snapshots. With it this drawback is gone, for the costs listed above, but it has to be chosen when the
  cluster is created.
- **A lost primary interrupts searches on its shard**, even with replicas, until a new one starts, normally in seconds.
- **Fewer features around it.** Stateless mode can split an index's shards in place and gathers metrics for autoscaling;
  here splitting is refused, and there is no autoscaling support.

### Which to choose

Stateless mode suits deployments that live in a cloud, want storage to be the provider's concern, and accept Elastic's
service or licence. This plugin suits those that want the same copy-free shards on their own hardware, need control over
where data lives and how it is protected, or expect their hardware to change under a running system, and are willing to
run young software to get it.

## Building

The plugin targets a fork of Elasticsearch (branch `lucene-on-aspen` of `../elasticsearch`, 9.7.0-SNAPSHOT) and builds
against locally published jars:

1. `sbt publishLocal` in `../aspen`, then in `../lucene-aspen`
2. `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew publishToMavenLocal localDistro` in `../elasticsearch`
3. Here: `sbt test` runs the tests (they also need the fork's local distribution, for Elasticsearch's native
   libraries); `sbt pluginZip` builds `target/lucene-aspen-elasticsearch-<version>.zip`

`scripts/check-plugin-loads.sh ../elasticsearch` checks that the zip installs and loads in the fork's distribution. Two
scripts run it on a real Aspen system: `scripts/check-plugin-aspen.sh ../elasticsearch ../aspen`, and
`scripts/check-plugin-cluster-state.sh ../elasticsearch ../aspen`, which loses a whole cluster and brings it back.
See `CLAUDE.md` and `docs/Design.md` for details.

## License

LGPL-2.1 (`LICENSE`). The fork's changes to Elasticsearch are under Elasticsearch's own licences.
