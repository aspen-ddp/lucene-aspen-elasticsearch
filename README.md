# lucene-aspen-elasticsearch

**A free, self-hosted alternative to Elasticsearch's stateless mode.** This plugin keeps your indices in shared,
fault-tolerant storage instead of on each node's local disks. Nodes become replaceable: lose one, or all of them, and no
acknowledged write is lost. Shards move and recover without being copied, and replicas add search capacity without
adding another copy of the data.

Stateless mode does this with an object store and an Enterprise licence. This plugin does it with
[Aspen](https://github.com/aspen-ddp/aspen), an open-source distributed storage system that runs on your own hardware,
including the Elasticsearch nodes themselves.

**What you gain over stateless mode**

- **Your data stays with you.** It can live entirely inside your firewall, with no cloud provider or object store.
- **Storage that grows with you.** Start with the Elasticsearch nodes as their own storage system, move to a dedicated
  storage cluster, then spread across regions, [all with zero downtime](#start-small-grow-without-downtime).
- **Adopt it one index at a time**, next to ordinary indices in the same cluster.
- **No licence fee.** The plugin is LGPL-2.1.

**What it costs you**

- **You run the storage.** Operating and scaling it is your job, not a cloud provider's.
- **It is young.** Aspen is beta software, and the plugin needs a [fork of Elasticsearch](#project-status).

[The full comparison](#compared-with-stateless-mode) covers both sides in more detail.

| You are | Start here |
|---|---|
| Considering or running it | [The usage guide](docs/UsageGuide.md): the parts of Aspen you need, and how to set them up |
| Working on the plugin | [The design document](docs/Design.md) |
| Reviewing the Elasticsearch changes | [The fork's design guide](docs/ElasticsearchForkDesign.md) |

## Why this exists

In a standard Elasticsearch cluster, each shard lives on the local disks of the nodes that serve it. Protecting it means
keeping full copies on other nodes, so much of a cluster's work is moving bytes around. Replacing a lost replica,
draining a node, rebalancing and adding search capacity all copy whole shards.

This plugin puts each shard's Lucene index and transaction log in Aspen, once. Aspen protects them with replication or
erasure coding, and every node opens the same index in place.

| | Standard Elasticsearch | With this plugin |
|---|---|---|
| Surviving the loss of any 2 disks or machines | 3 full copies: 3x the data | Erasure coding, for example 4+2 over six machines: 1.5x the data |
| Losing a node | Promote a replica, then copy shards to replace it | Open the shards on another node, usually in seconds |
| Moving a shard | Copy it | Hand it over |
| Adding a search replica | Copy the shard and index every write again | Open the existing index |
| Local disk | Holds the data | Holds a cache |

Speed is still yours to choose. **Warm** nodes read from Aspen through a block cache. **Hot** nodes also keep a full
local copy of their shards for fast searches, and it can be lost at any time.

## Start small, grow without downtime

Aspen's storage is made of logical stores that move between drives, machines, and sites while the system runs. How you
deploy it is therefore not a decision you have to get right on day one:

1. **Share the machines.** Run Aspen beside Elasticsearch on the same few servers. Together they are a complete
   deployment, with no external storage and no RAID.
2. **Add a dedicated storage cluster.** When you outgrow that, bring in storage machines and move the data to them.
3. **Spread across regions.** Later, spread the stores over several sites to survive the loss of one.

```
 1. Shared machines            2. Dedicated storage          3. Across regions

 ┌───────┐┌───────┐┌───────┐   ┌───────┐┌───────┐┌───────┐   ┌───────┐┌───────┐┌───────┐
 │  ES   ││  ES   ││  ES   │   │  ES   ││  ES   ││  ES   │   │  ES   ││  ES   ││  ES   │
 │ Aspen ││ Aspen ││ Aspen │   └───────┘└───────┘└───────┘   └───────┘└───────┘└───────┘
 └───────┘└───────┘└───────┘   ┌───────┐┌───────┐┌───────┐   ┌───────┐┌───────┐┌───────┐
                               │ Aspen ││ Aspen ││ Aspen │   │ Aspen ││ Aspen ││ Aspen │
                               └───────┘└───────┘└───────┘   │ west  ││ centr.││ east  │
                                                             └───────┘└───────┘└───────┘
```

Your data is spread over many storage pools, and you add more as it grows. Similarly, new drives can be added to increase
storage capacity and the data will be spread to them via Aspen's rebalancing process.
Elasticsearch keeps running, its settings stay the same, and nothing is reindexed. 

Two things to plan for: moving data uses network and disk bandwidth, and storage spread across regions makes each write
wait for the distance between them.

## Compared with stateless mode

[Stateless mode](https://www.elastic.co/docs/deploy-manage/deploy/elastic-cloud/serverless) is the architecture behind
Elastic Cloud Serverless. The two share the same core idea: data exists once in shared storage, replicas only search,
and shards move without copying. This plugin even builds on many of the same hooks inside Elasticsearch. The main difference
is what sits underneath.

| | Stateless mode | This plugin |
|---|---|---|
| Storage | An object store: S3, Google Cloud Storage or Azure, or a shared file system | Aspen, on machines and drives you choose |
| Who runs the storage | Usually a cloud provider | You |
| Redundancy | Set by the object store | Your choice for each pool: replication or erasure coding |
| Scope | The whole cluster | One index at a time, or [the whole cluster](#keeping-the-whole-cluster-in-aspen) |
| Smallest searchable setup | An indexing node and a search node | One node that does both; separating them is optional |
| Saving a write | Batched per node and uploaded, every 200 ms by default | Written to Aspen straight away |
| Fastest refresh interval | 5 s for ordinary indices | 1 s (5 s by default) |
| Local copies | A block cache | A block cache, plus full local copies on hot nodes |
| Licence | Elastic License 2.0, and an Enterprise licence | LGPL-2.1 |

This reflects stateless mode's source as of 9.7.0-SNAPSHOT. We have not benchmarked the two side by side, so we make no
claim that either is faster.

### Advantages

- **Full control.** You decide where data lives, how it is protected and what hardware it runs on. That suits
  on-premises, edge, and air-gapped sites.
- **No object store dependency**, and none of its request charges or outages.
- **Storage you can reshape while it runs**, from a handful of servers to several regions.
- **Works with the cluster you know.** Node roles, data tiers, and local indices all keep working beside it.
- **Small deployments are practical.** You need no separate storage or search tier.

### Drawbacks

- **Operations are on you.** You plan capacity, monitor drives, keep clocks in sync and tell Aspen when a drive is dead.
  Today that is command-line work.
- **It is less proven.** Elastic runs stateless mode in production at scale. Aspen and this plugin have no such record.
- **Capacity is finite.** You buy and add drives as needed, where a cloud object store simply grows.
- **Shared machines share failures.** If Aspen runs on your Elasticsearch nodes, losing a machine takes out some of
  both. Spread the data over enough machines to tolerate that.
- **Many small writes across many shards cost more**, as each shard saves its own writes and stateless mode batches them
  per node.
- **Losing a primary briefly interrupts searches on its shard**, even with replicas, usually for seconds.
- **Fewer features.** Aspen indices cannot be split or cloned (primarily because this doesn't provide much value when
  running on Aspen), and there is no autoscaling support.

### Which should you choose?

Choose **stateless mode** if you live in the cloud, want storage to be someone else's job, and are happy with Elastic's
service or licence.

Choose **this plugin** if you want the same benefits on your own hardware, need control over where your data lives, or
expect your deployment to change shape over time, and you are comfortable running young software.

## Keeping the whole cluster in Aspen

By default your Aspen indices survive the loss of every node, but the cluster's own metadata does not: it stays on the
master nodes' disks, as in any Elasticsearch cluster. You can put that in Aspen too. Then, if every node is lost, you
start new, empty ones with the same configuration and the cluster brings itself back: documents, templates, settings,
users and API keys. In our single-machine test this takes about a minute.

Turn it on in `elasticsearch.yml` on every node when you create the cluster. An existing cluster cannot be switched into
or out of it.

```yaml
cluster.name: my-cluster                    # unique within the Aspen system; never change it
aspen.client.config: aspen-client.yaml      # in the config directory
aspen.index.metadata_allocator: "group:<allocation group id>"
aspen.index.content_allocator: "group:<allocation group id>"
aspen.cluster_state.enabled: true
```

The two allocators tell the plugin where to put new data. Each names a group of storage pools, which you can add to at any
time. [The usage guide](docs/UsageGuide.md) shows how to create them.

**Before you rely on it:**

- **Back up each node's config directory**, including its keystore and certificates, and note which plugins you use.
  These are not in Aspen.
- **Protect Aspen and its client config** as you would a master node's disk. They now hold your security data.
- **Run three master-eligible nodes**, and keep their clocks within about a second of each other.
- **Keep taking snapshots.** They are still your protection against mistakes.

**What to expect:**

- Replacing a lost master takes 30 to 45 seconds by default.
- If the new master has no copy of the cluster state, every shard restarts. No data is lost, but each shard is
  unavailable while it reopens, for about 1 to 30 seconds, four at a time per node. This is why you want three masters.
- Each change to the cluster state takes about 0.12 seconds (measured on one machine).
- If Aspen is unreachable, the cluster can lose its master until it returns.
- Every index must be in Aspen, so searchable snapshots, cross-cluster replication followers and restores of ordinary
  indices are refused.
- During a rolling upgrade, keep an upgraded master-eligible node running, as older ones cannot take over from it.

### Why some of this feels awkward

**Many of these delays and rules are not inherent to Aspen.** They come from fitting into the model Elasticsearch
already has for stateless mode. For example, that model finds a dead master by waiting for a timestamped heartbeat in shared
storage to expire, which is where both the 30-second wait and the need for matching clocks come from. The shard restarts
come from Elasticsearch's own recovery process, which allocates every shard afresh when a master has to load a stored
state.

We chose to follow that model because it keeps the fork small and its changes easier to propose upstream. With more
upstream changes, much of this could be improved.

[The design document](docs/Design.md#cluster-state-in-aspen-implemented) has the full details, including
[step-by-step recovery](docs/Design.md#recovering-a-lost-cluster).

## Project status

Everything described here is built and tested, both in process and against a real, single-host Aspen system. It has not
yet been proven in production or at scale.

The plugin currently needs a [fork of Elasticsearch](https://github.com/aspen-ddp/elasticsearch) (branch
`lucene-on-aspen`, 9.7.0-SNAPSHOT). The fork's changes are small, general extension points, written to be proposed
upstream so that one day the plugin can run on a standard release.

[Todo.txt](Todo.txt) lists the known gaps, and [Backlog.txt](Backlog.txt) holds ideas for what may come next.

## Getting started

There are no published builds yet, so you build it from source. Check out
[aspen](https://github.com/aspen-ddp/aspen), [lucene-aspen](https://github.com/aspen-ddp/lucene-aspen) and the
Elasticsearch fork next to this repository, then:

1. Run `sbt publishLocal` in `../aspen`, then in `../lucene-aspen`.
2. In `../elasticsearch`, run `./gradlew publishToMavenLocal localDistro` with `JAVA_HOME` set to a JDK 21.
3. Here, run `sbt pluginZip` to build `target/lucene-aspen-elasticsearch-<version>.zip`.

To use it:

1. Set up an Aspen system, with its storage pools and allocation groups, following the
   [usage guide](docs/UsageGuide.md).
2. Install the zip on each node with `bin/elasticsearch-plugin install file:///<path to the zip>`.
3. Copy the Aspen client config into each node's config directory, and add the `aspen.client.config` and two
   `aspen.index.*_allocator` settings [shown above](#keeping-the-whole-cluster-in-aspen) to `elasticsearch.yml`.
4. Create an index in Aspen:

```
PUT /my-index
{
  "settings": { "index.aspen.enabled": true }
}
```

To see it working first, `scripts/check-plugin-aspen.sh ../elasticsearch ../aspen` starts a small Aspen system and two
nodes, and exercises the plugin on them. `sbt test` runs the test suite. The [design document](docs/Design.md) has more
on building, testing and settings.

## License

LGPL-2.1 (see [LICENSE](LICENSE)). The fork's changes to Elasticsearch are under Elasticsearch's own licences.
