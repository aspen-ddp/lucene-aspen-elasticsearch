# Usage guide: Aspen for Elasticsearch users

Aspen is a general-purpose storage system, and this plugin needs only part of it. This guide introduces the parts that
matter, shows how they fit together, and ends with a working setup. Aspen's
[operation guide](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md) has the full details, and each section
links to the relevant part.

## The big picture

```
 Elasticsearch shard
        │  creates new objects through
        ▼
 Allocation group       "es-content"            named in elasticsearch.yml
        │  picks a pool for each object
        ▼
 Storage pools          es-content-1, es-content-2, ...     add more as you grow
        │  each pool is made of data stores
        ▼
 Device set             "ssd"                   the drives a pool may use
        │
        ▼
 Drives on Aspen hosts
```

| Concept | What it is | What you decide |
|---|---|---|
| **Host** | An Aspen server process | Which machines run one. They can be your Elasticsearch machines |
| **Storage device** | One whole drive on a host | Which drives to give Aspen |
| **Device set** | A named group of drives | How to group them: by type, by location or both |
| **Storage pool** | Where objects are stored, with a fixed level of protection | Replication or erasure coding, and the size |
| **Allocation group** | A named group of pools that new objects are spread over | Which pools the plugin uses |

**You will have many pools, not one.** Pools are deliberately limited in size, and you add more as your data grows.
Elasticsearch only knows about the allocation groups, so adding a pool changes nothing on its side.

## Device sets: grouping drives

A device set is a named group of drives, such as `ssd` or `hdd`. Every pool is assigned to one set and stores its data
on that set's drives.

A pool is made up of **data stores**. The number of them is the pool's *width*, and Aspen places them on different
drives and hosts where it can. A pool of width 6 on a set of twelve drives uses six of them, and other pools use other
combinations. For the protection you expect, have at least as many drives as the pool's width, ideally on as many hosts.
With fewer, some drives hold several stores of the same pool, and losing one of those costs more.

Aspen keeps the drives in a set evenly filled by moving stores between them. Add a drive and it gradually takes its
share.

Sets can also contain other sets. A set that contains one set per site lets a pool span those sites. Moving a pool to
another set with `aspen migrate-pool` is how you change hardware, or spread to new regions, while everything runs.

More: [storage device sets](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#storage-device-sets),
[adding a storage device](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#adding-a-storage-device)

## Storage pools: protecting data

### Keep each store to about 10% of a drive

Aspen moves data as whole stores, so stores need to be small compared with the drives they live on. As a rule of thumb,
limit each one to **about 10% of a drive's capacity**. Drives then hold a mix of stores from several pools, and Aspen can
even them out as you add or remove storage. A store that filled most of a drive would be hard to place anywhere else.

For example, with six 4 TB drives, limit stores to about 400 GB. A pool with six of them, four holding data and two
parity, holds about 1.6 TB of your data. Around eight such pools would fill the drives to 80%. You don't need to create
them all at the start.

### Choose the right kind of pool

The plugin keeps two kinds of data, and each suits a different kind of pool:

| | Metadata | Content |
|---|---|---|
| What it holds | File lists, locks and other small records | Lucene files and the translog: nearly all of the data |
| Protection | `replication` | `random-access-reed-solomon` (or `replication`) |
| Backend | `rocksdb`, the default | `fsif` |
| Best on | Fast drives | Any drives, to suit your budget and speed |

**Content needs `random-access-reed-solomon` or `replication`.** Lucene files and the translog are built by appending and
read a piece at a time, and only these two support that. `random-access-reed-solomon` gives you erasure coding's lower
disk use, so it is the usual choice. Plain `reed-solomon` does not work for content, and the plugin cannot create an
index with it.

**FSIF is the recommended backend for content.** It keeps each store in one flat file divided into fixed-size segments,
one object to a segment, which handles large objects and appends efficiently. You give it two numbers when you create the
pool, and they cannot be changed later:

- `--max-object-size`: use `8388608` (8 MiB), the size of the pieces the plugin divides files into by default.
- `--segment-count`: how many objects the pool can hold. This is also what limits its size.

To work out the segment count, divide the store size you want by the size of a segment, which is the object size divided
by the number of data pieces. With four data pieces, a segment is 2 MiB, so 200,000 segments allow stores of about
420 GB.

Every object uses one segment, however small it is. Lucene writes many small files, so a pool can run out of segments
before it reaches its full size. Allow some headroom, and add pools early.

### Choosing thresholds

Pool commands take three numbers: the **width**, the **read threshold** and the **write threshold**. For
`random-access-reed-solomon 6 4 5`:

- **6** stores in total;
- **4** are enough to read the data, so it takes 6/4 = 1.5 times its size on disk;
- **5** must accept each write, so writes continue with one store down.

Once data is on all six stores, it survives the loss of any two. Data written while a store was down has less to spare
until Aspen has repaired the missing piece. Wider pools, such as `16 10 12`, tolerate more failures at a similar cost,
but need more drives and hosts.

More: [creating a storage pool](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#creating-a-storage-pool),
[FSIF pools](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#fsif-pools),
[choosing replication or erasure coding](https://github.com/aspen-ddp/aspen/blob/main/docs/IDA.md#choosing-an-ida)

## Object allocators: spreading data over pools

An **object allocator** decides which pool each new object goes into. The plugin has two settings, one for each kind of
data, and each takes an object allocator ID:

| Allocator ID | New objects go to |
|---|---|
| `group:<allocation group id>` | A pool chosen from the group, favouring the emptier ones. **Use this one** |
| `pool:<pool id>` | That one pool. Fine for a quick test, but it cannot grow |

**Start with groups, even if each has only one pool.** An index remembers the allocators it was created with. Changing the
settings later affects new indices only, so an index created with `pool:` keeps writing to that pool until it is full. An
index created with `group:` uses each pool you add to the group from then on.

All pools in a group must have the same protection: the same type, width and thresholds. Groups of FSIF pools also need a
`--max-slice-size`. Use the segment size from above, which is the object size divided by the number of data pieces,
rounded down.

More: [allocation groups](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#allocation-groups)

## Putting it together

This example assumes a running Aspen system. To create one, follow
[bootstrapping](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#bootstrapping-an-aspen-system) and
[adding a host](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#adding-a-host). It uses erasure coding
over six drives of about 4 TB. You can try the same commands with a single drive, without the protection.

**1. Create a device set and add your drives to it.** Run the second command on each host, for each of its drives, once
the drive is mounted under the host's `storage-devices` directory.

```shell
aspen create-device-set ssd 0
aspen create-storage-device /srv/aspen/host-a nvme0 ssd
```

**2. Create the metadata group and its first pool.** Three copies, of which two must accept each write.

```shell
aspen create-allocation-group es-metadata 0 replication 3 2 2
aspen create-pool es-metadata-1 replication 3 2 2 ssd
aspen add-pool-to-group es-metadata-1 es-metadata
```

**3. Create the content group and its first pool.**

```shell
aspen create-allocation-group es-content 0 random-access-reed-solomon 6 4 5 --max-slice-size 2097152
aspen create-pool es-content-1 random-access-reed-solomon 6 4 5 ssd \
    --backend fsif --max-object-size 8388608 --segment-count 200000
aspen add-pool-to-group es-content-1 es-content
```

**4. Look up the group IDs.**

```shell
aspen list-allocation-groups
```

**5. Point Elasticsearch at them.** Copy the Aspen client config into each node's config directory, and add this to each
node's `elasticsearch.yml`:

```yaml
aspen.client.config: aspen-client.yaml
aspen.index.metadata_allocator: "group:<id of es-metadata>"
aspen.index.content_allocator: "group:<id of es-content>"
```

The client config holds a private key that gives full access to Aspen, so keep it as safe as a password.

**6. Start the nodes and create an index.**

```
PUT /my-index
{
  "settings": { "index.aspen.enabled": true }
}
```

## Growing

**When a group is filling up, add a pool.** Check usage with `aspen show-pool <pool>`. New objects start going to the new
pool right away, for existing indices too, and Elasticsearch needs no restart or change. Do this well before the last pool
is full, as writes cannot continue without space for them.

```shell
aspen create-pool es-content-2 random-access-reed-solomon 6 4 5 ssd \
    --backend fsif --max-object-size 8388608 --segment-count 200000
aspen add-pool-to-group es-content-2 es-content
```

**When the drives are filling up, add drives** to the device set. Aspen moves stores onto them by itself.

**When you want different hardware or another site, move the pools.** Repeat this for each pool in the group:

```shell
aspen migrate-pool es-content-1 <device set>
```

## Do not forget Aspen's own pools

Aspen creates two pools for itself at the start: `aspen-bootstrap`, with the system's own records, and
`aspen-initial-storage-pool-metadata`, which tracks what is in your pools. Everything depends on them, and both begin on
a single drive. **Add drives on other hosts to the `bootstrap` device set early**, so that losing that drive does not
cost you the system. When you move to new hardware, move these pools as well.

Aspen calls the second kind *metadata pools*. They are not the pools for the plugin's metadata, which are ordinary ones
made with `create-pool`, as above.

More: [metadata pools](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md#metadata-pools)

## Where to go next

- [Aspen's operation guide](https://github.com/aspen-ddp/aspen/blob/main/docs/Operation.md): running hosts, replacing
  failed drives, moving data and monitoring.
- [Aspen's usage guide](https://github.com/aspen-ddp/aspen/blob/main/docs/UsageGuide.md): a short introduction to how
  Aspen works, then how to build applications on it.
- [Keeping the whole cluster in Aspen](../README.md#keeping-the-whole-cluster-in-aspen): storing the cluster state there
  too.
- [The design document](Design.md): how the plugin works, and its other settings.
