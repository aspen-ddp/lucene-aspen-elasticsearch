# Shrink of Aspen indices (short design)

Todo.txt item 1, narrowed to shrink.

## Intent

A shrink makes a new index with fewer primary shards from a write-blocked one, keeping every document. ILM's warm phase
uses it for indices that needed many shards while they were written, then deletes the source. Aspen indices refuse it,
so such a policy stalls. Aspen does not remove the reason to shrink: each shard still costs an engine, a translog,
leases and a search per query.

## Goals, non-goals

- Goal: `_shrink` of an Aspen index, and so ILM's `shrink`, gives a green Aspen index holding every acknowledged
  document, whichever copies of the source are on the node the shrink runs on.
- Goal: it works for separated indices (`index.aspen.primary_searchable: false`), whichever node ILM picks.
- Non-goal: split and clone. They stay refused and move to `Backlog.txt`: replicas scale reads and rollover handles
  growing time series, so split is rarely needed, and ILM's use of clone (force-merging without replicas repeating the
  merge) does not apply, as Aspen replicas never merge.
- Non-goal: a resize between local and Aspen storage, either way.
- Anti-goal: a shrink that succeeds with documents missing.
- Anti-goal: new rules for freeing Aspen objects.

## Approaches

- **A, picked: copy the bytes through Aspen.** Elasticsearch's own path for a store without hard links. One background
  read and write of the index, and twice its space until the source is deleted. No lucene-aspen or fork change.
- B: share chunks by refcount. Saves the copy, but every free in lucene-aspen sets refcounts to 0 today, so deletion
  would have to change for every index, and the fork's `StoreDirectory` would have to forward `copyFrom`. The gain is
  often short-lived: ILM runs `forcemerge` right after `shrink`, which rewrites most of the data.
- C: target files that borrow whole source files. Far fewer updates than B, but deleting an index would wait on its
  borrowers. The one to explore first if cheap clones are ever wanted.

The user picked A, for shrink only.

## Design

All in the plugin.

1. **The directory.** `AspenShardDirectory` implements `NoHardLinksDirectory`, so `StoreRecovery.addIndices` copies into
   it without its hard-link wrapper. The rest is Elasticsearch's recovery from local shards: `addIndexes`, a commit, a
   new history, and an empty translog through `AspenTranslogProvider`.

2. **Refusals.** In `onIndexModule`, for settings with `index.resize.source.uuid`:
   - A split or clone involving Aspen settings is refused. A shrink is told apart by a non-null
     `index.routing.allocation.initial_recovery._id` (a split or clone sets that key to null, so `exists` is not
     enough). Elasticsearch removes both settings together once every target primary has started.
   - A shrink must have `index.aspen.enabled`, the `aspen` store type and the `aspen` allocator, all three. Setting
     providers do not run on a resize, so an Aspen target inherits them; a mix means the request tried to cross stores.
     A request that overrides all three by hand is not detected.
   - A separated target needs at least 1 replica, checked here for the same reason.

3. **A source copy that is a search replica.** Shrink needs one started copy of each source shard on a node, and accepts
   replicas. An Aspen replica answers `acquireLastIndexCommit(flushFirst = true)` with the newest commit it sees and
   flushes nothing, so operations only in the primary's translog would be missing from the target, silently. Instead,
   with `flushFirst`, `AspenSearchEngine`:
   - asks the primary to flush, through a new node-level action, `internal:aspen/flush`, sent to the primary's node. It
     replies with the generation of the primary's last commit after the flush. It fails if that shard is not a started
     primary with an `AspenPrimaryEngine` (a handed-off one, say);
   - waits for a refresh begun after that reply to reach the newest point (`addPrimaryTermAndGenerationListener`), as
     Elasticsearch reads the copy's maximum sequence number from the shown point, not from the commit;
   - reads the newest commit until its generation is at least the one replied and the shown point's maximum sequence
     number is at least the commit's. On a hot node the mirror may show an older commit for a while.

   All of it is bounded by 2 minutes (my call), then fails with an `EngineException` naming what it waited for. The
   shard's recovery then fails and Elasticsearch retries it. It never falls back to an older commit. With `flushFirst`
   false nothing changes. The disk usage API also passes `flushFirst` to replicas, and will now flush the primary.

   The action is the plugin's own because Elasticsearch's shard flush replies without the commit's generation, so the
   replica could not tell whether it sees the flushed commit yet. The primary flushes with `waitIfOngoing`, so a flush
   already running is never taken for this one.

4. **Separated indices.** ILM picks a node without asking `AspenCopiesDecider`, so it may gather the replicas on a
   `search` node, where the target's primary would be refused. The decider now lets a separated index's primary be
   allocated on a `search` node while it is unassigned and recovers from local shards. `canRemain` still says no, so
   once started it moves, copy-free, to a node that takes primaries. With no such node it stays, as any copy that cannot
   move does. Replicas are unaffected.

   *Changed while building:* replicas are affected. With one search node the target's primary never moved: the desired
   balance named that node for the replica, and is not told apart by copy. The decider now also refuses a separated
   index's replica on a `search` node its primary is still on. See docs/Design.md, "Shrink".

## Behaviour to document

- A shrink through the API gets Elasticsearch's default of 1 replica unless the request says otherwise: it does not
  take the source's count. ILM passes the source's.
- A source file merged away during the copy fails the recovery, which is retried: nothing but the primary's deletion
  policy keeps files a replica reads.
- Writes still in flight when the write block is applied are treated as Elasticsearch treats them for any index.

## Tests

In-process, on the in-memory Aspen system:
- Shrink with the source's primaries on the node, 4 shards to 1 and to 2: every document found, deletes and updates
  respected, the target writable once unblocked, and still intact after the source is deleted and the node restarted.
- Shrink where the node holds only replicas, with acknowledged, unflushed writes on the primaries: every document found.
  This test must fail without part 3. The same with a hot node.
- The flush failing or timing out fails the recovery, and a retry succeeds.
- A separated index gathered on a `search` node: the target goes green with its primary on an `index` node.
- A recovery failed midway and retried leaves a correct index.
- Refusals: split, clone, both crossings of stores, a separated target with 0 replicas.
- Decider unit tests for the new exception and its limits.

`scripts/check-plugin-aspen.sh` gains a shrink against a real Aspen system, with entitlements enforced. ILM itself is
x-pack and is not run by the in-process tests; the tests follow its steps (gather with `require._id`, block writes,
shrink, delete the source).

## Docs

`docs/Design.md`: refusals, the ILM section, separated indices, and a short part on shrink. `Todo.txt` item 1 is removed
and `Backlog.txt` gains split and clone with the reasoning above; its item 10 mentions item 1's chunk sharing and is
corrected. `docs/ElasticsearchForkDesign.md` is unchanged, as the fork is.

## Left to the builder

Class and test names, how the engine is given the flush call (as `AspenEngineFactory`'s `send` is), and the poll
interval while waiting.
