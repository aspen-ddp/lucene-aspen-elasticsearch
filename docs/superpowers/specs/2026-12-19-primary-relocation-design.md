# Stage 3, third part: copy-free primary relocation

Date: 2026-12-19. Status: accepted (2026-12-19). Project-sized. Follows `2026-12-17-lucene-aspen-elasticsearch-design.md` (the master
spec: fork change 3, the decisions on fork changes 5 and 6, the plugin's primary relocation handler) and `Todo.txt`
item 3, the last part of stage 3. The second part (`2026-12-18-search-replicas-design.md`) is built.

## Intent

The primary of an Aspen index moves between nodes as its search replicas already do: by handing the shard over and
copying nothing. Its data is in Aspen, so a move needs only `write.lock` and the primary's sequence-number context to
pass from one node to the other. With that, Aspen indices take part in everything Elasticsearch does by moving shards:
rebalancing, allocation exclusion filters, reroute `move`, node replacement and shutdown, and (stage 5) data tiers.
This is parity with lucene-aspen-opensearch, whose relocation is a copy-free hand-off of `write.lock`.

Today `AspenMoveDecider` refuses moving a started Aspen primary, because Elasticsearch would relocate it by peer
recovery: the target would open the same Aspen index as a writer at the same term while the source still writes, and
the copy would be pointless anyway.

## Goals

- A started Aspen primary relocates copy-free: `_recovery` shows 0 bytes and 0 files for it, and the target never
  contacts the source for files or operations.
- Writes pause only for the hand-off itself: the source's final flush, the engine swap, and the target's engine open.
  The pause does not grow with the shard's size.
- No acknowledged write is lost, whether the relocation completes or fails at any point.
- The shard never has two writers. Nothing writes to the Aspen index or its translog without holding `write.lock`.
- Searches keep working on the shard throughout: on the source until it is removed, on the target once started, and
  on the search replicas, which follow whichever copy is primary.
- `AspenMoveDecider`'s primary refusal is lifted, so every kind of move works for Aspen primaries.
- Every other index behaves exactly as today. The fork change is opt-in and behaves as before when unused.

## Non-goals

- Search replicas kept serving while a lost primary is reallocated (master-spec fork change 5). Decided here: dropped,
  the outage accepted and documented. `Backlog.txt` item 1 already records the possible change, its advantages and
  drawbacks. Its first line, "Today (stage 3 accepts this)", stays true.
- A non-blocking engine reset (master-spec fork change 6). Decided here: not needed (see "Aborted hand-offs").
- Handing scroll and point-in-time contexts from the source to the target. They end with the source copy, as on any
  relocation in stock Elasticsearch.
- New failover machinery. A lost primary already comes back at a higher primary term and takes `write.lock` at once
  (stage 2, `AspenLostPrimarySuite`); this spec adds only tests where relocation meets failover.
- Caches, warming and tiers (stages 4 and 5).

## Anti-goals

- Two writers. The target must never open its writer while the source's writer is open, and the source must never
  write after the target took the lock.
- The source reopening a writer whose `write.lock` the target may hold, or waiting for that lock under
  `IndexShard`'s `engineMutex` (it would block shard close and the cluster applier for up to a lease).
- An Aspen primary relocation falling back to peer recovery's file copy.
- A change to lucene-aspen's lock-token scheme. Tokens stay equal to the primary term.

## Constraints

- The standing rules of `CLAUDE.md`: fork changes general and proposable upstream (spotless, checkstyle, javadoc on
  new API, tests in Elasticsearch's own suites, its `AGENTS.md`); never copy x-pack code (ELv2):
  `x-pack/plugin/stateless`'s `TransportStatelessPrimaryRelocationAction`, `StatelessPrimaryRelocationSourceService`
  and `StatelessPrimaryRelocationTargetService` are read as references only; no reflection or copied server code;
  crash-only; lucene-aspen stays agnostic of its users; lines of at most 120 columns in plugin sources and docs.
- lucene-aspen's lock rules (its `docs/Design.md`, "Lock tokens"): a relocation keeps the primary term, so the
  target's takeover is an equal-token one. It succeeds at once when the fence is released and otherwise waits the
  directory's `lockWait` (the node's lease expiry plus a renew interval) for a live holder.
- Elasticsearch's `IndexShard.relocated`: it blocks operations (30-minute timeout), forces pending refreshes, starts
  the hand-off of the primary context, and on the consumer's failure aborts the hand-off and releases the permits.

## Approaches

How `write.lock` passes from source to target. A relocation keeps the primary term, so the target cannot simply
outrank the source by token as a failover does.

- **(A) The source releases, the target takes (chosen).** After blocking operations and flushing, the source swaps
  its engine for an `AspenSearchEngine` through `IndexShard.resetEngine`, closing its `IndexWriter` and releasing
  `write.lock`. The target then opens its writer at the same term and takes the released lock at once. The source
  keeps serving searches until it is removed. It reuses the search engine and Elasticsearch's reset, and needs
  nothing from lucene-aspen.
- **(B) The target steals with a higher token.** Tokens would become (term, relocation count) so the target outranks
  its source, which keeps its writer and is fenced when the target opens. No engine swap, but the token scheme changes
  in both the directory and the translog's `AspenLog` fencing, and a failed hand-off after the steal can never reclaim
  the lock. Rejected: a two-layer change to buy skipping a swap.
- **(C) The primary engine closes its own writer in place**, a "handed-off" mode inside `AspenPrimaryEngine`. No
  swap, but the engine gains a second personality that every operation must respect, duplicating what
  `resetEngine` and the search engine already do. Rejected.

The user chose (A).

## Design

### Fork change: copy-free relocation for a searchable primary

`PeerRecoveryTargetService` sends a primary relocation to `StatelessPrimaryRelocationAction` only when the target
copy is not searchable (`routingEntry().isSearchable() == false && recoveryState.getPrimary()`). An Aspen primary is a
searchable `DEFAULT` copy, so it would be peer-recovered.

The change: the shard's store may declare that every copy of a shard opens one shared store.
`IndexStorePlugin.DirectoryFactory` gains a default method returning false (name left to the builder, for example
`sharesStoreAcrossCopies()`, with javadoc saying what declaring it commits a plugin to: it must handle
`StatelessPrimaryRelocationAction`, and a relocation target finds the source's data already in its store). Where the
recovery is chosen, a primary relocation goes to `StatelessPrimaryRelocationAction` when the copy is not searchable
(as today) **or** its index's directory factory declares a shared store. `IndexService.getDirectoryFactory()` is
package-private, so the declaration reaches `PeerRecoveryTargetService` through what it already holds (for example
`IndexShard`, given it at creation); the builder picks the narrowest route.

- Why the store and not an index-metadata flag: the master spec left both open. Only the plugin that owns the store
  type can turn this on, no user-visible setting or metadata appears, and the declaration lives with the thing that
  makes the copy unnecessary.
- Compatibility: false by default, so every existing store type and stateless mode behave exactly as today. Nothing
  is serialized; no transport version.
- Tests in Elasticsearch's suites: a test plugin whose directory factory declares a shared store and registers a
  handler for the action. Its `DEFAULT` primary's relocation reaches the handler and copies nothing; the same index
  without the declaration relocates by peer recovery as before.
- Documented as a new section of `docs/ElasticsearchForkDesign.md` (problem, change, why this way, compatibility),
  and in the fork guide's change map; "A stateless primary does not search" in its introduction becomes the change's
  motivation.

### Plugin: the relocation handler

A transport action registered for `StatelessPrimaryRelocationAction.TYPE`, plus two transport handlers under plugin
action names: the start request, handled on the source, and the hand-off, handled on the target. The x-pack
classes show where Elasticsearch expects each step; the plugin writes its own.

On the target (`doExecute`, run locally by `PeerRecoveryTargetService`):

1. Take the recovery ref, check the recovery is not cancelled, `prepareForIndexRecovery`.
2. Send the start request to the source node (a child request of the task).
3. The source answers by sending the hand-off back (step 6 below); on receiving it the target runs `preRecovery`,
   applies the retention leases the hand-off carries (`updateRetentionLeasesOnReplica`), moves the recovery state
   through its stages, opens its engine (`openEngineAndSkipTranslogRecovery`), and calls `activateWithPrimaryContext`.
   Opening the engine runs `AspenEngineFactory`'s fence: the target sets its token to the (unchanged) term and takes
   the released lock at once. The source flushed with operations blocked, so the translog holds nothing past the
   commit, and the target's local checkpoint after opening equals the source's, which the hand-off's context gives it
   (step 6; Elasticsearch asserts the two match).
4. The target's reply completes the source's hand-off; `PeerRecoveryTargetService` marks the recovery done and the
   target starts.

On the source (the start request's handler):

5. Find the shard; if it is closed or not relocating to that node, fail (Elasticsearch's `relocated` checks this
   again under its permits). Call `IndexShard.relocated(targetNode, targetAllocationId, consumer, listener)`.
6. In the consumer, with every operation permit held: flush, ensure the newest refresh is published to Aspen (a
   pending publish retry must succeed now, or the hand-off fails before anything is released), then reset the
   engine to an `AspenSearchEngine` (see "The engine swap"), which closes the `IndexWriter` and releases
   `write.lock`, and confirm the release (see "The engine swap"). Then send the hand-off to the target, carrying:
   - the primary context, with the target's checkpoint entry replaced by a copy of the source's own. As handed out by
     `startRelocationHandoff` the target's entry is the initializing one (not in sync, local checkpoint unassigned),
     and nothing else marks it in sync: a peer recovery does that from its own phases, which this hand-off skips.
     Without the copy, `activateWithPrimaryContext`'s local-checkpoint assertion and the tracker's invariant that a
     primary in primary mode is in sync both fail. The copy is right because the target opens exactly the source's
     flushed commit;
   - the retention leases, which `PrimaryContext` does not hold, after the source has replaced the target node's
     peer-recovery retention lease with a clone of its own (`removePeerRecoveryRetentionLease`, then
     `cloneLocalPeerRecoveryRetentionLease`), so the target's copy is retained from the source's position.
   `StatelessPrimaryRelocationSourceService` does the same two steps (read as a reference, not copied). Calls made
   by Claude after the builder check.
7. On the target's success, complete the consumer's listener: Elasticsearch completes the relocation hand-off, takes
   the source out of primary mode and releases the permits. Operations that reach the source afterwards are rerouted
   to the target by Elasticsearch's replication (the source is no longer in primary mode). The source keeps serving
   searches from its search engine until the cluster state removes it.

Search replicas: they read published points from the Aspen index, which the target publishes to from its first
refresh, and Elasticsearch's primary context carries them into the target's replication group, so its refreshes and
`wait_for` notifications reach them. Nothing replica-side changes.

### The engine swap

`IndexShard.resetEngine` calls `prepareForEngineReset` on the current engine (by default it throws), creates a new
engine through the engine factory from a new config, swaps it in, then closes the old one.

- `AspenPrimaryEngine` overrides `prepareForEngineReset` to check what step 6 needs (flushed, nothing left to
  publish) and fail otherwise.
- `AspenEngineFactory` today chooses by `config.isPromotableToPrimary`, which is true for a `DEFAULT` copy. A shard
  being handed off must get an `AspenSearchEngine` instead. The plugin marks the shard as handed off before the reset
  (a per-node record keyed by shard and allocation id, held in memory only: crash-only, since a crashed node's shard
  is gone with it), and the factory gives a marked shard a search engine. The builder decides the record's home; it
  must not leak once the shard closes.
- The search engine runs on the source's writer-mode directory (the directory factory opened it for a primary). It
  never writes; the builder confirms nothing in `AspenSearchEngine` assumes a replica's read-only directory, or makes
  the marked shard's directory refuse writes as a replica's does.
- Closing the old engine closes its `IndexWriter`, releasing `write.lock`. `resetEngine` closes it after the swap and
  before returning, so the release precedes sending the hand-off. `InternalEngine.close` does not flush.
- **The release is confirmed before the hand-off is sent.** `InternalEngine` only logs a failed rollback on close
  ("failed to rollback writer on close"), so a failed release of `write.lock` would pass unnoticed; the target's
  equal-token takeover would then wait the whole `lockWait` under its `engineMutex` and fail, with the source holding
  every permit for tens of seconds. So after the reset the source takes `write.lock` once more through the store's
  directory and closes it at once, as `AspenEngineFactory` does: lucene-aspen lets a directory take over a fence its
  own instance still owns after a failed release, and the close releases it. If that take or release throws, the
  source fails the shard and sends nothing. Plugin-only; nothing from lucene-aspen. (Claude's call after the builder
  check.)

### Aborted hand-offs

A relocation can fail at any step: the target crashes, the relocation is cancelled, the hand-off request fails.

- **Before the swap** (step 5, or step 6 before the reset): nothing was released. `relocated` aborts the hand-off and
  releases the permits; the source keeps its writer and goes on as primary. Elasticsearch fails or retries the
  relocation as it does for any recovery.
- **After the swap**: the source has released `write.lock` and the target may have taken it, may be about to, or may
  never. The source cannot tell which. It **fails the shard** (`failShard`) before it reports the failure to
  `relocated`, so no permit is released to a writable-looking source, and the cluster reallocates the primary
  at a higher term, which takes the lock at once from anyone at the old term (lucene-aspen's token rule), and replays
  the translog. Elasticsearch fails the relocation target with the source (a failed relocating primary takes its
  target down). No acknowledged write is lost: everything acknowledged is in the translog or in the flushed commit.
  The shard's search replicas are unassigned with the failed primary and reopen once the new primary starts, the gap
  documented under `Backlog.txt` item 1.
- Why not reopen a writer on the source, as the master spec and the OpenSearch fork do: the source would take
  `write.lock` at the same term, which waits the directory's `lockWait` (tens of seconds) if the target holds it, and
  `resetEngine` would wait under `engineMutex`, blocking shard close and the cluster applier. That is exactly what
  fork change 6 would have had to fix. Failing the shard costs a few seconds of a failover, only on an aborted
  hand-off after the swap, and needs no fork change. This confirms fork change 6 unneeded: with this and the
  confirmed release (see "The engine swap"), no relocation waits for `write.lock` at an equal term under a mutex.
- **The gap Elasticsearch opens after a successful hand-off.** When the consumer reports success, `relocated`
  checks the relocation once more under the shard's mutex (`verifyRelocatingState`). If the relocation was cancelled
  or the shard is closing meanwhile, Elasticsearch aborts the hand-off, puts the source back in primary mode and
  releases the permits before the plugin's outer listener runs and can fail the shard. Writes queued during the
  hand-off then run on a source whose engine is a search engine. They must get a failure Elasticsearch retries, never
  a permanent one: a handed-off shard's engine rejects every write and no-op with a shard-not-available exception
  (`TransportActions.isShardNotAvailableException`, for example `AlreadyClosedException`, so the replication layer
  retries it on the primary the cluster state then names), and the outer listener fails the shard. A test drives
  this gap and checks a write sent into it is retried, not failed. If that cannot be made retryable for every write
  path (bulk items included) from the plugin, the builder stops and brings it back: the alternative is a fork change
  letting `relocated` fail the shard rather than restore primary mode once a consumer has passed its point of no
  return. (Claude's call after the builder check.)
- Stage 1's review check (an engine reset handing translog sync locations from a broken translog to a new one) does
  not arise: the source's reset goes to a search engine, which has no translog, and an aborted hand-off fails the
  shard instead of resetting back to a writer.

### Allocation

`AspenMoveDecider`'s primary refusal is removed, and with it the decider, which then refuses nothing. Stock deciders
keep their rules: `SnapshotInProgressAllocationDecider` keeps a primary being snapshotted from moving, the throttling
deciders bound concurrent relocations, and the disk threshold decider charges an Aspen shard's local size (stage 2's
`ByteSizeDirectory`, 0 on these nodes). The Design.md sections "Primary relocation", "No primary moves until primary
relocation" and the allocation bullet are rewritten as implemented.

### Failover

Already built (stage 2): a lost primary is placed at once at a higher term and takes `write.lock` from any holder at a
lower term. New tests cover where it meets relocation: the target's node lost right after the relocation completes
(failover from the target, all acknowledged documents present) and the source's node lost mid-relocation (Elasticsearch
fails both; the primary is reallocated at a higher term).

## Testing

In-process cluster suites (`TestCluster`), against the in-memory Aspen system:

- Reroute `move` of an Aspen primary while a client indexes continuously: the move completes, `_recovery` shows 0
  bytes and 0 files, every acknowledged document is found afterwards, the shard's term is unchanged, and the source
  never wrote after the target took the lock.
- The same with search replicas: they find every document after the move, and a `refresh=wait_for` write after it
  returns with the document visible on them.
- Exclusion filter (`cluster.routing.allocation.exclude._name`) moves every Aspen primary off a node; rebalancing
  after a node joins spreads crowded Aspen primaries; node replacement (shutdown API) moves them.
- Searches on the source keep answering during and right after the hand-off.
- Aborted before the swap (target fails before the hand-off): the source stays primary with its writer and keeps
  accepting writes; no term change.
- Aborted after the swap (the target fails opening its engine, or the hand-off reply fails): the source fails the
  shard, the primary is reallocated at a higher term, every acknowledged document is present.
- Closing or deleting the index during a relocation, before and after the swap: no lock left held, no hang.
- The relocation cancelled between the target's success and `relocated`'s final check: the source fails the shard,
  and a write queued during the hand-off is retried and acknowledged, not failed.
- A failed release on the source (lucene-aspen's release hook, leaving the real state of a release that never reached
  Aspen): when the old engine's release fails, `confirmReleased` retakes and releases the lock and the move goes on;
  when `confirmReleased`'s own release fails too, the source fails the shard without sending the hand-off, and the
  target never waits for the lock.
- Failover meets relocation (see "Failover").
- A non-Aspen index on the same cluster still relocates by peer recovery, copying files.

Engine-level (`AspenPrimaryEngineSuite`, `AspenEngineFactory`): `prepareForEngineReset` refuses an unflushed or
unpublished engine; a marked shard's factory returns a search engine; the swap releases `write.lock` so another
directory at the same token takes it at once.

`scripts/check-plugin-aspen.sh` gains a primary move on the real Aspen system (reroute `move`, then all documents
found on both nodes).

The fork's own test (see the fork change) runs in its suites.

## Documents

`docs/Design.md` (relocation, allocation, failures, the limitation of `Backlog.txt` item 1, fork changes 3, 5 and 6
marked implemented, dropped, and not needed), `docs/ElasticsearchForkDesign.md` (the new section and change map),
`Todo.txt` (item 3 done), `README.md` status if it names primary moves.

## Left to the builder

- The fork method's name and the route the declaration takes to `PeerRecoveryTargetService`.
- The plugin's source action name, request and response types, and how the hand-off request carries the primary
  context (`ReplicationTracker.PrimaryContext` is `Writeable`).
- Where the handed-off record lives and how the factory reads it.
- Whether the source's directory refuses writes once handed off.
- Thread pools: Elasticsearch's recovery/generic executors, never the cluster applier or a transport thread for the
  flush, the swap or the engine open.
