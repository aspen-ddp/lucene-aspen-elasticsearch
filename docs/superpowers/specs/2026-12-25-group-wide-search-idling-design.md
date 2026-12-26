# Group-wide search idling (`Todo.txt` item 1)

**Status:** implemented (commits 1c4ff6d to 6f46b6a). `docs/Design.md`, "Group-wide search idling", is current. Where
this spec and the code or Elasticsearch differed, the spec was corrected: `too_many_listeners`, the reads that do not
wait, and the cases of a recovery's wake.

## Intent

An Aspen index with search replicas that is written but not searched still refreshes every interval (5 s by default):
its primary writes small segments, publishes and announces for nobody. It does so because it cannot tell whether its
replicas are searched, and an idle primary would leave a searched replica stale. Separately, a replica more than about
5 minutes old polls Aspen on each announcement even when search-idle. Rarely searched, heavily written indices (logs,
data streams) are Elasticsearch's commonest workload, and without replicas they already idle.

## Goals, non-goals, anti-goals

- Goal: while no copy of a shard is searched, its primary skips scheduled refreshes, as a primary without search
  copies does today.
- Goal: the first search after that waits for the primary to refresh, as on Elasticsearch's own search-idle shards, and
  sees every write acknowledged before that refresh began. (Decided by the user, knowing that this search is slower
  and depends on the primary, on a separated index too.) A search that arrives while the refresh is under way shares
  it, as in Elasticsearch, so may miss a write made in between.
- Goal: a search-idle replica reads nothing from Aspen when a point is announced, however old the replica is.
- Non-goal: indices with an explicit `index.refresh_interval`. Setting it means "refresh on schedule even when idle"
  in Elasticsearch, so their primaries and replicas behave as today.
- Non-goal: refreshes other than scheduled ones. Flushes, realtime gets' internal refreshes, explicit and `wait_for`
  refreshes publish and announce as today.
- Anti-goal: stale results. A lost message, a new replica, a restart or a race may cost extra refreshes, but must
  never leave a replica that keeps being searched behind by more than it can be today (about one refresh interval, or
  the fallback poll's bound for a lost announcement). Reads after a quiet spell have the exceptions listed under
  "Behaviour to document", which come from Elasticsearch's own code.

## Constraints

- No fork change, no reflection, no copied server code, nothing copied from `x-pack/`. Nothing needed from
  lucene-aspen. Indices that are not Aspen indices are untouched.
- Crash-only: all state is in memory, in the two engines, and is safely forgotten with them.
- Scheduled refreshes, refresh-pool threads and transport threads never wait on the network.
- New actions are named in `internal:`, and run in the node's system context, as `internal:aspen/published` does.

## Approaches

1. **The primary asks before it idles (chosen by the user).** It skips refreshes only once every search copy has
   agreed to be held back, each marking itself behind as it agrees. Failures cost extra refreshes. Costs a message type
   and per-copy state on the primary.
2. **Searched replicas report in**, and the primary idles when reports stop. Simpler on the primary, but a lost report
   leaves a searched replica stale and unaware of it, and busy shards carry steady traffic.
3. **Idleness tracked across the replication group in the fork's `IndexShard`.** Tidiest there, but a larger fork
   change to carry and propose, for something the plugin can do.

## Design

### Terms

- A copy **consents** to being held back; the primary records the consent, by the copy's allocation id.
- A replica that has consented is **held**. It stays held until it has woken its primary, whatever else it is told or
  shows meanwhile.

The invariant: *if the primary counts a copy's consent, that copy is held.* The converse need not hold: a held copy
the primary does not count only makes one unneeded wake.

### Primary (`AspenPrimaryEngine`)

`allowSearchIdleOptimization()`, which `IndexShard.scheduledRefresh` calls on each tick that has something to refresh,
answers:

1. true if the shard has no assigned search copy, as today;
2. false, asking nobody, if the index has an explicit refresh interval;
3. true if every assigned search copy in the applied cluster state (`assignedUnpromotableShards`, so relocation targets
   too) has a counted consent;
4. otherwise false, after starting to ask each copy without one, unless an ask to it is in flight or it is not yet due.

Before anything is sent, the ask's action, on the primary's node, checks that the primary's own `IndexShard` is
search-idle, and otherwise counts as a refusal until it could be: the engine cannot see that, and a searched primary
keeps refreshing anyway, so holding its replicas would only slow their next search.

So the tick that asks still refreshes and publishes, and a later one, with consents in, skips. Elasticsearch's other
conditions still apply: the primary itself must be search-idle and active. The method never waits.

An ask ends in a consent, or a refusal carrying how long until that copy could be search-idle (its
`index.search.idle.after` less `searchIdleTime`); it is not asked again before then. A copy searched all the time thus
costs one small message per `index.search.idle.after` (30 s by default), and only while there are writes. A failure or
timeout (10 s) counts as no consent; the copy is asked again at the next tick.

A consent survives publishes: a held replica stays held through them. It is dropped when the copy wakes the primary,
when the copy is no longer in the routing table, and with the engine (so a new or relocated primary starts with none).

A shard missing from the applied cluster state answers false, as today.

### Asking (`internal:aspen/hold_back`)

A node-level request to the copy's node: shard id, allocation id and the asking primary's node id. The replica's
handler, on the refresh pool, refuses unless the allocation id is its shard's, the engine is an `AspenSearchEngine` (not
a handed-off primary's), `isSearchIdle` holds, no non-realtime get came lately ("Non-realtime gets") and **no wake is
under way** (from its start until its reply is applied, retries included). It then marks the engine held and runs
`IndexShard.scheduledRefresh`. The engine being held, `refreshNeeded` is true, so Elasticsearch skips the refresh and
records it pending. It consents only if `hasRefreshPending` then holds, the shard is still search-idle, and no wake has
begun since it marked the engine; otherwise it refuses, and the engine may stay held. The held mark and the wake's state
change under one lock.

A pending refresh, not just the held mark, matters: Elasticsearch's `can_match` phase may skip a shard that seems to
hold nothing matching unless a refresh is pending. (Among range queries it checks only those on dates.)

### A held replica (`AspenSearchEngine`)

- `refreshNeeded` is true while held.
- A poll that begins while the engine is held (an explicit `_refresh`'s, or an announcement's) shows what it finds but
  covers no new location: refresh listeners are given the last location covered before, not the poll's own. So it
  neither completes a search waiting for a wake nor clears Elasticsearch's pending mark; only a poll begun after the
  wake does.
- `maybeRefresh` (the scheduled refresh, and the one a waking search starts) on a held engine wakes the primary first,
  and polls after. It returns at once, completing its listener when the poll is done.
- `refresh` and the term-and-generation listeners only poll, as today: explicit refreshes and realtime gets have
  refreshed the primary. (`too_many_listeners` has not: see "Behaviour to document".)
- Announcements are recorded as today; a search-idle replica records its refresh pending and reads nothing.

### Non-realtime gets

Elasticsearch neither counts a non-realtime get or multi-get on a replica as a search nor makes it wait. Read only that
way, a replica would consent, and record announcements as pending, with nothing ever to consume either: its gets would
stay old without bound. So the engine records when it served the last one (`timeSinceGet`), and while that is within
`index.search.idle.after`:

- `allowSearchIdleOptimization` is false, so the scheduled refresh runs (waking the primary if the replica is held)
  instead of only being recorded pending;
- an ask is refused before the engine is marked held, with the longer of the search's and the get's remaining delay,
  and the final check before consenting includes it.

The first such get after a quiet spell may be old (decided by the user); the replica then catches up within about one
refresh interval. Realtime gets do not count: they are current anyway. Those the primary's translog does not answer do
end on the replica's engine, so the engine tells them apart.

### Waking (`internal:aspen/wake`)

The replica sends its shard id and allocation id to the active primary's node (looked up as `TransportAspenFlushAction`
does), one wake in flight per engine, which later `maybeRefresh` calls join. On the primary's node, on the refresh pool,
for a started primary with an `AspenPrimaryEngine` (otherwise it fails):

1. the copy's consent is dropped, and any ask to it still unanswered is voided: a consent it brings later is ignored;
2. the engine refreshes, blocking;
3. it replies with the primary term and version of its newest published point, or fails if the refresh's point was not
   published (a publish waiting to be retried).

On the reply, the replica stops being held, records the point as an announcement, and polls with a blocking refresh
(a poll already in flight may have read Aspen too early). That completes the waiting searches.

If the wake fails or times out (30 s), the replica stays held and tries again after the engine's `RetryDelay`, until
one succeeds or the engine closes; waiting searches keep waiting, as they do today while Aspen is unreachable. If the
wake succeeds and the poll fails, the point stays unshown, and is polled again as an unshown announcement is today.

### A replica being recovered

Its engine opens on the newest *published* point, which may be hours old if the primary has idled, and its searches
would not wait. So `TransportAspenReplicaRecoveryAction` wakes the primary (no thread held) before it opens the engine,
which then opens on a fresh point. If that fails or takes over 10 s, the recovery goes on, logged at debug, so an
unresponsive primary does not hold a recovery slot; the engine then starts held, and its first tick wakes the primary,
or, if the shard is search-idle by then, records a refresh pending that its next search wakes the primary for. A search
before that tick does not wait, and sees the point the engine opened on.

- A replica of a newly created index may have its wake refused, its primary not started, or not yet so in the state
  applied on the replica's node. It then starts held and makes one unneeded wake: harmless.
- A closed index's replica sends a wake too, refused at once; its engine is not held.
- With an explicit refresh interval no wake is sent: the primary never idles while it has replicas.

### Why the races are safe

- *A consent overtaken by a wake.* A copy consents, is searched and wakes the primary, and the wake arrives first.
  Step 1 voids the ask, so the late consent is not counted.
- *An ask sent during a wake.* It is not voided, but the replica refuses it until the wake's reply is applied: were it
  to consent, the reply would end the hold while the primary counted the consent, leaving the replica stale for good.
  This holds across a relocation too, the wake going to the old primary and the ask coming from the new.
- *Writes during a wake.* The consent is dropped before the refresh, so writes the refresh misses are published by the
  next tick.
- *A search during an ask.* Before the pending mark is recorded it sees the shown point, no staler than today, as the
  primary had not begun to skip; after it, it waits for a wake.
- *A new or replaced copy* has a new allocation id, so no consent: the primary's next tick refreshes, and its recovery
  has woken the primary already. The applied
  cluster state may trail by one application, as for `hasSearchCopy` today.
- *A new primary* has no consents and refreshes on schedule; a replica still held makes one unneeded wake.
- *An older plugin on the replica's node* does not know the ask, which fails: no idling.
- *An older plugin on the primary's node* does not know the wake, and its primary never idles while it has search
  copies: `ActionNotFoundTransportException` ends the hold as a success does, and a recovery's engine then starts not
  held. For this an ask is refused unless it comes from the active primary's node in the state applied on the replica's
  node: a relocation's target could otherwise count a consent whose wake still goes to an older source, ending the hold.

### Replicas stay active

`AspenSearchEngine.getLastWriteNanos` answers the current time, so `IndexShard.flushOnIdle`, its only reader, never
marks a replica inactive, and Elasticsearch's search-idle skip keeps applying. A replica has nothing to flush, so
nothing is lost.

## Behaviour to document

- Aspen indices with search replicas and no explicit `index.refresh_interval` now go search-idle after
  `index.search.idle.after` without a search. The first search then takes a primary refresh, a publish and a poll
  longer, and waits while the primary cannot answer. Setting `index.refresh_interval` explicitly opts out.
- Some reads never wait on a search replica in Elasticsearch, and do not here; they show what the replica last showed.
  `_field_caps` with an index filter, `_terms_enum`, `_validate/query` and ES|QL lookup joins count as searches, so they
  end the idleness and the replica catches up within about one refresh interval. Elasticsearch does not count
  non-realtime get and multi-get as searches, but the plugin does ("Non-realtime gets"): the first after a quiet spell
  may be old, and the replica then catches up within about one refresh interval, provided `index.search.idle.after` is
  no shorter than that. (On a searchable primary they wait.)
- Once `index.max_refresh_listeners` (1000) searches wait on one held replica, Elasticsearch forces a refresh for the
  next (`too_many_listeners`) and runs it at once. On a held replica that polls only, and
  `IndexShard.ensureShardSearchActive` then clears the pending mark: so that search, and every later one until the wake
  succeeds and its point is shown, sees what the replica shows, which may be old. Waking the primary there would block
  the calling thread on the network.
- `docs/Design.md`: "Primary engine", "Pushed refreshes", the "Replicas lag their primary" trade-off and its known
  limits (two are lifted; the explicit-interval one becomes intended), and "Testing". `Todo.txt`: the item removed.
  `docs/ElasticsearchForkDesign.md` is unaffected.

## Tests

- Primary engine suite, with stubbed asks: refreshes until every copy consents, then allows idling; refusals and
  their delay; failure and timeout; a copy added; one ask in flight per copy; explicit interval asks nobody; a wake
  drops the consent and voids an ask in flight; a consent survives a publish; a wake fails if the publish did.
- Search engine suite, with a stubbed wake: held makes `refreshNeeded` true; `maybeRefresh` wakes, then polls, and
  shows the primary's writes; `refresh` does not wake, and completes no waiting search; an ask is refused while a wake
  is under way, and one overtaken by a wake does not consent; one wake in flight; a failed wake retried; close during a
  wake;
  `getLastWriteNanos` stays recent.
- Cluster suites (`index.search.idle.after: 1s`): with one and with two replicas, the primary stops publishing while
  nobody searches, and the next search on a replica finds every write, first time; one searched replica of two keeps
  the primary refreshing; a range query that `can_match` would skip on old data finds the new document; an explicit
  `_refresh` while held, then more writes, then a search; asks dropped: the primary never idles; wakes failing for a
  while: the search waits, then finds the writes; a replica added to an idle group with one, whose first search finds
  every write, and again with its wake failing; the primary relocated from an idle group; a searched primary asks
  nobody; a separated index; an explicit interval keeps refreshing; an inactive replica does not poll on an
  announcement.
- Existing tests that assert a primary with a search copy never idles are changed to the new behaviour.

## Left to the builder

Class and file layout; how the engine reaches the two actions (as `send` and `flushPrimary` do today); locking; how the
published point's term and version are kept for the wake's reply; test hooks for dropping and failing messages.
