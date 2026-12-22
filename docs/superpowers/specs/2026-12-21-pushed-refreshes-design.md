# Pushed refreshes to search replicas (`Todo.txt` item 1)

**Status:** implemented (commits 0bcb604..458d25e). Where this spec and the code differed, the spec was corrected to
the code; `docs/Design.md` ("Pushed refreshes") describes it as built.

## Intent

A search replica of an Aspen index learns of new data by polling. `AspenSearchEngine.refreshNeeded` is always true, so
each scheduled refresh (5 s by default) runs lucene-aspen's `AspenNrtReaderManager.maybeRefreshBlocking`, which lists
the shard's file table (O(files)) and reads the checkpoint object, even when nothing changed. That puts a steady load on
Aspen of shards × replicas / interval, and a replica lags its primary by up to two intervals: the primary's refresh,
then the replica's next poll.

Elasticsearch's stateless search shards never poll: the indexing shard notifies them of each new commit. This item does
the same here. After each publish that moves the point forward, the primary tells its search copies, which refresh on
that message. A slow fallback poll covers a lost message.

## Goals, non-goals, anti-goals

- Goal: a replica that is being searched shows a published point about one network round trip after the primary's
  refresh returns. Today it can take up to one refresh interval.
- Goal: a replica with nothing new to show reads nothing from Aspen between fallback polls (30 s by default), searched
  or not.
- Goal: a search-idle replica reads nothing from Aspen when it is told of a new point. Its next search refreshes it, as
  Elasticsearch's search-idle does today. (Within Elasticsearch's own limits, see "Known limits": an inactive shard,
  or one of an index with an explicit `index.refresh_interval`, refreshes on schedule even when search-idle.)
- Non-goal: **group-wide idling** (a primary with search copies skipping its scheduled refreshes while no copy is
  searched, a waking replica asking it to refresh). The user chose to make it a follow-up item; this design leaves room
  for it.
- Non-goal: batching the notifications of many shards bound for one node into one message.
- Non-goal: changing explicit refreshes and `refresh=wait_for`. They keep sending Elasticsearch's
  `indices:admin/refresh/unpromotable` and waiting for the replicas' replies.
- Anti-goal: a lost or failed notification failing a shard, or leaving a replica behind for longer than the fallback
  interval.
- Anti-goal: notifications slowing the primary's refresh. The refresh never waits on the network.

## Constraints

- No fork change, no reflection, no copied server code, nothing copied from `x-pack/` (`CLAUDE.md`). Stateless's commit
  notification is a reference for the shape only.
- Crash-only: nothing must be released on close. A notification in flight when either end dies is simply lost, and
  the fallback poll covers it.
- Indices that are not Aspen indices are untouched.
- The action is named in `internal:` (`internal:aspen/published`), not `indices:`: the system context it runs in is
  granted `internal:*` under Elasticsearch security, and its request is not an `IndicesRequest` (see "The message").
- Nothing is needed from lucene-aspen. The primary reads the published `SegmentInfos` version in the publisher's
  user-data callback, and the replica reads its shown reader's `DirectoryReader.getVersion()`.

## Approaches

1. **Send Elasticsearch's unpromotable refresh** (`UnpromotableShardRefreshRequest` sent straight to the
   `indices:admin/refresh/unpromotable[u]` handler). It reuses Elasticsearch's receiving side, but depends on an
   internal handler name and a request that is not plugin API. Its broadcast base also fails the replica on error
   unless the sender opts out.
2. **The plugin's own action (chosen by the user).** A small transport action the plugin registers and owns, as
   stateless owns its commit notification. The plugin sets the semantics: fire-and-forget, never failing a shard, and
   the replica deciding what to do with it (ignoring a duplicate, deferring while search-idle).
3. **A fork change** making Elasticsearch fan out unpromotable refreshes after scheduled refreshes. This is hard to
   justify upstream, since stateless doesn't need it.

## Design

### The message

A new action `TransportAspenPublishedAction`, named `internal:aspen/published` (its node-level handler
`internal:aspen/published[n]`). Its request carries the `ShardId`, the primary term, and the `SegmentInfos` version of
the published point. It is registered through `AspenPlugin.getActions`. The name is in `internal:`, as are
Elasticsearch's own node-internal actions that this plugin handles (`internal:index/data/read/eds`,
`internal:index/shard/recovery/...`): under Elasticsearch security the system context's privileges cover
`internal:*`, and an `indices:` action whose request is not an `IndicesRequest` may be refused, every announcement then
failing silently.

On the primary's node, the action looks up the shard's routing table in the applied cluster state and sends a
node-level request to each node holding an assigned search copy (`assignedUnpromotableShards`, started or
initializing; that list already holds a relocating search copy's target, so nothing is added for relocations), each
with a 10 s transport timeout. The replies are empty. The local action responds once every node send has ended (a
reply, a failure or the timeout), at once with no such node, so the announcer's one-in-flight coalescing holds: a slow
or hung replica delays the shard's next announcement by at most the timeout. Failures are logged at debug and never
fail a shard.

### Primary side (`AspenPrimaryEngine`)

- After each publish that succeeds and published a point, the engine calls an `announce(term, version)` callback.
  `AspenNrtPublisher.publish()` returns nothing and publishes only when the writer's reader changed, so the engine
  learns of a published point from the user-data callback, which runs once per point inside the publish, before its
  record is written. The callback records the point's version and term; the engine announces after the publish
  returns (the record committed), and only if the callback ran during that call. Both publishing calls announce: the
  publisher's construction (the first point) and `publisher.publish()`. A failed publish keeps the publisher's old
  reader, so its retry opens a changed reader again and re-publishes, running the callback: the retry announces. `AspenEngineFactory` builds it from the plugin's `NodeClient`
  and cluster service; tests stub it. It is only called when `hasSearchCopy()` is true, so a primary without replicas
  sends nothing.
- `version` is the `SegmentInfos.getVersion()` of the point just published, captured in the existing user-data
  callback, which receives the infos. `term` is the term written into the point's user data.
- The send is asynchronous (`client.execute` with a logging listener), in a stashed system thread context: the
  node's own, not that of whatever request the publishing thread carries (a user's refresh). The refresh never waits
  on it.
- Coalescing per engine: at most one announcement in flight. One that arrives while another is in flight replaces any
  waiting one, and is sent when the first completes. A burst of `wait_for` refreshes then costs two messages, not one
  per refresh. This is my call.
- Publishing is unchanged otherwise: a retried publish announces when it succeeds, and a fenced one announces nothing.

### Replica side (`AspenSearchEngine` and the node-level handler)

- The handler finds the shard (`indicesService.indexService(...).getShardOrNull`). A missing shard, or an engine that
  is not an `AspenSearchEngine` (a primary relocation target still recovering), is answered OK and ignored: a shard
  still being created opens the newest point when it starts.
- The handler runs on the refresh pool. It calls `engine.announced(term, version)`, which records the announcement
  and answers whether it is unshown; for an unshown one, it then calls `engine.refreshForAnnouncement()` if the shard
  is searched, or `shard.scheduledRefresh` if it is search-idle (`shard.isSearchIdle`); once that completes (on
  response or failure), if the shard has no refresh pending (`shard.hasRefreshPending`) and the announcement is still
  unshown (`engine.announcementUnshown`), it calls `engine.refreshForAnnouncement()` (see "Known limits").
- `announced` records the newest announcement: the highest term, then the highest version within that term. It then
  compares the announcement with the shown point:
  - **Already shown:** the shown point's term is higher, or its term is equal and its reader's version is at least the
    announced one. Nothing to do. It does not absorb Elasticsearch's own unpromotable refresh on explicit and
    `wait_for` refreshes: the announcement goes out during the primary's refresh, before that unpromotable refresh, so
    it usually arrives first and the replica polls on it, then polls again for the unpromotable refresh (which always
    polls). Such a refresh typically costs a replica two polls, not one.
  - **Not shown, replica searched:** `refreshForAnnouncement` queues a blocking refresh on the refresh pool, as `refreshForListeners` does and
    sharing its guard (`listenersRefreshQueued`, cleared as any refresh begins): at most one is queued per shard, and
    an announcement finding one queued that has not begun is covered by it. Blocking, not `maybeRefresh`: a poll in
    flight may have read Aspen before the primary published, and a non-blocking refresh would be skipped behind it,
    leaving the replica behind until the next scheduled refresh. (Builder check; my call.)
  - **Not shown, replica search-idle:** the handler runs Elasticsearch's own scheduled refresh, at once.
    `refreshNeeded` is now true, so the shard, search-idle, skips the refresh and records a pending one
    (`setRefreshPending`, private, reached only this way): no Aspen read. Its next search then waits for a refresh
    (`ensureShardSearchActive`), which polls. Recording it at once, not at the next scheduled refresh, matters: a
    search arriving in between would otherwise find nothing pending and read the older point. Today's cluster test
    "Review Focus 4" fails without it.
- `refreshNeeded` becomes true when either:
  - a recorded announcement is not shown yet, or
  - the last poll began at least the fallback interval ago (any poll, failed ones included, so an Aspen
    outage is not polled harder).

  Otherwise it is false, so `IndexShard.scheduledRefresh` skips the engine entirely and nothing reads Aspen.
- A search-idle replica whose fallback interval elapsed is handled by Elasticsearch unchanged: `refreshNeeded` turns
  true, its next scheduled refresh is skipped for idleness and records a pending refresh, and its next search polls.
- Starting state: no announcement recorded; the fallback clock starts as the engine opens, which reads the newest
  point. For the "already shown" test, a shown point with no term counts as not shown.
- Known limits:
  - Every replica goes inactive about 5 minutes after its engine opens. Elasticsearch skips a search-idle shard's
    refresh only while the shard is active (`IndexShard.active`, cleared by `flushOnIdle` once the engine's
    `getLastWriteNanos` is `indices.memory.shard_inactive_time`, 5 min, old, and set again only by indexing
    operations): a replica receives no writes, so its last write is its engine's opening, and once inactive it stays
    so. The search-idle "no Aspen read on a push" therefore holds only in a replica's first 5 minutes. An inactive
    replica refreshes when its scheduled refresh is called, search-idle or not: it polls once per announcement, at
    most once per primary publish. That is still fewer reads than today, where it polls at every scheduled refresh.
    Lifting it (say, keeping replicas active while announcements arrive) belongs with group-wide idling.
  - An explicit `index.refresh_interval` disables Elasticsearch's search-idle skipping
    (`IndexSettings.isExplicitRefresh`), so a search-idle replica of such an index polls on each announcement too.
    Aspen indices default to 5 s without writing the setting, so this applies only to an index that sets it. It also
    belongs with group-wide idling.
  - In both cases (inactive, or an explicit interval) Elasticsearch runs the non-blocking `maybeRefresh`, which skips
    behind a poll in flight that may have read Aspen before the publish; with `refresh_interval: -1` nothing would
    retry. Hence the handler's check after `scheduledRefresh`: no refresh pending and the announcement unshown, it
    queues the blocking `refreshForAnnouncement`.
  - A new replica can miss an announcement published between its engine's opening read of the newest point and the
    engine's install on its shard (the handler finds no search engine yet and ignores it). It catches up at the next
    publish, or at its fallback poll (30 s by default).
- A refresh that keeps its reader behind (`lastRefreshKeptBehind`) leaves the announcement unshown, so
  `refreshNeeded` stays true and the next scheduled refresh retries. A failed poll is the same.
- `addPrimaryTermAndGenerationListener`, `getTranslogLastWriteLocation`, the listener retries and the handed-off
  primary's engine are unchanged. A handed-off primary's engine ignores announcements: its point is frozen until it is
  removed.
- An explicit `refresh` or `maybeRefresh` still always polls (`IndexShard` calls them only when it decided to
  refresh). The fallback clock restarts at every poll begun, whatever started it, failed ones included.

### Setting

`index.aspen.replica_fallback_poll_interval`: index scope, dynamic, default `30s`, minimum `1s`. It is the longest a
replica goes without polling while nothing is announced. It is my call to make it a setting rather than a constant,
because tests need a short value and operators may want to trade Aspen load against the cost of a lost message. In
practice the poll runs at the first scheduled refresh after the interval has passed. With `refresh_interval: -1`
there is no scheduled refresh, so no fallback poll: a replica then shows only pushed and explicit refreshes, which
matches what that setting means on the primary.

### Failure and ordering

- A lost notification (network, node restart, a replica not yet in the applied state) leaves that replica behind by at
  most the fallback interval plus one refresh interval. The next notification also catches it up, since every
  notification makes it poll for the newest point, not for the announced one.
- A notification arrives only after the primary's publish returned, so any poll it starts shows that point or a newer
  one. This is the same argument `addPrimaryTermAndGenerationListener` already relies on.
- The "already shown" test uses (term, version), which only orders points within one writer's history. Its only
  effect is skipping a poll. A primary-term change always increases the term. A same-term writer change (primary
  relocation) flushes before the hand-off, so the new writer continues from a version at least the last published.
  An announcement that is wrongly judged shown is still caught by the fallback poll.

## Tests

- `AspenPrimaryEngineSuite`:
  - with a search copy, each refresh that publishes calls `announce` once with the published point's term and version;
  - a refresh with nothing new announces nothing;
  - without a search copy, nothing is announced;
  - a failed publish announces only when its retry succeeds;
  - coalescing: with the stub holding the first announcement in flight, three more publishes send exactly one more,
    the newest.
- `AspenSearchEngineSuite`:
  - the shown reader's `DirectoryReader.getVersion()` equals the `SegmentInfos` version the primary published (a
    mismatch would make every announcement look unshown);
  - an announcement arriving while a poll is in flight still leads to a poll that shows it;
  - `refreshNeeded` is false after a poll and turns true after the fallback interval, or at an unshown announcement;
  - an announcement for the shown point does nothing (no Aspen read: `beforeAspenRefresh` counts);
  - an unshown one with `searchIdle = false` polls and shows it;
  - with `searchIdle = true` it reads nothing and leaves `refreshNeeded` true;
  - a refresh that kept its reader behind leaves the announcement unshown.
- `AspenReplicaSuite` (a `TestCluster`, `refresh_interval: 1s`, fallback interval `1h`; the search-idle test keeps the
  default 5 s interval instead, since an explicit one disables search-idle skipping, see "Known limits"):
  - a document indexed on the primary becomes searchable on the replica's node without an explicit refresh, so only
    the push can have shown it;
  - with nothing indexed, the replica's engine reads Aspen no more than the fallback allows over several intervals;
  - a search-idle replica (`index.search.idle.after: 1s`) does not poll on a push, and its next search finds the
    document;
  - with notifications dropped (a test hook on the handler) and a short fallback interval, the replica still catches
    up within the fallback interval.
- Existing tests of explicit refresh, `wait_for`, realtime term vectors and relocation keep passing unchanged.
- `scripts/check-plugin-aspen.sh` (store and replica paths): the one-shard index with a search replica finds every
  document on both nodes.

## Docs

- `docs/Design.md`:
  - the comparison table row "replicas see refreshes" (pushed, with the fallback poll);
  - the "Search engine" paragraph (`refreshNeeded`, announcements);
  - the "Primary engine" paragraph (announcing after a publish);
  - settings;
  - the Status line.
- `docs/ElasticsearchForkDesign.md`: unchanged (no fork change).
- `Todo.txt`: item 1 removed, and group-wide idling added as a new item. It covers the primary with search copies
  idling while no copy is searched, and a waking replica asking it to refresh, with its reasoning from this design's
  non-goal.

## Left to the builder

- Where the node-level fan-out lives: a broadcast-by-node shape or one `TransportRequest` per target node through
  `TransportService.sendRequest`, with the handler registered on the plugin's action.
- How the factory reaches the `NodeClient` (the cluster service already arrives through `createComponents`).
- The exact test hook for dropping notifications, and how the replica suite counts Aspen polls.
