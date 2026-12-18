# The Elasticsearch fork: a reviewer's guide

This guide is for developers reviewing the changes to Elasticsearch that lucene-aspen-elasticsearch depends on. It
explains what each change does, why Elasticsearch needed it, and why it was built the way it was, including the
choices that are not obvious from the code and the trade-offs they involve.

- **The fork:** branch `lucene-on-aspen` of the checkout at `../elasticsearch`, on upstream `elastic/elasticsearch`
  main (9.7.0-SNAPSHOT). It is local until pushed to a public fork.
- **The whole changeset:** `git log main..lucene-on-aspen` in that checkout.
- **How the plugin uses it:** [Design.md](Design.md), whose "Elasticsearch fork" section is the short reference kept
  current with the code. This guide is the long form for reviewers.

Every commit message on the branch is written to stand on its own: it states the problem, the change, what stays the
same for everything else, and what the tests cover.

**Status:** one change is implemented (section 4); the others are planned, in the stages of
`docs/superpowers/specs/2026-12-17-lucene-aspen-elasticsearch-design.md`. Each stage adds its sections here as it
builds them.

## Contents

1. [Background: what the plugin needs from Elasticsearch](#1-background-what-the-plugin-needs-from-elasticsearch)
2. [Principles every change follows](#2-principles-every-change-follows)
3. [Map of the changeset](#3-map-of-the-changeset)
4. [MockNode without ESTestCase](#4-mocknode-without-estestcase)
5. [New public API at a glance](#5-new-public-api-at-a-glance)
6. [Compatibility](#6-compatibility)
7. [Reviewing tips](#7-reviewing-tips)

## 1. Background: what the plugin needs from Elasticsearch

The plugin stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen), a distributed
transactional object store, through [lucene-aspen](https://github.com/aspen-ddp/lucene-aspen). lucene-aspen gives every
index one fenced writer, any number of readers on any hosts that see each refresh of that writer, and a durable, fenced
operation log. With it, a shard's data exists once, in Aspen, and every copy of the shard opens that one index in
place.

Elasticsearch already has most of what that needs, built for its stateless mode: shard roles that keep search-only
replicas out of the write path, refresh notifications to them, copy-free recovery and primary relocation driven by a
plugin's actions, per-index choice of the allocator for existing shards, and directories that report a local size
apart from their data-set size. Those hooks are open to any plugin. What they assume, and this fork generalises:

1. **Roles are cluster-wide.** One plugin's strategy gives every index, system indices included, the same roles, so a
   plugin cannot keep one index in Aspen and the rest local.
2. **A stateless primary does not search.** Copy-free primary relocation is chosen for a primary that is not
   searchable, so a plugin cannot keep a searchable primary and relocate it without copying.
3. **The translog is local files.** `InternalEngine` writes the concrete, file-based `Translog`, and shard-level code
   reads and creates translog files outside the engine. Stateless keeps local scratch files and replicates them; a
   store that must never need a local file to recover, and must not write every operation twice, needs the translog
   to be pluggable.
4. **A few checks name stateless.** An assertion accepts an in-sync reset only for the allocator named `stateless`;
   realtime term vectors on search replicas are routed to the primary only in stateless mode.

Nothing in the fork mentions Aspen. Any store that can give several nodes one fenced index could use the same
extension points.

## 2. Principles every change follows

- **Opt-in, and identical behaviour otherwise.** Every behavioural change is keyed on something only a plugin turns on
  (a plugin's translog provider, its per-index role choice, a per-index declaration), and the tests check the old path
  next to the new one.
- **Generalise what exists.** Where Elasticsearch already has a hook for stateless, the change widens it rather than
  adding a parallel one. This keeps the diff small and makes it read as Elasticsearch's own code.
- **Refuse what is not defined.** Combinations whose meaning was not worked out fail clearly, at index creation where
  possible, rather than half-working.
- **Upstream standards.** Javadoc on new API (Elasticsearch has no experimental-API annotation, so the javadoc says
  the API may change), spotless formatting, tests in Elasticsearch's own suites, transport-version gating for any wire
  change, and the commit conventions of its `AGENTS.md`.

## 3. Map of the changeset

| Area | Status | Main classes |
|---|---|---|
| [MockNode without ESTestCase](#4-mocknode-without-estestcase) | implemented (`Let MockNode start without ESTestCase`) | `MockNode` (test framework) |
| Translog provider | planned, stage 1 | `EnginePlugin`, `EngineConfig`, `InternalEngine`, `Translog`, `Store`, `IndexShard`, `StoreRecovery`, `RecoveryTarget`, `ReadOnlyEngine`, `NoOpEngine`, `IndicesService` |
| Generalised stateless-only checks | planned, stages 2 and 3 | `IndexMetadataUpdater`, `TransportTermVectorsAction`, `TransportShardMultiTermsVectorAction`, `Engine` |
| Per-index shard roles | planned, stage 3 | `ShardRoutingRoleStrategy`, `IndexRoutingTable`, `RoutingTable` |
| Copy-free relocation of a searchable primary | planned, stage 3 | `PeerRecoveryTargetService` |
| Search replicas kept serving during primary loss | planned, stage 3, conditional | `RoutingNodes` |
| Non-blocking engine reset | planned, stage 3, probably unneeded | `IndexShard` |

## 4. MockNode without ESTestCase

**Commit:** `Let MockNode start without ESTestCase` (test framework only).

### The problem

The plugin is written in Scala and tested with ScalaTest, outside Elasticsearch's randomized runner: with the runner
on the classpath, Elasticsearch's `Randomness` fails on every thread an in-process node starts. Its tests start nodes
with the test framework's `MockNode`, as Elasticsearch's own tests do. `MockNode` always computed a default transport
port range with `ESTestCase.getPortRange()`, even when the settings set `transport.port`, which then overrode it.
Calling it loads `ESTestCase`, whose static initialization expects the randomized runner and Lucene's test framework,
so `MockNode` could not be constructed outside `ESTestCase` at all.

### The change

`MockNode` asks for the default range only when the settings give no transport port.

### Why it is built this way

- **The smallest change that removes the dependency.** The alternatives were copying `MockNode`'s private service
  provider into the plugin's tests, or reaching it by reflection; both tie the plugin to internals that change, which
  the project does not do.
- **No behaviour change.** The resulting settings are the same in every case: a set port overrode the default before,
  and still does. `ESTestCase` subclasses, which always have it loaded, see no difference.

### Tests

`MockNodeTests` checks both cases: a node whose settings set `transport.port` keeps it, and a node with none gets the
test port range. That `ESTestCase` stays unloaded can only be seen from outside `ESTestCase`: this project's
`TestCluster`, which starts its nodes this way, is that check.

## 5. New public API at a glance

None yet. Each stage adds its rows here.

## 6. Compatibility

For clusters that do not use these extension points, nothing changes. The one change so far is in the test framework
and keeps every existing test's settings identical.

## 7. Reviewing tips

- **Read in commit order.** Each commit is one coherent change with its tests.
- **Look for the key.** Almost every change outside new types is a branch on something only a plugin enables; the
  `else` side is the code that was there before.
- **The plugin side.** To see the extension points in use, read this repository's code, described in
  [Design.md](Design.md). `x-pack/plugin/stateless` in the fork's checkout shows how Elastic uses the hooks this fork
  generalises.
