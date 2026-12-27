## Project Overview

lucene-aspen-elasticsearch is an Elasticsearch plugin, written in Scala 3, that stores each shard's Lucene index and
translog in Aspen through lucene-aspen (`../lucene-aspen`): an `AspenDirectory` per shard, search replicas reading the
primary's index in place, and a translog over lucene-aspen's `AspenLog` that keeps no local files. It is the
Elasticsearch counterpart of `../lucene-aspen-opensearch`, which is the reference for behaviour and tests.
`docs/Design.md` describes the design as implemented, and marks what is still planned.
`docs/ElasticsearchForkDesign.md` is the reviewer's guide to the changes on the Elasticsearch fork. The dated specs and
plans in `docs/superpowers/` record how each part was decided. `Todo.txt` lists the remaining stages and gaps, in order.

**Keep `docs/Design.md` and `docs/ElasticsearchForkDesign.md` current.** Every important design decision, and every
change that affects what they describe (how Elasticsearch's engine, translog, store, shard roles and recovery map onto
lucene-aspen, settings and defaults, trade-offs, packaging, operational requirements, and each fork change: its
problem, the change, why this way, compatibility), updates them in the same change. A part that is designed but not
yet built is marked as planned; mark it implemented when it lands.

## lucene-aspen
- lucene-aspen is a library here, consumed like any other: `sbt publishLocal` in `../lucene-aspen` publishes it.
  **Rerun it after every lucene-aspen change**, or this repository keeps building against the old jars
- lucene-aspen stays agnostic of its users. Nothing Elasticsearch-specific goes there, in code or docs. When this
  project needs something from it, make the change there as a general library feature, following its `CLAUDE.md` (its
  tests, its `docs/Design.md`), publish it locally, then use it here. Each `Todo.txt` item lists what it needs from
  lucene-aspen
- Read lucene-aspen's `CLAUDE.md` and `docs/Design.md` before relying on its behaviour: the writer fence and its lock
  tokens, leases and their timing, the reader modes, NRT publishing and `AspenLog`'s rules (one instance per name, a
  broken log is reopened, the record size limit)
- lucene-aspen builds against Lucene 10.6.1; the plugin runs it on the fork's Lucene (10.5.2 until Elasticsearch main
  moves to 10.6), which lucene-aspen supports and tests (`sbt -Dlucene.test.version=10.5.2 test` there): see
  `docs/Design.md`, "Constraints". The plugin zip never carries Lucene
- Aspen (`../aspen`) is lucene-aspen's dependency; its rules apply to anything here that uses Aspen directly. Do not put
  code in a package under `io.github.aspen_ddp.aspen`

## Elasticsearch
- Targets a fork of Elasticsearch checked out at `../elasticsearch`. **All Elasticsearch changes go on its branch
  `lucene-on-aspen`**, kept rebasable on upstream main. The plugin builds against that branch's 9.7.0-SNAPSHOT jars:
  run `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew publishToMavenLocal localDistro` there after every
  Elasticsearch change, as `sbt publishLocal` is run for lucene-aspen. The tests also need that local distribution: they
  load Elasticsearch's native libraries from it (`build.sbt`, `nativeLibsPath`)
- Commits on the fork follow its `AGENTS.md`: summary lines of at most 50 characters, and no AI attribution trailer
- No work-arounds for internals Elasticsearch keeps from plugins (no reflection, no copied server code): change the
  fork instead. Each change generalises an extension point Elasticsearch already has where one exists (most of what
  this plugin needs, Elasticsearch already maintains for its stateless mode), behaves exactly as before for indices
  that do not use it, and meets Elasticsearch's contribution standards (spotless, javadoc on new API, tests in its own
  suites, its `AGENTS.md`), so it can be proposed upstream as is
- **Never copy code from `../elasticsearch/x-pack/`**: it is under the Elastic License 2.0 only. `x-pack/plugin/stateless`
  is the reference for how Elasticsearch's hooks are meant to be used; read it, do not copy it. This plugin is LGPL-2.1
- `InternalEngine`, `Translog`, `IndexShard`, `PeerRecoveryTargetService` and `ShardRouting.Role` are the reference for
  engine, translog, recovery and replica behaviour; Elasticsearch's `InternalEngineTests`, `IndexShardTests` and
  `ShardRoutingRoleIT` for what to test
- The plugin zip carries this project's jars, lucene-aspen, Aspen and their dependencies, never Elasticsearch's or
  Lucene's. Elasticsearch refuses a plugin that duplicates classes on its own classpath (jar hell): shade clashing
  packages. Its `elasticsearch.version` must equal the running build's release version (`9.7.0`, without
  `-SNAPSHOT`): `build.sbt` derives it from `elasticsearchVersion`, so change the version there only
- Entitlements: every entitlement in `src/main/resources/entitlement-policy.yaml` has its reason written beside it. Add
  one only for a need observed (a `NotEntitledException`) or a library's documented requirement, never speculatively

## Building and Testing
- `sbt test`, or `sbt 'testOnly *TestName -- -z "test substring"'` for one test, against an in-memory Aspen system
  (Aspen's test fixtures, as lucene-aspen's tests use them). Elasticsearch's own test bases (`ESTestCase` and its
  subclasses) need its randomized runner, which these tests leave out: `TestCluster` starts `MockNode`s itself
- `sbt pluginZip` builds `target/lucene-aspen-elasticsearch-<version>.zip`; `scripts/check-plugin-loads.sh
  ../elasticsearch` installs it into a copy of the fork's local distribution, starts a node with entitlements enforced
  and checks the plugin loads without jar hell or entitlement errors. Rerun both after any dependency bump (a new clash
  needs a shade rule: see `build.sbt`)
- `scripts/check-plugin-aspen.sh ../elasticsearch ../aspen` runs two nodes against a real one-host Aspen system
  (bootstrapped from the Aspen checkout, whose `./aspen` launcher needs `sbt compile` there): create, index, search,
  a one-shard index with a search replica (both nodes find every document), snapshot, restore, restart, delete; it
  fails on entitlement errors. Rerun it after a change to the store, the entitlements or the bundled Netty
- `scripts/check-plugin-cluster-state.sh ../elasticsearch ../aspen` does the same for a cluster that keeps its state in
  Aspen, with security on: it kills every node under load, deletes their disks and checks that new nodes bring the
  cluster back. Rerun it after a change to that mode. Both source `scripts/check-lib.sh`
- Publish steps: `sbt publishLocal` in `../aspen` and `../lucene-aspen`; in `../elasticsearch` (branch
  `lucene-on-aspen`) `JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 ./gradlew publishToMavenLocal localDistro`; after a
  change to its test framework only, `./gradlew :test:framework:publishToMavenLocal` is enough

## Development Rules
- Prefer Scala 3 "quiet mode" syntax. Braces should still be used when they clearly enhance readability
- Prefer indented if/then/else syntax. Avoid single lines e.g. "if a == 1 then value" unless it enhances readability
- Code under `io.github.aspen_ddp.lucene.elasticsearch`
- Crash-only: there is no clean shutdown process. Anything released on close must also expire on its own. A shard must
  never need a local file to recover
