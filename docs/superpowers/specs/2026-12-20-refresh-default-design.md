# A 5 s refresh default for Aspen indices (short design)

Todo.txt item 1.

## Intent

An Aspen index refreshes every second by default, and each refresh produces remote segments and a publish to Aspen.
Elasticsearch's stateless mode defaults `index.refresh_interval` to 5 s for the same cost; Aspen indices should get
that default too, without making the setting explicit (an explicit interval stops a primary from going search-idle:
`IndexShard.scheduledRefresh` skips idle refreshes only when `IndexSettings.isExplicitRefresh()` is false).

## Goals, non-goals

- Goal: an Aspen index created without `index.refresh_interval` refreshes every 5 s, and its primary without search
  copies still goes search-idle.
- Goal: the reported default (`GET _settings?include_defaults`) says 5 s.
- Non-goal: the stateless minimum (`RefreshIntervalValidator` refusing 0 < interval < 5 s). Aspen users may still set
  1 s explicitly; the validator stays keyed on `stateless`.
- Non-goal: `index.fast_refresh`, which stays stateless-only.
- Anti-goal: an `IndexSettingProvider` writing `index.refresh_interval` into Aspen indices (it would end search-idle
  primaries).

## Approaches

- **A, picked: any existing-shards allocator but the gateway allocator.** The default function of
  `IndexSettings.INDEX_REFRESH_INTERVAL_SETTING` returns `STATELESS_DEFAULT_REFRESH_INTERVAL` when the index's
  `index.allocation.existing_shards_allocator` is not `GatewayAllocator.ALLOCATOR_NAME` (and fast refresh is off, as
  today). This is the widening fork change 6 made for the in-sync check, keyed the same way. Trade-off: searchable
  snapshot indices (`searchable_snapshot_allocator`) now report a 5 s default too; they are read-only, so their
  behaviour does not change, only the reported default.
- B: a new opt-in index setting declaring a shared store, set by the plugin's settings provider. Exact for other
  indices, but adds a public setting upstream would have to accept. Not picked.
- Plugin-only fallback (explicit setting from a provider): ruled out above.

## Design

- **Fork** (`lucene-on-aspen`): one commit changing the default function in `IndexSettings`, with javadoc/comment
  saying why (stores shared between copies pay per refresh). Tests in `IndexSettingsTests`: default 5 s for a
  non-gateway allocator (a test name, as in change 6), 1 s for the gateway allocator and for an unset allocator, 5 s
  for `stateless` as before, and an explicit value still wins. Spotless, AGENTS.md commit rules. Publish
  (`publishToMavenLocal localDistro`).
- **Plugin**: no code change expected; `AspenStoreSettings` already sets the allocator to `aspen`. A test that an Aspen
  index without an explicit interval reports 5 s and is not explicit, and that its primary without search copies still
  goes search-idle under that default (extending the search-idle suite). Existing tests that waited on the 1 s default
  (replica polls) are adjusted if they slow or flake.
- **Docs**: `docs/ElasticsearchForkDesign.md` gets a new numbered change (problem, change, why this way,
  compatibility: searchable snapshots' reported default), its table row, and its compatibility line;
  `docs/Design.md` states the 5 s default and that replicas, until pushed refreshes (Todo item 2), lag by up to about
  two 5 s intervals instead of two 1 s intervals.

## Left to the builder

Test names and placement within the existing suites; whether any existing plugin test needs an explicit interval to
stay fast.
