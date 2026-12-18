package io.github.aspen_ddp.lucene.elasticsearch

import org.elasticsearch.plugins.Plugin

/** The plugin that stores shards of Aspen indices in Aspen through lucene-aspen. Its parts (the translog, the store,
  * replicas, allocation, caches and tiers) are added stage by stage: see docs/Design.md
  */
class AspenPlugin extends Plugin:
  LinkageCheck.run()
