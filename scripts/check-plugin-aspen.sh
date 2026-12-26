#!/usr/bin/env bash
# Runs the plugin against a real Aspen system: bootstraps a one-host Aspen system from an Aspen checkout, creates a
# pool for shard indexes, installs the plugin zip into two copies of the fork's local Elasticsearch distribution, starts
# two nodes connected to Aspen (the master, also a data node, and a data node), then:
#   - creates an index.aspen.enabled index of two shards, indexes and searches documents, and checks that no shard
#     path on either node has a local index or translog folder;
#   - creates a one-shard index with one search replica: a search pinned to each node (preference=_only_nodes) finds
#     every document after a refresh, and no local index or translog folder exists; the data node, started with a
#     block cache disk tier (aspen.cache.disk_size), has block files in data/aspen-cache, and the master none;
#   - moves that index's primary to the other node (a reroute move): green, every document on both nodes, writable,
#     and the move, the index's only recovery then, is a peer recovery that copied 0 files and 0 bytes;
#   - separated indexing and search: the master takes only the indexing copies of separated indices (aspen.node.copies:
#     index) and the data node only their search copies (search); an index with index.aspen.primary_searchable false and
#     no replica count goes green with its primary on the master and one replica on the data node, takes a bulk with
#     refresh=wait_for, whose documents a search finds, and has no local index or translog folder; it is then deleted;
#   - hot tier, in this order: the data node (roles data_hot, data_content) is hot by its roles; an index with
#     _tier_preference data_hot allocated to it gets a local mirror of its Aspen shard under its data path
#     (aspen-mirror) holding every file of the shard, whole, and the first node none; moving the index to the first
#     node (data_content, require._name) finds every document and removes the hot node's mirror folder; moving it
#     back mirrors it there again; restarting that node as warm (aspen.node.tier) keeps the index green with every
#     document and deletes the leftover mirror; the hot index is then deleted;
#   - snapshots the first index into a file system repository and restores it under a new name: green, store type
#     aspen, every document, writable; a restore changing its store type is refused, creating nothing;
#   - stops the data node and starts it again: the index green with every document, writable;
#   - deletes the first index and its restore (the replica index is deleted where it is checked) and checks that the
#     master deleted their Aspen indexes (aspen_deletions and the cleaner's log line);
#   - fails on any entitlement failure in either node's log, and records the native libraries the node loaded.
# Everything lives in a scratch directory under $TMPDIR (or /tmp), removed on exit; every process is stopped on exit.
# Usage: scripts/check-plugin-aspen.sh <elasticsearch-checkout> <aspen-checkout>
#   Run "sbt pluginZip" here first, and "sbt compile" in the Aspen checkout (its ./aspen launcher runs the classes)
set -euo pipefail

if [ $# -ne 2 ]; then
  echo "usage: $0 <elasticsearch-checkout> <aspen-checkout>" >&2
  exit 2
fi
here="$(cd "$(dirname "$0")/.." && pwd)"
es="$(cd "$1" && pwd)"
aspen_cli="$(cd "$2" && pwd)/aspen"
[ -x "$aspen_cli" ] || { echo "no $aspen_cli launcher" >&2; exit 2; }
version="$(sed -n 's/^[[:space:]]*version[[:space:]]*:=[[:space:]]*"\([^"]*\)".*/\1/p' "$here/build.sbt" | head -1)"
[ -n "$version" ] || { echo "no version := \"...\" found in $here/build.sbt" >&2; exit 2; }
zip="$here/target/lucene-aspen-elasticsearch-$version.zip"
[ -f "$zip" ] || { echo "no $zip: run sbt pluginZip first" >&2; exit 2; }
# The most recently built local distribution ("./gradlew localDistro" in the checkout)
dist="$(ls -td "$es"/build/distribution/local/elasticsearch-* 2>/dev/null | head -1 || true)"
[ -n "$dist" ] && [ -x "$dist/bin/elasticsearch" ] \
  || { echo "no local distribution in $es: run ./gradlew localDistro there" >&2; exit 2; }

# Fixed ports, apart from check-plugin-loads.sh's and Aspen's defaults (4750-4752), checked free first: an Aspen host
# or a node already on them is someone else's, and is neither stopped nor reused
port=19210         # the master node (also a data node)
transport=19310
port2=19211        # the second node, data only
transport2=19311
aspen_data=47750   # UDP (QUIC)
aspen_http=47751
aspen_transfer=47752
for p in "$port" "$transport" "$port2" "$transport2" "$aspen_http" "$aspen_transfer"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "FAIL: TCP port $p is already in use: stop what listens on it and rerun" >&2
    exit 1
  fi
done
if command -v ss > /dev/null && ss -lunH | awk '{print $4}' | grep -q ":$aspen_data\$"; then
  echo "FAIL: UDP port $aspen_data is already in use: stop what listens on it and rerun" >&2
  exit 1
fi

scratch="$(mktemp -d)"
aspen_pid=""
es_pid=""
es2_pid=""
stop() { # pid of a node's session leader: TERM to its whole process group (launcher, CLI and server JVMs), then KILL
  # after 30 s, whatever state the node is in (it stops slowly, or never, while its shards wait on an Aspen host that
  # is gone); then waits up to 10 s for the group to be gone
  kill -TERM -- "-$1" 2>/dev/null || return 0
  for _ in $(seq 1 30); do kill -0 -- "-$1" 2>/dev/null || return 0; sleep 1; done
  echo "node process group $1 still running 30 s after TERM: killing it" >&2
  kill -KILL -- "-$1" 2>/dev/null || true
  for _ in $(seq 1 10); do kill -0 -- "-$1" 2>/dev/null || return 0; sleep 1; done
  echo "node process group $1 survived KILL" >&2
}
cleanup() {
  # Both nodes at once; wait for that stop only (a bare wait would also wait for the Aspen host, killed below)
  local stopping=""
  if [ -n "$es2_pid" ]; then stop "$es2_pid" & stopping=$!; fi
  if [ -n "$es_pid" ]; then stop "$es_pid"; fi
  if [ -n "$stopping" ]; then wait "$stopping" || true; fi
  # The host was started in its own session: its process group holds the launcher and its JVM. Aspen is crash-only
  if [ -n "$aspen_pid" ]; then kill -9 -- "-$aspen_pid" 2>/dev/null || true; fi
  rm -rf "$scratch"
}
trap cleanup EXIT

log="$scratch/es/logs/check-plugin-aspen.log"
log2="$scratch/es2/logs/check-plugin-aspen.log"
fail() {
  echo "FAIL: $*"
  echo "--- node log (tail)"; tail -40 "$log" 2>/dev/null || tail -40 "$scratch/es.out"
  echo "--- second node log (tail)"; tail -20 "$log2" 2>/dev/null || tail -20 "$scratch/es2.out" 2>/dev/null || true
  echo "--- Aspen host (tail)"; tail -20 "$scratch/aspen-host.out" 2>/dev/null || true
  exit 1
}

# --- The Aspen system: one host, the bootstrap pool replicated 3 ways (2 to read, 3 to write), and a pool for shards
cd "$scratch"
"$aspen_cli" bootstrap "$scratch/aspen-host" aspen-host 127.0.0.1 replication 2 3 3 \
  --data-port "$aspen_data" --http-port "$aspen_http" --store-transfer-port "$aspen_transfer" \
  --output-client-config "$scratch/aspen-client.yaml" > "$scratch/aspen-bootstrap.out" 2>&1 \
  || { cat "$scratch/aspen-bootstrap.out"; fail "aspen bootstrap"; }
setsid "$aspen_cli" host "$scratch/aspen-host" > "$scratch/aspen-host.out" 2>&1 &
aspen_pid=$!
up=0
for _ in $(seq 1 60); do
  if curl -s --max-time 2 -o /dev/null "127.0.0.1:$aspen_http/bootstrap"; then up=1; break; fi
  kill -0 "$aspen_pid" 2>/dev/null || break
  sleep 1
done
[ "$up" -eq 1 ] || fail "the Aspen host did not come up"
"$aspen_cli" create-pool -c "$scratch/aspen-client.yaml" shards Replication 3 2 3 bootstrap > "$scratch/pool.out" 2>&1 \
  || { cat "$scratch/pool.out"; fail "aspen create-pool"; }
pool="$(sed -n 's/.*New Pool Created: \([0-9a-f-]*\).*/\1/p' "$scratch/pool.out" | head -1)"
[ -n "$pool" ] || { cat "$scratch/pool.out"; fail "no pool id in create-pool's output"; }
echo "Aspen system up; shard pool $pool"

# --- The nodes: each its own copy of the distribution, with the client config in its config directory (where
# aspen.client.config must be) and both allocators the pool. The first is the master; both hold shards. path.repo is
# one shared directory, for the snapshot below. Security off (a first start with it on generates certificates and
# passwords), and a 1 GB heap each (Elasticsearch otherwise sizes it from the machine's memory)
cp -r "$dist" "$scratch/es"
"$scratch/es/bin/elasticsearch-plugin" install --batch "file://$zip" > /dev/null
cp "$scratch/aspen-client.yaml" "$scratch/es/config/aspen-client.yaml"
cp -r "$scratch/es" "$scratch/es2"
mkdir -p "$scratch/repo"
# Run in the background (`start_node ... &`): the background shell becomes, through setsid, the leader of a new session
# and process group holding the node's launcher, CLI and server JVMs, so $! is the group that stop() ends
start_node() { # home name http-port transport-port extra-settings...
  local node_home="$1" name="$2" http="$3" tp="$4"
  shift 4
  ES_JAVA_OPTS="-Xms1g -Xmx1g" exec setsid "$node_home/bin/elasticsearch" -Ehttp.port="$http" -Etransport.port="$tp" \
    -Ecluster.name=check-plugin-aspen -Enode.name="$name" -Expack.security.enabled=false \
    -Ediscovery.seed_hosts="127.0.0.1:$transport,127.0.0.1:$transport2" \
    -Ecluster.initial_master_nodes=check-node -Epath.repo="$scratch/repo" \
    -Easpen.client.config=aspen-client.yaml \
    -Easpen.index.metadata_allocator="pool:$pool" -Easpen.index.content_allocator="pool:$pool" "$@"
}
# aspen.node.copies on both nodes matters to the separated index only: every other index's copies go to either node
start_node "$scratch/es" check-node "$port" "$transport" -Easpen.node.copies=index > "$scratch/es.out" 2>&1 &
es_pid=$!
second_tier=() # extra settings for the second node's next start (aspen.node.tier), none: its roles make it hot
start_second() {
  start_node "$scratch/es2" check-node-2 "$port2" "$transport2" -Enode.roles=data_hot,data_content \
    "${second_tier[@]}" -Elogger.io.github.aspen_ddp.lucene.elasticsearch=debug \
    -Easpen.node.copies=search -Easpen.cache.memory_size=64mb -Easpen.cache.disk_size=64mb >> "$scratch/es2.out" 2>&1 &
  es2_pid=$!
}
start_second
h="127.0.0.1:$port"
two_nodes() { # waits until both nodes are in the cluster
  for _ in $(seq 1 120); do
    kill -0 "$es_pid" 2>/dev/null || return 1
    kill -0 "$es2_pid" 2>/dev/null || return 1
    if curl -s --max-time 5 "$h/_cluster/health" | grep -q '"number_of_nodes":2,'; then return 0; fi
    sleep 1
  done
  return 1
}
two_nodes || fail "the two nodes did not form a cluster"
echo "Two nodes up"

json=(-H 'Content-Type: application/json')
green() { # index: waits until it is green
  curl -s --max-time 100 "$h/_cluster/health/$1?wait_for_status=green&timeout=90s" | grep -q '"status":"green"'
}
uuid_of() { curl -s "$h/$1/_settings?filter_path=**.index.uuid" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p'; }
count() { # index: the hit count of a match-all search
  curl -s --max-time 30 "$h/$1/_search?size=0&track_total_hits=true" | sed -n 's/.*"total":{"value":\([0-9]*\),.*/\1/p'
}
no_local_folders() { # uuid: no index or translog folder under the index's shard paths, on either node
  ! find "$scratch/es/data" "$scratch/es2/data" -path "*/indices/$1/*" \( -name index -o -name translog \) | grep -q .
}

curl -s --max-time 120 -XPUT "$h/aspen-check" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"number_of_shards":2}}' > "$scratch/create.out"
grep -q '"acknowledged":true' "$scratch/create.out" || { cat "$scratch/create.out"; fail "index creation"; }
green aspen-check || fail "the index did not go green"
curl -s "$h/aspen-check/_settings?filter_path=**.store.type" | grep -q '"type":"aspen"' || fail "store type is not aspen"
uuid="$(uuid_of aspen-check)"
# Every later check matches on it: an empty one would pass them vacuously
[ -n "$uuid" ] || fail "no index UUID in the index's settings"
curl -s --max-time 60 -XPUT "$h/aspen-check/_doc/1?refresh=true" "${json[@]}" -d '{"msg":"hello aspen"}' \
  | grep -q '"result":"created"' || fail "indexing"
curl -s --max-time 60 "$h/aspen-check/_search?q=msg:aspen" | grep -q '"total":{"value":1,' || fail "search"
docs=20
bulk=""
for i in $(seq 2 $((docs + 1))); do bulk+='{"index":{"_id":"'"$i"'"}}'$'\n''{"msg":"bulk aspen '"$i"'"}'$'\n'; done
curl -s --max-time 60 -XPOST "$h/aspen-check/_bulk?refresh=true" -H 'Content-Type: application/x-ndjson' \
  --data-binary "$bulk" | grep -q '"errors":false' || fail "bulk indexing"
expected=$((docs + 1))
found="$(count aspen-check)"
[ "$found" = "$expected" ] || fail "search found $found documents, not $expected"
curl -s "$h/_cat/shards/aspen-check?h=shard,prirep,state,node" | sort > "$scratch/shards.out"
no_local_folders "$uuid" || fail "a local index or translog folder exists under a shard path"
echo "Indexed and searched $expected documents in index $uuid; no local index or translog folder. Shards:"
sed 's/^/  /' "$scratch/shards.out"

# A search replica opens its primary's Aspen index in place: one shard, one replica, so each node holds a copy; after a
# refresh a search pinned to each node finds every document, and neither node has a local index or translog folder
curl -s --max-time 120 -XPUT "$h/aspen-replicas" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"number_of_shards":1,"number_of_replicas":1}}' \
  > "$scratch/create-replicas.out"
grep -q '"acknowledged":true' "$scratch/create-replicas.out" \
  || { cat "$scratch/create-replicas.out"; fail "creating the index with a replica"; }
green aspen-replicas || fail "the index with a replica did not go green"
rep_uuid="$(uuid_of aspen-replicas)"
[ -n "$rep_uuid" ] || fail "no index UUID in the replica index's settings"
curl -s "$h/_cat/shards/aspen-replicas?h=prirep,state,node" | sort > "$scratch/replica-shards.out"
grep -q '^p STARTED' "$scratch/replica-shards.out" && grep -q '^r STARTED' "$scratch/replica-shards.out" \
  || { cat "$scratch/replica-shards.out"; fail "the primary and the replica are not both started"; }
rbulk=""
for i in $(seq 1 10); do rbulk+='{"index":{"_id":"'"$i"'"}}'$'\n''{"msg":"replica aspen '"$i"'"}'$'\n'; done
curl -s --max-time 60 -XPOST "$h/aspen-replicas/_bulk" -H 'Content-Type: application/x-ndjson' \
  --data-binary "$rbulk" | grep -q '"errors":false' || fail "bulk indexing into the replica index"
curl -s --max-time 60 -XPOST "$h/aspen-replicas/_refresh" | grep -q '"failed":0' || fail "refreshing the replica index"
for n in check-node check-node-2; do
  rfound=""
  for _ in $(seq 1 30); do
    rfound="$(curl -s --max-time 30 "$h/aspen-replicas/_search?size=0&track_total_hits=true&preference=_only_nodes:$n" \
      | sed -n 's/.*"total":{"value":\([0-9]*\),.*/\1/p')"
    [ "$rfound" = "10" ] && break
    sleep 1
  done
  [ "$rfound" = "10" ] || fail "a search on $n found '$rfound' documents of the replica index, not 10"
done
no_local_folders "$rep_uuid" || fail "a local index or translog folder exists under a replica index's shard path"
# The data-only node has a block cache with a disk tier; the first node, without cache settings, has none
tier="$scratch/es2/data/aspen-cache"
[ -d "$tier" ] || fail "the node with aspen.cache.disk_size has no disk tier at $tier"
[ -n "$(find "$tier" -type f -print -quit)" ] || fail "the disk tier at $tier holds no block files"
echo "The disk tier at $tier holds $(find "$tier" -type f | wc -l) files"
[ ! -e "$scratch/es/data/aspen-cache" ] || fail "the node without cache settings has a disk tier"
echo "Index $rep_uuid with a replica: both nodes find all 10 documents after a refresh;" \
  "no local index or translog folder"
sed 's/^/  /' "$scratch/replica-shards.out"

# A primary moves copy-free: the target opens the same Aspen index and takes write.lock from the source in a hand-off.
# Reroute the primary to the other node; the move is done when the primary is on that node, started, with no relocating
# shard. Both nodes then find every document, a write is accepted, and the move's recovery copied no bytes
from_node="$(awk '$1=="p"{print $3}' "$scratch/replica-shards.out")"
case "$from_node" in
  check-node) to_node=check-node-2 ;;
  check-node-2) to_node=check-node ;;
  *) cat "$scratch/replica-shards.out"; fail "no node holds the primary of the replica index" ;;
esac
# A search replica occupies the other node, and a node holds one copy of a shard: drop the replica for the move
curl -s --max-time 60 -XPUT "$h/aspen-replicas/_settings" "${json[@]}" -d '{"index.number_of_replicas":0}' \
  | grep -q '"acknowledged":true' || fail "dropping the replica before the primary move"
green aspen-replicas || fail "the replica index did not go green without its replica"
curl -s --max-time 60 -XPOST "$h/_cluster/reroute" "${json[@]}" \
  -d '{"commands":[{"move":{"index":"aspen-replicas","shard":0,"from_node":"'"$from_node"'",
       "to_node":"'"$to_node"'"}}]}' \
  | grep -q '"acknowledged":true' || fail "rerouting the primary from $from_node to $to_node"
moved=0
for _ in $(seq 1 90); do
  curl -s "$h/_cat/shards/aspen-replicas?h=prirep,state,node" > "$scratch/moved-shards.out"
  if [ "$(tr -s ' ' < "$scratch/moved-shards.out")" = "p STARTED $to_node" ]; then moved=1; break; fi
  sleep 1
done
[ "$moved" -eq 1 ] || { cat "$scratch/moved-shards.out"; fail "the primary did not move from $from_node to $to_node"; }
green aspen-replicas || fail "the index did not go green after the primary's move"
curl -s --max-time 60 -XPUT "$h/aspen-replicas/_doc/after-move?refresh=true" "${json[@]}" \
  -d '{"msg":"after the move"}' \
  | grep -q '"result":"created"' || fail "indexing after the primary's move"
# The primary is the index's only copy now, so the index's one recovery is the move: a peer recovery to the target,
# done, that recovered no file and no byte. Missing or empty output fails, as any other line does
curl -s --max-time 30 \
  "$h/_cat/recovery/aspen-replicas?h=type,stage,target_node,files_recovered,bytes_recovered&bytes=b" \
  > "$scratch/recovery.out" || fail "reading the primary's recovery"
if [ "$(tr -s ' ' < "$scratch/recovery.out" | sed 's/ *$//')" != "peer done $to_node 0 0" ]; then
  cat "$scratch/recovery.out"
  fail "the primary's move is not the one recovery, a peer recovery to $to_node that copied nothing"
fi
# The replica comes back on the node the primary left, and reopens the index in place
curl -s --max-time 60 -XPUT "$h/aspen-replicas/_settings" "${json[@]}" -d '{"index.number_of_replicas":1}' \
  | grep -q '"acknowledged":true' || fail "restoring the replica after the primary move"
green aspen-replicas || fail "the index did not go green with its replica after the primary's move"
for n in check-node check-node-2; do
  rfound=""
  for _ in $(seq 1 30); do
    rfound="$(curl -s --max-time 30 "$h/aspen-replicas/_search?size=0&track_total_hits=true&preference=_only_nodes:$n" \
      | sed -n 's/.*"total":{"value":\([0-9]*\),.*/\1/p')"
    [ "$rfound" = "11" ] && break
    sleep 1
  done
  [ "$rfound" = "11" ] || fail "after the move a search on $n found '$rfound' documents, not 11"
done
no_local_folders "$rep_uuid" || fail "a local index or translog folder exists after the primary's move"
echo "The primary of index $rep_uuid moved from $from_node to $to_node: green, both nodes find all 11 documents," \
  "writable, 0 files and 0 bytes recovered"
curl -s --max-time 60 -XDELETE "$h/aspen-replicas" | grep -q '"acknowledged":true' || fail "deleting the replica index"

# A separated index: its primary only indexes, on the node taking index copies, and its replica (one by default) only
# searches, on the node taking search copies. refresh=wait_for must not wait for a flush, which nothing here causes
curl -s --max-time 120 -XPUT "$h/aspen-separated" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"index.aspen.primary_searchable":false,"number_of_shards":1}}' \
  > "$scratch/create-separated.out"
grep -q '"acknowledged":true' "$scratch/create-separated.out" \
  || { cat "$scratch/create-separated.out"; fail "creating the separated index"; }
green aspen-separated || fail "the separated index did not go green"
sep_uuid="$(uuid_of aspen-separated)"
[ -n "$sep_uuid" ] || fail "no index UUID in the separated index's settings"
curl -s "$h/_cat/shards/aspen-separated?h=prirep,state,node" | tr -s ' ' | sed 's/ *$//' | sort \
  > "$scratch/separated-shards.out"
[ "$(cat "$scratch/separated-shards.out")" = "$(printf 'p STARTED check-node\nr STARTED check-node-2')" ] \
  || { cat "$scratch/separated-shards.out"; fail "the separated index's copies are not each on their kind of node"; }
sbulk=""
for i in $(seq 1 10); do sbulk+='{"index":{"_id":"'"$i"'"}}'$'\n''{"msg":"separated aspen '"$i"'"}'$'\n'; done
curl -s --max-time 60 -XPOST "$h/aspen-separated/_bulk?refresh=wait_for" -H 'Content-Type: application/x-ndjson' \
  --data-binary "$sbulk" | grep -q '"errors":false' || fail "bulk indexing with refresh=wait_for into the separated index"
sfound="$(count aspen-separated)"
[ "$sfound" = "10" ] || fail "a search of the separated index found '$sfound' documents, not 10"
no_local_folders "$sep_uuid" || fail "a local index or translog folder exists under the separated index's shard path"
echo "Separated index $sep_uuid: a wait_for bulk of 10 documents, all found by its search copy; its shards:"
sed 's/^/  /' "$scratch/separated-shards.out"
curl -s --max-time 60 -XDELETE "$h/aspen-separated" | grep -q '"acknowledged":true' \
  || fail "deleting the separated index"

# A shrink, as ILM's, on a node holding only search replicas of the source: its primaries are made on the first node,
# then its replicas on the second (each node holds a copy of every shard, so neither moves), where the target is pinned.
# Nothing flushes the documents before it
curl -s --max-time 120 -XPUT "$h/aspen-shrink" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"number_of_shards":2,"number_of_replicas":0,
       "index.routing.allocation.require._name":"check-node"}}' \
  | grep -q '"acknowledged":true' || fail "creating the index to shrink"
green aspen-shrink || fail "the index to shrink did not go green"
curl -s --max-time 60 -XPUT "$h/aspen-shrink/_settings" "${json[@]}" \
  -d '{"index.routing.allocation.require._name":null,"index.number_of_replicas":1}' \
  | grep -q '"acknowledged":true' || fail "adding replicas to the index to shrink"
green aspen-shrink || fail "the index to shrink did not go green with its replicas"
curl -s "$h/_cat/shards/aspen-shrink?h=prirep,state,node" | tr -s ' ' | sed 's/ *$//' | sort | uniq \
  > "$scratch/shrink-shards.out"
[ "$(cat "$scratch/shrink-shards.out")" = "$(printf 'p STARTED check-node\nr STARTED check-node-2')" ] \
  || { cat "$scratch/shrink-shards.out"; fail "the second node does not hold only replicas of the index to shrink"; }
kbulk=""
for i in $(seq 1 10); do kbulk+='{"index":{"_id":"'"$i"'"}}'$'\n''{"msg":"shrunk aspen '"$i"'"}'$'\n'; done
curl -s --max-time 60 -XPOST "$h/aspen-shrink/_bulk" -H 'Content-Type: application/x-ndjson' --data-binary "$kbulk" \
  | grep -q '"errors":false' || fail "bulk indexing into the index to shrink"
curl -s --max-time 60 -XPUT "$h/aspen-shrink/_settings" "${json[@]}" -d '{"index.blocks.write":true}' \
  | grep -q '"acknowledged":true' || fail "blocking writes to the index to shrink"
curl -s --max-time 120 -XPOST "$h/aspen-shrink/_shrink/aspen-shrunk" "${json[@]}" \
  -d '{"settings":{"index.number_of_shards":1,"index.number_of_replicas":0,
       "index.routing.allocation.require._name":"check-node-2"}}' > "$scratch/shrink.out"
grep -q '"acknowledged":true' "$scratch/shrink.out" || { cat "$scratch/shrink.out"; fail "the shrink"; }
green aspen-shrunk || fail "the shrunk index did not go green"
kfound="$(count aspen-shrunk)"
[ "$kfound" = "10" ] || fail "a search of the shrunk index found '$kfound' documents, not 10"
no_local_folders "$(uuid_of aspen-shrunk)" \
  || fail "a local index or translog folder exists under the shrunk index's shard"
curl -s --max-time 60 -XDELETE "$h/aspen-shrink" | grep -q '"acknowledged":true' || fail "deleting the shrink's source"
kfound="$(count aspen-shrunk)"
[ "$kfound" = "10" ] || fail "with its source deleted, the shrunk index holds '$kfound' documents, not 10"
echo "An index of 2 shards and 10 unflushed documents shrunk to 1 shard from its replicas: green, all 10 found," \
  "its source deleted too"
curl -s --max-time 60 -XDELETE "$h/aspen-shrunk" | grep -q '"acknowledged":true' || fail "deleting the shrunk index"

# Hot tier: the data node's roles make it hot, so a shard of an index preferring data_hot is allocated there and
# mirrored in a folder of its shard path; the first node (default roles, so warm) keeps none. Moving the index to the
# first node (data_content, pinned by name) reopens it there from Aspen, and the hot node's mirror folder goes
curl -s --max-time 120 -XPUT "$h/aspen-hot" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"number_of_shards":1,"number_of_replicas":0,
       "index.routing.allocation.include._tier_preference":"data_hot",
       "index.routing.allocation.require._name":"check-node-2"}}' > "$scratch/create-hot.out"
grep -q '"acknowledged":true' "$scratch/create-hot.out" \
  || { cat "$scratch/create-hot.out"; fail "creating the hot index"; }
green aspen-hot || fail "the hot index did not go green"
hot_uuid="$(uuid_of aspen-hot)"
[ -n "$hot_uuid" ] || fail "no index UUID in the hot index's settings"
[ "$(curl -s "$h/_cat/shards/aspen-hot?h=node" | tr -d ' \n')" = "check-node-2" ] \
  || fail "the hot index's shard is not on the hot node, check-node-2"
hbulk=""
for i in $(seq 1 10); do hbulk+='{"index":{"_id":"'"$i"'"}}'$'\n''{"msg":"hot aspen '"$i"'"}'$'\n'; done
curl -s --max-time 60 -XPOST "$h/aspen-hot/_bulk?refresh=true" -H 'Content-Type: application/x-ndjson' \
  --data-binary "$hbulk" | grep -q '"errors":false' || fail "bulk indexing into the hot index"
hot_mirror="$scratch/es2/data/indices/$hot_uuid/0/aspen-mirror"
# The mirror is complete when it holds every file of the shard, whole. The shard's files by extension (count, bytes and
# each extension's largest file) come from the segment stats; the mirror's files are named by id, apart from its
# manifest and lock (a download in flight has a temporary name). So the mirror must hold exactly one file more than the
# stats count (the commit's segments_N), whose size is the bytes beyond the stats' total, and a file of each
# extension's largest size. A failing download, as an entitlement denial causes, leaves it short and cannot pass
curl -s "$h/aspen-hot/_stats/segments?include_segment_file_sizes=true\
&filter_path=indices.*.primaries.segments.file_sizes" \
  > "$scratch/hot-file-sizes.out"
stats_count="$(grep -o '"count":[0-9]*' "$scratch/hot-file-sizes.out" | cut -d: -f2 | awk '{s+=$1} END{print s+0}')"
stats_bytes="$(grep -o '"size_in_bytes":[0-9]*' "$scratch/hot-file-sizes.out" | cut -d: -f2 \
  | awk '{s+=$1} END{print s+0}')"
[ "$stats_count" -gt 0 ] || { cat "$scratch/hot-file-sizes.out"; fail "the hot index reports no segment files"; }
mirror_sizes() { # the sizes of the mirror's complete files, one per line, sorted
  find "$hot_mirror" -type f -regextype posix-extended \
    -regex '.*/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' -printf '%s\n' 2>/dev/null | sort -n
}
mirror_complete() {
  local sizes count bytes
  sizes="$(mirror_sizes)"
  count="$(grep -c . <<< "$sizes" || true)"
  bytes="$(awk '{s+=$1} END{print s+0}' <<< "$sizes")"
  [ "$count" -eq $((stats_count + 1)) ] || return 1
  [ "$bytes" -gt "$stats_bytes" ] || return 1
  grep -qx "$((bytes - stats_bytes))" <<< "$sizes" || return 1 # the commit's segments_N file
  for max in $(grep -o '"max_size_in_bytes":[0-9]*' "$scratch/hot-file-sizes.out" | cut -d: -f2); do
    grep -qx "$max" <<< "$sizes" || return 1
  done
}
mirrored=0
for _ in $(seq 1 30); do
  if mirror_complete; then mirrored=1; break; fi
  sleep 1
done
[ "$mirrored" -eq 1 ] || { cat "$scratch/hot-file-sizes.out"; mirror_sizes | tr '\n' ' '; \
  fail "the mirror under $hot_mirror is not the shard's $stats_count files plus its commit"; }
! find "$scratch/es/data" -name aspen-mirror | grep -q . || fail "the first node has an aspen-mirror folder"
[ "$(count aspen-hot)" = "10" ] || fail "the hot index does not have its 10 documents"
echo "Hot index $hot_uuid: its shard on check-node-2 is mirrored" \
  "($stats_count files and their commit, $stats_bytes bytes and the commit's);" \
  "the first node has no mirror"
# The move back: data_content on the first node (default roles hold every data tier, so it is eligible). The node
# `data` role is a member of every tier, so the first node would also take the shard on data_hot: both phases pin by
# name
curl -s --max-time 60 -XPUT "$h/aspen-hot/_settings" "${json[@]}" \
  -d '{"index.routing.allocation.include._tier_preference":"data_content",
       "index.routing.allocation.require._name":"check-node"}' \
  | grep -q '"acknowledged":true' || fail "moving the hot index to data_content"
moved=0
for _ in $(seq 1 30); do
  if [ "$(curl -s "$h/_cat/shards/aspen-hot?h=state,node" | tr -s ' ' | sed 's/ *$//')" = "STARTED check-node" ] \
    && [ ! -e "$hot_mirror" ]; then moved=1; break; fi
  sleep 1
done
[ "$moved" -eq 1 ] || { curl -s "$h/_cat/shards/aspen-hot?h=state,node"; \
  ls "$scratch/es2/data/indices/$hot_uuid/0" 2>&1; \
  fail "the hot index did not move to check-node with its mirror folder removed within 30 s"; }
green aspen-hot || fail "the hot index did not go green after its move"
[ "$(count aspen-hot)" = "10" ] || fail "the hot index does not have its 10 documents after the move"
echo "The hot index moved to check-node: 10 documents, and the hot node's mirror folder is gone"
# A node that turns warm deletes the leftover mirrors of its shards (moved into the trash folder under its data path,
# then deleted): pin the index back to the hot node, mirrored there again, then restart that node as a warm one
curl -s --max-time 60 -XPUT "$h/aspen-hot/_settings" "${json[@]}" \
  -d '{"index.routing.allocation.include._tier_preference":"data_hot",
       "index.routing.allocation.require._name":"check-node-2"}' \
  | grep -q '"acknowledged":true' || fail "moving the hot index back to the hot node"
mirrored=0
for _ in $(seq 1 60); do
  if [ -n "$(find "$hot_mirror" -type f -print -quit 2>/dev/null)" ] && green aspen-hot; then mirrored=1; break; fi
  sleep 1
done
[ "$mirrored" -eq 1 ] || fail "the hot index is not mirrored again on the hot node"
stop "$es2_pid"
es2_pid=""
second_tier=(-Easpen.node.tier=warm)
start_second
two_nodes || fail "the data node did not rejoin as a warm node"
green aspen-hot || fail "the hot index did not go green on the node turned warm"
[ "$(count aspen-hot)" = "10" ] || fail "the hot index does not have its 10 documents on the node turned warm"
gone=0
for _ in $(seq 1 30); do
  if [ ! -e "$hot_mirror" ]; then gone=1; break; fi
  sleep 1
done
[ "$gone" -eq 1 ] || fail "the node turned warm kept its leftover mirror $hot_mirror"
echo "The data node restarted as warm: the hot index green, 10 documents, its leftover mirror deleted"
curl -s --max-time 60 -XDELETE "$h/aspen-hot" | grep -q '"acknowledged":true' || fail "deleting the hot index"
second_tier=()

# A snapshot reads the primaries' commits from Aspen through Elasticsearch's own snapshot code
curl -s --max-time 30 -XPUT "$h/_snapshot/check-repo" "${json[@]}" \
  -d '{"type":"fs","settings":{"location":"'"$scratch/repo"'"}}' | grep -q '"acknowledged":true' \
  || fail "registering the snapshot repository"
curl -s --max-time 120 -XPUT "$h/_snapshot/check-repo/snap-1?wait_for_completion=true" "${json[@]}" \
  -d '{"indices":"aspen-check"}' > "$scratch/snapshot.out"
grep -q '"state":"SUCCESS"' "$scratch/snapshot.out" || { cat "$scratch/snapshot.out"; fail "snapshot"; }
grep -q '"failed":0' "$scratch/snapshot.out" || { cat "$scratch/snapshot.out"; fail "snapshot had failed shards"; }
echo "Snapshot of index $uuid succeeded"

# Restoring it under a new name gives a new Aspen index per shard, written by the snapshot recovery through the store's
# AspenDirectory
curl -s --max-time 120 -XPOST "$h/_snapshot/check-repo/snap-1/_restore?wait_for_completion=true" "${json[@]}" \
  -d '{"indices":"aspen-check","rename_pattern":"aspen-check","rename_replacement":"aspen-restored"}' \
  > "$scratch/restore.out"
grep -q '"failed":0' "$scratch/restore.out" || { cat "$scratch/restore.out"; fail "restore"; }
green aspen-restored || fail "the restored index did not go green"
curl -s "$h/aspen-restored/_settings?filter_path=**.store.type" | grep -q '"type":"aspen"' \
  || fail "the restored index's store type is not aspen"
ruuid="$(uuid_of aspen-restored)"
[ -n "$ruuid" ] || fail "no index UUID in the restored index's settings"
found="$(count aspen-restored)"
[ "$found" = "$expected" ] || fail "the restored index has $found documents, not $expected"
no_local_folders "$ruuid" || fail "a local index or translog folder exists under a restored shard path"
curl -s --max-time 60 -XPUT "$h/aspen-restored/_doc/new?refresh=true" "${json[@]}" -d '{"msg":"after restore"}' \
  | grep -q '"result":"created"' || fail "indexing into the restored index"
echo "Restored index $ruuid from the snapshot: $expected documents, and writable"

# A restore changing the store type is refused by the plugin's restore validator, before any index is made
code="$(curl -s -o "$scratch/restore-fs.out" -w '%{http_code}' --max-time 120 \
  -XPOST "$h/_snapshot/check-repo/snap-1/_restore?wait_for_completion=true" "${json[@]}" \
  -d '{"indices":"aspen-check","rename_pattern":"aspen-check","rename_replacement":"aspen-fs",
       "index_settings":{"index.store.type":"fs"}}')"
case "$code" in
  4*|5*) ;;
  *) cat "$scratch/restore-fs.out"; fail "a restore changing the store type was not refused (HTTP $code)" ;;
esac
grep -q 'index.store.type' "$scratch/restore-fs.out" \
  || { cat "$scratch/restore-fs.out"; fail "the store type refusal does not name index.store.type"; }
[ "$(curl -s -o /dev/null -w '%{http_code}' "$h/aspen-fs")" = "404" ] \
  || fail "a refused restore created the index aspen-fs"
echo "A restore changing the store type was refused (HTTP $code), and created nothing"

# A restart of the data node: its shards are placed again at once (on either node), from Aspen alone
stop "$es2_pid"
es2_pid=""
for _ in $(seq 1 60); do
  if curl -s --max-time 5 "$h/_cluster/health" | grep -q '"number_of_nodes":1,'; then break; fi
  sleep 1
done
start_second
two_nodes || fail "the data node did not rejoin after its restart"
green aspen-check || fail "the index did not go green after the data node's restart"
found="$(count aspen-check)"
[ "$found" = "$expected" ] || fail "after the restart the index has $found documents, not $expected"
curl -s --max-time 60 -XPUT "$h/aspen-check/_doc/after-restart?refresh=true" "${json[@]}" -d '{"msg":"restarted"}' \
  | grep -q '"result":"created"' || fail "indexing after the restart"
echo "The data node restarted: index $uuid green with every document, and writable"

# Native libraries, while the node runs: Netty extracts each to its temp directory and loads it from there. The node's
# JVM is the one whose es.path.home is the first node's home (the JDK it runs may be the distribution's or another)
node_jvm="$(pgrep -f "es.path.home=$scratch/es( |\$)" | head -1 || true)"
[ -n "$node_jvm" ] || fail "no JVM found for the first node"
maps="$(grep -o '[^ /]*\.so' "/proc/$node_jvm/maps" 2>/dev/null | sort -u || true)"
for lib in netty_quiche netty_transport_native_epoll zstd-jni; do
  if echo "$maps" | grep -q "$lib"; then echo "native library loaded: $lib"; else echo "native library NOT loaded: $lib"; fi
done

# The master records each deleted index in aspen_deletions (shown by the cluster state API), deletes the shards' Aspen
# indexes, logs so, then removes the entry. A deletion can finish between two polls, so the cleaner's log line seen
# first also counts as the entry having been there
curl -s --max-time 60 -XDELETE "$h/aspen-check,aspen-restored" | grep -q '"acknowledged":true' || fail "index deletion"
# Whether aspen_deletions lists the index (no pipe into grep -q: under pipefail, curl's SIGPIPE would fail a match)
pending() { [[ "$(curl -s "$h/_cluster/state/metadata?filter_path=**.aspen_deletions")" == *"\"$1\""* ]]; }
for u in "$uuid" "$ruuid"; do
  deleted_line="deleted the Aspen indexes of index \[$u\]"
  seen=0
  for _ in $(seq 1 150); do
    if pending "$u"; then seen=1; break; fi
    if grep -q "$deleted_line" "$log"; then seen=2; break; fi
    sleep 0.2
  done
  case "$seen" in
    1) echo "aspen_deletions lists index $u" ;;
    2) echo "aspen_deletions entry of index $u not observed: its deletion finished between two polls" ;;
    *) fail "the deleted index $u never appeared in aspen_deletions" ;;
  esac
  gone=0
  for _ in $(seq 1 60); do
    if ! pending "$u" && grep -q "$deleted_line" "$log"; then gone=1; break; fi
    sleep 1
  done
  [ "$gone" -eq 1 ] || fail "the master did not delete the Aspen indexes of index $u (entry or log line)"
  echo "The master deleted the Aspen indexes of index $u"
done

logs=("$log" "$scratch/es.out" "$log2" "$scratch/es2.out")
if grep -qiE "NotEntitledException|not entitled" "${logs[@]}" 2>/dev/null; then
  grep -hiE -A3 "NotEntitledException|not entitled" "${logs[@]}" 2>/dev/null | head -30
  fail "an entitlement check refused something the plugin did"
fi
if grep -q "Cannot connect to the Aspen system" "${logs[@]}" 2>/dev/null; then fail "a node could not connect to Aspen"; fi
echo "OK: the plugin ran against a real Aspen system"
