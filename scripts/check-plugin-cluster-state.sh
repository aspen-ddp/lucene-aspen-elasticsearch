#!/usr/bin/env bash
# Loses every node and disk of a cluster that keeps its state in Aspen (aspen.cluster_state.enabled), on a real one-host
# Aspen system with security on, and checks that new nodes bring it back:
#   - two nodes, both master-eligible, form a cluster without cluster.initial_master_nodes. TLS between nodes uses a
#     throwaway CA and certificate; HTTP is plain, on 127.0.0.1. The built-in superuser gets a new password, then a role,
#     a user with it and an API key of that user are created;
#   - as that user: an index with flushed and unflushed documents, a data stream of Elasticsearch's own logs template;
#     as the superuser: templates, a cluster setting, a script, ILM and SLM policies, a snapshot repository;
#   - an enrich policy runs, and the node that does not hold its index's primary uses it: in an ingest pipeline, in
#     ES|QL and by searching the index;
#   - every index, system indices included, is in Aspen, and neither node has a local index or translog folder;
#   - under load (six writers and an updated counter), kill -9 of both nodes' process groups, and their homes deleted
#     with data, logs apart. Two new nodes, with other names, ports and homes, start with what an operator must have
#     backed up: elasticsearch.yml, the keystore, the certificate and the Aspen client config. The keystore has no
#     password of any user;
#   - the user and the API key log in, the superuser's password works, and the cluster UUID, every index, all of the
#     above and every acknowledged document, by ID, are back. Then documents, an index, a user, a policy run and an SLM
#     snapshot are made;
#   - fails on any entitlement failure or an index outside Aspen in any node's log, and prints this plugin's warnings.
# Prints the times from the kill to a master, to the user's login and to green. Everything lives in a scratch directory
# under $TMPDIR (or /tmp), removed on exit; every process is stopped on exit. Passwords and keys are random, are only in
# files there, and are never printed: a failure names the file of a response that could hold one, and does not show it.
# Usage: scripts/check-plugin-cluster-state.sh <elasticsearch-checkout> <aspen-checkout>
#   Run "sbt pluginZip" here first, and "sbt compile" in the Aspen checkout (its ./aspen launcher runs the classes)
set -euo pipefail

if [ $# -ne 2 ]; then
  echo "usage: $0 <elasticsearch-checkout> <aspen-checkout>" >&2
  exit 2
fi
source "$(dirname "$0")/check-lib.sh"
find_builds "$1" "$2"

# Fixed ports, apart from the other check scripts' and Aspen's defaults. Nodes 1 and 2 are lost; 3 and 4 replace them
http=(0 19220 19221 19222 19223)
transport=(0 19320 19321 19322 19323)
aspen_data=47760   # UDP (QUIC)
aspen_http=47761
aspen_transfer=47762
ports_free "$aspen_data" "${http[@]:1}" "${transport[@]:1}" "$aspen_http" "$aspen_transfer"

umask 077 # the scratch directory holds passwords and keys
scratch="$(mktemp -d)"
group=(0 "" "" "" "") # each node's process group
writers=()
cleanup() {
  local stopping=() i
  touch "$scratch/stop-load" || true # or set -e ends the cleanup here, with everything running
  for i in 1 2 3 4; do
    if [ -n "${group[i]}" ]; then stop "${group[i]}" & stopping+=($!); fi
  done
  if [ ${#stopping[@]} -gt 0 ]; then wait "${stopping[@]}" || true; fi
  if [ ${#writers[@]} -gt 0 ]; then wait "${writers[@]}" 2>/dev/null || true; fi
  stop_aspen
  rm -rf "$scratch"
}
trap cleanup EXIT
fail() {
  echo "FAIL: $*"
  local i
  for i in 1 2 3 4; do
    if [ -d "$scratch/logs/$i" ]; then
      echo "--- node $i log (tail)"
      tail -n 25 "$scratch/logs/$i/check-state.log" || true
    fi
  done 2>/dev/null
  echo "--- Aspen host (tail)"; tail -n 20 "$scratch/aspen-host.out" 2>/dev/null || true
  exit 1
}

start_aspen "$aspen_data" "$aspen_http" "$aspen_transfer"

# --- What every node needs and no node can get from Aspen: $backup holds it, for the nodes that come later
secret="$scratch/secret"
backup="$scratch/backup"
mkdir -p "$secret" "$backup" "$scratch/logs" "$scratch/repo"
random() { head -c 48 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | cut -c1-32; }
login() { # curl-config-file user password: curl reads the credentials from the file, so no command line shows them
  printf 'user = "%s:%s"\n' "$2" "$3" > "$secret/$1"
}
certificate_pw="$(random)"
bootstrap_pw="$(random)"
elastic_pw="$(random)"
user_pw="$(random)"
certutil() { # its password prompts are answered on its standard input, so no command line shows one
  printf '%s\n%s\n' "$certificate_pw" "$certificate_pw" | "$dist/bin/elasticsearch-certutil" "$@" --pass \
    > "$secret/certutil.out" 2>&1 || fail "elasticsearch-certutil $1 ($secret/certutil.out)"
}
certutil ca --out "$secret/ca.p12"
certutil cert --name check-state --ca "$secret/ca.p12" --out "$backup/transport.p12"
[ -s "$backup/transport.p12" ] || fail "no transport certificate"
cp "$scratch/aspen-client.yaml" "$backup/aspen-client.yaml"
cat > "$backup/elasticsearch.yml" <<YML
cluster.name: check-state
path.repo: ["$scratch/repo"]
aspen.client.config: aspen-client.yaml
aspen.index.metadata_allocator: "pool:$pool"
aspen.index.content_allocator: "pool:$pool"
aspen.cluster_state.enabled: true
xpack.security.enabled: true
xpack.security.transport.ssl.enabled: true
xpack.security.transport.ssl.verification_mode: certificate
xpack.security.transport.ssl.keystore.path: transport.p12
xpack.security.transport.ssl.truststore.path: transport.p12
YML

# A home with the plugin and the backed up files. The keystore is made in the first, then is a backed up file too
install_home() { # node-number
  local home="$scratch/node-$1"
  cp -r "$scratch/plain" "$home"
  cp "$backup"/* "$home/config/"
}
cp -r --reflink=auto "$dist" "$scratch/plain"
"$scratch/plain/bin/elasticsearch-plugin" install --batch "file://$zip" > /dev/null
rm -rf "$scratch/plain/data" "$scratch/plain/config/elasticsearch.keystore"
"$scratch/plain/bin/elasticsearch-keystore" create > /dev/null
for store in keystore truststore; do
  printf '%s' "$certificate_pw" | "$scratch/plain/bin/elasticsearch-keystore" add -x \
    "xpack.security.transport.ssl.$store.secure_password" > /dev/null
done
mv "$scratch/plain/config/elasticsearch.keystore" "$backup/"
for i in 1 2 3 4; do install_home "$i"; done
# The first login of a new cluster. Only the lost nodes have it, so the new ones know no password but from Aspen
for i in 1 2; do
  printf '%s' "$bootstrap_pw" | "$scratch/node-$i/bin/elasticsearch-keystore" add -x bootstrap.password > /dev/null
done

start_node() { # node-number other-node-number. Not in $(...): it sets group
  local i="$1"
  mkdir -p "$scratch/logs/$i" "$scratch/node-$i/tmp"
  # Without ES_TMPDIR a node makes a directory in /tmp and leaves it there
  ES_TMPDIR="$scratch/node-$i/tmp" ES_JAVA_OPTS="-Xms1g -Xmx1g" setsid "$scratch/node-$i/bin/elasticsearch" \
    -Enode.name="node-$i" \
    -Ehttp.port="${http[i]}" -Etransport.port="${transport[i]}" -Epath.logs="$scratch/logs/$i" \
    -Ediscovery.seed_hosts="127.0.0.1:${transport[$2]}" > "$scratch/logs/$i/stdout" 2>&1 &
  group[i]=$!
  disown # or the shell reports the kill below
}
now() { date +%s%3N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.1f s", (b - a) / 1000 }'; }

# --- Requests: as <login> <node-number> <method> <path> [curl arguments]
as() {
  local who="$1" node="$2" method="$3" path="$4"
  shift 4
  curl -s --max-time 100 -K "$secret/$who" -X "$method" "127.0.0.1:${http[node]}/$path" "$@"
}
put() { # login node method path body expected-text: fails unless the response has the text
  local out
  out="$(as "$1" "$2" "$3" "$4" "${json[@]}" -d "$5")" || true
  [[ "$out" == *"$6"* ]] || { echo "$out" | head -c 2000; echo; fail "$3 $4 as $1"; }
}
two_nodes() { # login node: waits until two nodes are in the cluster, its state is recovered and the login works
  local i health
  for _ in $(seq 1 360); do
    for i in 1 2 3 4; do
      if [ -n "${group[i]}" ] && ! kill -0 "${group[i]}" 2>/dev/null; then fail "node $i ended"; fi
    done
    health="$(as "$1" "$2" GET _cluster/health --max-time 5 || true)" # red until the state is recovered
    if [[ "$health" == *'"number_of_nodes":2,'* && "$health" != *'"status":"red"'* ]]; then return 0; fi
    sleep 0.5
  done
  return 1
}
green() { # node: waits until every index is green
  [[ "$(as elastic "$1" GET "_cluster/health?wait_for_status=green&wait_for_no_initializing_shards=true&timeout=90s")" \
    == *'"status":"green"'* ]] || { as elastic "$1" GET "_cat/shards?h=index,shard,prirep,state,unassigned.reason" \
    | grep -v STARTED; fail "the cluster did not go green"; }
}
every_index_in_aspen() { # node home...: every index in the cluster state, system and hidden ones too
  local node="$1" all aspen local_folders
  shift
  as elastic "$node" GET "_cluster/state/metadata?filter_path=metadata.indices.*.settings.index.uuid" \
    | grep -o '"uuid":"[^"]*"' | sort > "$scratch/uuids.out" || true
  all="$(wc -l < "$scratch/uuids.out")"
  aspen="$(as elastic "$node" GET "_cluster/state/metadata?filter_path=metadata.indices.*.settings.index.store.type" \
    | grep -o '"type":"aspen"' | wc -l || true)"
  [ "$all" -gt 0 ] || fail "no index in the cluster state"
  [ "$all" = "$aspen" ] || fail "of $all indices $aspen are in Aspen"
  # The output alone decides: a node may delete a file while find reads its folder, which makes find fail
  local_folders="$(find "$@" -path '*/data/indices/*' \( -name index -o -name translog \))" || true
  [ -z "$local_folders" ] \
    || { echo "$local_folders"; fail "a local index or translog folder exists under a shard path"; }
  echo "All $all indices are in Aspen, and no node has a local index or translog folder"
}
# The security index itself, so that a login after the loss shows that it came back from there
security_in_aspen() { # node
  local out
  out="$(as elastic "$1" GET ".security/_settings?flat_settings=true")"
  [[ "$out" == *'"index.store.type":"aspen"'* && "$out" == *'"index.auto_expand_replicas":"false"'* ]] \
    || { echo "$out"; fail "the security index is not an Aspen index without expanding replicas"; }
}
use_enrich() { # first-node second-node document: the pipeline, ES|QL and a search, on the node without the primary
  local holder other out
  holder="$(as elastic "$1" GET "_cat/shards/.enrich-check-policy?h=prirep,node" | awk '$1 == "p" { print $2 }')"
  case "$holder" in
    "node-$1") other="$2" ;;
    "node-$2") other="$1" ;;
    *) fail "no node holds the primary of the enrich index: '$holder'" ;;
  esac
  put user "$other" PUT "check-docs/_doc/$3?pipeline=check-pipeline&refresh=true" '{"email":"ada@example.org"}' \
    '"result":"created"'
  out="$(as user "$other" GET "check-docs/_doc/$3")"
  [[ "$out" == *'"city":"London"'* ]] || { echo "$out"; fail "node $other's pipeline did not enrich the document"; }
  put user "$other" POST _query \
    '{"query":"ROW email = \"ada@example.org\" | ENRICH check-policy ON email WITH city | KEEP city"}' '[["London"]]'
  # Of an enrich index only the match field can be searched
  out="$(as elastic "$other" GET .enrich-check-policy/_search "${json[@]}" \
    -d '{"query":{"term":{"email":"ada@example.org"}}}')"
  [[ "$out" == *'"total":{"value":1,'* && "$out" == *'"city":"London"'* ]] \
    || { echo "$out"; fail "searching the enrich index on node $other"; }
  echo "The enrich index's primary is on $holder; node-$other used it in a pipeline, in ES|QL and in a search"
}

# --- The cluster to lose
login elastic elastic "$bootstrap_pw"
started="$(now)"
start_node 1 2
start_node 2 1
two_nodes elastic 1 || fail "the two nodes did not form a cluster"
echo "Two nodes formed a cluster $(since "$started") after their start"
printf '{"password":"%s"}' "$elastic_pw" > "$secret/elastic.json"
as elastic 1 PUT _security/user/elastic/_password "${json[@]}" -d "@$secret/elastic.json" > "$secret/elastic.out"
[ "$(cat "$secret/elastic.out")" = "{}" ] || fail "setting the superuser's password ($secret/elastic.out)"
login elastic elastic "$elastic_pw"
put elastic 1 PUT _security/role/check-role '{"cluster":["monitor","monitor_enrich","manage_own_api_key"],
  "indices":[{"names":["check-*","logs-check-*"],"privileges":["all"]}]}' '"created":true'
printf '{"password":"%s","roles":["check-role"],"full_name":"Check User"}' "$user_pw" > "$secret/user.json"
as elastic 1 PUT _security/user/check-user "${json[@]}" -d "@$secret/user.json" > "$secret/user.out"
grep -q '"created":true' "$secret/user.out" || fail "creating the user ($secret/user.out)"
login user check-user "$user_pw"
as user 2 POST _security/api_key "${json[@]}" -d '{"name":"check-key"}' > "$secret/key.out"
key="$(sed -n 's/.*"encoded":"\([^"]*\)".*/\1/p' "$secret/key.out")"
[ -n "$key" ] || fail "creating an API key ($secret/key.out)"
printf 'header = "Authorization: ApiKey %s"\n' "$key" > "$secret/key"
cluster_uuid="$(as user 1 GET "" | sed -n 's/.*"cluster_uuid" : "\([^"]*\)".*/\1/p')"
[ -n "$cluster_uuid" ] || fail "no cluster UUID"

ok='"acknowledged":true'
put elastic 1 PUT _component_template/check-component '{"template":{"settings":{"index.number_of_shards":2}}}' "$ok"
put elastic 1 PUT _index_template/check-template '{"index_patterns":["check-*"],"composed_of":["check-component"],
  "template":{"mappings":{"properties":{"email":{"type":"keyword"},"n":{"type":"keyword"}}},
  "aliases":{"check-all":{}}}}' "$ok"
put elastic 1 PUT _cluster/settings '{"persistent":{"search.default_search_timeout":"47s"}}' "$ok"
put elastic 1 PUT _scripts/check-script '{"script":{"lang":"painless","source":"return 47"}}' "$ok"
put elastic 1 PUT _ilm/policy/check-ilm \
  '{"policy":{"phases":{"delete":{"min_age":"47d","actions":{"delete":{}}}}}}' "$ok"
put elastic 1 PUT _snapshot/check-repo '{"type":"fs","settings":{"location":"'"$scratch/repo"'"}}' "$ok"
put elastic 1 PUT _slm/policy/check-slm '{"schedule":"0 0 0 1 1 ? 2099","name":"<check-{now/d}>",
  "repository":"check-repo","config":{"indices":["check-*"]}}' "$ok"

docs() { # node first last: a bulk as the user
  local bulk="" i
  for i in $(seq "$2" "$3"); do bulk+='{"index":{"_id":"doc-'"$i"'"}}'$'\n''{"n":"doc-'"$i"'"}'$'\n'; done
  [[ "$(as user "$1" POST check-docs/_bulk -H 'Content-Type: application/x-ndjson' --data-binary "$bulk")" \
    == *'"errors":false'* ]] || fail "bulk indexing"
  for i in $(seq "$2" "$3"); do echo "doc-$i"; done >> "$scratch/acked-docs"
}
docs 1 1 50
put user 1 POST check-docs/_flush '' '"failed":0'
docs 2 51 100
put user 1 POST logs-check-default/_doc '{"@timestamp":"2026-01-01T00:00:00Z","message":"kept in a data stream"}' \
  '"result":"created"'
put user 1 PUT check-people/_doc/1?refresh=true '{"email":"ada@example.org","city":"London"}' '"result":"created"'
put elastic 1 PUT _enrich/policy/check-policy '{"match":{"indices":"check-people","match_field":"email",
  "enrich_fields":["city"]}}' "$ok"
put elastic 1 POST _enrich/policy/check-policy/_execute '' '"phase":"COMPLETE"'
put elastic 1 PUT _ingest/pipeline/check-pipeline '{"processors":[{"enrich":{"policy_name":"check-policy",
  "field":"email","target_field":"person"}}]}' "$ok"
green 1
use_enrich 1 2 enriched-before
security_in_aspen 1
every_index_in_aspen 1 "$scratch/node-1" "$scratch/node-2"
cp "$scratch/uuids.out" "$scratch/uuids-before"

# Everything made above that is not a document. The order of keys differs between JVMs, so each response is split into
# lines and sorted
metadata() { # node
  local path
  for path in _component_template/check-component _index_template/check-template \
    "_cluster/settings?flat_settings=true" _scripts/check-script "_ilm/policy/check-ilm?filter_path=*.policy" \
    _snapshot/check-repo "_slm/policy/check-slm?filter_path=*.policy" _enrich/policy/check-policy \
    _ingest/pipeline/check-pipeline _security/role/check-role _security/user/check-user \
    "check-docs,check-people/_settings?flat_settings=true" "check-docs/_mapping" "check-docs/_alias" \
    "_data_stream/logs-check-default?filter_path=**.name,**.index_name,**.index_uuid,**.template,**.generation"; do
    echo "== $path"
    as elastic "$1" GET "$path" | tr ',{}' '\n\n\n' | grep . | sort
  done
}
metadata 1 > "$scratch/metadata-before"
! grep -q '"error"' "$scratch/metadata-before" \
  || { grep -B3 -A3 '"error"' "$scratch/metadata-before"; fail "metadata"; }

# --- The loss, under load. A writer notes a document's ID, or the counter's value, once the answer has arrived
put user 1 PUT check-load '{}' "$ok"
write_load() { # writer node
  local n=0
  while [ ! -e "$scratch/stop-load" ]; do
    n=$((n + 1))
    if [[ "$(as user "$2" PUT "check-load/_doc/w$1-$n" --max-time 20 "${json[@]}" -d '{"n":"w'"$1-$n"'"}' || true)" \
      == *'"result":"created"'* ]]; then echo "w$1-$n" >> "$scratch/acked-load-$1"; fi
  done
}
write_counter() { # node
  local n=0
  while [ ! -e "$scratch/stop-load" ]; do
    n=$((n + 1))
    if [[ "$(as user "$1" PUT check-load/_doc/counter --max-time 20 "${json[@]}" -d '{"n":"'"$n"'"}' || true)" \
      == *'"result":"'* ]]; then echo "$n" >> "$scratch/acked-counter"; fi
  done
}
for i in 1 2 3; do
  write_load "a$i" 1 & writers+=($!)
  write_load "b$i" 2 & writers+=($!)
done
write_counter 1 & writers+=($!)
sleep 15
uncommitted="$(as elastic 1 GET \
  "check-load/_stats/translog?filter_path=_all.primaries.translog.uncommitted_operations" \
  | sed -n 's/.*:\([0-9]*\)}.*/\1/p')"
[ "${uncommitted:-0}" -gt 0 ] || fail "no document of the load is unflushed"
kill -KILL -- "-${group[1]}" "-${group[2]}"
killed="$(now)"
touch "$scratch/stop-load"
start_node 3 4
start_node 4 3
for i in 1 2; do
  for _ in $(seq 1 100); do kill -0 -- "-${group[i]}" 2>/dev/null || break; sleep 0.1; done
  ! kill -0 -- "-${group[i]}" 2>/dev/null || fail "node $i survived KILL"
  ! pgrep -f "es.path.home=$scratch/node-$i( |\$)" > /dev/null || fail "a process of node $i is left"
  group[i]=""
done
rm -rf "$scratch/node-1" "$scratch/node-2"
wait "${writers[@]}" || true
writers=()
cat "$scratch"/acked-load-* > "$scratch/acked-load"
echo "Killed both nodes with $(wc -l < "$scratch/acked-load") documents and $(wc -l < "$scratch/acked-counter")" \
  "updates of the load acknowledged ($uncommitted operations unflushed just before), and deleted their homes"

# --- The new nodes
elected=""
for _ in $(seq 1 600); do
  if grep -q "elected-as-master" "$scratch/logs/3/check-state.log" "$scratch/logs/4/check-state.log" 2>/dev/null; then
    elected="$(since "$killed")"
    break
  fi
  sleep 0.2
done
[ -n "$elected" ] || fail "no new node became master"
logged_in=""
for _ in $(seq 1 600); do
  if [[ "$(as user 3 GET _security/_authenticate --max-time 5 || true)" == *'"username":"check-user"'* ]]; then
    logged_in="$(since "$killed")"
    break
  fi
  sleep 0.2
done
[ -n "$logged_in" ] || fail "the user cannot log in to the new nodes"
two_nodes elastic 4 || fail "the superuser cannot log in, or the new nodes are not one cluster"
green 3
echo "After the kill: a master in $elected, the user logged in after $logged_in," \
  "every index green after $(since "$killed")"
[[ "$(as key 4 GET _security/_authenticate)" == *'"username":"check-user"'* ]] || fail "the API key does not log in"
nodes="$(as elastic 3 GET "_cat/nodes?h=name" | sort | tr '\n' ' ')"
[ "$nodes" = "node-3 node-4 " ] || fail "the cluster's nodes are $nodes"
found="$(as user 3 GET "" | sed -n 's/.*"cluster_uuid" : "\([^"]*\)".*/\1/p')"
[ "$found" = "$cluster_uuid" ] || fail "the cluster UUID is $found, not $cluster_uuid"
security_in_aspen 3
every_index_in_aspen 3 "$scratch/node-3" "$scratch/node-4"
gone="$(comm -23 "$scratch/uuids-before" "$scratch/uuids.out")"
[ -z "$gone" ] || fail "indices are missing: $gone"
metadata 3 > "$scratch/metadata-after"
diff "$scratch/metadata-before" "$scratch/metadata-after" || fail "metadata differs (before <, after >)"
echo "The same cluster ($cluster_uuid) with every index, and its templates, settings, policies, role and user unchanged"

found_by_id() { # index file: every ID in the file is found, with its own ID as the value of n
  local ids
  while mapfile -t -n 500 ids && [ ${#ids[@]} -gt 0 ]; do
    printf '"%s",' "${ids[@]}" | sed 's/,$//; s/^/{"ids":[/; s/$/]}/' > "$scratch/ids.json"
    as user 4 POST "$1/_mget" "${json[@]}" -d "@$scratch/ids.json" \
      | grep -o '"_id":"[^"]*"[^{}]*"found":true,"_source":{"n":"[^"]*"}' \
      | sed 's/"_id":"\([^"]*\)".*"n":"\([^"]*\)".*/\1 \2/' | awk '$1 == $2 { print $1 }' || true
  done < "$2" | sort > "$scratch/found"
  sort "$2" | comm -23 - "$scratch/found" > "$scratch/missing"
  [ ! -s "$scratch/missing" ] \
    || { head "$scratch/missing"; fail "$(wc -l < "$scratch/missing") of $1's documents lost"; }
  echo "All $(wc -l < "$2") acknowledged documents of $1 found by ID"
}
found_by_id check-docs "$scratch/acked-docs"
found_by_id check-load "$scratch/acked-load"
counter="$(as user 3 GET "check-load/_doc/counter" | sed -n 's/.*"_source":{"n":"\([0-9]*\)"}.*/\1/p')"
acked="$(tail -n 1 "$scratch/acked-counter")"
# At most one update was under way, whose outcome nobody was told
[ "${counter:-0}" -ge "$acked" ] && [ "$counter" -le $((acked + 1)) ] \
  || fail "the counter is ${counter:-missing}, and $acked was acknowledged"
[[ "$(as user 3 GET "logs-check-default/_search?q=message:kept")" == *'"total":{"value":1,'* ]] \
  || fail "the data stream's document"

# --- And it goes on
docs 3 101 150
found_by_id check-docs "$scratch/acked-docs"
put user 4 PUT check-new/_doc/1?refresh=true '{"n":"new"}' '"result":"created"'
put user 4 POST logs-check-default/_doc '{"@timestamp":"2026-01-02T00:00:00Z","message":"after"}' '"result":"created"'
printf '{"password":"%s","roles":["check-role"]}' "$(random)" > "$secret/user-2.json"
as elastic 3 PUT _security/user/check-user-2 "${json[@]}" -d "@$secret/user-2.json" > "$secret/user-2.out"
grep -q '"created":true' "$secret/user-2.out" || fail "creating another user ($secret/user-2.out)"
use_enrich 3 4 enriched-after
put elastic 3 POST _enrich/policy/check-policy/_execute '' '"phase":"COMPLETE"'
use_enrich 3 4 enriched-after-run
snapshot="$(as elastic 3 PUT _slm/policy/check-slm/_execute | sed -n 's/.*"snapshot_name":"\([^"]*\)".*/\1/p')"
[ -n "$snapshot" ] || fail "running the SLM policy"
state=""
for _ in $(seq 1 60); do
  state="$(as elastic 3 GET "_snapshot/check-repo/$snapshot?filter_path=snapshots.state" || true)"
  [[ "$state" != *SUCCESS* ]] || break
  sleep 1
done
[[ "$state" == *SUCCESS* ]] || fail "the SLM policy's snapshot: $state"
green 3
every_index_in_aspen 3 "$scratch/node-3" "$scratch/node-4"
echo "The new nodes take documents, a new index, a new user, a run of the enrich policy and an SLM snapshot"

logs=("$scratch"/logs/*/check-state.log "$scratch"/logs/*/stdout)
no_plugin_faults "${logs[@]}"
if grep -h "is not in Aspen: it is lost\|lacks the store type" "${logs[@]}"; then fail "an index is outside Aspen"; fi
echo "Warnings and errors this plugin logged, with their number:"
grep -hE '\]\[(WARN|ERROR) *\]\[i\.g\.a\.' "$scratch"/logs/*/check-state.log | sed 's/^\[[^]]*\]//' | cut -c1-300 \
  | sort | uniq -c | sed 's/^/  /' || true
echo "OK: the cluster came back from Aspen after losing every node and disk"
