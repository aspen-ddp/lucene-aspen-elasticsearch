#!/usr/bin/env bash
# Installs the plugin zip into a copy of a local Elasticsearch distribution, starts a node and checks that the plugin
# loads: Elasticsearch's "loaded plugin" line, this plugin's linkage check line, no jar hell and no entitlement
# failure (the distribution enforces entitlements, so a policy Elasticsearch refuses fails here).
# Usage: scripts/check-plugin-loads.sh <elasticsearch-checkout>     (run "sbt pluginZip" first)
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <elasticsearch-checkout>" >&2
  exit 2
fi
here="$(cd "$(dirname "$0")/.." && pwd)"
es="$(cd "$1" && pwd)"
# The first `version := "..."` in build.sbt, whatever follows it on the line
version="$(sed -n 's/^[[:space:]]*version[[:space:]]*:=[[:space:]]*"\([^"]*\)".*/\1/p' "$here/build.sbt" | head -1)"
[ -n "$version" ] || { echo "no version := \"...\" found in $here/build.sbt" >&2; exit 2; }
zip="$here/target/lucene-aspen-elasticsearch-$version.zip"
[ -f "$zip" ] || { echo "no $zip: run sbt pluginZip first" >&2; exit 2; }
# The most recently built local distribution ("./gradlew localDistro" in the checkout)
dist="$(ls -td "$es"/build/distribution/local/elasticsearch-* 2>/dev/null | head -1 || true)"
[ -n "$dist" ] && [ -x "$dist/bin/elasticsearch" ] \
  || { echo "no local distribution in $es: run ./gradlew localDistro there" >&2; exit 2; }

# Fixed ports, checked free first: a node already on them (another run's, or anything else) would answer the health
# check below, or make this node fail to bind
port=19200
transport=19300
for p in "$port" "$transport"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "FAIL: port $p is already in use: stop what listens on it and rerun" >&2
    exit 1
  fi
done

scratch="$(mktemp -d)"
pid=""
cleanup() {
  if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$scratch"
}
trap cleanup EXIT

cp -r "$dist" "$scratch/es"
home="$scratch/es"
"$home/bin/elasticsearch-plugin" install --batch "file://$zip"

# Security off: this checks loading only, and a first start with security on would generate certificates and passwords.
# A 1 GB heap: Elasticsearch otherwise sizes its heap from the machine's memory, which on a busy development machine
# gets the node killed for memory. Without ES_TMPDIR the node makes a directory in /tmp and leaves it there
mkdir "$home/tmp"
ES_TMPDIR="$home/tmp" ES_JAVA_OPTS="-Xms1g -Xmx1g" "$home/bin/elasticsearch" \
  -Ediscovery.type=single-node -Expack.security.enabled=false \
  -Ehttp.port=$port -Etransport.port=$transport -Ecluster.name=check-plugin-loads -Enode.name=check-node \
  -Epath.data="$scratch/data" -Epath.logs="$scratch/logs" > "$scratch/stdout.log" 2>&1 &
pid=$!

ok=0
for _ in $(seq 1 180); do
  if ! kill -0 "$pid" 2>/dev/null; then break; fi
  # The ports were free and this node, while alive, holds them; the cluster name is a second check that it answers
  if curl -s --max-time 5 "127.0.0.1:$port/_cluster/health" | grep -q "\"cluster_name\":\"check-plugin-loads\""; then
    ok=1
    break
  fi
  sleep 1
done

fail=0
if [ "$ok" -ne 1 ]; then echo "FAIL: node did not come up"; fail=1; fi
cat "$scratch"/logs/*.log "$scratch/stdout.log" > "$scratch/all.log" 2>/dev/null || true
if grep -qi "jar hell" "$scratch/all.log"; then echo "FAIL: jar hell"; grep -i -A3 "jar hell" "$scratch/all.log" | head -20; fail=1; fi
if grep -qiE "NotEntitledException|not entitled|PolicyParserException|PolicyValidationException" "$scratch/all.log"; then
  echo "FAIL: entitlements"; grep -iE -A3 "NotEntitledException|not entitled|PolicyParserException|PolicyValidationException" "$scratch/all.log" | head -20
  fail=1
fi
grep -q "loaded plugin \[lucene-aspen-elasticsearch\]" "$scratch/all.log" || { echo "FAIL: no 'loaded plugin' line"; fail=1; }
grep -q "lucene-aspen-elasticsearch linkage check" "$scratch/all.log" || { echo "FAIL: no linkage check line"; fail=1; }

if [ "$fail" -ne 0 ]; then
  tail -40 "$scratch/all.log"
  exit 1
fi
grep -h "loaded plugin \[lucene-aspen-elasticsearch\]\|linkage check" "$scratch/all.log"
echo "OK: plugin loads"
