# Shared by check-plugin-aspen.sh and check-plugin-cluster-state.sh, which source it: finding the plugin zip and the
# fork's distribution, free ports, a one-host Aspen system, and stopping what was started. Sets $here, $es, $aspen_cli,
# $zip, $dist, $scratch, $aspen_pid and $pool. The caller defines fail() and traps EXIT

json=(-H 'Content-Type: application/json')

find_builds() { # elasticsearch-checkout aspen-checkout: the plugin zip, the distribution and Aspen's launcher
  here="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
  es="$(cd "$1" && pwd)"
  aspen_cli="$(cd "$2" && pwd)/aspen"
  [ -x "$aspen_cli" ] || { echo "no $aspen_cli launcher" >&2; exit 2; }
  local version
  version="$(sed -n 's/^[[:space:]]*version[[:space:]]*:=[[:space:]]*"\([^"]*\)".*/\1/p' "$here/build.sbt" | head -1)"
  [ -n "$version" ] || { echo "no version := \"...\" found in $here/build.sbt" >&2; exit 2; }
  zip="$here/target/lucene-aspen-elasticsearch-$version.zip"
  [ -f "$zip" ] || { echo "no $zip: run sbt pluginZip first" >&2; exit 2; }
  # The most recently built local distribution ("./gradlew localDistro" in the checkout)
  dist="$(ls -td "$es"/build/distribution/local/elasticsearch-* 2>/dev/null | head -1 || true)"
  [ -n "$dist" ] && [ -x "$dist/bin/elasticsearch" ] \
    || { echo "no local distribution in $es: run ./gradlew localDistro there" >&2; exit 2; }
}

# An Aspen host or a node already on a fixed port is someone else's, and is neither stopped nor reused
ports_free() { # udp-port tcp-port...
  local udp="$1" p
  shift
  for p in "$@"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
      echo "FAIL: TCP port $p is already in use: stop what listens on it and rerun" >&2
      exit 1
    fi
  done
  if command -v ss > /dev/null && ss -lunH | awk '{print $4}' | grep -q ":$udp\$"; then
    echo "FAIL: UDP port $udp is already in use: stop what listens on it and rerun" >&2
    exit 1
  fi
}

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

aspen_pid=""
stop_aspen() {
  # The host was started in its own session: its process group holds the launcher and its JVM. Aspen is crash-only
  if [ -n "$aspen_pid" ]; then kill -9 -- "-$aspen_pid" 2>/dev/null || true; fi
}

# One host, the bootstrap pool replicated 3 ways (2 to read, 3 to write), and a pool for shards, whose id is $pool. The
# client config is $scratch/aspen-client.yaml
start_aspen() { # data-port(UDP) http-port transfer-port
  "$aspen_cli" bootstrap "$scratch/aspen-host" aspen-host 127.0.0.1 replication 2 3 3 \
    --data-port "$1" --http-port "$2" --store-transfer-port "$3" \
    --output-client-config "$scratch/aspen-client.yaml" > "$scratch/aspen-bootstrap.out" 2>&1 \
    || { cat "$scratch/aspen-bootstrap.out"; fail "aspen bootstrap"; }
  setsid "$aspen_cli" host "$scratch/aspen-host" > "$scratch/aspen-host.out" 2>&1 &
  aspen_pid=$!
  local up=0
  for _ in $(seq 1 60); do
    if curl -s --max-time 2 -o /dev/null "127.0.0.1:$2/bootstrap"; then up=1; break; fi
    kill -0 "$aspen_pid" 2>/dev/null || break
    sleep 1
  done
  [ "$up" -eq 1 ] || fail "the Aspen host did not come up"
  "$aspen_cli" create-pool -c "$scratch/aspen-client.yaml" shards Replication 3 2 3 bootstrap \
    > "$scratch/pool.out" 2>&1 || { cat "$scratch/pool.out"; fail "aspen create-pool"; }
  pool="$(sed -n 's/.*New Pool Created: \([0-9a-f-]*\).*/\1/p' "$scratch/pool.out" | head -1)"
  [ -n "$pool" ] || { cat "$scratch/pool.out"; fail "no pool id in create-pool's output"; }
  echo "Aspen system up; shard pool $pool"
}

no_plugin_faults() { # log-file...: no entitlement refused, and every node reached Aspen
  if grep -qiE "NotEntitledException|not entitled" "$@" 2>/dev/null; then
    grep -hiE -A3 "NotEntitledException|not entitled" "$@" 2>/dev/null | head -30
    fail "an entitlement check refused something the plugin did"
  fi
  if grep -q "Cannot connect to the Aspen system" "$@" 2>/dev/null; then fail "a node could not connect to Aspen"; fi
}
