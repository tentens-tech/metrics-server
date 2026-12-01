#!/usr/bin/env bash
# End-to-end tests of metrics-server in docker.
#
#   test/e2e/run.sh                  # all suites
#   test/e2e/run.sh pull push        # selected suites
#   test/e2e/run.sh -l               # list suites
#
# Env: E2E_IMAGE      image under test (default metrics-server:e2e)
#      E2E_NO_BUILD=1 reuse the images instead of building them
#      E2E_KEEP=1     keep containers, volumes and the network after the run
#      E2E_LOGDIR     where container logs are saved (default test/e2e/.logs)
#
# Every server runs like in production (read-only root filesystem, non-root,
# no capabilities) next to a "tools" container that stands for the application:
# it shares the socket volume and the network namespace of the server and
# writes metrics with socat. Sockets live in named volumes, because Unix
# sockets don't work in bind mounts on Docker Desktop for macOS.
#
# Checks pass single-quoted commands to eval on purpose (SC2016), and helpers
# defined inside suites are only called through check/waitcheck (SC2317, SC2329).
# shellcheck disable=SC2016,SC2317,SC2329
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
E2E=$REPO/test/e2e
IMG=${E2E_IMAGE:-metrics-server:e2e}
TIMG=metrics-server-e2e-tools:latest
LOGDIR=${E2E_LOGDIR:-$E2E/.logs}
SUITES=(image pull histograms labels pool malformed shutdown restart push prometheus pushgateway)

# Third-party images used as push targets, pinned by digest. Dependabot does not
# scan this script, so they only change on purpose. To update, resolve the new
# digests with
#   docker buildx imagetools inspect prom/prometheus:<version>
#   docker buildx imagetools inspect prom/pushgateway:<version>
PROM_IMG=prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06
PGW_IMG=prom/pushgateway:v1.11.5@sha256:bf6442633f6129d3e3f9861fa14c77bc012d74b33a1dd213d7b458b89ce3cc5d

# Unique prefix, so concurrent runs don't collide
RUN=ms-e2e-$$
NET=$RUN-net
PASS=0
FAIL=0
FAILED=()
SUITE=
CUR=
LAST_RE=

# ---------------------------------------------------------------- helpers

ok()  { echo "  PASS: $*"; PASS=$((PASS + 1)); }
bad() {
  echo "  FAIL: $*"; FAIL=$((FAIL + 1)); FAILED+=("$SUITE: $*")
  # show what the server exposes for the metric that was checked last
  if [ -n "$LAST_RE" ] && [ -n "$CUR" ]; then
    local stem=${LAST_RE#^}; stem=${stem%%[\\{ ]*}
    echo "    expected: $LAST_RE"
    echo "    actual:   $(metrics 2>&1 | grep -F -- "$stem" | tr '\n' '|')"
  fi
}
# check <desc> <command...>
check() {
  local desc=$1; shift
  if "$@" >/dev/null 2>&1; then ok "$desc"; else bad "$desc"; fi
}
# waitcheck <desc> <seconds> <command...>: retry the command every half second
waitcheck() {
  local desc=$1 secs=$2 i; shift 2
  for ((i = 0; i < secs * 2; i++)); do
    if "$@" >/dev/null 2>&1; then ok "$desc"; return; fi
    sleep 0.5
  done
  bad "$desc"
}

# All helpers act on the current server $CUR and its tools container $CUR-tools
tools()    { docker exec "$CUR-tools" "$@"; }
# metrics: the /metrics page of the current server
metrics()  { tools curl -sf localhost:9099/metrics; }
# has <regex>: the /metrics page has a line matching the extended regex
has()      { LAST_RE=$1; metrics | grep -E -- "$1"; }
# lacks <regex>
lacks()    { LAST_RE=$1; ! metrics | grep -E -- "$1"; }
# line <regex>: print the matching lines of /metrics
line()     { metrics | grep -E -- "$1"; }
http_code() { tools curl -s -o /dev/null -w '%{http_code}' "$@"; }
# code <expected> <curl args...>
code()     { [ "$(http_code "${@:2}")" = "$1" ]; }
# send <socket> <payload>: write the payload (a newline is appended) to the socket
send()     { printf '%s\n' "$2" | docker exec -i "$CUR-tools" socat -u - "UNIX-CONNECT:$1"; }
# sendraw <socket> <printf-format>: like send, with printf escapes and no newline
sendraw()  { docker exec "$CUR-tools" sh -c "printf '$2' | socat -u - UNIX-CONNECT:$1"; }
logs()     { docker logs "$CUR" 2>&1; }
has_log()  { logs | grep -- "$1"; }
running()  { [ "$(docker inspect -f '{{.State.Running}}' "$CUR" 2>/dev/null)" = true ]; }
stopped()  { ! running; }
exit_code() { [ "$(docker inspect -f '{{.State.ExitCode}}' "$CUR")" = "$1" ]; }
# volume_files: names of the files in the socket volume of the current server
volume_files() { docker run --rm -v "$CUR-vol:/v:ro" --entrypoint ls "$TIMG" /v; }

# start <name> [-- server flags...]
# Starts a hardened server with a socket volume and the tools container that
# shares the volume and the network namespace with it. Sets $CUR.
start() {
  CUR=$RUN-$1; shift
  LAST_RE=  # a failure report shows the metric of this server only
  local args=()
  [ "${1:-}" = -- ] && { shift; args=("$@"); }
  docker volume create "$CUR-vol" >/dev/null
  # The server goes first: an empty named volume takes the ownership of the
  # image directory (uid 1010) the first time it is mounted.
  docker run -d --name "$CUR" --network "$NET" --label e2e.run="$RUN" \
    --read-only --cap-drop ALL --security-opt no-new-privileges \
    -v "$CUR-vol:/run/metrics-server" \
    "$IMG" ${args[@]+"${args[@]}"} >/dev/null
  docker run -d --name "$CUR-tools" --network "container:$CUR" --label e2e.run="$RUN" \
    -v "$CUR-vol:/run/metrics-server" \
    "$TIMG" sleep 3600 >/dev/null
}
# finish: save the logs and remove the server, the tools and the volume
finish() {
  mkdir -p "$LOGDIR"
  docker logs "$CUR" >"$LOGDIR/$CUR.log" 2>&1 || true
  [ -n "${E2E_KEEP:-}" ] && return 0
  docker rm -f "$CUR-tools" "$CUR" >/dev/null 2>&1 || true
  docker volume rm -f "$CUR-vol" >/dev/null 2>&1 || true
}

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [ -z "${E2E_KEEP:-}" ]; then
    # shellcheck disable=SC2046
    docker rm -f $(docker ps -aq --filter "label=e2e.run=$RUN") >/dev/null 2>&1 || true
    # shellcheck disable=SC2046
    docker volume rm -f $(docker volume ls -q --filter "name=^$RUN-") >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
  fi
  exit "$rc"
}

# ---------------------------------------------------------------- suites

suite_image() {
  start image
  check "runs as uid 1010" eval "[ \"\$(docker inspect -f '{{.Config.User}}' $IMG)\" = 1010:1010 ]"
  check "OCI source label" eval "docker inspect -f '{{index .Config.Labels \"org.opencontainers.image.source\"}}' $IMG | grep -x https://github.com/tentens-tech/metrics-server"
  check "OCI license label" eval "docker inspect -f '{{index .Config.Labels \"org.opencontainers.image.licenses\"}}' $IMG | grep -x Apache-2.0"
  check "no shell in the image" eval "! docker run --rm --entrypoint /bin/sh $IMG -c true"
  check "-h prints the flags" eval "docker run --rm $IMG -h 2>&1 | grep -- -vmagent-url"
  waitcheck "default socket is created with -read-only and -cap-drop ALL" 15 \
    eval 'volume_files | grep -x metric-server.sock'
  check "volume is owned by the non-root user" eval \
    "[ \"\$(docker run --rm -v $CUR-vol:/v:ro --entrypoint stat $TIMG -c %u /v)\" = 1010 ]"
  check "container is running" running
  finish

  # a socket that cannot be created stops the start with a clear error
  check "a -uds in a missing directory stops the start with a clear error" eval \
    "{ docker run --rm $IMG -uds /nonexistent/m.sock 2>&1 || true; } | grep -F 'cannot create unix socket /nonexistent/m.sock'"
  check "a -uds in a missing directory exits non-zero" eval "! docker run --rm $IMG -uds /nonexistent/m.sock >/dev/null 2>&1"
  check "a bad -uds-pool entry exits non-zero" eval "! docker run --rm $IMG -uds-pool /nonexistent/p.sock >/dev/null 2>&1"
  check "a regular file at the socket path stops the start" eval \
    "{ docker run --rm $IMG -uds /etc/passwd 2>&1 || true; } | grep -F '/etc/passwd exists and is not a socket'"
}

suite_pull() {
  start pull
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "/metrics is served" 15 metrics
  check "/health is 200" code 200 localhost:9099/health
  check "/readyz is 200" code 200 localhost:9099/readyz
  check "/livez is 200" code 200 localhost:9099/livez

  # counters
  send $sock '{"name":"e2e_requests_total","help":"Requests.","labels":{"method":"GET"},"op":"inc","value":1}'
  send $sock '{"name":"e2e_requests_total","labels":{"method":"GET"},"op":"inc","value":2}'
  send $sock '{"name":"e2e_requests_total","labels":{"method":"POST"},"op":"inc","value":5}'
  waitcheck "counter accumulates deltas" 10 has '^e2e_requests_total\{method="GET"\} 3$'
  check "counter keeps label sets apart" has '^e2e_requests_total\{method="POST"\} 5$'
  check "counter help and type" has '^# TYPE e2e_requests_total counter$'
  check "counter help text" has '^# HELP e2e_requests_total Requests\.$'

  # gauges
  send $sock '{"name":"e2e_queue_size","help":"Queue.","labels":{"queue":"a"},"op":"set","value":10}'
  send $sock '{"name":"e2e_queue_size","labels":{"queue":"a"},"op":"set","value":4.5}'
  send $sock '{"name":"e2e_queue_size","labels":{"queue":"b"},"op":"set","value":-3}'
  waitcheck "gauge is overwritten" 10 has '^e2e_queue_size\{queue="a"\} 4\.5$'
  check "gauge takes negative values" has '^e2e_queue_size\{queue="b"\} -3$'
  check "gauge type" has '^# TYPE e2e_queue_size gauge$'

  # several events in one write, split across writes
  send $sock '{"name":"e2e_batch_total","op":"inc","value":1}
{"name":"e2e_batch_total","op":"inc","value":1}
{"name":"e2e_batch_total","op":"inc","value":1}'
  waitcheck "several events in one write" 10 has '^e2e_batch_total 3$'
  tools sh -c "(printf '{\"name\":\"e2e_split_total\",\"op\":'; sleep 0.5; printf '\"inc\",\"value\":7}\n') | socat -u - UNIX-CONNECT:$sock"
  waitcheck "an event split across two writes of one connection" 10 has '^e2e_split_total 7$'

  # self-metrics
  check "self-metric: processed events by type" has '^metrics_server_processed_metrics_total\{type="inc"\} [0-9]+$'
  check "go runtime metrics are exposed" has '^go_goroutines '
  finish
}

suite_histograms() {
  start histograms
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "/metrics is served" 15 metrics
  local v

  # linear: buckets=3, bucket_width=5 -> le 0, 5, 10
  for v in 1 7 12; do
    send $sock "{\"name\":\"e2e_linear\",\"help\":\"Linear.\",\"labels\":{\"k\":\"v\"},\"op\":\"obs\",\"buckets\":3,\"bucket_width\":5,\"value\":$v}"
  done
  waitcheck "linear: count and sum" 10 has '^e2e_linear_count\{k="v"\} 3$'
  check "linear: sum" has '^e2e_linear_sum\{k="v"\} 20$'
  check "linear: le=0"    has '^e2e_linear_bucket\{k="v",le="0"\} 0$'
  check "linear: le=5"    has '^e2e_linear_bucket\{k="v",le="5"\} 1$'
  check "linear: le=10"   has '^e2e_linear_bucket\{k="v",le="10"\} 2$'
  check "linear: le=+Inf" has '^e2e_linear_bucket\{k="v",le="\+Inf"\} 3$'
  check "linear: exactly 3 finite buckets" eval '[ "$(line "^e2e_linear_bucket" | grep -vc "+Inf")" = 3 ]'
  check "histogram type" has '^# TYPE e2e_linear histogram$'

  # linear with a start value
  for v in 15 25; do
    send $sock "{\"name\":\"e2e_linear_start\",\"op\":\"obs\",\"buckets\":3,\"bucket_start\":10,\"bucket_width\":10,\"value\":$v}"
  done
  waitcheck "linear: bucket_start" 10 has '^e2e_linear_start_bucket\{le="10"\} 0$'
  check "linear: bucket_start le=20" has '^e2e_linear_start_bucket\{le="20"\} 1$'
  check "linear: bucket_start le=30" has '^e2e_linear_start_bucket\{le="30"\} 2$'

  # default buckets: 20 buckets, width 10
  send $sock '{"name":"e2e_default","op":"obs","value":55}'
  waitcheck "default buckets: 20 of width 10" 10 has '^e2e_default_bucket\{le="190"\} 1$'
  check "default buckets: no le=200" lacks '^e2e_default_bucket\{le="200"\}'

  # exponential, range: buckets=3, bucket_min=1, bucket_max=100 -> 1, 10, 100
  for v in 0.5 5 50 500; do
    send $sock "{\"name\":\"e2e_exp_range\",\"op\":\"obs\",\"buckets\":3,\"bucket_min\":1,\"bucket_max\":100,\"value\":$v}"
  done
  waitcheck "exponential range: count" 10 has '^e2e_exp_range_count 4$'
  check "exponential range: le=1"   has '^e2e_exp_range_bucket\{le="1"\} 1$'
  check "exponential range: le=10"  has '^e2e_exp_range_bucket\{le="10"\} 2$'
  check "exponential range: le=100" has '^e2e_exp_range_bucket\{le="100"\} 3$'
  check "exponential range: le=+Inf" has '^e2e_exp_range_bucket\{le="\+Inf"\} 4$'

  # exponential, factor: buckets=3, bucket_factor=10 -> 0.1, 1, 10
  for v in 0.05 0.5 5 50; do
    send $sock "{\"name\":\"e2e_exp_factor\",\"op\":\"obs\",\"buckets\":3,\"bucket_factor\":10,\"value\":$v}"
  done
  waitcheck "exponential factor: count" 10 has '^e2e_exp_factor_count 4$'
  check "exponential factor: le=0.1" has '^e2e_exp_factor_bucket\{le="0\.1"\} 1$'
  check "exponential factor: le=1"   has '^e2e_exp_factor_bucket\{le="1"\} 2$'
  check "exponential factor: le=10"  has '^e2e_exp_factor_bucket\{le="10"\} 3$'

  # custom boundaries
  for v in 3 60; do
    send $sock "{\"name\":\"e2e_custom\",\"op\":\"obs\",\"bucket_custom\":[1,5,50],\"value\":$v}"
  done
  waitcheck "custom buckets: count" 10 has '^e2e_custom_count 2$'
  check "custom buckets: le=1"  has '^e2e_custom_bucket\{le="1"\} 0$'
  check "custom buckets: le=5"  has '^e2e_custom_bucket\{le="5"\} 1$'
  check "custom buckets: le=50" has '^e2e_custom_bucket\{le="50"\} 1$'
  check "custom buckets: le=+Inf" has '^e2e_custom_bucket\{le="\+Inf"\} 2$'
  check "custom buckets: no other boundary" eval '[ "$(line "^e2e_custom_bucket" | wc -l | tr -d " ")" = 4 ]'

  # bucket config is taken from the first observation only
  send $sock '{"name":"e2e_custom","op":"obs","bucket_custom":[100,200],"value":4}'
  waitcheck "bucket config of later observations is ignored" 10 has '^e2e_custom_count 3$'
  check "bucket config of later observations is ignored (no le=100)" lacks '^e2e_custom_bucket\{le="100"\}'
  finish
}

suite_labels() {
  # Labels from the flag and from a file (java properties style) are added to every metric.
  # the file lives in its own volume that is mounted into the server
  local cfgvol=$RUN-labels-cfgvol
  docker volume create "$cfgvol" >/dev/null
  docker run --rm -v "$cfgvol:/cfg" --entrypoint sh "$TIMG" -c \
    'printf "# comment\nregion=eu1\nzone=\"a\"\n" > /cfg/labels.properties && chmod 0644 /cfg/labels.properties'

  CUR=$RUN-labels
  local sock=/run/metrics-server/metric-server.sock
  docker volume create "$CUR-vol" >/dev/null
  docker run -d --name "$CUR" --network "$NET" --label e2e.run="$RUN" \
    --read-only --cap-drop ALL --security-opt no-new-privileges \
    -v "$CUR-vol:/run/metrics-server" -v "$cfgvol:/cfg:ro" \
    "$IMG" -extra-labels env:e2e,team:core -extra-labels-file-path /cfg/labels.properties >/dev/null
  docker run -d --name "$CUR-tools" --network "container:$CUR" --label e2e.run="$RUN" \
    -v "$CUR-vol:/run/metrics-server" "$TIMG" sleep 3600 >/dev/null
  waitcheck "/metrics is served" 15 metrics

  send $sock '{"name":"e2e_labeled_total","labels":{"own":"1"},"op":"inc","value":1}'
  send $sock '{"name":"e2e_labeled_gauge","op":"set","value":2}'
  send $sock '{"name":"e2e_labeled_hist","op":"obs","buckets":1,"bucket_width":10,"value":3}'
  waitcheck "flag labels and file labels are added to a counter" 10 \
    has '^e2e_labeled_total\{env="e2e",own="1",region="eu1",team="core",zone="a"\} 1$'
  check "extra labels on a gauge without own labels" \
    has '^e2e_labeled_gauge\{env="e2e",region="eu1",team="core",zone="a"\} 2$'
  check "extra labels on a histogram" \
    has '^e2e_labeled_hist_count\{env="e2e",region="eu1",team="core",zone="a"\} 1$'
  check "quotes in file values are stripped" lacks 'zone="\\"a\\""'
  send $sock '{"name":"e2e_override_total","labels":{"env":"app"},"op":"inc","value":1}'
  waitcheck "extra labels override labels of the event" 10 has '^e2e_override_total\{env="e2e",region='
  finish
  docker volume rm -f "$cfgvol" >/dev/null 2>&1 || true
}

suite_pool() {
  start pool -- -uds /run/metrics-server/main.sock -uds-pool /run/metrics-server/a.sock,/run/metrics-server/b.sock
  local d=/run/metrics-server
  waitcheck "all three sockets exist" 15 eval 'v=$(volume_files); echo "$v" | grep -x main.sock && echo "$v" | grep -x a.sock && echo "$v" | grep -x b.sock'
  check "no default socket when -uds is set" eval '! volume_files | grep -x metric-server.sock'
  send $d/main.sock '{"name":"e2e_pool_total","labels":{"via":"main"},"op":"inc","value":1}'
  send $d/a.sock    '{"name":"e2e_pool_total","labels":{"via":"a"},"op":"inc","value":2}'
  send $d/b.sock    '{"name":"e2e_pool_total","labels":{"via":"b"},"op":"inc","value":3}'
  waitcheck "metric from the primary socket" 10 has '^e2e_pool_total\{via="main"\} 1$'
  check "metric from pool socket a" has '^e2e_pool_total\{via="a"\} 2$'
  check "metric from pool socket b" has '^e2e_pool_total\{via="b"\} 3$'

  # the sockets are usable one after another and in parallel
  local i
  for i in 1 2 3 4 5 6; do
    send $d/a.sock '{"name":"e2e_pool_seq_total","op":"inc","value":1}'
    send $d/b.sock '{"name":"e2e_pool_seq_total","op":"inc","value":1}'
  done
  waitcheck "repeated connections to the pool" 10 has '^e2e_pool_seq_total 12$'
  for i in 1 2 3 4 5; do
    ( send $d/a.sock '{"name":"e2e_pool_par_total","op":"inc","value":1}' ) &
    ( send $d/b.sock '{"name":"e2e_pool_par_total","op":"inc","value":1}' ) &
  done
  wait
  waitcheck "parallel clients on different sockets" 15 has '^e2e_pool_par_total 10$'
  finish
}

suite_malformed() {
  start malformed
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "/metrics is served" 15 metrics
  send $sock 'this is not json'
  send $sock '{not json}'
  send $sock '{"name":'
  send $sock '}}}}{{{{'
  send $sock '{"name":"e2e_bad_value","op":"inc","value":"abc"}'
  send $sock '{"name":"e2e_unknown_op","op":"explode","value":1}'
  send $sock '[1,2,3]'
  send $sock ''
  sendraw $sock '\000\001\002\377\376\n'
  # a client that died in the middle of an event, followed by the end of the line
  sendraw $sock '{"name":"e2e_trunc_total","op":"inc","value":1\n'
  # a connection that connects and closes without sending anything
  tools sh -c 'socat -u /dev/null UNIX-CONNECT:/run/metrics-server/metric-server.sock'
  # a long line without a valid object
  tools sh -c "(head -c 200000 /dev/zero | tr '\\0' 'x'; echo) | socat -u - UNIX-CONNECT:/run/metrics-server/metric-server.sock"
  sleep 1
  check "server still runs after malformed input" running
  check "/health is 200 after malformed input" code 200 localhost:9099/health
  check "/metrics is served after malformed input" metrics
  check "malformed events are logged, not fatal" eval 'logs | grep -iE "unmarshal error|Unknown metric format"'
  check "no panic in the log" eval '! logs | grep -iE "panic|fatal"'
  send $sock '{"name":"e2e_after_bad_total","op":"inc","value":1}'
  waitcheck "valid event after malformed input is processed" 10 has '^e2e_after_bad_total 1$'
  check "unknown op is not exported" lacks '^e2e_unknown_op'
  check "malformed events are counted" has '^metrics_server_events_dropped_total\{reason="malformed"\} [1-9][0-9]*$'
  check "oversized data is counted" has '^metrics_server_events_dropped_total\{reason="oversized"\} [1-9][0-9]*$'

  # a name that is registered with other label keys: every such event is dropped and counted
  send $sock '{"name":"e2e_conflict_total","labels":{"a":"1"},"op":"inc","value":1}'
  waitcheck "first label set is registered" 10 has '^e2e_conflict_total\{a="1"\} 1$'
  send $sock '{"name":"e2e_conflict_total","labels":{"b":"1"},"op":"inc","value":1}'
  send $sock '{"name":"e2e_conflict_total","labels":{"b":"1"},"op":"inc","value":1}'
  waitcheck "every conflicting event is counted" 10 \
    has '^metrics_server_events_dropped_total\{reason="registration_conflict"\} 2$'
  check "conflicting label set is not exported" lacks '^e2e_conflict_total\{b='
  check "the conflict is logged" has_log 'cannot register it'
  finish
}

suite_shutdown() {
  # SIGTERM: /health turns 503 during -shutdown-delay, then the sockets are removed and the exit code is 0
  start shutdown -- -shutdown-delay 3s -uds-pool /run/metrics-server/pool.sock
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "/metrics is served" 15 metrics
  waitcheck "sockets exist" 10 eval 'volume_files | grep -x pool.sock'
  send $sock '{"name":"e2e_shutdown_total","op":"inc","value":1}'
  waitcheck "metric is processed" 10 has '^e2e_shutdown_total 1$'
  local t0=$SECONDS
  docker kill -s TERM "$CUR" >/dev/null
  sleep 1
  check "still running during -shutdown-delay" running
  check "/health is 503 during -shutdown-delay" code 503 localhost:9099/health
  check "/readyz is 503 during -shutdown-delay" code 503 localhost:9099/readyz
  check "/livez stays 200 during -shutdown-delay" code 200 localhost:9099/livez
  waitcheck "exits after the delay" 15 stopped
  local took=$((SECONDS - t0))
  check "exit took at least the -shutdown-delay (${took}s)" eval "[ $took -ge 3 ]"
  check "exit code 0" exit_code 0
  check "shutdown is logged" has_log 'Received signal: terminated'
  check "sockets are removed on shutdown" eval '[ -z "$(volume_files)" ]'
  finish

  # SIGINT behaves the same, without a delay
  start shutdown-int
  waitcheck "/metrics is served" 15 metrics
  docker kill -s INT "$CUR" >/dev/null
  waitcheck "SIGINT: exits" 10 stopped
  check "SIGINT: exit code 0" exit_code 0
  check "SIGINT: socket is removed" eval '[ -z "$(volume_files)" ]'
  finish
}

suite_restart() {
  # a socket left behind by a killed server must not stop the next start
  start restart
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "/metrics is served" 15 metrics
  docker kill -s KILL "$CUR" >/dev/null
  waitcheck "killed" 10 stopped
  check "stale socket is left in the volume" eval 'volume_files | grep -x metric-server.sock'
  docker start "$CUR" >/dev/null
  # the tools container joined the old network namespace of the server
  docker restart "$CUR-tools" >/dev/null
  waitcheck "server starts again" 15 metrics
  send $sock '{"name":"e2e_restart_total","op":"inc","value":1}'
  waitcheck "stale socket is replaced and accepts metrics" 10 has '^e2e_restart_total 1$'
  check "state is not kept across restarts" lacks '^e2e_before_restart'
  finish
}

suite_push() {
  # push mode: -remote enables it, metrics go to the fake vmagent
  local fake=$RUN-fake
  docker run -d --name "$fake" --network "$NET" --label e2e.run="$RUN" "$TIMG" e2e-fake >/dev/null
  local url=http://$fake:8429/api/v1/import/prometheus
  local fcurl=(docker exec "$fake" curl -sf)
  fposts() { "${fcurl[@]}" localhost:8429/posts; }
  fhas()   { fposts | grep -E -- "$1"; }
  fcount() { "${fcurl[@]}" localhost:8429/count; }
  waitcheck "fake vmagent is up" 15 "${fcurl[@]}" localhost:8429/count

  start push -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s -extra-labels env:e2e
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  check "push mode does not serve /metrics" eval '! metrics'
  send $sock '{"name":"e2e_push_total","help":"Pushed.","labels":{"job":"cron"},"op":"inc","value":2}'
  send $sock '{"name":"e2e_push_total","labels":{"job":"cron"},"op":"inc","value":3}'
  send $sock '{"name":"e2e_push_gauge","labels":{"job":"cron"},"op":"set","value":42}'
  send $sock '{"name":"e2e_push_hist","labels":{"job":"cron"},"op":"obs","bucket_custom":[1,10],"value":5}'
  waitcheck "counter is pushed with its deltas summed and extra labels" 15 \
    fhas '^e2e_push_total\{env="e2e",job="cron"\} 5$'
  waitcheck "gauge is pushed" 10 fhas '^e2e_push_gauge\{env="e2e",job="cron"\} 42$'
  waitcheck "histogram buckets are pushed" 10 fhas '^e2e_push_hist_bucket\{env="e2e",job="cron",le="10"\} 1$'
  waitcheck "histogram +Inf bucket is pushed" 10 fhas '^e2e_push_hist_bucket\{env="e2e",job="cron",le="\+Inf"\} 1$'
  waitcheck "histogram sum is pushed" 10 fhas '^e2e_push_hist_sum\{env="e2e",job="cron"\} 5$'
  check "help and type are pushed" fhas '^# TYPE e2e_push_total counter$'
  check "pushed to the vmagent import path with text/plain" fhas '^### POST 1 POST /api/v1/import/prometheus content-type=text/plain$'
  waitcheck "self-metrics are pushed" 10 fhas '^metrics_server_vmagent_push_total\{result="success"\} [0-9]+$'
  local n1 n2
  n1=$(fcount)
  sleep 3
  n2=$(fcount)
  check "pushes repeat on the interval ($n1 -> $n2)" eval "[ $n2 -gt $n1 ]"
  check "server logs the push mode" has_log 'Push-mode enabled'
  check "-push-format=auto picks text for the vmagent import path" has_log 'format text (-push-format=auto)'
  finish

  # explicit formats
  "${fcurl[@]}" -X POST localhost:8429/reset
  start push-text -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s -push-format text
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  send $sock '{"name":"e2e_text_total","op":"inc","value":4}'
  waitcheck "-push-format=text: metric is pushed as text" 15 fhas '^e2e_text_total 4$'
  check "-push-format=text: text/plain content type" fhas '^### POST 1 POST /api/v1/import/prometheus content-type=text/plain$'
  check "-push-format=text is logged" has_log 'format text (-push-format=text)'
  finish
  "${fcurl[@]}" -X POST localhost:8429/reset
  start push-rw -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s -push-format remote-write
  waitcheck "-push-format=remote-write: protobuf is pushed to any path" 15 \
    eval 'fposts | grep -a "^### POST 1 POST /api/v1/import/prometheus content-type=application/x-protobuf$"'
  check "-push-format=remote-write is logged" has_log 'format remote-write (-push-format=remote-write)'
  finish
  check "an invalid -push-format stops the start with a clear error" eval \
    "{ docker run --rm $IMG -remote=enabled -push-format=json 2>&1 || true; } | grep -F 'invalid -push-format' | grep -F 'want one of auto, text, remote-write'"
  check "an invalid -push-format exits non-zero" eval "! docker run --rm $IMG -remote=enabled -push-format=json >/dev/null 2>&1"

  # the final flush on SIGTERM delivers metrics that the interval has not pushed yet
  "${fcurl[@]}" -X POST localhost:8429/reset
  start push-flush -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1h
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  send $sock '{"name":"e2e_flush_total","labels":{"job":"cron"},"op":"inc","value":7}'
  sleep 1
  check "nothing is pushed before the interval" eval '[ "$(fcount)" = 0 ]'
  docker kill -s TERM "$CUR" >/dev/null
  waitcheck "exits" 15 stopped
  check "exit code 0" exit_code 0
  check "final flush on SIGTERM delivers the metric" fhas '^e2e_flush_total\{job="cron"\} 7$'
  finish

  # events written right before SIGTERM are processed before the final flush
  "${fcurl[@]}" -X POST localhost:8429/reset
  start push-drain -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1h
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  tools sh -c "i=0; while [ \$i -lt 200 ]; do echo '{\"name\":\"e2e_drain_total\",\"op\":\"inc\",\"value\":1}'; i=\$((i+1)); done | socat -u - UNIX-CONNECT:$sock"
  docker kill -s TERM "$CUR" >/dev/null
  waitcheck "exits" 15 stopped
  check "exit code 0" exit_code 0
  check "events sent right before SIGTERM are all in the final flush" fhas '^e2e_drain_total 200$'
  finish

  # a vmagent that rejects pushes must not break the server
  "${fcurl[@]}" -X POST localhost:8429/reset
  docker rm -f "$fake" >/dev/null
  docker run -d --name "$fake" --network "$NET" --label e2e.run="$RUN" "$TIMG" e2e-fake -fail-first 2 >/dev/null
  waitcheck "fake vmagent with failures is up" 15 "${fcurl[@]}" localhost:8429/count
  start push-retry -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  send $sock '{"name":"e2e_retry_total","op":"inc","value":1}'
  waitcheck "metrics arrive after rejected pushes" 20 fhas '^e2e_retry_total 1$'
  check "server runs after rejected pushes" running
  check "rejected pushes are logged" has_log 'server error 503'
  finish
  docker rm -f "$fake" >/dev/null 2>&1 || true
}

suite_prometheus() {
  # push mode against a real Prometheus with the remote write receiver; the
  # default -push-format=auto picks remote write for the /api/v1/write path
  local prom=$RUN-prom
  docker run -d --name "$prom" --network "$NET" --label e2e.run="$RUN" \
    --tmpfs /prometheus:mode=1777 "$PROM_IMG" \
    --config.file=/etc/prometheus/prometheus.yml --storage.tsdb.path=/prometheus \
    --web.enable-remote-write-receiver >/dev/null
  local url=http://$prom:9090/api/v1/write
  # pq <promql>: the /api/v1/query response for an instant query
  pq() { tools curl -sfG "http://$prom:9090/api/v1/query" --data-urlencode "query=$1"; }
  # pval <promql> <value>: the query has a sample with exactly this value
  pval() { pq "$1" | grep -F -- "\"$2\"]"; }
  # pok <promql>: the query succeeds; prints the response
  pok() { local r; r=$(pq "$1") && grep -F '"status":"success"' <<<"$r"; }
  # pempty <promql>: the query succeeds and has no result
  pempty() { pok "$1" | grep -F '"result":[]'; }
  # pnonempty <promql>: the query succeeds and has a result
  pnonempty() { local r; r=$(pok "$1") && ! grep -qF '"result":[]' <<<"$r"; }

  start prometheus -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s -extra-labels env:e2e
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "Prometheus is ready" 60 tools curl -sf "http://$prom:9090/-/ready"
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  check "-push-format=auto picks remote write for /api/v1/write" has_log 'format remote-write (-push-format=auto)'
  send $sock '{"name":"e2e_rw_total","help":"Pushed.","labels":{"job":"cron"},"op":"inc","value":2}'
  send $sock '{"name":"e2e_rw_total","labels":{"job":"cron"},"op":"inc","value":3}'
  send $sock '{"name":"e2e_rw_gauge","labels":{"job":"cron"},"op":"set","value":-3.5}'
  send $sock '{"name":"e2e_rw_hist","labels":{"job":"cron"},"op":"obs","bucket_custom":[1,10,100],"value":5}'
  # both carry the buckets: either event may create the histogram
  send $sock '{"name":"e2e_rw_hist","labels":{"job":"cron"},"op":"obs","bucket_custom":[1,10,100],"value":50}'
  waitcheck "counter arrives with its deltas summed and the extra labels" 20 \
    pval 'e2e_rw_total{env="e2e",job="cron"}' 5
  waitcheck "gauge arrives" 10 pval 'e2e_rw_gauge{env="e2e",job="cron"}' -3.5
  # every send is its own connection, so the observations can land in
  # different pushes: wait for both before checking the buckets
  waitcheck "histogram count" 10 pval 'e2e_rw_hist_count{env="e2e",job="cron"}' 2
  check "histogram bucket le=1" pval 'e2e_rw_hist_bucket{env="e2e",job="cron",le="1"}' 0
  check "histogram bucket le=10" pval 'e2e_rw_hist_bucket{env="e2e",job="cron",le="10"}' 1
  check "histogram bucket le=100" pval 'e2e_rw_hist_bucket{env="e2e",job="cron",le="100"}' 2
  check "histogram bucket le=+Inf" pval 'e2e_rw_hist_bucket{env="e2e",job="cron",le="+Inf"}' 2
  check "histogram sum" pval 'e2e_rw_hist_sum{env="e2e",job="cron"}' 55
  check "histogram_quantile works on the pushed buckets" pval 'histogram_quantile(0.5, e2e_rw_hist_bucket)' 10
  check "exactly 4 bucket series" eval "pq 'count(e2e_rw_hist_bucket)' | grep -F '\"4\"]'"
  waitcheck "self-metrics arrive" 10 pnonempty 'metrics_server_vmagent_push_total{result="success"} > 0'
  check "a failing query is not a nonempty result" eval "! pnonempty 'syntax error('"
  # later pushes carry newer timestamps and update the series
  send $sock '{"name":"e2e_rw_total","labels":{"job":"cron"},"op":"inc","value":1}'
  waitcheck "a later push updates the counter" 15 pval 'e2e_rw_total{env="e2e",job="cron"}' 6
  check "pushes are not rejected" eval '! has_log "client error"'
  finish

  # the final flush on SIGTERM reaches Prometheus
  start prometheus-flush -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1h
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  send $sock '{"name":"e2e_rw_flush_total","op":"inc","value":7}'
  sleep 1
  check "nothing is pushed before the interval" pempty e2e_rw_flush_total
  # the tools container shares the network of the server, query from another one
  local qcur=$CUR
  docker kill -s TERM "$CUR" >/dev/null
  waitcheck "exits" 15 stopped
  check "exit code 0" exit_code 0
  CUR=$RUN-prometheus-q
  docker run -d --name "$CUR-tools" --network "$NET" --label e2e.run="$RUN" "$TIMG" sleep 3600 >/dev/null
  waitcheck "final flush on SIGTERM delivers the metric" 15 pval e2e_rw_flush_total 7
  docker rm -f "$CUR-tools" >/dev/null 2>&1 || true
  CUR=$qcur
  finish

  # a series removed by the TTL clean-up gets a stale marker, so it is gone
  # from Prometheus at once instead of after the 5m lookback
  start prometheus-stale -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s \
    -metric-clean-up -metric-ttl 3s
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  send $sock '{"name":"e2e_rw_stale","op":"set","value":1}'
  waitcheck "series arrives" 20 pval e2e_rw_stale 1
  # no further events: the clean-up runs on its own timer
  waitcheck "series is stale after the TTL clean-up" 30 pempty e2e_rw_stale
  check "the clean-up removed it" has_log 'Deleted staled gauge metric e2e_rw_stale'
  finish

  # -push-format=text overrides auto: Prometheus rejects the text format, the
  # server logs it and keeps running
  start prometheus-text -- -remote=enabled -vmagent-url "$url" -vmagent-push-interval 1s -push-format text
  waitcheck "-push-format=text: Prometheus rejects the push, it is logged" 20 has_log 'vmagent push: client error 4'
  check "-push-format=text: server keeps running" running
  finish
  docker rm -f "$prom" >/dev/null 2>&1 || true
}

suite_pushgateway() {
  # the text format POSTed to a Pushgateway grouping key URL
  local pgw=$RUN-pgw
  docker run -d --name "$pgw" --network "$NET" --label e2e.run="$RUN" "$PGW_IMG" >/dev/null
  pgmetrics() { tools curl -sf "http://$pgw:9091/metrics"; }
  pghas()     { pgmetrics | grep -E -- "$1"; }

  start pushgateway -- -remote=enabled -vmagent-url "http://$pgw:9091/metrics/job/e2e" \
    -vmagent-push-interval 1s -extra-labels env:e2e
  local sock=/run/metrics-server/metric-server.sock
  waitcheck "Pushgateway is ready" 30 tools curl -sf "http://$pgw:9091/-/ready"
  waitcheck "socket exists" 15 eval 'volume_files | grep -x metric-server.sock'
  check "-push-format=auto picks text for the Pushgateway" has_log 'format text (-push-format=auto)'
  send $sock '{"name":"e2e_pgw_total","labels":{"kind":"cron"},"op":"inc","value":5}'
  send $sock '{"name":"e2e_pgw_gauge","labels":{"kind":"cron"},"op":"set","value":42}'
  send $sock '{"name":"e2e_pgw_hist","labels":{"kind":"cron"},"op":"obs","bucket_custom":[1,10],"value":5}'
  waitcheck "counter is in the job group with the extra labels" 20 \
    pghas '^e2e_pgw_total\{env="e2e",instance="",job="e2e",kind="cron"\} 5$'
  check "gauge" pghas '^e2e_pgw_gauge\{env="e2e",instance="",job="e2e",kind="cron"\} 42$'
  check "histogram bucket" pghas '^e2e_pgw_hist_bucket\{env="e2e",instance="",job="e2e",kind="cron",le="10"\} 1$'
  check "push time of the group" pghas '^push_time_seconds\{instance="",job="e2e"\} '
  check "no failed pushes in the group" pghas '^push_failure_time_seconds\{instance="",job="e2e"\} 0$'
  check "pushes are not rejected" eval '! has_log "client error"'
  finish
  docker rm -f "$pgw" >/dev/null 2>&1 || true
}

# ---------------------------------------------------------------- main

if [ "${1:-}" = -l ]; then printf '%s\n' "${SUITES[@]}"; exit 0; fi
SELECTED=("$@")
[ ${#SELECTED[@]} -eq 0 ] && SELECTED=("${SUITES[@]}")
for s in "${SELECTED[@]}"; do
  case " ${SUITES[*]} " in *" $s "*) ;; *) echo "unknown suite: $s (see -l)" >&2; exit 2 ;; esac
done

trap cleanup EXIT INT TERM
mkdir -p "$LOGDIR"
docker info >/dev/null 2>&1 || { echo "docker is not available" >&2; exit 2; }

if [ -z "${E2E_NO_BUILD:-}" ]; then
  echo "== build $IMG"
  docker build -q -f "$REPO/deployment/docker/Dockerfile" -t "$IMG" "$REPO" >/dev/null
  echo "== build $TIMG"
  docker build -q -f "$E2E/tools.Dockerfile" -t "$TIMG" "$E2E" >/dev/null
fi
docker network create "$NET" >/dev/null

# pull the third-party images up front, so their download time does not count
# against the waits of the suites
for s in "${SELECTED[@]}"; do
  case $s in
    prometheus)  docker pull -q "$PROM_IMG" >/dev/null ;;
    pushgateway) docker pull -q "$PGW_IMG" >/dev/null ;;
  esac
done

for SUITE in "${SELECTED[@]}"; do
  echo "== $SUITE"
  "suite_$SUITE"
done

echo
echo "passed: $PASS, failed: $FAIL"
if [ "$FAIL" -gt 0 ]; then
  printf '  FAILED: %s\n' "${FAILED[@]}"
  echo "container logs: $LOGDIR"
  exit 1
fi
