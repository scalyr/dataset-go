#!/usr/bin/env bash
#
# End-to-end test of a real OpenTelemetry Collector with contrib's
# `datasetexporter`: builds a collector from a contrib checkout (any branch, SHA
# or pull request) with a dataset-go checkout `replace`d in, sends it logs, and
# checks that the fake DataSet server (examples/dummy-server) received exactly
# as many events as were sent. When it builds, it runs `go mod tidy` in the two
# examples it builds, which rewrites their go.mod and go.sum in its checkout.
#
# Usage: scripts/run-collector-e2e.sh [--build-only] [--input filelog|otlp]
#                                     [--scenario delivery|outage] [--events N]
#   --build-only - check out contrib and build the binaries, run nothing
#   --input      - how the logs reach the collector (default: both)
#                  filelog: examples/logs-generator writes files, filelogreceiver tails them
#                  otlp:    contrib's telemetrygen sends them over OTLP/gRPC
#   --scenario   - what the server does (default: both)
#                  delivery: accepts everything
#                  outage:   answers 530 from the start, for E2E_OUTAGE_S seconds after the
#                            first failed request, then recovers
#   --events     - logs sent per run (default 200000)
#
# A run passes when the server counted exactly N events in total (fewer: lost,
# more: delivered twice), the collector shut down cleanly and, for outage, the
# server did fail requests. It counts, it does not identify events: k lost and
# k duplicated events would cancel out. Every run is attempted; the script fails if any failed.
# Each run appends one JSON line to ${E2E_OUT}/results.jsonl (events, requests,
# failures, bytes, seconds, events_per_s, mb_per_s, contrib and dataset-go SHAs;
# on Linux also the collector's CPU time and peak RSS, read from /proc once
# every event arrived, before the shutdown). scripts/compare-collector-e2e.sh
# compares two such files.
#
# Environment:
#   CONTRIB_DIR, CONTRIB_REPO, CONTRIB_REF - the contrib checkout, as for
#                    scripts/test-otel-contrib.sh (which does the checkout and
#                    applies scripts/otel-contrib-patches/). results.jsonl records them
#                    as given, so for an <owner>:<branch> ref contrib_sha is in the fork.
#   DATASET_GO_DIR - the dataset-go to build the exporter with (default: this checkout)
#   E2E_OUT        - results, logs and binaries (default: ./e2e-out)
#   E2E_OUTAGE_S   - length of the outage (default 10); the exporter retries a
#                    buffer for E2E_OUTAGE_S + 120 seconds before it drops it
#   E2E_TIMEOUT_S  - how long a run may take to deliver everything (default 600)
#   E2E_GEN_EXIT_S - how long telemetrygen may take to exit once every event
#                    arrived, before it is killed and the run fails (default 30)
#   E2E_FILES      - files the filelog input spreads the events over, one
#                    DataSet session each (default 4)
#   E2E_PREBUILT   - a directory with otelcol-e2e, telemetrygen, dummy-server and
#                    logs-generator: skip the checkout and the build (tests use it)
#   E2E_PROC       - where /proc is (default /proc; tests point it at a fixture)

set -euo pipefail

usage() {
  sed -n 's/^# \(Usage: .*\)/\1/p; s/^#  \{30,\}\(\[.*\)/\1/p' "$0" >&2
  exit 2
}
die() {
  echo "run-collector-e2e: $*" >&2
  exit 1
}

build_only=false
inputs=(filelog otlp)
scenarios=(delivery outage)
events=200000
while [[ $# -gt 0 ]]; do
  case "$1" in
  --build-only) build_only=true ;;
  --input)
    [[ $# -ge 2 && "$2" =~ ^(filelog|otlp)$ ]] || die "--input must be filelog or otlp"
    inputs=("$2")
    shift
    ;;
  --scenario)
    [[ $# -ge 2 && "$2" =~ ^(delivery|outage)$ ]] || die "--scenario must be delivery or outage"
    scenarios=("$2")
    shift
    ;;
  --events)
    [[ $# -ge 2 && "$2" =~ ^[1-9][0-9]*$ ]] || die "--events must be a positive integer"
    events="$2"
    shift
    ;;
  *) usage ;;
  esac
  shift
done

root="$(cd "$(dirname "$0")/.." && pwd -P)"
DATASET_GO_DIR="$(cd "${DATASET_GO_DIR:-${root}}" && pwd -P)"
E2E_OUT="${E2E_OUT:-${PWD}/e2e-out}"
E2E_OUTAGE_S="${E2E_OUTAGE_S:-10}"
E2E_TIMEOUT_S="${E2E_TIMEOUT_S:-600}"
E2E_FILES="${E2E_FILES:-4}"
E2E_GEN_EXIT_S="${E2E_GEN_EXIT_S:-30}"
for v in E2E_OUTAGE_S E2E_TIMEOUT_S E2E_FILES E2E_GEN_EXIT_S; do
  [[ "${!v}" =~ ^[1-9][0-9]*$ ]] || die "${v} must be a positive integer, got '${!v}'"
done
mkdir -p "${E2E_OUT}"
E2E_OUT="$(cd "${E2E_OUT}" && pwd -P)"
export GOTOOLCHAIN="${GOTOOLCHAIN:-auto}"

contrib_sha="prebuilt"
dataset_go_sha="$(git -C "${DATASET_GO_DIR}" rev-parse HEAD 2>/dev/null || echo unknown)"

# --- checkout and build -------------------------------------------------------

# render_manifest CONTRIB OUT : writes the ocb manifest, every @VERSION@ taken
# from contrib's own builder config, plus the replaces.
render_manifest() {
  local contrib="$1" out="$2" ref="${1}/cmd/otelcontribcol/builder-config.yaml" line mod ver
  [[ -f "${ref}" ]] || die "${ref} not found; cannot resolve component versions"
  : >"${out}"
  while IFS= read -r line; do
    [[ "${line}" == \#* ]] && continue
    line="${line//@OUTPUT_PATH@/${E2E_OUT}/otelcol}"
    if [[ "${line}" =~ gomod:\ ([^ ]+)\ @VERSION@ ]]; then
      mod="${BASH_REMATCH[1]}"
      ver="$(awk -v m="${mod}" '$2 == "gomod:" && $3 == m { print $4; exit }' "${ref}")"
      [[ -n "${ver}" ]] || die "${mod} is not in ${ref}; cannot resolve its version"
      line="${line//@VERSION@/${ver}}"
    fi
    echo "${line}" >>"${out}"
  done <"${root}/e2e/collector/builder-config.yaml.tmpl"
  # Every contrib module from the checkout, as contrib's own
  # internal/buildscripts/ocb-add-replaces.sh does: the components depend on
  # other contrib modules at versions that may not be released yet.
  echo "replaces:" >>"${out}"
  (cd "${contrib}" && find . -name go.mod -not -path './.*' -exec dirname {} \; | sort) | while read -r dir; do
    [[ "${dir}" == "." ]] && continue
    echo "  - github.com/open-telemetry/opentelemetry-collector-contrib${dir#.} => ${contrib}${dir#.}" >>"${out}"
  done
  echo "  - github.com/scalyr/dataset-go => ${DATASET_GO_DIR}" >>"${out}"
}

if [[ -n "${E2E_PREBUILT:-}" ]]; then
  bin="$(cd "${E2E_PREBUILT}" && pwd -P)"
  [[ -s "${bin}/contrib.sha" ]] && contrib_sha="$(<"${bin}/contrib.sha")"
else
  bin="${E2E_OUT}/bin"
  mkdir -p "${bin}"
  "${root}/scripts/test-otel-contrib.sh" --prepare
  CONTRIB_DIR="${CONTRIB_DIR:-${XDG_CACHE_HOME:-${HOME}/.cache}/dataset-go/opentelemetry-collector-contrib}"
  contrib="$(cd "${CONTRIB_DIR}" && pwd -P)"
  contrib_sha="$(git -C "${contrib}" rev-parse HEAD)"
  # For a later run with E2E_PREBUILT, so its results name the tested commit.
  echo "${contrib_sha}" >"${bin}/contrib.sha"

  builder_ver="$(awk '$1 == "go.opentelemetry.io/collector/cmd/builder" && $2 ~ /^v/ { print $2; exit }' "${contrib}/internal/tools/go.mod")"
  [[ -n "${builder_ver}" ]] || die "no go.opentelemetry.io/collector/cmd/builder in ${contrib}/internal/tools/go.mod"
  render_manifest "${contrib}" "${E2E_OUT}/builder-config.yaml"
  echo "Building the collector with ocb ${builder_ver} (dataset-go ${DATASET_GO_DIR} at ${dataset_go_sha})"
  go run "go.opentelemetry.io/collector/cmd/builder@${builder_ver}" --config "${E2E_OUT}/builder-config.yaml" # check-pins: allow contrib pins this version, the Go checksum database its hash
  cp "${E2E_OUT}/otelcol/otelcol-e2e" "${bin}/otelcol-e2e"
  echo "Building telemetrygen from the contrib checkout"
  (cd "${contrib}/cmd/telemetrygen" && go build -o "${bin}/telemetrygen" .)
  echo "Building dummy-server and logs-generator"
  # Tidied first, see scripts/run-stress-test.sh.
  (cd "${root}/examples/dummy-server" && go mod tidy && go build -o "${bin}/dummy-server" .)
  (cd "${root}/examples/logs-generator" && go mod tidy && go build -o "${bin}/logs-generator" .)
fi
command -v jq >/dev/null || die "jq is needed to write the results"
for b in otelcol-e2e telemetrygen dummy-server logs-generator; do
  [[ -x "${bin}/${b}" ]] || die "${bin}/${b} is missing or not executable"
done
if ${build_only}; then
  echo "Built into ${bin}"
  exit 0
fi

# --- runs -----------------------------------------------------------------------

pids=()
cleanup() {
  local p
  for p in ${pids[@]+"${pids[@]}"}; do kill "${p}" 2>/dev/null || true; done
}
trap cleanup EXIT

# stat FIELD JSON : a numeric field of the server's /stats answer
stat() { sed -n "s/.*\"$1\":\([0-9][0-9]*\).*/\1/p" <<<"$2"; }
now() { date +%s; }
# now_ms : wall clock in milliseconds. Runs take seconds, so whole seconds hide
# any change; bash < 5 (macOS) has no EPOCHREALTIME and falls back to them.
# The run's end is when the poll loop sees the last event, so its resolution
# is the loop's 0.2s sleep plus a curl, not a millisecond.
now_ms() {
  if [[ -n "${EPOCHREALTIME:-}" ]]; then
    local us="${EPOCHREALTIME/[.,]/}"
    echo $((us / 1000))
  else
    echo $(($(date +%s) * 1000))
  fi
}

# proc_usage PID : sets cpu_ms (user + system) and rss_kb (peak resident set) of
# a running process, or both to null where there is no /proc.
proc_usage() {
  local dir="${E2E_PROC:-/proc}/$1" stat ticks
  cpu_ms=null rss_kb=null
  stat="$(cat "${dir}/stat" 2>/dev/null)" || return 0
  # The name in field 2 is in parentheses and may hold spaces; utime and stime
  # are fields 14 and 15, so 12 and 13 after it.
  stat="${stat##*) }"
  local f
  read -r -a f <<<"${stat}"
  ticks="$(getconf CLK_TCK 2>/dev/null)" || ticks=100
  [[ "${f[11]:-}" =~ ^[0-9]+$ && "${f[12]:-}" =~ ^[0-9]+$ && "${ticks}" =~ ^[1-9][0-9]*$ ]] &&
    cpu_ms=$(((f[11] + f[12]) * 1000 / ticks))
  local hwm
  hwm="$(awk '$1 == "VmHWM:" { print $2 }' "${dir}/status" 2>/dev/null)" || hwm=""
  [[ "${hwm}" =~ ^[0-9]+$ ]] && rss_kb="${hwm}"
  return 0
}

# free_port : a port nothing listens on, for the OTLP receiver
free_port() {
  local p
  for p in $(seq 14317 14417); do
    if ! (exec 3<>"/dev/tcp/127.0.0.1/${p}") 2>/dev/null; then
      echo "${p}"
      return
    fi
  done
  die "no free port in 14317-14417"
}

# run_one INPUT SCENARIO : one run; returns non-zero when it failed
run_one() {
  local input="$1" scenario="$2" name="$1-$2" dir="${E2E_OUT}/$1-$2"
  rm -rf "${dir}" && mkdir -p "${dir}"
  echo "=== ${name}: ${events} events"

  # The outage starts with the server: started later, it can miss a fast input
  # that is delivered before it begins.
  local status=0
  [[ "${scenario}" == outage ]] && status=530
  "${bin}/dummy-server" -addr 127.0.0.1:0 -status "${status}" 2>"${dir}/server.log" &
  local server_pid=$!
  pids+=("${server_pid}")
  local addr="" _
  for _ in $(seq 100); do
    addr="$(sed -n 's/.*listening on \(.*\)$/\1/p' "${dir}/server.log")"
    [[ -n "${addr}" ]] && break
    kill -0 "${server_pid}" 2>/dev/null || break
    sleep 0.1
  done
  [[ -n "${addr}" ]] || { echo "${name}: dummy-server did not start: $(cat "${dir}/server.log")"; return 1; }
  local url="http://${addr}"

  export E2E_SERVER_URL="${url}"
  export E2E_RETRY_MAX_ELAPSED="$((E2E_OUTAGE_S + 120))s"
  local configs=(--config "${root}/e2e/collector/config-common.yaml" --config "${root}/e2e/collector/config-${input}.yaml")
  if [[ "${input}" == filelog ]]; then
    # Each file gets its share; the last one the remainder.
    local per=$((events / E2E_FILES)) f n
    for f in $(seq "${E2E_FILES}"); do
      n=${per}
      [[ ${f} -eq ${E2E_FILES} ]] && n=$((events - per * (E2E_FILES - 1)))
      [[ ${n} -gt 0 ]] && "${bin}/logs-generator" -lines "${n}" -seed "${f}" >"${dir}/input-${f}.log"
    done
    export E2E_LOG_GLOB="${dir}/input-*.log"
  else
    local port
    port="$(free_port)"
    export E2E_OTLP_ENDPOINT="127.0.0.1:${port}"
  fi

  local start
  start="$(now_ms)"
  "${bin}/otelcol-e2e" "${configs[@]}" >"${dir}/collector.log" 2>&1 &
  local col_pid=$!
  pids+=("${col_pid}")

  local gen_rc=0 gen_pid="" _
  if [[ "${input}" == otlp ]]; then
    # In the background: during an outage the collector holds telemetrygen back
    # (block_on_overflow), and only the loop below ends the outage.
    # telemetrygen retries the connection, so it may start before the receiver
    # listens. --rate 0: as fast as possible (the default is 1 log per second).
    # --timeout: one export may wait out the whole outage (the default is 10s,
    # after which telemetrygen exits and the rest of its logs is never sent).
    # One process, started directly, so that gen_pid is telemetrygen itself and
    # a kill stops it: a leftover one would send into the next run's collector.
    # --logs is per worker, so the largest worker count up to 4 that divides N.
    local workers=4
    while [[ $((events % workers)) -ne 0 ]]; do workers=$((workers - 1)); done
    "${bin}/telemetrygen" logs --otlp-insecure --otlp-endpoint "${E2E_OTLP_ENDPOINT}" --rate 0 \
      --timeout "$((E2E_OUTAGE_S + 120))s" --workers "${workers}" --logs "$((events / workers))" \
      >"${dir}/telemetrygen.log" 2>&1 &
    gen_pid=$!
    pids+=("${gen_pid}")
  fi

  # outage: down until the first failure is seen, then E2E_OUTAGE_S more seconds
  local stats received=0 failed_req=0 down=false outage_end=0 deadline=$(($(now) + E2E_TIMEOUT_S))
  [[ "${scenario}" == outage ]] && down=true
  while :; do
    stats="$(curl -fsS "${url}/stats" 2>/dev/null || true)" # check-pins: allow local dummy server
    received="$(stat events "${stats}")"
    received="${received:-0}"
    failed_req="$(stat failures "${stats}")"
    failed_req="${failed_req:-0}"
    if ${down}; then
      if [[ ${outage_end} -eq 0 && ${failed_req} -gt 0 ]]; then
        outage_end=$(($(now) + E2E_OUTAGE_S))
        echo "${name}: first request failed, the server recovers in ${E2E_OUTAGE_S}s"
      elif [[ ${outage_end} -gt 0 && $(now) -ge ${outage_end} ]]; then
        curl -fsS "${url}/params?http_code=200" >/dev/null # check-pins: allow local dummy server
        down=false
        echo "${name}: outage ended after ${failed_req} failed requests"
      fi
    fi
    if ! ${down} && [[ ${received} -ge ${events} ]]; then
      break
    fi
    if [[ -n "${gen_pid}" ]] && ! kill -0 "${gen_pid}" 2>/dev/null; then
      wait "${gen_pid}" || gen_rc=$?
      gen_pid=""
      [[ ${gen_rc} -eq 0 ]] || { echo "${name}: telemetrygen failed, see telemetrygen.log"; break; }
    fi
    kill -0 "${col_pid}" 2>/dev/null || { echo "${name}: the collector exited early"; break; }
    [[ $(now) -lt ${deadline} ]] || { echo "${name}: timed out after ${E2E_TIMEOUT_S}s"; break; }
    sleep 0.2
  done
  local ms=$(($(now_ms) - start))
  [[ ${ms} -gt 0 ]] || ms=1
  local cpu_ms rss_kb
  proc_usage "${col_pid}"

  if [[ -n "${gen_pid}" ]]; then
    # Everything arrived: telemetrygen is only exiting, give it E2E_GEN_EXIT_S. Otherwise
    # the run failed already, so stop it, and report why it failed, not the kill.
    if [[ ${received} -ge ${events} ]]; then
      for _ in $(seq $((E2E_GEN_EXIT_S * 10))); do
        kill -0 "${gen_pid}" 2>/dev/null || break
        sleep 0.1
      done
      if kill -0 "${gen_pid}" 2>/dev/null; then
        kill -KILL "${gen_pid}" 2>/dev/null || true
        echo "${name}: telemetrygen did not exit within ${E2E_GEN_EXIT_S}s of the last event"
      fi
      wait "${gen_pid}" || gen_rc=$?
    else
      kill "${gen_pid}" 2>/dev/null || true
      wait "${gen_pid}" 2>/dev/null || true
    fi
  fi

  # Shut the collector down and count again: a late retry would show up here.
  # Bounded: the exporter may wait retry_shutdown_timeout (60s) for buffers.
  local col_rc=0
  kill -TERM "${col_pid}" 2>/dev/null || true
  for _ in $(seq 900); do
    kill -0 "${col_pid}" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "${col_pid}" 2>/dev/null; then
    kill -KILL "${col_pid}" 2>/dev/null || true
    echo "${name}: the collector did not stop within 90s"
  fi
  wait "${col_pid}" || col_rc=$?
  stats="$(curl -fsS "${url}/stats" 2>/dev/null || true)" # check-pins: allow local dummy server
  kill -TERM "${server_pid}" 2>/dev/null || true
  wait "${server_pid}" 2>/dev/null || true
  # All of this run's processes are reaped: their PIDs may be reused, so the
  # EXIT trap must not kill them.
  pids=()

  received="$(stat events "${stats}")"
  local requests failures bytes_raw bytes_comp
  requests="$(stat requests "${stats}")"
  failures="$(stat failures "${stats}")"
  bytes_raw="$(stat bytesRaw "${stats}")"
  bytes_comp="$(stat bytesCompressed "${stats}")"
  received="${received:-0}" requests="${requests:-0}" failures="${failures:-0}"
  bytes_raw="${bytes_raw:-0}" bytes_comp="${bytes_comp:-0}"

  local verdict=pass reason="the server received exactly ${events} events"
  if [[ ${gen_rc} -ne 0 ]]; then
    verdict=fail reason="telemetrygen exited with ${gen_rc}"
  elif [[ ${received} -lt ${events} ]]; then
    verdict=fail reason="lost $((events - received)) events"
  elif [[ ${received} -gt ${events} ]]; then
    verdict=fail reason="$((received - events)) events delivered twice"
  elif [[ "${scenario}" == outage && ${failures} -eq 0 ]]; then
    verdict=fail reason="the server failed no request, so the outage tested nothing"
  elif [[ ${col_rc} -ne 0 ]]; then
    verdict=fail reason="the collector exited with ${col_rc} on shutdown"
  fi

  # jq, not printf: refs and reasons are user input and must be escaped.
  jq -nc --arg input "${input}" --arg scenario "${scenario}" --arg verdict "${verdict}" --arg reason "${reason}" \
    --argjson events_expected "${events}" --argjson events "${received}" --argjson requests "${requests}" \
    --argjson failures "${failures}" --argjson bytes_raw "${bytes_raw}" --argjson bytes_compressed "${bytes_comp}" \
    --argjson ms "${ms}" --argjson collector_cpu_ms "${cpu_ms}" --argjson collector_peak_rss_kb "${rss_kb}" \
    --arg contrib_repo "${CONTRIB_REPO:-https://github.com/open-telemetry/opentelemetry-collector-contrib.git}" \
    --arg contrib_ref "${CONTRIB_REF:-main}" --arg contrib_sha "${contrib_sha}" --arg dataset_go_sha "${dataset_go_sha}" \
    '{$input, $scenario, $verdict, $reason, $events_expected, $events, $requests, $failures, $bytes_raw,
      $bytes_compressed, seconds: ($ms / 1000), events_per_s: ($events * 1000 / $ms | floor),
      mb_per_s: ($bytes_raw * 1000 / $ms / 1048576 * 100 | round / 100),
      $collector_cpu_ms, $collector_peak_rss_kb,
      $contrib_repo, $contrib_ref, $contrib_sha, $dataset_go_sha}' >>"${E2E_OUT}/results.jsonl"
  echo "${name}: ${verdict}: ${reason} (${received}/${events} events, ${failures} failed requests, $((ms / 1000)).$(printf %03d $((ms % 1000)))s)"
  [[ "${verdict}" == pass ]]
}

: >"${E2E_OUT}/results.jsonl"
failed=0
for input in "${inputs[@]}"; do
  for scenario in "${scenarios[@]}"; do
    run_one "${input}" "${scenario}" || failed=$((failed + 1))
  done
done
echo "Results in ${E2E_OUT}/results.jsonl"
[[ ${failed} -eq 0 ]] || die "${failed} run(s) failed"
