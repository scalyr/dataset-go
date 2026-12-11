#!/usr/bin/env bash
#
# Tests for scripts/run-collector-e2e.sh. Runs offline: E2E_PREBUILT points at
# fake otelcol-e2e, telemetrygen, dummy-server and logs-generator binaries, and a
# fake `curl` first on PATH answers /stats with FAKE_EVENTS and FAKE_FAILURES.
# The build is tested against a local "contrib" repo with a fake `go`.
#
# Usage: scripts/run-collector-e2e_test.sh

set -uo pipefail

script="$(cd "$(dirname "$0")" && pwd)/run-collector-e2e.sh"
repo_root="$(cd "$(dirname "$0")/.." && pwd)"
work=$(mktemp -d)
work="$(cd "${work}" && pwd -P)"
trap 'rm -rf "${work}"' EXIT

passed=0
failed=0
pass() {
  passed=$((passed + 1))
  echo "ok   - $1"
}
fail() {
  failed=$((failed + 1))
  echo "FAIL - $1" >&2
  if [[ -n "${2:-}" ]]; then echo "       $2" >&2; fi
}

export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.com
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.com
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1

# --- fakes ---------------------------------------------------------------------
# Each appends "<tool> <args>" to CALL_LOG.
prebuilt="${work}/prebuilt"
mkdir -p "${prebuilt}" "${work}/bin"
cat >"${prebuilt}/dummy-server" <<'EOF'
#!/usr/bin/env bash
# The trap first: the driver may send TERM as soon as the process exists.
trap 'exit 0' TERM
echo "dummy-server $*" >>"${CALL_LOG}"
echo "dummy-server: listening on 127.0.0.1:1" >&2
while :; do sleep 0.1; done
EOF
cat >"${prebuilt}/otelcol-e2e" <<'EOF'
#!/usr/bin/env bash
trap 'exit ${FAKE_COL_RC:-0}' TERM
# Its own /proc entry for E2E_PROC, as Linux would have it (utime 250, stime
# 50 ticks; the name has a space and a parenthesis), before the driver can read it.
if [[ -n "${FAKE_PROC:-}" ]]; then
  mkdir -p "${FAKE_PROC}/$$"
  echo "$$ (otel col) ${FAKE_STAT_TAIL-S 1 1 1 0 -1 4194304 0 0 0 0 250 50 0 0 20 0 1}" >"${FAKE_PROC}/$$/stat"
  printf 'Name:\totelcol\nVmHWM:\t   20480 kB\nVmRSS:\t   10240 kB\n' >"${FAKE_PROC}/$$/status"
fi
# Only now may the driver see the events and send TERM (see the fake curl):
# a TERM before the trap above would kill bash with 143.
: >"${CALL_LOG}.colready"
echo "otelcol-e2e $*" >>"${CALL_LOG}"
[[ -z "${FAKE_COL_EARLY:-}" ]] || exit 3
while :; do sleep 0.1; done
EOF
cat >"${prebuilt}/telemetrygen" <<'EOF'
#!/usr/bin/env bash
echo "telemetrygen $*" >>"${CALL_LOG}"
echo $$ >"${CALL_LOG}.genpid"
[[ -z "${FAKE_GEN_HANG:-}" ]] || while :; do sleep 0.1; done
exit "${FAKE_GEN_RC:-0}"
EOF
cat >"${prebuilt}/logs-generator" <<'EOF'
#!/usr/bin/env bash
echo "logs-generator $*" >>"${CALL_LOG}"
while [[ $# -gt 0 ]]; do [[ "$1" == -lines ]] && n="$2"; shift; done
for _ in $(seq "${n}"); do echo "5 hello"; done
EOF
cat >"${work}/bin/curl" <<'EOF'
#!/usr/bin/env bash
url="${*: -1}"
echo "curl ${url}" >>"${CALL_LOG}"
case "${url}" in
*/stats)
  events=0
  [[ -e "${CALL_LOG}.colready" ]] && events="${FAKE_EVENTS:-0}"
  printf '{"requests":%d,"failures":%d,"events":%d,"bytesCompressed":100,"bytesRaw":2097152}\n' \
    "$((${FAKE_FAILURES:-0} + 1))" "${FAKE_FAILURES:-0}" "${events}" ;;
*/params*) echo '{}' ;;
*) exit 7 ;;
esac
EOF
chmod +x "${prebuilt}"/* "${work}/bin/curl"

# run [ARGS...] : runs the script on the fakes; sets out, rc, calls, results.
run() {
  : >"${work}/calls.log"
  rm -rf "${work}/out" "${work}/calls.log.colready" "${work}/calls.log.tidied"
  out=$(PATH="${work}/bin:${PATH}" CALL_LOG="${work}/calls.log" E2E_PREBUILT="${E2E_PREBUILT-${prebuilt}}" \
    E2E_OUT="${work}/out" E2E_OUTAGE_S="${E2E_OUTAGE_S:-1}" E2E_TIMEOUT_S="${E2E_TIMEOUT_S:-20}" \
    "${script}" "$@" 2>&1)
  rc=$?
  calls=$(cat "${work}/calls.log")
  results=$(cat "${work}/out/results.jsonl" 2>/dev/null)
}

json_ok() { python3 -I -c 'import json,sys
for line in sys.stdin:
    d = json.loads(line)
    for k in ("input","scenario","verdict","reason","events_expected","events","requests","failures",
              "bytes_raw","bytes_compressed","seconds","events_per_s","mb_per_s","contrib_repo",
              "contrib_ref","contrib_sha","dataset_go_sha","collector_cpu_ms","collector_peak_rss_kb"):
        assert k in d, k
    for k in ("collector_cpu_ms", "collector_peak_rss_kb"):
        assert d[k] is None or isinstance(d[k], int), (k, d[k])
    assert isinstance(d["seconds"], (int, float)) and d["seconds"] > 0, d["seconds"]
    assert d["events_per_s"] == int(d["events"] / d["seconds"] + 1e-9), (d["events_per_s"], d["seconds"])
    assert d["verdict"] in ("pass", "fail"), d["verdict"]
    assert isinstance(d["mb_per_s"], (int, float)), d["mb_per_s"]
    assert isinstance(d["events"], int), d["events"]' <<<"$1"; }

# --- happy path ----------------------------------------------------------------
FAKE_EVENTS=10 run --input filelog --scenario delivery --events 10
if [[ ${rc} -eq 0 && "${out}" == *"filelog-delivery: pass: the server received exactly 10 events"* &&
  "${calls}" == *"dummy-server -addr 127.0.0.1:0 -status 0"* ]]; then
  pass "filelog delivery passes when the server counted every event"
else
  fail "filelog delivery passes when the server counted every event" "rc=${rc} out=${out}"
fi
if json_ok "${results}" && [[ "${results}" == *'"verdict":"pass"'* && "${results}" == *'"events":10,'* ]]; then
  pass "the result is one JSON line with every field"
else
  fail "the result is one JSON line with every field" "results=${results}"
fi
if [[ "${calls}" == *"otelcol-e2e --config ${repo_root}/e2e/collector/config-common.yaml --config ${repo_root}/e2e/collector/config-filelog.yaml"* ]]; then
  pass "the collector gets the common and the filelog config"
else
  fail "the collector gets the common and the filelog config" "calls=${calls}"
fi

# --- edge: the events are split over E2E_FILES files, the last takes the rest ---
FAKE_EVENTS=10 E2E_FILES=3 run --input filelog --scenario delivery --events 10
counts=""
for f in 1 2 3; do counts+="$(wc -l <"${work}/out/filelog-delivery/input-${f}.log" | tr -d ' ') "; done
if [[ ${rc} -eq 0 && "${counts}" == "3 3 4 " && "${calls}" == *"-seed 3"* ]]; then
  pass "filelog spreads the events over E2E_FILES files with distinct seeds"
else
  fail "filelog spreads the events over E2E_FILES files with distinct seeds" "rc=${rc} counts=${counts}"
fi

# --- edge: one event, fewer events than files: no empty files are generated ---
FAKE_EVENTS=1 E2E_FILES=4 run --input filelog --scenario delivery --events 1
if [[ ${rc} -eq 0 && "$(grep -c '^logs-generator' <<<"${calls}")" == 1 ]]; then
  pass "a single event makes a single file"
else
  fail "a single event makes a single file" "rc=${rc} calls=${calls}"
fi

# --- happy: otlp runs one telemetrygen with the most workers (up to 4) that divide N ---
for n_w in "12 4 3" "9 3 3" "7 1 7"; do
  read -r n w per <<<"${n_w}"
  FAKE_EVENTS=${n} run --input otlp --scenario delivery --events "${n}"
  gen=$(grep '^telemetrygen' <<<"${calls}")
  if [[ ${rc} -eq 0 && "$(wc -l <<<"${gen}" | tr -d ' ')" == 1 && "${gen}" == *"--workers ${w} --logs ${per}"* &&
    "${gen}" == *"--rate 0"* && "${gen}" == *"--timeout 121s"* && "${calls}" == *"config-otlp.yaml"* ]]; then
    pass "otlp sends ${n} events as ${w} workers x ${per}, --rate 0, a timeout longer than the outage"
  else
    fail "otlp sends ${n} events as ${w} workers x ${per}, --rate 0, a timeout longer than the outage" "rc=${rc} gen=${gen}"
  fi
done

# --- sad: fewer or more events than sent fail the run, with the difference ---
FAKE_EVENTS=9 run --input filelog --scenario delivery --events 10
if [[ ${rc} -ne 0 && "${out}" == *"fail: lost 1 events"* && "${out}" == *"1 run(s) failed"* && "${results}" == *'"verdict":"fail"'* ]]; then
  pass "a missing event fails the run as lost"
else
  fail "a missing event fails the run as lost" "rc=${rc} out=${out}"
fi
FAKE_EVENTS=12 run --input filelog --scenario delivery --events 10
if [[ ${rc} -ne 0 && "${out}" == *"fail: 2 events delivered twice"* ]]; then
  pass "an extra event fails the run as delivered twice"
else
  fail "an extra event fails the run as delivered twice" "rc=${rc} out=${out}"
fi

# --- happy: outage starts the server failing and recovers it after the first failure ---
FAKE_EVENTS=10 FAKE_FAILURES=3 run --input filelog --scenario outage --events 10
if [[ ${rc} -eq 0 && "${calls}" == *"-status 530"* && "${calls}" == *"/params?http_code=200"* &&
  "${out}" == *"outage ended after 3 failed requests"* ]]; then
  pass "outage starts the server with 530 and recovers it with http_code=200"
else
  fail "outage starts the server with 530 and recovers it with http_code=200" "rc=${rc} out=${out} calls=${calls}"
fi

# --- sad: an outage without a failed request proves nothing ---
FAKE_EVENTS=10 FAKE_FAILURES=0 E2E_TIMEOUT_S=2 run --input filelog --scenario outage --events 10
if [[ ${rc} -ne 0 && "${out}" == *"the server failed no request"* ]]; then
  pass "an outage with no failed request fails the run"
else
  fail "an outage with no failed request fails the run" "rc=${rc} out=${out}"
fi

# --- sad: a failing telemetrygen fails the run at once, not at the timeout ---
start=$(date +%s)
FAKE_EVENTS=0 FAKE_GEN_RC=1 E2E_TIMEOUT_S=30 run --input otlp --scenario delivery --events 10
took=$(($(date +%s) - start))
if [[ ${rc} -ne 0 && "${out}" == *"telemetrygen exited with 1"* && ${took} -lt 15 ]]; then
  pass "a failing telemetrygen fails the run without waiting for the timeout"
else
  fail "a failing telemetrygen fails the run without waiting for the timeout" "rc=${rc} took=${took}s out=${out}"
fi

# --- sad: a telemetrygen still sending at the timeout is stopped, and the run fails as lost ---
rm -f "${work}/calls.log.genpid"
FAKE_EVENTS=0 FAKE_GEN_HANG=1 E2E_TIMEOUT_S=1 run --input otlp --scenario delivery --events 10
genpid=$(cat "${work}/calls.log.genpid" 2>/dev/null)
if [[ ${rc} -ne 0 && "${out}" == *"lost 10 events"* && "${out}" != *"telemetrygen exited"* && -n "${genpid}" ]] &&
  ! kill -0 "${genpid}" 2>/dev/null; then
  pass "a telemetrygen left running at the timeout is killed and the run is reported as lost"
else
  fail "a telemetrygen left running at the timeout is killed and the run is reported as lost" "rc=${rc} pid=${genpid} out=${out}"
  [[ -z "${genpid}" ]] || kill "${genpid}" 2>/dev/null
fi

# --- sad: a telemetrygen that does not exit after every event arrived is killed ---
rm -f "${work}/calls.log.genpid"
start=$(date +%s)
FAKE_EVENTS=10 FAKE_GEN_HANG=1 E2E_GEN_EXIT_S=1 run --input otlp --scenario delivery --events 10
took=$(($(date +%s) - start))
genpid=$(cat "${work}/calls.log.genpid" 2>/dev/null)
if [[ ${rc} -ne 0 && "${out}" == *"telemetrygen did not exit within 1s of the last event"* && ${took} -lt 15 &&
  -n "${genpid}" ]] && ! kill -0 "${genpid}" 2>/dev/null; then
  pass "a telemetrygen hanging after the last event is killed after E2E_GEN_EXIT_S and fails the run"
else
  fail "a telemetrygen hanging after the last event is killed after E2E_GEN_EXIT_S and fails the run" "rc=${rc} took=${took}s out=${out}"
  [[ -z "${genpid}" ]] || kill "${genpid}" 2>/dev/null
fi

# --- sad: timeout, early collector exit, and a failed shutdown ---
FAKE_EVENTS=0 E2E_TIMEOUT_S=1 run --input filelog --scenario delivery --events 10
if [[ ${rc} -ne 0 && "${out}" == *"timed out after 1s"* && "${out}" == *"lost 10 events"* ]]; then
  pass "a run that never delivers times out and fails"
else
  fail "a run that never delivers times out and fails" "rc=${rc} out=${out}"
fi
FAKE_EVENTS=0 FAKE_COL_EARLY=1 run --input filelog --scenario delivery --events 10
if [[ ${rc} -ne 0 && "${out}" == *"the collector exited early"* ]]; then
  pass "a collector that exits early fails the run"
else
  fail "a collector that exits early fails the run" "rc=${rc} out=${out}"
fi
FAKE_EVENTS=10 FAKE_COL_RC=4 run --input filelog --scenario delivery --events 10
if [[ ${rc} -ne 0 && "${out}" == *"the collector exited with 4 on shutdown"* ]]; then
  pass "a collector that fails its shutdown fails the run"
else
  fail "a collector that fails its shutdown fails the run" "rc=${rc} out=${out}"
fi

# --- happy: all runs are attempted, even after one failed ---
FAKE_EVENTS=9 run --events 10
if [[ ${rc} -ne 0 && "$(wc -l <<<"${results}" | tr -d ' ')" == 4 && "${out}" == *"4 run(s) failed"* ]]; then
  pass "the default runs both inputs and both scenarios, each attempted"
else
  fail "the default runs both inputs and both scenarios, each attempted" "rc=${rc} results=${results}"
fi

# --- conformance: a ref with quotes and backslashes still gives valid JSON ---
FAKE_EVENTS=1 CONTRIB_REF='feat/"x"\y' run --input filelog --scenario delivery --events 1
if [[ ${rc} -eq 0 ]] && json_ok "${results}" && [[ "${results}" == *'feat/\"x\"\\y'* ]]; then
  pass "a contrib ref with quotes and backslashes is escaped in the JSON"
else
  fail "a contrib ref with quotes and backslashes is escaped in the JSON" "results=${results}"
fi

# --- happy: the collector's CPU time and peak RSS come from its /proc entry ---
ticks=$(getconf CLK_TCK)
FAKE_EVENTS=1 FAKE_PROC="${work}/proc" E2E_PROC="${work}/proc" run --input filelog --scenario delivery --events 1
cpu=$(jq -r .collector_cpu_ms <<<"${results}" 2>/dev/null)
rss=$(jq -r .collector_peak_rss_kb <<<"${results}" 2>/dev/null)
if [[ ${rc} -eq 0 ]] && json_ok "${results}" && [[ "${cpu}" == "$((300 * 1000 / ticks))" && "${rss}" == 20480 ]]; then
  pass "collector_cpu_ms is utime + stime and collector_peak_rss_kb is VmHWM"
else
  fail "collector_cpu_ms is utime + stime and collector_peak_rss_kb is VmHWM" "rc=${rc} cpu=${cpu} rss=${rss} results=${results}"
fi

# --- edge: no /proc, or a malformed entry, leaves them null and the run passes ---
mkdir -p "${work}/noproc"
for case in "noproc|" "short|S 1 2" "words|S 1 1 1 0 -1 4194304 0 0 0 0 x y 0 0"; do
  label="${case%%|*}" tail="${case#*|}"
  proc="${work}/proc-${label}"
  [[ "${label}" == noproc ]] && proc="${work}/noproc"
  if [[ "${label}" == noproc ]]; then
    FAKE_EVENTS=1 E2E_PROC="${proc}" run --input filelog --scenario delivery --events 1
  else
    FAKE_EVENTS=1 FAKE_PROC="${proc}" FAKE_STAT_TAIL="${tail}" E2E_PROC="${proc}" run --input filelog --scenario delivery --events 1
  fi
  cpu=$(jq -r .collector_cpu_ms <<<"${results}" 2>/dev/null)
  rss=$(jq -r .collector_peak_rss_kb <<<"${results}" 2>/dev/null)
  want_rss=20480
  [[ "${label}" == noproc ]] && want_rss=null
  if [[ ${rc} -eq 0 ]] && json_ok "${results}" && [[ "${cpu}" == null && "${rss}" == "${want_rss}" ]]; then
    pass "a ${label} /proc entry gives a null CPU time, and the run passes"
  else
    fail "a ${label} /proc entry gives a null CPU time, and the run passes" "rc=${rc} cpu=${cpu} rss=${rss} out=${out}"
  fi
done

# --- conformance: the run's time is in seconds with milliseconds, and the log line agrees ---
FAKE_EVENTS=1 run --input filelog --scenario delivery --events 1
secs=$(jq -r .seconds <<<"${results}" 2>/dev/null)
if [[ ${rc} -eq 0 && "${secs}" =~ ^[0-9]+(\.[0-9]{1,3})?$ && "${out}" =~ \(1/1\ events,\ 0\ failed\ requests,\ [0-9]+\.[0-9]{3}s\) ]]; then
  pass "seconds has at most three decimals and the log shows them"
else
  fail "seconds has at most three decimals and the log shows them" "secs=${secs} out=${out}"
fi

# --- sad: invalid arguments and settings are rejected ---
for args in "--input syslog" "--input" "--scenario chaos" "--events 0" "--events -5" "--events 1e3" "--bogus"; do
  read -r -a a <<<"${args}"
  run "${a[@]}"
  if [[ ${rc} -ne 0 && -z "${calls}" ]]; then
    pass "'${args}' is rejected before anything runs"
  else
    fail "'${args}' is rejected before anything runs" "rc=${rc} out=${out}"
  fi
done
for v in E2E_FILES E2E_OUTAGE_S E2E_TIMEOUT_S E2E_GEN_EXIT_S; do
  out=$(env "${v}=zero" PATH="${work}/bin:${PATH}" CALL_LOG="${work}/calls.log" E2E_PREBUILT="${prebuilt}" \
    E2E_OUT="${work}/out" "${script}" 2>&1)
  rc=$?
  if [[ ${rc} -ne 0 && "${out}" == *"${v} must be a positive integer"* ]]; then
    pass "a non-numeric ${v} is rejected"
  else
    fail "a non-numeric ${v} is rejected" "rc=${rc} out=${out}"
  fi
done
mkdir -p "${work}/partial"
cp "${prebuilt}/dummy-server" "${work}/partial/"
E2E_PREBUILT="${work}/partial" run --events 10
if [[ ${rc} -ne 0 && "${out}" == *"otelcol-e2e is missing"* ]]; then
  pass "a missing prebuilt binary is reported"
else
  fail "a missing prebuilt binary is reported" "rc=${rc} out=${out}"
fi

# --- seam: the build resolves versions from contrib and replaces every module ---
upstream="${work}/upstream.git"
seed="${work}/seed"
git init --quiet --bare --initial-branch=main "${upstream}"
git init --quiet --initial-branch=main "${seed}"
mkdir -p "${seed}/exporter/datasetexporter" "${seed}/receiver/filelogreceiver" "${seed}/cmd/otelcontribcol" \
  "${seed}/internal/tools" "${seed}/cmd/telemetrygen" "${seed}/.github/fake"
for m in exporter/datasetexporter receiver/filelogreceiver cmd/telemetrygen internal/tools .github/fake; do
  echo "module example.com/${m}" >"${seed}/${m}/go.mod"
done
cat >"${seed}/cmd/otelcontribcol/builder-config.yaml" <<'EOF'
receivers:
  - gomod: go.opentelemetry.io/collector/receiver/otlpreceiver v0.9.1-core
  - gomod: github.com/open-telemetry/opentelemetry-collector-contrib/receiver/filelogreceiver v0.9.0
exporters:
  - gomod: github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datasetexporter v0.8.0
providers:
  - gomod: go.opentelemetry.io/collector/confmap/provider/envprovider v1.2.3
  - gomod: go.opentelemetry.io/collector/confmap/provider/fileprovider v1.2.4
EOF
printf 'module tools\n\ntool (\n\tgo.opentelemetry.io/collector/cmd/builder\n)\n\nrequire (\n\tgo.opentelemetry.io/collector/cmd/builder v0.9.9 // indirect\n)\n' \
  >"${seed}/internal/tools/go.mod"
git -C "${seed}" add -A
git -C "${seed}" commit --quiet -m one
git -C "${seed}" push --quiet "${upstream}" main
# Fake `go`: `go run <builder>@<v> --config X` copies the manifest and makes the
# collector at dist.output_path; `go build -o OUT` makes OUT.
cat >"${work}/bin/go" <<'EOF'
#!/usr/bin/env bash
echo "go $*" >>"${CALL_LOG}"
case "$1" in
mod)
  echo "${PWD}" >>"${CALL_LOG}.tidied"
  [[ -z "${STUB_TIDY_FAIL:-}" ]] || { echo "fake go: tidy failed" >&2; exit 1; } ;;
run)
  cfg="${*: -1}"
  cp "${cfg}" "${CALL_LOG}.manifest"
  outp=$(sed -n 's/^  output_path: //p' "${cfg}")
  mkdir -p "${outp}" && printf '#!/bin/sh\n' >"${outp}/otelcol-e2e" && chmod +x "${outp}/otelcol-e2e" ;;
build)
  printf '#!/bin/sh\n' >"$3" && chmod +x "$3" ;;
esac
EOF
chmod +x "${work}/bin/go"
contrib_dir="${work}/contrib"
E2E_PREBUILT="" CONTRIB_REPO="file://${upstream}" CONTRIB_DIR="${contrib_dir}" run --build-only
tidied=$(cat "${work}/calls.log.tidied" 2>/dev/null)
tidy_calls=${calls}
manifest=$(cat "${work}/calls.log.manifest" 2>/dev/null)
contrib_real="$(cd "${contrib_dir}" 2>/dev/null && pwd -P)"
if [[ ${rc} -eq 0 && "${calls}" == *"go run go.opentelemetry.io/collector/cmd/builder@v0.9.9 --config"* &&
  "${manifest}" == *"otlpreceiver v0.9.1-core"* && "${manifest}" == *"filelogreceiver v0.9.0"* &&
  "${manifest}" == *"datasetexporter v0.8.0"* && "${manifest}" == *"fileprovider v1.2.4"* &&
  "${manifest}" != *"@VERSION@"* && "${manifest}" != *"@OUTPUT_PATH@"* && -x "${work}/out/bin/otelcol-e2e" ]]; then
  pass "the build takes ocb's and every component's version from the contrib checkout"
else
  fail "the build takes ocb's and every component's version from the contrib checkout" "rc=${rc} out=${out} manifest=${manifest}"
fi
if [[ "${manifest}" == *"  - github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datasetexporter => ${contrib_real}/exporter/datasetexporter"* &&
  "${manifest}" == *"receiver/filelogreceiver => ${contrib_real}/receiver/filelogreceiver"* &&
  "${manifest}" == *"  - github.com/scalyr/dataset-go => ${repo_root}"* && "${manifest}" != *".github"* ]]; then
  pass "the manifest replaces every contrib module with the checkout and dataset-go with this tree"
else
  fail "the manifest replaces every contrib module with the checkout and dataset-go with this tree" "manifest=${manifest}"
fi
built_sha=$(cat "${work}/out/bin/contrib.sha" 2>/dev/null)
if [[ "${built_sha}" =~ ^[0-9a-f]{40}$ && "${built_sha}" == "$(git -C "${contrib_dir}" rev-parse HEAD)" ]]; then
  pass "--build-only records the contrib SHA next to the binaries"
else
  fail "--build-only records the contrib SHA next to the binaries" "contrib.sha=${built_sha}"
fi
cp -R "${prebuilt}" "${work}/prebuilt-sha" && echo "${built_sha}" >"${work}/prebuilt-sha/contrib.sha"
saved_calls=${calls}
FAKE_EVENTS=10 E2E_PREBUILT="${work}/prebuilt-sha" run --input filelog --scenario delivery --events 10
if [[ ${rc} -eq 0 && "${results}" == *"\"contrib_sha\":\"${built_sha}\""* ]]; then
  pass "a run on prebuilt binaries reports the contrib SHA they were built from"
else
  fail "a run on prebuilt binaries reports the contrib SHA they were built from" "rc=${rc} results=${results}"
fi
calls=${saved_calls}
if [[ "${calls}" == *"go build -o ${work}/out/bin/telemetrygen"* && "${calls}" != *"otelcol-e2e --config"* ]]; then
  pass "--build-only builds telemetrygen from the checkout and runs nothing"
else
  fail "--build-only builds telemetrygen from the checkout and runs nothing" "calls=${calls}"
fi

# --- seam: the example modules are tidied before they are built ---
if [[ "${tidied}" == *"/examples/dummy-server"$'\n'*"/examples/logs-generator" &&
  "${tidy_calls}" == *"go mod tidy"*"go build -o ${work}/out/bin/dummy-server"*"go mod tidy"*"go build -o ${work}/out/bin/logs-generator"* ]]; then
  pass "dummy-server and logs-generator are tidied, each before its build"
else
  fail "dummy-server and logs-generator are tidied, each before its build" "tidied=${tidied} calls=${tidy_calls}"
fi

# --- sad: a failing go mod tidy fails the build before the examples are built ---
STUB_TIDY_FAIL=1 E2E_PREBUILT="" CONTRIB_REPO="file://${upstream}" CONTRIB_DIR="${contrib_dir}" run --build-only
if [[ ${rc} -ne 0 && "${out}" == *"tidy failed"* && "${calls}" != *"go build -o ${work}/out/bin/dummy-server"* ]]; then
  pass "a failing go mod tidy fails the build before the example is built"
else
  fail "a failing go mod tidy fails the build before the example is built" "rc=${rc} out=${out} calls=${calls}"
fi

# --- sad: a component that contrib's builder config lacks fails the build ---
sed -i.bak '/fileprovider/d' "${seed}/cmd/otelcontribcol/builder-config.yaml" && rm "${seed}/cmd/otelcontribcol/builder-config.yaml.bak"
git -C "${seed}" commit --quiet -am "no fileprovider"
git -C "${seed}" push --quiet "${upstream}" main
E2E_PREBUILT="" CONTRIB_REPO="file://${upstream}" CONTRIB_DIR="${contrib_dir}" run --build-only
if [[ ${rc} -ne 0 && "${out}" == *"fileprovider is not in"* && "${calls}" != *"go run"* ]]; then
  pass "a component missing from contrib's builder config fails before ocb runs"
else
  fail "a component missing from contrib's builder config fails before ocb runs" "rc=${rc} out=${out}"
fi

# --- conformance: the checked-in collector configs parse and name what the script sets ---
for f in "${repo_root}"/e2e/collector/*.yaml; do
  python3 -I -c 'import sys
try:
    import yaml
except ImportError:
    sys.exit(2)
yaml.safe_load(open(sys.argv[1]))' "${f}"
  case $? in
  0) pass "$(basename "${f}") is valid YAML" ;;
  2) echo "skip - $(basename "${f}") is valid YAML (no PyYAML)" ;;
  *) fail "$(basename "${f}") is valid YAML" ;;
  esac
done
for v in E2E_SERVER_URL E2E_RETRY_MAX_ELAPSED E2E_LOG_GLOB E2E_OTLP_ENDPOINT; do
  if grep -q "\${env:${v}}" "${repo_root}"/e2e/collector/config-*.yaml && grep -q "${v}=" "${script}"; then
    pass "${v} is set by the script and used by a collector config"
  else
    fail "${v} is set by the script and used by a collector config"
  fi
done

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
