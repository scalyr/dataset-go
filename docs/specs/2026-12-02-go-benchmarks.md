# Spec: Go benchmarks for the hot path

Status: Implemented 2026-12-02 — historical snapshot, not maintained
Last reviewed: 2026-12-02
Ticket: DPDV-20230


## Context

dataset-go has no `func Benchmark` anywhere. The only performance signal is `make stress-test`, which runs end to end with sleeps. It is too coarse to show a 5–10% regression, so performance claims in later DPDV-20146 PRs (DPDV-20057, DPDV-20058, ...) cannot be checked. This ticket adds the measuring tools only: `testing.B` benchmarks, `make bench`, `make bench-compare BASE=main`, and a non-blocking CI job. Performance fixes are out of scope.

What was decided:
- **CI:** a PR job writes the `benchstat` comparison to the job summary. It never fails because of a slowdown. It also runs nightly and on `workflow_dispatch`.
- **Port scope:** the Python `logs-generator` and `dummy-server` from scalyr/opentelemetry-exporter-dataset become Go helpers in `internal/`, plus two standalone programs under `examples/`.
- **Workspace:** a new branch, `DPDV-20230-go-benchmarks`. The Jira status is not changed.

## Design

### 1. Shared helpers (root module, `internal/`, stdlib only)

**`internal/eventgen`** is a deterministic port of `logs-generator/generate.py`, extended with the knobs the client needs.
- `type Config struct { Seed uint64; Count int; MsgLenMu, MsgLenSigma float64; Attrs, AttrLen int; Keys int; KeyAttr string }`
- `func Bundles(cfg Config) ([]*add_events.EventBundle, error)` uses `rand.New(rand.NewPCG(seed, ...))`.
  - Message length is `NormFloat64()*sigma+mu`, clamped at 0.
  - Text is drawn from a fixed word table rather than all `A`, so gzip ratios are realistic.
  - `KeyAttr` is filled with `i % Keys`, which sets the `group_by` cardinality, and therefore the number of sessions and buffers.
- `func Lines(cfg Config, w io.Writer) error` writes the Python tool's `"<len> <text>"` line format. The standalone program uses it.
- `Validate()` rejects negative `Count`, `Attrs`, `AttrLen` and `MsgLenSigma`, a NaN sigma, a NaN or infinite `MsgLenMu`, `Keys < 1` when `KeyAttr` is set, and `Keys` without `KeyAttr`.

**`internal/dummyserver`** is a port of `dummy-server/main.py` without the deflate/HOCON `fix_json` hack.
- `New(opts ...Option) *Server` and `(*Server).Handler() http.Handler`.
- Routes: `POST /addEvents` and `POST /api/addEvents`, `GET /stats` (JSON), `GET /params` (changes settings at runtime, as in Python), `GET /`.
- Options and params: HTTP status, API status and message, `Retry-After`, fixed delay, and `Decode` (gzip+JSON decode that counts events) versus drain-only (cheapest for client benchmarks).
- Stats are kept with atomics: `Requests`, `Failures`, `Events`, `BytesCompressed`, `BytesRaw`. There is no per-User-Agent split; YAGNI.
- With `Decode`, a bad gzip or bad JSON body returns 400 with `{"status":"error/client/badParam"}` and is counted as a failure. A body that decodes to more than `MaxDecodedBytes` (64 MiB, configurable) returns 413. Drain-only mode accepts any body.
- `/params` validates its values (`http_code` 0 or 100..999, `delay_ms` at most one hour, `retry_after_s` at most one day), so a typo cannot make the handler panic.
- The success body is `{"status":"success","bytesCharged":N}`, which `add_events.AddEventsResponse` parses.

**Why both helpers live in `internal/`:** an internal package adds nothing to the exported contract with contrib. The example modules can still import it if their module path is under `github.com/scalyr/dataset-go/` (the same pattern `golang.org/x/tools/gopls` uses with `x/tools/internal`). The existing `examples/*` use `module client` and so on, so the new modules must use the full path.

### 2. Standalone programs (separate modules, `replace ../..`, like `examples/stress`)

- `examples/logs-generator` (`module github.com/scalyr/dataset-go/examples/logs-generator`).
  - Flags compatible with Python: `--lines`, `--line-length-mu`, `--line-length-sigma`, `--seed`.
  - Extra flags: `--attrs`, `--attr-len`, `--keys`, and `--format text|json`, where `json` writes one EventBundle per line.
  - Output goes to stdout.
- `examples/dummy-server` (`module github.com/scalyr/dataset-go/examples/dummy-server`).
  - Flags: `--addr` (default `127.0.0.1:8000`, because `/params` has no authentication), `--status`, `--delay`, `--retry-after`, `--decode`.
  - It serves `dummyserver.Handler()` and shuts down on SIGINT/SIGTERM.
- Confirm that `make build-examples` and `scripts/install-dev-tools*`/lint pick up new `examples/*` directories automatically. Wire them in if not.

### 3. Benchmarks

Every benchmark calls `b.ReportAllocs()` and uses `b.Loop()` (Go ≥ 1.24; go.mod is 1.26). All inputs are generated before the loop. Throughput benchmarks call `b.SetBytes`. Names are stable, because `bench-compare` matches them across commits.

| File | Benchmarks |
| --- | --- |
| `pkg/buffer/buffer_bench_test.go` | `BenchmarkAddBundle/{small,typical,nearLimit,trimmed}`: `trimmed` has an attribute big enough to hit the trimming path near `LimitBufferSize`. Each iteration reuses a fresh buffer, rebuilt with the timer stopped when it fills. `BenchmarkPayload/full`: one buffer filled to `ShouldSentBufferSize`. |
| `pkg/api/request/request_bench_test.go` | `BenchmarkHttpRequest/{small,full}`: `NewApiRequest(...).WithWriteLog(...).WithPayload(p).WithUserAgent(...).HttpRequest()`, with `p` from `Buffer.Payload()`. |
| `pkg/client/key_bench_test.go` (in package) | `BenchmarkExtractKeyAndUpdateInfo/{groupBy=3,groupBy=32}` |
| `pkg/client/add_events_bench_test.go` (in package) | `BenchmarkAddEvents/groupBy={3,32}`: one `NewClient` per sub-benchmark, outside the loop, with `zap.NewNop()`, against a drain-only `dummyserver` on `httptest`. One op is exactly one buffer: `AddEvents` with as many fixed-size events as fill one buffer (found at setup by running the client's own key extraction and buffering), until the server has received that buffer. So no partly filled buffer is left over, nothing is sent after the timer stops, and the result does not depend on `b.N`. The cost is that `AddEvents` and the send do not overlap as under continuous load, and one session only. Each op copies its events first because `AddEvents` mutates them (at most about 2% of the time). After the loop it checks that every sent event was processed, none were dropped or broken, and the server got one request per op (`b.Fatal` on a mismatch), and reports `events/s`. Multi-session and the `sessions=100` case from the plan were dropped: in a time-bounded loop they leave most events in unsent buffers. |

The whole suite must finish in under about 2 minutes at the default `-benchtime` and `-count=1`. If it doesn't, shrink the inputs instead of lowering `benchtime`. The benchmarks use no network beyond loopback `httptest` and no `time.Sleep`. `make test` does not run them, because it has no `-bench`.

### 4. Make targets and the compare script

```make
BENCH ?= .
BENCH_COUNT ?= 1
.PHONY: bench
bench: ## Run the Go benchmarks (BENCH=regexp, BENCH_COUNT=n)
	go test -run '^$$' -bench '$(BENCH)' -benchmem -count=$(BENCH_COUNT) ./...

BASE ?= main
.PHONY: bench-compare
bench-compare: ## Compare the benchmarks of BASE (default main) with the working tree
	BENCH='$(BENCH)' ./scripts/bench-compare.sh '$(BASE)'
```

`BENCH_COUNT` reaches the script only from the command line or the environment, so `bench-compare` uses the script's default of 6.

`scripts/bench-compare.sh BASE`:
1. Resolve `BASE` with `git rev-parse --verify`. Exit non-zero with a clear message if it does not resolve.
2. Run `git worktree add --detach "$tmp/base" BASE`, with `trap` cleanup (`git worktree remove --force` plus `rm -rf`) that runs on every exit path.
3. Run the benchmarks in the base worktree, then in the current working tree. Both use `-count=${BENCH_COUNT:-6}` and the same `BENCH`, and write to `$tmp`.
4. If the base has no benchmarks (true for this first PR), say so and print the head results alone.
5. Run `./scripts/go-tool.sh benchstat base=base.txt head=head.txt` (or `head=head.txt` alone when the base has no benchmarks).
6. If `BENCH_OUT` is set (CI uses it), copy the raw and benchstat files there. Otherwise nothing is left behind.

benchstat is added to the `tool (...)` block in `tools/go.mod` as `golang.org/x/perf/cmd/benchstat` and run through `scripts/go-tool.sh`, so it is pinned the same way as the other tools. Satisfy whatever `scripts/install-dev-tools_test.sh` checks.

### 5. CI: `.github/workflows/benchmarks.yaml`

- Triggers: `pull_request` to main, `schedule` (nightly), `workflow_dispatch`.
- It runs on ubuntu-latest with the primary Go version from `scripts/go-versions.sh`, and checkout uses `fetch-depth: 0` and `persist-credentials: false`.
- PR runs do `BENCH_OUT=… ./scripts/bench-compare.sh "origin/${BASE_REF}"`, with `github.base_ref` passed through `env`. Nightly and dispatch runs do `make bench BENCH_COUNT=6 | tee …` under `shell: bash`, so `pipefail` keeps a failing benchmark from being masked.
- The output goes to `$GITHUB_STEP_SUMMARY` and is uploaded as an artifact.
- Actions are pinned to SHAs, `permissions: contents: read`, and there is no `pull_request_target`, so it passes zizmor.
- It is **not** a required check. It fails only if a benchmark crashes or its correctness check fails, never because of a slowdown.
- Check whether `scripts/check-merge-group.sh` needs to know about the new workflow.

### 6. Docs

- **README, new "Benchmarks" section:** how to run `bench` and `bench-compare`, and the CI decision. Shared runners are noisy, so the job is informational only. The threshold: treat a change as real only when benchstat reports p < 0.05 **and** the delta is ≥ 10%. Confirm anything smaller locally with `BENCH_COUNT=10`.
- **AGENTS.md:**
  - Add `make bench` and `make bench-compare` to the Commands table.
  - Under "Performance is a requirement": PRs that touch the hot path must include `make bench-compare BASE=main` output, and `make stress-test` is still required.
  - Delete the DPDV-20230 entry from Known gaps.
- Mention the `internal/` helpers and the two example programs in `examples/` docs or the README.

## Acceptance criteria

1. `make bench` runs every benchmark, reports `ns/op`, `B/op` and `allocs/op`, and finishes in under about 2 minutes on a laptop.
2. `make bench-compare BASE=main` prints a benchstat table. Afterwards, `git status --porcelain` and `git worktree list` are the same as before, including when a benchmark fails or the user presses Ctrl-C.
3. `make bench-compare BASE=nonexistent` exits non-zero with `unknown BASE` and leaves no worktree behind.
4. `make test` does not run the benchmarks, and the benchmarks use no `time.Sleep` and no non-loopback network.
5. If `BenchmarkAddEvents` processes a different number of events than it sent, or drops or breaks any, it fails.
6. The same `eventgen.Config` produces byte-identical output on every run. A negative `Count`, `Attrs`, `AttrLen` or sigma returns an error.
7. `dummyserver` answers a valid gzip addEvents request with 200 and a body that `AddEventsResponse` parses as `success`. With `Decode`, it answers a bad gzip body with 400 and counts it in `Failures`.
8. The `Benchmarks` workflow runs on a PR, writes the benchstat table to the job summary, and is green on `main` nightly. The README records the CI decision and the threshold. AGENTS.md refers to the new targets and no longer lists the gap.

## Tests (all five categories)

- **`internal/eventgen`:**
  - Happy: the counts, key distribution and length distribution are roughly mu/sigma.
  - Sad: invalid configs return errors.
  - Edge: `Count=0`, `Keys=1`, `Attrs=0`, sigma 0.
  - Conformance: the same seed gives identical output, and `Lines` uses the Python line format.
  - Seam: every generated bundle is accepted by `buffer.AddBundle`, and `Payload()` is valid addEvents JSON.
- **`internal/dummyserver`:**
  - Happy: decode mode counts events and bytes.
  - Sad: bad gzip or JSON returns 400 and counts a failure; a wrong method returns 405.
  - Edge: an empty `events`; drain mode doesn't decode; `/params` changes the status at runtime; `Retry-After` is set.
  - Seam: a real `DataSetClient` sends through it.
  - Conformance: the response parses into `AddEventsResponse`.
- **Example programs:** a `main_test.go` for each covers flag parsing and output format. The server one starts the handler on `httptest` and checks shutdown.
- **`scripts/bench-compare_test.sh`:** offline, using a fixture git repo and fake `go`/benchstat on `PATH`, following `scripts/run-stress-test_test.sh`.
  - Happy: a table is printed.
  - Sad: an unknown BASE fails.
  - Cleanup: no worktree is left after success, after failure, or when the base has no benchmarks.
  - `BENCH_OUT` gets the copied files.
  - Add it to `make test-scripts` and to the `code-quality.yaml` step.
- **The benchmarks themselves:** the `Benchmarks` workflow runs them on every PR and nightly, so they cannot rot. The script test uses a fake `go` and never runs them.

## Files

- New:
  - `internal/eventgen/{eventgen.go,eventgen_test.go}`
  - `internal/dummyserver/{server.go,server_test.go}`
  - `pkg/buffer/buffer_bench_test.go`
  - `pkg/api/request/request_bench_test.go`
  - `pkg/client/{key_bench_test.go,add_events_bench_test.go}`
  - `examples/logs-generator/*`, `examples/dummy-server/*`
  - `scripts/bench-compare.sh`, `scripts/bench-compare_test.sh`
  - `.github/workflows/benchmarks.yaml`
  - `docs/specs/2026-12-02-go-benchmarks.md`
- Modified: `Makefile`, `tools/go.mod`/`go.sum`, `README.md`, `AGENTS.md`, `.github/workflows/code-quality.yaml`, possibly `scripts/check-merge-group.sh`.
- Reuse:
  - `buffer.NewBuffer` and `createSessionInfo`-style setup (`pkg/buffer/buffer_test.go:96`)
  - `newDataSetConfig` and `newBufferSettings` (`pkg/client/add_events_test.go:1581-1606`)
  - `extract(req)` (`add_events_test.go:56`), which shows the gunzip and decode pattern that dummyserver ports
  - `scripts/go-tool.sh`

Every new file gets the Apache 2.0 header. There are no Jira keys in code or comments; they go only in commits and the PR. Commits follow the form `test(bench): [DPDV-20230] …`, `feat(examples): [DPDV-20230] …`, `ci: [DPDV-20230] …`.

## Verification

1. `make test-unit` and `make test`: green, and the benchmarks do not run.
2. `time make bench`: under about 2 minutes. Every benchmark shows `B/op` and `allocs/op`.
3. `make bench-compare BASE=main`: the table prints, or "base has no benchmarks" until this merges. Also run it against `BASE=HEAD` to get a real table. Then check that `git status --porcelain` is empty and `git worktree list` has only the main checkout. Repeat with a forced failure and with Ctrl-C.
4. `make lint`, `make test-scripts`, `make build-examples`, `make govulncheck`, then `make check` before the PR.
5. Run `go run ./examples/dummy-server`, then `go run ./examples/logs-generator --format json | head`, and send one request with curl to check `/stats`.
6. After pushing, `gh run list --workflow benchmarks.yaml` must show the PR run. An invalid workflow file shows up only as a 0-second push failure. The job summary must have the table.
