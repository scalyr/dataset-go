# AGENTS.md

Guidance for AI coding agents (Claude Code, Codex, Cursor, Copilot, ...) working in this repository.
`CLAUDE.md` imports this file. Keep the content here, not there.

## What this library is, and who depends on it

`github.com/scalyr/dataset-go` is a Go client for the DataSet
[`addEvents`](https://app.scalyr.com/help/api#addEvents) API. It exists to serve one consumer: the
OpenTelemetry Collector
[`datasetexporter`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/datasetexporter).
Renovate updates that exporter to each new release, so:

- **Exported identifiers in `pkg/` are a contract with opentelemetry-collector-contrib.** Renaming,
  removing or changing the signature of anything exported breaks their build. Prefer additive changes.
  If a breaking change is unavoidable, say so in the PR description.
- **The library runs inside a collector process.** Never call `Logger.Fatal`, `os.Exit` or `panic` on
  any path that input data can reach. Log the problem, count it in `statistics`, and drop or return an
  error. The existing exceptions are listed under "Known gaps". They are not patterns to copy.
- `make test-otel-contrib` (and the `OTel Contrib Tests` workflow) runs contrib's own checks
  (`make lint`, `test`, `mod-integration-test`, ...) for `exporter/datasetexporter` with this
  checkout `replace`d in. A failure means your change breaks the consumer, or contrib `main` is
  broken on its own: rerun on `main`, or check the contrib SHA the script prints. The contrib clone
  in `CONTRIB_DIR` is reset to the latest `main` on every run. If your change intentionally
  breaks a contrib test or contrib's lint (for example by deprecating an identifier contrib uses),
  add a patch to [`scripts/otel-contrib-patches/`](scripts/otel-contrib-patches/README.md) that
  updates contrib, and put the same change in contrib's Renovate PR.
- Every release goes into the `User-Agent` (`pkg/version/version.go`), and DataSet usage is tracked by
  it.

## Architecture

Read [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) before you change `pkg/client`, `pkg/buffer` or
`pkg/session_manager`. Its codes (`D1`, `C3`, `I2.2`, ...) explain why the design is what it is. The
constraints that are easiest to break:

- DataSet accepts only one request at a time per session (`D1`). Never send a session's buffers in
  parallel.
- A payload is at most `LimitBufferSize` (about 5.9 MB before compression, `D3`). Oversized events
  are trimmed, not split.
- `AddEvents` is called concurrently by the collector (`U3`), and its errors are how the collector
  learns to back off (`C5`). Do not swallow them.

## Performance is a requirement

This code is on the ingestion path for every log and span the exporter forwards. Throughput and
allocations per event matter more than brevity or elegance. The hot path has two halves. Per event:
`AddEvents` → `session_manager.Pub` → `processEvents` → `Buffer.AddBundle`. Per buffer:
`sendAddEventsBuffer` → `Buffer.Payload` → `ApiRequest.HttpRequest` (gzip) → HTTP. On both halves:

- Do not add work for each event: no `reflect`, no `fmt.Sprintf` for keys or logging, no repeated
  JSON marshalling of the same value, no `time.Now()` in tight loops when one call per batch is enough.
- Preallocate slices and maps when the size is known. Reuse buffers rather than reallocating them.
  Keep the existing byte-level serialization instead of building intermediate structures.
- Do not hold a mutex across I/O or channel sends. Do not create unbounded goroutines or channels. The
  design gives each session one goroutine (`I3`).
- Log levels: no `Info` or `Debug` logs for each event. If an expensive `zap` field is unavoidable,
  build it only when the level is enabled (`Logger.Core().Enabled(...)`).
- A PR that touches the hot path includes `make bench-compare BASE=main` output (below) and the
  `make stress-test` numbers. A PR that claims a speed-up must show it in `bench-compare`.

### Benchmarking a hot-path change

`make bench-compare BASE=main` runs the `testing.B` benchmarks on `main` (in a temporary worktree)
and on your working tree, and prints a `benchstat` table. It takes about nine minutes. Paste the
table into the PR. Treat a delta as real only when benchstat gives `p < 0.05` and it is at least
10%; anything smaller is noise on a laptop too, so rerun with `BENCH_COUNT=10` before claiming it.
`make bench BENCH=AddBundle` runs a subset once for a quick look.

The benchmarks cover `Buffer.AddBundle`, `Buffer.Payload`, `ApiRequest.HttpRequest`, the session
key, and `AddEvents` end to end against `internal/dummyserver`. `AddBundle` includes trimming one
huge attribute and trimming an event with 1500 attributes. The `AddEvents` cases:

- `size/...`: every session gets exactly the events that fill one buffer, so the buffer is sent
  because it is full. They vary the session count, the concurrent `AddEvents` callers and the
  number of `group_by` keys.
- `lifetime/...`: 100 sessions get a few events each, and the buffers are sent when `MaxLifetime`
  (20 ms) passes. `ns/op` includes that wait; compare `cpu-ns/op` instead.
- `trimmed/...`: every session gets one event larger than `LimitBufferSize`, which the client trims.
- `batch/size=N`: as `size/sessions=1/groupBy=3` (1000 events per call), with `N` events per
  `AddEvents` call.
- `meter/...`: as `size/sessions=1/groupBy=3`, with the metrics recorded by the OpenTelemetry SDK,
  as in the collector. The other cases record no metrics.
- `retry/...`: as `size/sessions=1/groupBy=3`, but the server answers the first attempt of every
  buffer with 503, so the payload is built, compressed and sent twice. The client waits up to a
  second before the retry, so compare `cpu-ns/op`.
- `delay/...`: as `lifetime/...`, with a server that takes 5 ms per request. The client sends up
  to `MaxParallelOutgoing` (4 by default) buffers at a time, so this measures how well slow
  requests overlap.

An op ends when the server has received every buffer the op filled, and leaves no partial buffer
behind, so the numbers do not depend on `b.N`. After the loop the benchmark fails if any event was
lost, dropped or broken, or the server did not get one request per session per op (for
`lifetime` and `delay`: one request per buffer, as a busy CPU can make a tick cut a session's
events into two buffers). `cpu-ns/op`
is the process CPU time (user plus system) per op, and is not reported on Windows. The
16-session, `retry` and `delay` cases run only once or twice per `-count`, so they are the noisiest. Most inputs come
from `internal/eventgen` (`eventgen.Small`, `eventgen.Typical`), so the packages measure the same
events. The large-event and session-key benchmarks build their own. Keep
benchmark names stable: `bench-compare` matches them across commits. A new hot-path function gets
a benchmark in the same PR.

### Stress testing a hot-path change

Run `make stress-test` (the same two scenarios as CI) on `main` and on your branch, and put both sets
of numbers in the PR. `make stress-test` tests whatever is checked out, so build the baseline in a
separate worktree. Its results land in `../dataset-go-main/examples/stress/`:

```bash
git worktree add ../dataset-go-main origin/main
(cd ../dataset-go-main && ./scripts/run-stress-test.sh 10000 10000 && ./scripts/run-stress-test.sh 10000 -1)
make stress-test
git worktree remove --force ../dataset-go-main   # the script tidies go.mod in it
```

Each scenario writes two files to `examples/stress/`:

- `out-<events>-<buckets>.log` is the console log. Its last `Transfer Stats:` line has `processingS`,
  `throughputMBpS` and `successRate` (this must be 1).
- `log-<version>-<ms>.log` is a TSV written every second. Summarize it with:

  ```bash
  for f in examples/stress/log-*.log; do LC_ALL=C awk -F'\t' 'NR==1{for(i=1;i<=NF;i++)c[$i]=i;next}
    $c["HeapAlloc"]>m{m=$c["HeapAlloc"]} {b=$c["EvBroken"];d=$c["EvDropped"]}
    END{printf "%s peakHeapAllocMB=%.1f EvBroken=%d EvDropped=%d\n",FILENAME,m/1048576,b,d}' "$f"; done
  ```

  `EvBroken` and `EvDropped` must stay 0. Compare the peak heap and `processingS` with the baseline.

## Commands

Run `make help` for the full list. These are the targets that matter:

| Command                       | Use it to                                                                   |
| ----------------------------- | --------------------------------------------------------------------------- |
| `make test-unit`              | Run the fast feedback loop: all packages, `-race`, no `long_running` tests  |
| `make test`                   | Run all tests, including the `long_running` ones (as CI does)               |
| `make lint`                   | Run the pre-commit hooks: Go linters and formatters, shellcheck, actionlint, zizmor, schema checks, pin check |
| `make check-pins`             | Check that every dependency CI fetches is pinned by hash (also a pre-commit hook and a CI step) |
| `make test-scripts`           | Run the tests for the shell scripts in `scripts/`                           |
| `make stress-test`            | Stress test the library through `examples/stress` (takes a few minutes)     |
| `make fuzz FUZZ=FuzzAddBundle FUZZTIME=30s` | Fuzz one target (`make fuzz-targets` lists them) with `-race` and `FUZZ_PARALLEL=4` workers (memory grows with them); a crash is saved under `testdata/fuzz/` |
| `make bench`                  | Run the Go benchmarks once (`BENCH=regexp`, `BENCH_COUNT=n`), under a minute |
| `make bench-compare BASE=main`| Compare the benchmarks of `BASE` with the working tree using `benchstat`    |
| `make build-examples`         | Check that every module in `examples/` still builds and passes its tests    |
| `make test-otel-contrib`      | Run contrib's `datasetexporter` lint and tests against this checkout (needs network) |
| `make test-collector-e2e`     | Build a collector with contrib's `datasetexporter` and this checkout, check it delivers every log, with and without an outage (needs network). The `Collector E2E` workflow runs it on demand for any contrib branch, SHA or PR, and compares its performance with dataset-go and contrib `main` |
| `scripts/run-example-client.sh` | Send events through `examples/client` to a real DataSet and query them back (needs `SCALYR_SERVER`, `SCALYR_WRITELOG_TOKEN`, `SCALYR_READLOG_TOKEN`) |
| `make test-many-times COUNT=5`| Find flaky tests (the default `COUNT` is 50)                                |
| `make govulncheck`            | Check this module's code and dependencies for known vulnerabilities (needs network) |
| `make check`                  | Run lint, govulncheck, script tests, all tests, the example builds and `test-otel-contrib`. **Run it before opening a PR.** |

`make pre-commit-install` (`scripts/install-dev-tools.sh`, needs `uv` and `go`) installs the git hook
and the pinned tools. Every hook runs a pinned tool: Python tools from `uv.lock` (`uv run --frozen`)
and Go tools from `tools/go.mod` (`scripts/go-tool.sh`). Add a new tool the same way, not
as a remote hook repo or a binary from `PATH`. `scripts/install-dev-tools_test.sh` enforces this.
GitHub Actions are pinned to commit SHAs with a `# vX.Y.Z` comment, and `zizmor` rejects tag pins.
Pin every other dependency by hash as well: a container image by `@sha256:` digest, a Go tool in
`tools/go.mod` (not `go run pkg@version`), a downloaded binary by its checksum. `scripts/check-pins.sh`
fails CI on an action without a SHA, an image without a digest, a setup-uv step without `version` and
`checksum`, and a `go run|install PKG@VERSION`. It cannot verify a `curl`/`wget` download, so it
fails on every such line in workflows, the `Makefile` and scripts unless the line ends in
`# check-pins: allow <reason>`: verify the checksum of anything you download, then give the reason.
The Go toolchains, the contrib checkout and the collector builder are chosen at run time (README ->
"Automated updates").

## Tests

[`TESTING.md`](TESTING.md) maps where each kind of test lives, how to run it and which workflow runs
it. The rules:

- Always run tests with `-race`, as the Make targets do. The library is concurrent by design, and race
  failures here are real bugs.
- Tests that take more than a few seconds go in a `*_long_running_test.go` file with
  `//go:build long_running` (see `pkg/client/add_events_long_running_test.go`).
- Cover the happy path, sad path, edge cases, seams (HTTP via `httptest.Server`, JSON payload shape)
  and conformance (the `addEvents` request format, the 6 MB limit). The payload fixtures are in
  `test/testdata/`.
- Do not use `time.Sleep` to wait for asynchronous work if you can poll `Statistics()` or wait for a
  signal instead. Sleep-based tests are the main source of flaky tests here.
- Fuzz targets (`FuzzAddBundle`, `FuzzAddEventsResponse`, `FuzzAddEvents`, `FuzzSessionKey`) keep their seed
  corpus in `testdata/fuzz/<Target>/` next to the package, and `make test` runs the seeds like any test. A new
  `Fuzz` function goes into `FUZZ_TARGETS` in the `Makefile` (`scripts/fuzz_test.sh` fails otherwise) and gets
  seeds. When `make fuzz` finds a crash, it is a bug: fix it, and commit the file the fuzzer wrote to
  `testdata/fuzz/<Target>/`. Build inputs of megabytes in the harness from a small seed, do not commit them.
  The `Fuzz` workflow runs every listed target nightly (02:00 UTC, 10 minutes each, scheduled and manual only, so it
  never gates a PR; skipped when nothing under `pkg/`, `internal/`, `go.mod`, `go.sum`, the `Makefile` or the fuzz setup
  changed since the last successful scheduled run). Start it (a manual run always fuzzes) with `gh workflow run fuzz.yaml -f fuzztime=2m`. A failed (red) run is the only signal, nothing notifies anyone. Its job summary
  shows the crashing inputs and the reproduce command, and the artifact `fuzz-crashers-<Target>` holds the files:
  `gh run download <run-id> -n fuzz-crashers-<Target>` from the repo root puts them in `pkg/*/testdata/fuzz/<Target>/`,
  then fix the bug and commit them (see TESTING.md -> Fuzz targets).
- The nightly `Unit Tests` and `Stress Tests` runs (06:00 UTC) skip their matrix jobs, and still end green, when
  nothing they exercise changed since the last successful scheduled run and the Go version matrix is the one that run
  recorded (`scripts/skip-unchanged.sh`, TESTING.md -> Fuzz targets). A new Go release still triggers a nightly run;
  PR, merge queue, `main` push and manual runs always run in full. Force one with
  `gh workflow run unit-tests.yaml` or `gh workflow run stress-tests.yaml`. A job that must run when a new path
  changes needs that path in the workflow's list of relevant paths.
- Tests must not leak goroutines: `pkg/client`, `pkg/session_manager`, `pkg/statistics`,
  `pkg/api/request` and `internal/dummyserver` call `testleak.VerifyTestMain` (`internal/testleak`, built on `go.uber.org/goleak`)
  from a `TestMain`, and fail with the stack of every goroutine still running after the last test. Fix the
  test (shut the client or manager down, see `shutdownAtEnd` (`pkg/client`) and `stopOnCleanup` (`pkg/session_manager`)) or the library. Pass
  `goleak.IgnoreTopFunction(...)` to `testleak.VerifyTestMain` only for a goroutine of a third-party
  package that cannot be stopped, with a comment giving the reason. A new package that starts goroutines
  gets a `TestMain` too.
- Script changes need a test in `scripts/*_test.sh`. Those tests run offline with fixture trees and
  fake binaries on `PATH`. Copy the existing ones.

## Conventions

- New files start with the Apache 2.0 license header used throughout the repo.
- Formatting and linting are enforced by `.pre-commit-config.yaml` (gofumpt, goimports) and
  `.golangci.yml`. Run `make lint` and do not hand-format.
  `.golangci.yml` also fails the build on `panic`, `os.Exit`, `log.Fatal*`/`log.Panic*` (also the `*log.Logger` methods) and zap `Fatal`/`Panic`/`DPanic` in
  non-test code, on unchecked type assertions and on ignored `json.Marshal` errors, because a crash here takes down
  the collector process. Return an error or drop and count the data instead.
  The `nilaway` hook (part of `make lint`; alone: `pre-commit run nilaway --all-files`) fails on a possible nil
  dereference in non-test code, except inside anonymous functions (the per-session closures in `pkg/client`) and
  through nil fields of struct literals, which it does not analyse by default. Check the nil case instead of
  silencing the finding.
- Commits use Conventional Commits with the Jira key, e.g. `fix(client): [DPDV-20058] drop oversized
  bundles instead of exiting`. PRs follow `.github/pull_request_template.md`.
- `examples/*` are separate Go modules that `replace` the root module with `../..`. If you change a
  dependency, run `go mod tidy` in each of them (`make build-examples` does this).

## Releases and Go versions (do not do by hand)

- Never push tags. Never edit `pkg/version/version.go`, except to request a minor or major release on
  purpose. The `release-tag` workflow creates a patch release for every merge to `main` that changes
  what consumers get. See README → "Releases" and `scripts/next-release.sh`.
- Go versions are not hard-coded anywhere. CI derives them from `go.mod` with
  `scripts/go-versions.sh`. See README → "Go versions in CI".
- Dependabot PRs are merged automatically once the required checks pass. A change that makes CI
  flaky blocks every dependency update.

## Known gaps

Delete an entry when its ticket is done.

None at the moment.
