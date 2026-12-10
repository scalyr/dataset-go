# Testing

Where the tests are, how to run them, and what CI runs. The rules for writing tests (always
`-race`, no `time.Sleep`, the five categories) are in [AGENTS.md → Tests](AGENTS.md#tests).

## Kinds of tests

| Kind | Where | Run with | In CI |
| --- | --- | --- | --- |
| Unit tests | `*_test.go` next to the code in `pkg/` and `internal/` | `make test-unit` | Unit Tests |
| Long-running tests (more than a few seconds) | `*_long_running_test.go`, `//go:build long_running` | `make test` | Unit Tests |
| Example tests | `examples/*/main_test.go`, one Go module each | `make build-examples` | Check code quality |
| Script tests | `scripts/*_test.sh`, offline, fake binaries on `PATH` | `make test-scripts` | Check code quality |
| Fuzz targets | `Fuzz*` functions in `pkg/*/*_test.go`, seeds in `pkg/*/testdata/fuzz/<Target>/` | seeds: `make test`; fuzzing: `make fuzz FUZZ=<Target> FUZZTIME=30s` (`make fuzz-targets` lists them; `FUZZ_PARALLEL=4` workers by default, memory grows with it) | Unit Tests (seeds only), Fuzz (nightly exploration) |
| Benchmarks | `*_bench_test.go` | `make bench`, `make bench-compare BASE=main` | Benchmarks (informational) |
| Stress test | `examples/stress` | `make stress-test` | Stress Tests |
| Consumer tests | contrib's `exporter/datasetexporter`, with this checkout `replace`d in | `make test-otel-contrib` (network) | OTel Contrib Tests |
| Collector end to end | a collector built with contrib's `datasetexporter` (any branch, SHA or PR) and a dataset-go ref, against `examples/dummy-server`, with a performance comparison against dataset-go and contrib `main`; `scripts/run-collector-e2e.sh`, `scripts/repeat-collector-e2e.sh`, `scripts/compare-collector-e2e.sh`, `e2e/collector/` | `make test-collector-e2e` (network) | Collector E2E (manual, and on PRs that change the e2e) |
| End to end against DataSet | `examples/client` and `scripts/run-example-client.sh` | needs `SCALYR_SERVER`, `SCALYR_WRITELOG_TOKEN`, `SCALYR_READLOG_TOKEN` | DataSet E2E |

`make check` runs lint, govulncheck, the script tests, `make test`, the example builds and tests,
and `make test-otel-contrib`. Run it before you open a PR.

`Stress Tests` runs on Linux, macOS and Windows, with `bash` as the job's default shell (Git Bash on Windows; the
default there is `pwsh`, which cannot run the `.sh`). `examples/stress` exits 0 even when events are dropped, so
`scripts/check-stress-logs.sh` runs after the two scenarios and fails the job unless the last `Transfer Stats` line of
each has `successRate` 1 and the last row of each `log-*.log` has all events processed and `EvBroken` and
`EvDropped` at 0. A run that executed nothing cannot pass.

## Fuzz targets

Go runs the seed corpus of a fuzz target as an ordinary test, so `make test` and `make test-unit` cover the seeds.
`make fuzz` explores new inputs for one target at a time and needs no network. The harnesses check that no input
panics or hangs, that a payload is valid JSON within the 6 MB API limit and only a request envelope larger than the
buffer's own count, and that enqueued = processed + dropped + broken for the events and buffers of the client. A crash is written to `testdata/fuzz/<Target>/`: fix the bug and commit that file.
Inputs of megabytes (the escaped-key trimming bug needed about 6 MB) are built in the harness from a small seed.

The `Fuzz` workflow (`.github/workflows/fuzz.yaml`) explores every target of `make fuzz-targets` for 10 minutes each
night at 02:00 UTC (only when something changed, see below), one job per target, so a new `Fuzz` function is picked up without editing the workflow. It has no
`pull_request` or `push` trigger, so a new finding cannot fail an unrelated PR or block Dependabot. A failed run is the signal: nothing else
notifies anyone, so look for a red `Fuzz` run in the Actions tab. Start one by hand with
`gh workflow run fuzz.yaml -f fuzztime=2m` (a duration like `90s`, `10m` or `1h`; a job is cut off after 60 minutes).

A scheduled run is skipped, and ends green, when no file that can change a fuzz result (`pkg/`, which includes the
corpus, `internal/`, `go.mod`, `go.sum`, the `Makefile`, `scripts/fuzz*`, `scripts/skip-unchanged.sh` and the workflow) differs from the commit of
the last successful scheduled run (`scripts/skip-unchanged.sh`). Docs and other workflows do not count. A run that failed
is not a baseline, so an unfixed crash is fuzzed and reported again each night until the fix lands. A manual run always
fuzzes, so force one with `gh workflow run fuzz.yaml -f fuzztime=2m`.

The nightly (06:00 UTC) runs of `Unit Tests` and `Stress Tests` are skipped too, and end green (the `... result`
jobs accept the skipped matrix), when both hold: no file the workflow exercises differs from the commit of the last
successful scheduled run of that workflow on `main` (`pkg/`, `internal/`, `examples/`, `go.mod`, `go.sum`, the scripts
and, for `Unit Tests`, `test/`, `tools/` and the `Makefile`, plus the workflow file; docs and other workflows do not
count), and the Go version matrix (`scripts/go-versions.sh`) is the one that run recorded, as the name of its
`go-matrix-<versions>` artifact. A new Go release changes the matrix, so it still gets its nightly run. Pull request,
merge queue and `main` push runs, and manual ones, always run in full. Anything the decision cannot read (no earlier
run, an API error, an expired artifact) runs everything, so the first nightly after the change always runs and records
the matrix. Force a nightly-style run with `gh workflow run unit-tests.yaml` or `gh workflow run stress-tests.yaml`
(`scripts/skip-unchanged.sh` has the rules; `Fuzz` calls it as well).

When a leg fails, its job summary lists the crashing inputs and the `go test` command that reproduces them, and the
artifact `fuzz-crashers-<Target>` holds the files. To turn a crasher into a seed: download the artifact into the repo
root (`gh run download <run-id> -n fuzz-crashers-<Target>`; it unpacks to `pkg/<pkg>/testdata/fuzz/<Target>/<hash>`),
reproduce it with `go test -race ./pkg/<pkg> -run '^<Target>$'`, fix the bug, and commit the file with the fix. It
then runs as an ordinary test from then on. If the job summary says no crashing input was written, the cause is in the
job log (a build error, an out-of-memory kill or the time limit).

## Test helpers

- `test/testdata/` has the expected `Buffer.Payload()` output, which the buffer tests compare against.
- `internal/eventgen` generates deterministic events (`eventgen.Small`, `eventgen.Typical`). Use it
  when a test needs many realistic events.
- `internal/dummyserver` is a fake `addEvents` server with counters. Use it with `httptest.NewServer`
  when a test needs a server that does not assert anything itself. `pkg/client` tests also have
  `mockServer` helpers that assert on each request.

## Pitfalls

- **Goroutine leaks fail the package.** `go.uber.org/goleak` runs after the last test of `pkg/client`,
  `pkg/session_manager`, `pkg/statistics`, `pkg/api/request` and `internal/dummyserver` (`TestMain` in `main_test.go`, shared code in
  `internal/testleak`). The report names the leaked goroutine but not the test that started it: find the
  test with `go test -c` and run the tests one by one (`-test.run '^TestName$'`). A package whose tests start no goroutines
  (`pkg/buffer`, `pkg/api/add_events`, `pkg/config`, ...) has no `TestMain`; add one when a test starts a
  goroutine or an `httptest` server.
- **Unset the DataSet variables before `make check`.** `scripts/run-example-client_test.sh` reads
  `SCALYR_SERVER` and the token variables from your environment. With them set, three of its cases
  fail and print the token:

  ```bash
  env -u SCALYR_SERVER -u SCALYR_WRITELOG_TOKEN -u SCALYR_READLOG_TOKEN make check
  ```

- **Flaky tests:** `make test-many-times COUNT=5` runs `make test` repeatedly and greps for `FAIL`.
- **Benchmarks are not tests.** `make test` does not run them. A benchmark that fails its own
  correctness check (for example `AddEvents` losing events) fails only in `make bench` and in the
  Benchmarks workflow. See README → "Benchmarks" for how to read the numbers.
