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
| Fuzz targets | `Fuzz*` functions in `pkg/*/*_test.go`, seeds in `pkg/*/testdata/fuzz/<Target>/` | seeds: `make test`; fuzzing: `make fuzz FUZZ=<Target> FUZZTIME=30s` (`make fuzz-targets` lists them; `FUZZ_PARALLEL=4` workers by default, memory grows with it) | Unit Tests (seeds only) |
| Benchmarks | `*_bench_test.go` | `make bench`, `make bench-compare BASE=main` | Benchmarks (informational) |
| Stress test | `examples/stress` | `make stress-test` | Stress Tests |
| Consumer tests | contrib's `exporter/datasetexporter`, with this checkout `replace`d in | `make test-otel-contrib` (network) | OTel Contrib Tests |
| End to end against DataSet | `examples/client` and `scripts/run-example-client.sh` | needs `SCALYR_SERVER`, `SCALYR_WRITELOG_TOKEN`, `SCALYR_READLOG_TOKEN` | DataSet E2E |

`make check` runs lint, govulncheck, the script tests, `make test`, the example builds and tests,
and `make test-otel-contrib`. Run it before you open a PR.

## Fuzz targets

Go runs the seed corpus of a fuzz target as an ordinary test, so `make test` and `make test-unit` cover the seeds.
`make fuzz` explores new inputs for one target at a time and needs no network. The harnesses check that no input
panics or hangs, that a payload is valid JSON within the 6 MB API limit and only a request envelope larger than the
buffer's own count, and that enqueued = processed + dropped + broken for the events and buffers of the client. A crash is written to `testdata/fuzz/<Target>/`: fix the bug and commit that file.
Inputs of megabytes (the escaped-key trimming bug needed about 6 MB) are built in the harness from a small seed.

## Test helpers

- `test/testdata/` has the expected `Buffer.Payload()` output, which the buffer tests compare against.
- `internal/eventgen` generates deterministic events (`eventgen.Small`, `eventgen.Typical`). Use it
  when a test needs many realistic events.
- `internal/dummyserver` is a fake `addEvents` server with counters. Use it with `httptest.NewServer`
  when a test needs a server that does not assert anything itself. `pkg/client` tests also have
  `mockServer` helpers that assert on each request.

## Pitfalls

- **Goroutine leaks fail the package.** `go.uber.org/goleak` runs after the last test of `pkg/client`,
  `pkg/session_manager`, `pkg/statistics` and `internal/dummyserver` (`TestMain` in `main_test.go`, shared code in
  `internal/testleak`). The report names the leaked goroutine but not the test that started it: find the
  test with `go test -c` and run the tests one by one (`-test.run '^TestName$'`). Packages without goroutines
  (`pkg/buffer`, ...) have no `TestMain`.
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
