# DataSet-Go

[![Go Reference](https://pkg.go.dev/badge/github.com/scalyr/dataset-go.svg)](https://pkg.go.dev/github.com/scalyr/dataset-go)
[![Go Report Card](https://goreportcard.com/badge/github.com/scalyr/dataset-go)](https://goreportcard.com/report/github.com/scalyr/dataset-go)
[![Check code quality](https://github.com/scalyr/dataset-go/actions/workflows/code-quality.yaml/badge.svg)](https://github.com/scalyr/dataset-go/actions/workflows/code-quality.yaml)
[![Check code quality](https://github.com/scalyr/dataset-go/actions/workflows/unit-tests.yaml/badge.svg)](https://github.com/scalyr/dataset-go/actions/workflows/unit-tests.yaml)
[![TruffleHog Secrets Scan](https://github.com/scalyr/dataset-go/actions/workflows/secrets-scanner.yaml/badge.svg)](https://github.com/scalyr/dataset-go/actions/workflows/secrets-scanner.yaml)
[![codecov](https://codecov.io/gh/scalyr/dataset-go/branch/main/graph/badge.svg?token=IFTJDLGEF5)](https://codecov.io/gh/scalyr/dataset-go)
[![Version](https://img.shields.io/github/tag/scalyr/dataset-go.svg)](https://github.com/scalyr/dataset-go/releases)

This repository holds the source code for the Go wrapper around [DataSet API](https://app.scalyr.com/help/api).

To learn more about DataSet, visit https://www.dataset.com.

## Features

The DataSet API supports following API calls:

* [addEvents](https://app.scalyr.com/help/api#addEvents) - This endpoint inserts one or more structured or unstructured log events. It can scale horizontally to ingest 100s of TBs per day.


## Examples

```go
// create logger
logger := zap.Must(zap.NewDevelopment())
// read configuration from env variables
cfg, err := config.New(config.FromEnv())
if err != nil { panic(err) }

// build client
cl, err := client.NewClient(cfg, &http.Client{}, logger, nil, nil)
if err != nil { panic(err) }

// send bundles
err = cl.AddEvents(makeBundles())
if err != nil { panic(err) }

// Finish event processing
err = cl.Shutdown()
if err != nil { panic(err) }
```

Full example can be found in [examples/readme/](examples/readme/main.go)

### Redirects

The token is sent in the `Authorization` header. `net/http` removes that header when a redirect
leaves the host name, but it compares neither scheme nor port, so a redirect from
`https://app.example.com/` to `http://app.example.com/` would send the token (and, for a 307 or 308,
the events) in clear text. The `addEvents` API does not redirect in normal operation, so
`client.NewClient` refuses such a redirect, to any host, and the request fails with
`refusing redirect from https to http`. Test for it with `errors.Is(err, client.ErrHTTPSDowngrade)`.

* Redirects that stay on https, and redirects from http, are followed. As in `net/http`, a chain stops at its 10th request (the original and 9 redirects).
* The `*http.Client` you pass is not changed. Requests are sent through a copy of it that has this
  policy, made in `NewClient`, so later changes to the fields of your client are not seen.
* To use your own policy, set `CheckRedirect` on your client. A client with a `CheckRedirect` is used
  as it is, and the default policy does not apply, so it is up to you to refuse a downgrade. To refuse
  every redirect, return `http.ErrUseLastResponse`:

```go
httpClient := &http.Client{
    CheckRedirect: func(req *http.Request, via []*http.Request) error {
        return http.ErrUseLastResponse
    },
}
cl, err := client.NewClient(cfg, httpClient, logger, nil, nil)
```

To keep the default policy and add your own rules, call `client.RefuseHTTPSDowngrade` from your
`CheckRedirect`. It has the signature of `CheckRedirect` and also enforces the 10-request cap. Put
rules that only refuse more before it, so the result is never weaker than the default:

```go
httpClient := &http.Client{
    CheckRedirect: func(req *http.Request, via []*http.Request) error {
        if req.URL.Hostname() != via[0].URL.Hostname() {
            return errors.New("redirect to another host") // your extra rule
        }
        return client.RefuseHTTPSDowngrade(req, via) // keeps the downgrade check and the cap
    },
}
```

A `CheckRedirect` that returns `nil` before it delegates turns off the downgrade check and the cap
for those requests, so a token could be sent over plain http to the host it allows.

### All examples:

Examples are located in the [examples](examples) folder.
* [simple client](examples/client/main.go) - simple client
* [readme](examples/readme/main.go) - full example from readme
* [stress](examples/stress/main.go) - stress test, see `make stress-test`
* [logs-generator](examples/logs-generator/README.md) - deterministic synthetic logs for load tests
* [dummy-server](examples/dummy-server/README.md) - fake `addEvents` API for load tests


## Release Notes and Changelog

For release notes please see [RELEASE_NOTES.md](RELEASE_NOTES.md) document and for changelog,
see [CHANGELOG.md](CHANGELOG.md) document.

## Developing

AI coding agents: see [AGENTS.md](AGENTS.md) (also loaded by Claude Code through `CLAUDE.md`).
`make help` lists the Make targets.

See [TESTING.md](TESTING.md) for the kinds of tests, how to run them and what CI runs.

### Dev tools and pre-commit hooks

You need [uv](https://docs.astral.sh/uv/getting-started/installation/) and Go. uv installs the
Python version in [`.python-version`](.python-version) if you do not have it. Then run:

```bash
make pre-commit-install   # scripts/install-dev-tools.sh: pinned tools + git hook
make lint                 # run every hook on every file
```

[Pre-commit](https://pre-commit.com) runs the formatters and linters before each commit
([`.pre-commit-config.yaml`](.pre-commit-config.yaml)). Every hook is local and runs a pinned
tool, so your run and CI's run are identical:

- pre-commit itself and the Python tools (pre-commit-hooks, shellcheck, actionlint, zizmor,
  check-jsonschema) are pinned, with hashes, in [`uv.lock`](uv.lock). You declare them in
  [`pyproject.toml`](pyproject.toml). Hooks call them with `uv run --frozen`.
- The Go tools (goimports, gofumpt, golangci-lint, errcheck, staticcheck, nilaway) are pinned in
  [`tools/go.mod`](tools/go.mod). Hooks call them with [`scripts/go-tool.sh`](scripts/go-tool.sh).

Dependabot bumps both every week (see "Automated updates"). To bump them by hand, run
`make dev-tools-update`. Do not run `pre-commit autoupdate`: there are no remote hook repos to
update.

### Go versions in CI

The GitHub workflows do not hard-code any Go version. Each workflow's
`versions` job runs [`go-versions.sh`](scripts/go-versions.sh), which computes
them at run time:

- `matrix` &mdash; the `go` directive of the root [`go.mod`](go.mod) (the floor),
  plus every currently supported Go release (from <https://go.dev/dl/?mode=json>)
  at or above it. Releases below the floor are never included: with
  `GOTOOLCHAIN=local` they cannot build the module.
- `primary` &mdash; the highest `matrix` entry, used by single-version jobs
  (e.g. code quality).

There is nothing to regenerate. When Dependabot raises the `go` directive, or a
new Go release ships, the next CI run uses the new versions. The nightly runs
make sure that happens within a day. A new Go release can therefore turn a
nightly run red without any code change. `make go-versions` prints the current
values, and `make test-scripts` runs the script's tests.

`setup-go` runs with `check-latest: true`, so a spec such as `1.27` installs the
newest patch release, not the older one the runner image has cached. Without it,
the run after a Go security release tests a standard library that `govulncheck`
flags, and fails until the image catches up.

### Benchmarks

`make bench` runs the Go benchmarks for the hot path (`ns/op`, `B/op`, `allocs/op`) in under a
minute. `make bench-compare BASE=main` runs them six times on `BASE`, in a temporary worktree, and
six times on the working tree, then prints a
[`benchstat`](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) comparison. `BENCH=regexp`
picks benchmarks, `BENCH_COUNT=n` changes the number of runs and `BENCH_TIME` sets `-benchtime`.
benchstat is pinned in `tools/go.mod`. Most inputs come from `internal/eventgen`. `AddEvents` runs
end to end against `internal/dummyserver`, with one or many sessions and concurrent callers. It
covers buffers sent because they are full, buffers sent when `MaxLifetime` passes, events trimmed
for being larger than a buffer, the number of events per call, metrics recorded with the
OpenTelemetry SDK, retries, and a slow server (see AGENTS.md → "Benchmarking a hot-path change"). These
two packages are the Go versions of the
[logs-generator](examples/logs-generator/README.md) and [dummy-server](examples/dummy-server/README.md)
load-test tools.

CI: the `Benchmarks` workflow runs `bench-compare` against the base branch on every PR and writes
the table to the job summary. It does the same for every push to `main`, against the previous tip,
so each merge has its own comparison. It also benchmarks `main` weekly, to catch drift that no commit causes (a new Go release or runner image), and on demand. **It is
informational only.** Shared GitHub runners vary by more than the changes it should detect, so the
job never fails because something got slower, and it is not a required check. It fails only when
a benchmark itself fails, for example when `AddEvents` loses events. Threshold: treat a difference
as real only when benchstat reports `p < 0.05` **and** the change is at least 10%. Confirm anything
that matters locally with `make bench-compare BENCH_COUNT=10`.

History: every run uploads its raw results as the artifact `bench-results-<commit sha>`, kept for a
year for runs on `main` and 30 days for PRs. To compare any two commits, download their artifacts
and run `scripts/go-tool.sh benchstat old/head.txt new/head.txt`. Merges that land within minutes
of each other each get a run, but a laptop-sized delta between neighbouring commits is noise;
look at a trend over several of them.

### Testing against the OpenTelemetry exporter

`make test-otel-contrib` ([`test-otel-contrib.sh`](scripts/test-otel-contrib.sh))
runs the checks of the contrib
[`datasetexporter`](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/datasetexporter)
with this checkout in place of the release contrib pins. It runs
`go mod edit -replace`, then contrib's own component targets from
[`Makefile.Common`](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/Makefile.Common):
`make tidy`, then those of the checks contrib's CI runs on every module that
dataset-go can affect (`lint`, `test`, `test-no-race`, `mod-integration-test`),
as
[CONTRIBUTING.md](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/CONTRIBUTING.md)
asks of a contrib PR, plus `benchmark`, which contrib's CI does not run. The
script's header says why the other targets are left out. Contrib's
`govulncheck` is one of them: it reports on contrib's dependencies, which we do
not control. `make govulncheck` checks this module instead, in Code Quality
and `make check`. `CONTRIB_TARGETS` picks other checks (e.g. `CONTRIB_TARGETS=test` for a
quick local run). The
[`otel-contrib`](.github/workflows/otel-contrib.yaml) workflow runs it for every
PR, every push to `main` and nightly, and caches Go modules and build output
keyed on contrib's `go.sum` (see the review note in the workflow). `make
check` runs it too.

Contrib is cloned once into `CONTRIB_DIR` (default
`~/.cache/dataset-go/opentelemetry-collector-contrib`) and reused. **Every run
resets that clone to the latest `main` and deletes all local changes in it**, so
do not point `CONTRIB_DIR` at a clone you work in. The script refuses a
directory whose `origin` is not `CONTRIB_REPO`. Contrib's `go.mod` may require a
newer Go than you have installed; `GOTOOLCHAIN` defaults to `auto`, so Go
downloads it.

The check is not required for merging: contrib `main` can break for reasons
unrelated to this library, and that would block Dependabot auto-merge.

`CONTRIB_REF` (default `main`) may be a branch, tag, full 40-character commit
SHA, `pull/<N>/head`, a pull request number or URL, or a fork's branch as `<owner>:<branch>` (the
head label a pull request page shows; fetched from `<owner>`'s fork of the same repository name). A
pull request from a fork is fetched from the upstream repository, so the fork's URL is not needed.

### End to end through a collector

`make test-collector-e2e` ([`run-collector-e2e.sh`](scripts/run-collector-e2e.sh))
builds a real collector with the
[OpenTelemetry Collector Builder](https://opentelemetry.io/docs/collector/custom-collector/)
from the contrib checkout above (with its patches) and this checkout `replace`d
in, and checks that [`examples/dummy-server`](examples/dummy-server) receives
exactly as many logs as were sent (a count: it would miss k lost logs offset by
k duplicated ones). Component and
builder versions come from the contrib checkout, so nothing here needs bumping.
It runs four times: the logs come either from
[`examples/logs-generator`](examples/logs-generator) files tailed by the
`filelog` receiver (we control the shape of the data), or from contrib's
`telemetrygen` over OTLP (the official tool); and the server either accepts
everything, or starts with a 530 outage and recovers. The collector configs are
in [`e2e/collector/`](e2e/collector). `--input`, `--scenario` and `--events`
pick one run; the script's header lists the settings. Each run appends a JSON
line with the counts, throughput and SHAs to `e2e-out/results.jsonl`, on Linux
also with the collector's CPU time and peak RSS.
[`compare-collector-e2e.sh`](scripts/compare-collector-e2e.sh) compares two
such files.

The [`collector-e2e`](.github/workflows/collector-e2e.yaml) workflow runs it on
demand, for a contrib change or a dataset-go branch (and, against contrib
`main`, on PRs that change the e2e itself):

```bash
# contrib pull request 53714 against dataset-go main (its URL works too)
gh workflow run collector-e2e.yaml -f contrib_ref=53714
# a branch of a contrib fork, before or without a pull request
gh workflow run collector-e2e.yaml -f contrib_ref=some-user:some-branch
# a dataset-go branch against contrib main
gh workflow run collector-e2e.yaml -f dataset_go_ref=my-branch
```

It also builds dataset-go `main` with upstream contrib `main` (with `main`'s
own contrib patches), runs both builds in turn on the same runner (`repeat`,
1 to 20, default 5, times each;
[`repeat-collector-e2e.sh`](scripts/repeat-collector-e2e.sh)), and compares
them in the job summary: per run, the median events/s, collector CPU time,
peak RSS, requests and compressed bytes, the change, and the spread between
repeats. A change within that spread is noise. Collector CPU time in the
delivery runs is the steadiest metric, events/s varies more on the shared
runner, and peak RSS, which follows the Go GC, varies most. A change is named better
or worse only with at least 5 passing runs on each side; with fewer, chance
alone names some. Both builds get the same fake server and log generators
(`telemetrygen` included), so only the collectors differ. `-f compare=false` skips
the second build, and so does a run that already tests both `main`s. Only the
build under test can fail the job; a failing `main` is only a warning, and
loses the comparison. The summary also lists every run, with its repeat. The artifact has
`e2e-out/` (the build under test, with `results-all.jsonl` and
`results-main.jsonl`, the results of every repeat) and `e2e-main/`, each with
the collector and server logs of the last repeat.

### Automated updates

The repository is meant to keep itself current without a maintainer.
[Dependabot](.github/dependabot.yml) opens one grouped PR per module, one for
GitHub Actions, one for the Go dev tools (`tools/`) and one for the Python dev
tools (`uv.lock`), every week. Each waits a 7-day cooldown after a release.
Actions are pinned to commit SHAs. Dependabot updates the SHA and its
`# vX.Y.Z` comment together. Everything else CI fetches is pinned by hash too:
Go modules and tools by `go.sum`, Python tools by `uv.lock`, container images by
digest, and uv by its checksum. These are the exceptions, chosen at run time:

- the Go toolchains (`setup-go`, `go-version: stable` in `otel-contrib.yaml` and
  `collector-e2e.yaml`, [`scripts/go-versions.sh`](scripts/go-versions.sh)),
  which `setup-go` downloads over HTTPS without checking a checksum (Go's
  checksum database only covers a toolchain that `go` fetches itself through
  `GOTOOLCHAIN`); this is left as is;
- the contrib checkout;
- the collector builder (`go run builder@<version>`), whose version comes from
  contrib and which `go` checks against the Go checksum database.

[`scripts/check-pins.sh`](scripts/check-pins.sh) fails CI on an action not
pinned to a SHA, an image without a digest, a setup-uv step without a version
and checksum, a `go run|install PKG@VERSION`, and a `curl`/`wget` line that
does not say why it needs no pin (`# check-pins: allow <reason>`). Dependabot does not update the image digest
(`secrets-scanner.yaml`) or uv (`code-quality.yaml`): bump those by hand. The
[`auto-merge`](.github/workflows/auto-merge.yaml) workflow approves each one and
enables squash auto-merge, so GitHub merges it once the required checks pass.
Both are pinned to the commit Dependabot pushed. If anyone else pushes to the
PR (including "Update branch"), reopens it or re-runs the workflow, it
withdraws its approval and auto-merge, and the PR needs a human review.

It only uses `GITHUB_TOKEN`, so the merge commit does not trigger the `push`
workflows on `main`. The nightly scheduled runs cover `main` instead.

Required repository settings:

1. *Settings &rarr; Actions &rarr; General*: "Allow GitHub Actions to create
   and approve pull requests" must stay enabled, because `main` requires one
   approving review.
2. In the branch protection for `main`, require these status checks:
   `Unit Tests result`, `Stress Tests result` and `Code Quality result`. The
   matrix job names contain Go versions and change over time, so require the
   `... result` jobs instead. **Without required checks, auto-merge merges a
   Dependabot PR as soon as it is approved.**

### Releases

The [`release-tag`](.github/workflows/release-tag.yaml) workflow creates the
next **patch** release (`vX.Y.Z` &rarr; `vX.Y.Z+1`) for a commit on `main` that
passed Unit Tests. It does so only if something consumers get changed since
the latest tag:

- a non-test `.go` file of the module (outside the nested `examples/*`
  modules, `test/`, `testdata/` and `vendor/`), or
- the `go`, `toolchain` or `retract` directives in `go.mod`, or
- a `go.mod` requirement on a module that the library's non-test packages link
  on linux, darwin or windows.

Tests, examples, scripts, workflows, docs and test-only dependencies such as
testify never release. [`scripts/next-release.sh`](scripts/next-release.sh)
holds the rules, and `scripts/next-release.sh HEAD` shows what would happen.

A release commits the new version to `pkg/version/version.go` (used in the
client User-Agent) as `chore(release): vX.Y.Z` and tags that commit. Dependabot
merges fire no `push` workflows (see above), so they are released after the
nightly Unit Tests run.

For a minor or major release, set `Version` in `pkg/version/version.go` to the
new version (e.g. `"0.22.0"`) in a PR. Once merged and tested, the workflow
releases `v0.22.0` instead of the next patch. Do not push release tags by hand.
A tag that is not on `main` stops the workflow with an error until it is
removed.

Required repository settings:

1. Secret `RELEASE_TOKEN`: a fine-grained personal access token with
   *Contents: read and write* on this repository. `GITHUB_TOKEN` cannot be used:
   it cannot push past the required review on `main`.
2. The token's owner must be allowed to bypass the branch protection or
   ruleset on `main`, and any tag ruleset covering `v*`. Otherwise the push is
   rejected and the workflow fails.

When the token expires or is rotated, update the secret.

## Contributing

In the future, we will be pushing guidelines on how to contribute to this repository.  For now, please just
feel free to submit pull requests to the `main` branch and we will work with you.

## Copyright, License, and Contributors Agreement

Copyright 2023 SentinelOne, Inc.

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this work except in
compliance with the License. You may obtain a copy of the License in the [LICENSE](LICENSE) file, or at:

[http://www.apache.org/licenses/LICENSE-2.0](http://www.apache.org/licenses/LICENSE-2.0)

By contributing you agree that these contributions are your own (or approved by your employer) and you
grant a full, complete, irrevocable copyright license to all users and developers of the project,
present and future, pursuant to the license of the project.

## Architecture

see detailed [Architecture description](docs/ARCHITECTURE.md)
