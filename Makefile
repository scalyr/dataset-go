# Copyright 2023 SentinelOne, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# build options are from https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/Makefile.Common
# to make out library compatible with open telemetry

SHELL = /bin/bash
ifeq ($(shell uname -s),Windows)
	.SHELLFLAGS = /e /o pipefail /c
else
	.SHELLFLAGS = -e -o pipefail -c
endif

GO_BUILD_TAGS=""
GOTEST_OPT?= -v -race -timeout 300s -parallel 4 -count=1 --tags=$(GO_BUILD_TAGS)
GOTEST_LONG_RUNNING_OPT?= -v -race -timeout 600s -parallel 4 -count=1 -tags=long_running,$(GO_BUILD_TAGS)
GOTEST_OPT_WITH_COVERAGE = $(GOTEST_OPT) -coverprofile=coverage.txt -covermode=atomic
GOTEST_OPT_WITH_COVERAGE_LONG_RUNNING=$(GOTEST_LONG_RUNNING_OPT) -coverprofile=coverage.txt -covermode=atomic
GOCMD?= go
GOTEST=$(GOCMD) test

.DEFAULT_GOAL := pre-commit-run

# Targets with a `## description` are listed by `make help`.
.PHONY: help
help: ## List the documented targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*## "}; {printf "  %-22s %s\n", $$1, $$2}'

.PHONY: check
check: ## Everything to run before opening a PR
	@# Sequential even under -j: pre-commit may rewrite files the other steps read.
	$(MAKE) lint
	$(MAKE) govulncheck
	$(MAKE) test-scripts
	$(MAKE) test
	$(MAKE) build-examples
	$(MAKE) test-otel-contrib

.PHONY: pre-commit-install
pre-commit-install: ## Install the pinned dev tools (needs uv and go) and the git hook
	./scripts/install-dev-tools.sh

.PHONY: pre-commit-run
pre-commit-run: ## Run all pre-commit hooks on all files
	@# manual stage: every hook except no-commit-to-branch, which only guards real commits.
	uv run --frozen pre-commit run -a --hook-stage manual

.PHONY: dev-tools-update
dev-tools-update: ## Upgrade the pinned Python and Go dev tools (Dependabot does this weekly)
	uv lock --upgrade
	cd tools && go get -u tool && go mod tidy

.PHONY: lint
lint: pre-commit-run ## Lint and format checks (alias of pre-commit-run)

.PHONY: check-pins
check-pins: ## Check that every dependency CI fetches is pinned by hash
	./scripts/check-pins.sh

.PHONY: go-versions
go-versions: ## Print the Go versions CI tests with
	./scripts/go-versions.sh --json

.PHONY: test-scripts
test-scripts: ## Test the shell scripts in scripts/
	./scripts/go-versions_test.sh
	./scripts/next-release_test.sh
	./scripts/bump-version_test.sh
	./scripts/run-stress-test_test.sh
	./scripts/check-stress-logs_test.sh
	./scripts/test-otel-contrib_test.sh
	./scripts/run-collector-e2e_test.sh
	./scripts/compare-collector-e2e_test.sh
	./scripts/repeat-collector-e2e_test.sh
	./scripts/run-example-client_test.sh
	./scripts/install-dev-tools_test.sh
	./scripts/go-tool_test.sh
	./scripts/check-merge-group_test.sh
	./scripts/check-pins_test.sh
	./scripts/bench-compare_test.sh
	./scripts/fuzz_test.sh
	./scripts/fuzz-ci_test.sh
	./scripts/skip-unchanged_test.sh

.PHONY: build
build:
	echo "Done"

.PHONY: test
test: test-all ## Alias of test-all

.PHONY: test-unit
test-unit: ## Unit tests with -race, without long_running tests
	time $(GOTEST) $(GOTEST_OPT) ./...

.PHONY: test-all
test-all: ## All tests with -race, including long_running ones
	time $(GOTEST) $(GOTEST_LONG_RUNNING_OPT) ./...

.PHONY: test-many-times
test-many-times: ## Run `make test` COUNT times (default 50) to find flaky tests
	set -e; \
	if [ "x$(COUNT)" == "x" ]; then \
		COUNT=50; \
	else \
		COUNT=$(COUNT); \
	fi; \
	prefix=out-test-many-times-; \
	rm -rfv $${prefix}*; \
	for i in `seq 1 $${COUNT}`; do \
		echo "Running test $${i} / $${COUNT} - BEGIN"; \
		make test 2>&1 | tee $${prefix}-$${i}.log | awk '{print "'$${i}'/'$${COUNT}'", $$0; }' || exit 0; \
		echo "Running test $${i} / $${COUNT} - END"; \
	done; \
	echo "Grep for FAIL - no lines should be found"; \
	! grep -H FAIL $${prefix}-*.log;

.PHONY: coverage
coverage: coverage-all ## Alias of coverage-all

.PHONY: coverage-unit
coverage-unit: ## Coverage of unit tests into coverage.html
	$(GOTEST) $(GOTEST_OPT_WITH_COVERAGE) ./...
	$(GOCMD) tool cover -html=coverage.txt -o coverage.html

.PHONY: coverage-all
coverage-all: ## Coverage of all tests into coverage.html
	$(GOTEST) $(GOTEST_OPT_WITH_COVERAGE_LONG_RUNNING) ./...
	$(GOCMD) tool cover -html=coverage.txt -o coverage.html

.PHONY: build-examples
build-examples: ## Build and test every module in examples/ (build output discarded)
	for d in examples/*; do \
		echo "Build example: $${d}"; \
		(cd $${d}; go mod tidy && go build -race -o /dev/null && go test -race -count=1 ./...) || exit 1; \
	done;

# The two scenarios CI runs, see .github/workflows/stress-tests.yaml.
STRESS_EVENTS ?= 10000
.PHONY: stress-test
stress-test: ## Stress test: every bucket used once, then max congestion
	./scripts/run-stress-test.sh $(STRESS_EVENTS) $(STRESS_EVENTS)
	./scripts/run-stress-test.sh $(STRESS_EVENTS) -1

# Every fuzz target, as Target=package. `go test` runs -fuzz for exactly one target
# of one package, so `make fuzz` looks the package up here. scripts/fuzz_test.sh fails
# when a Fuzz function in the repo is missing from this list.
FUZZ_TARGETS = FuzzAddBundle=./pkg/buffer FuzzAddEventsResponse=./pkg/client FuzzAddEvents=./pkg/client FuzzSessionKey=./pkg/client
FUZZ ?=
FUZZTIME ?= 30s
# go test starts one worker per core by default and FuzzAddBundle with -race needed 5 GB for 10.
FUZZ_PARALLEL ?= 4
FUZZ_PKG = $(patsubst $(FUZZ)=%,%,$(filter $(FUZZ)=%,$(FUZZ_TARGETS)))

.PHONY: fuzz
fuzz: ## Fuzz one target: make fuzz FUZZ=FuzzAddBundle FUZZTIME=30s (see fuzz-targets)
	@if [ -z '$(FUZZ_PKG)' ]; then \
		echo "make fuzz: FUZZ='$(FUZZ)' is not a fuzz target, use one of: $(foreach t,$(FUZZ_TARGETS),$(firstword $(subst =, ,$(t))))" >&2; \
		exit 2; \
	fi
	$(GOCMD) test '$(FUZZ_PKG)' -race -run '^$$' -fuzz '^$(FUZZ)$$' -fuzztime='$(FUZZTIME)' -parallel='$(FUZZ_PARALLEL)'

.PHONY: fuzz-targets
fuzz-targets: ## List the fuzz targets as "Target package" lines (for CI)
	@$(foreach t,$(FUZZ_TARGETS),echo '$(subst =, ,$(t))';)

# BENCH is the -bench regexp. BENCH_COUNT is -count: 1 here for a quick look;
# bench-compare defaults to 6, the fewest runs benchstat gives a p-value for.
BENCH ?= .
BENCH_COUNT ?= 1
.PHONY: bench
bench: ## Run the Go benchmarks (BENCH=regexp, BENCH_COUNT=n)
	go test -run '^$$' -bench '$(BENCH)' -benchmem -count=$(BENCH_COUNT) ./...

# BENCH_COUNT reaches the script only when given on the command line or in the
# environment; otherwise the script's default of 6 applies, not the 1 above.
BASE ?= main
.PHONY: bench-compare
bench-compare: ## Compare the benchmarks of BASE (default main) with the working tree
	BENCH='$(BENCH)' ./scripts/bench-compare.sh '$(BASE)'

# Clones opentelemetry-collector-contrib once (CONTRIB_DIR) and resets it to the
# latest main on every run, see the script's header.
.PHONY: test-otel-contrib
test-otel-contrib: ## Run contrib's datasetexporter lint and tests against this checkout (network)
	./scripts/test-otel-contrib.sh

.PHONY: test-collector-e2e
test-collector-e2e: ## Build a collector with contrib's datasetexporter and this checkout, check it delivers every log (network)
	./scripts/run-collector-e2e.sh

# Pinned in tools/go.mod (and by hash in tools/go.sum), so a govulncheck
# release cannot change the result of an unchanged commit.
.PHONY: govulncheck
govulncheck: ## Check this module's code and dependencies for known vulnerabilities (network)
	./scripts/go-tool.sh govulncheck ./...

.PHONY: test-ci
test-ci: test-all build-examples ## All tests and example builds
