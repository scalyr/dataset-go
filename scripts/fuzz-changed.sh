#!/usr/bin/env bash
# Copyright 2026 SentinelOne, Inc.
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
#
# Decides whether the nightly fuzz workflow (.github/workflows/fuzz.yaml) has
# anything to do, see scripts/skip-unchanged.sh for the rules, the output and
# the environment. Run it from the repo root with the full history checked out.
#
# What can change a fuzz result: the code and its corpus (pkg/, which holds
# pkg/*/testdata/fuzz/), shared helpers, the module files, the Makefile that
# maps targets to packages, the fuzz scripts, the decision script and the
# workflow itself. Docs and the other workflows cannot. The Go version does not
# count: fuzz.yaml fuzzes with one Go version and passes no MATRIX.

exec "$(dirname "$0")/skip-unchanged.sh" fuzz.yaml \
  pkg internal go.mod go.sum Makefile 'scripts/fuzz*' scripts/skip-unchanged.sh .github/workflows/fuzz.yaml
