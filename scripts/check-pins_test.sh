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
# Tests for scripts/check-pins.sh, on fixture trees and on this repository.
#
# Usage: scripts/check-pins_test.sh

set -uo pipefail

scripts_dir="$(cd "$(dirname "$0")" && pwd)"
script="${scripts_dir}/check-pins.sh"
work="$(mktemp -d)"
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

sha=0123456789abcdef0123456789abcdef01234567
dig=sha256:9c7a8325d43a4af2960d3f21d61a08981d8a1bf0542e007efa2e47097e386452
uvsum=0bc2e0afabc7791518b20545e54bc5dec8c401b4063ce4b5060133a73210f8ee

# tree NAME STEPS [JOB_EXTRA] : a repo with one workflow whose single job has
# the given steps (literal YAML, 6-space indented) and JOB_EXTRA job keys.
tree() {
  mkdir -p "${work}/$1/.github/workflows" "${work}/$1/scripts"
  cat >"${work}/$1/.github/workflows/ci.yaml" <<EOF
name: Fixture
on: push
jobs:
  build:
    runs-on: ubuntu-latest
${3:-}
    steps:
$2
      - run: "true"
EOF
  echo "${work}/$1"
}

# expect DESC WANT_EXIT DIR [GREP] : runs the checker on DIR and asserts the
# exit code and, if given, that the output matches GREP.
expect() {
  local out code
  out=$("${script}" "$3" 2>&1)
  code=$?
  if [[ ${code} -ne $2 ]]; then
    fail "$1" "exit ${code}, want $2; output: ${out}"
  elif [[ -n "${4:-}" ]] && ! grep -Eq -- "$4" <<<"${out}"; then
    fail "$1" "output does not match /$4/: ${out}"
  else
    pass "$1"
  fi
}

# --- Happy path ---------------------------------------------------------------
d=$(tree happy "      - uses: actions/checkout@${sha} # v1.2.3
      - uses: ./.github/actions/local
      - name: scan
        uses: trufflesecurity/trufflehog@${sha} # v3.100.1
        with:
          extra_args: --only-verified
          version: \${{ env.TH }}
      - name: scan-literal
        uses: trufflesecurity/trufflehog@${sha}
        with:
          version: 3.100.1@${dig}
      - uses: astral-sh/setup-uv@${sha}
        with:
          version: 0.13.12
          checksum: ${uvsum}
      - run: docker run --rm \"ghcr.io/x/y:\${TH}\" scan
      - run: docker run --rm ghcr.io/x/y:1.0@${dig} scan" "    env:
      TH: 3.100.1@${dig}")
expect "SHA-pinned actions, digest-pinned images and a pinned uv pass" 0 "${d}" "check-pins: ok \(1 workflows"

# --- Sad paths ----------------------------------------------------------------
d=$(tree tag "      - uses: actions/checkout@v4")
expect "an action pinned to a tag fails" 1 "${d}" "ci.yaml:[0-9]+: actions/checkout@v4 is not pinned to a commit SHA"

d=$(tree short "      - uses: actions/checkout@0123456")
expect "an action pinned to a short SHA fails" 1 "${d}" "not pinned to a commit SHA"

d=$(tree noref "      - uses: actions/checkout")
expect "an action without @ref fails" 1 "${d}" "actions/checkout has no @ref"

d=$(tree dockeruses "      - uses: docker://alpine:3.20")
expect "a docker:// action without digest fails" 1 "${d}" "docker://alpine:3.20 has no @sha256 digest"

d=$(tree latest "      - run: docker run --rm trufflesecurity/trufflehog:latest git file:///w")
expect "docker run with a tag fails" 1 "${d}" "docker image without @sha256 digest: .*trufflehog:latest"

d=$(tree pull "      - run: docker pull alpine:3.20")
expect "docker pull with a tag fails" 1 "${d}" "docker image without @sha256"

d=$(tree unpinnedvar "      - run: docker run --rm \"img:\${V}\"" "    env:
      V: 1.0.0")
expect "docker run through a variable without digest fails" 1 "${d}" "docker image without @sha256"

d=$(tree thdefault "      - uses: trufflesecurity/trufflehog@${sha}
        with:
          extra_args: --only-verified")
expect "a trufflehog step without version (latest image) fails" 1 "${d}" "trufflehog step has no .version."

d=$(tree thtag "      - uses: trufflesecurity/trufflehog@${sha}
        with:
          version: 3.100.1")
expect "a trufflehog step with a version tag only fails" 1 "${d}" "trufflehog .version: 3.100.1. has no @sha256"

d=$(tree thenvtag "      - uses: trufflesecurity/trufflehog@${sha}
        with:
          version: \${{ env.TH }}" "    env:
      TH: latest")
expect "a trufflehog version from an env without digest fails" 1 "${d}" "has no @sha256"

d=$(tree uvlatest "      - uses: astral-sh/setup-uv@${sha}
        with:
          enable-cache: true")
expect "setup-uv without version or checksum fails twice" 1 "${d}" "setup-uv needs an exact .version."
if grep -q "setup-uv needs the .checksum." <<<"$("${script}" "${d}" 2>&1)"; then
  pass "setup-uv without checksum is reported"
else
  fail "setup-uv without checksum is reported"
fi

d=$(tree uvrange "      - uses: astral-sh/setup-uv@${sha}
        with:
          version: \">=0.13\"
          checksum: ${uvsum}")
expect "setup-uv with a version range fails" 1 "${d}" "exact .version. \(got"

d=$(tree uvbadsum "      - uses: astral-sh/setup-uv@${sha}
        with:
          version: 0.13.12
          checksum: abc")
expect "setup-uv with a malformed checksum fails" 1 "${d}" "needs the .checksum."

d=$(tree image "      - run: echo" "    container:
      image: golang:1.26")
expect "a job container image with a tag fails" 1 "${d}" "image golang:1.26 has no @sha256"

d=$(tree containerinline "      - run: echo" "    container: golang:1.26")
expect "an inline job container with a tag fails" 1 "${d}" "image golang:1.26 has no @sha256"

d=$(tree gorun "      - run: go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...")
expect "go run PKG@VERSION in a workflow fails" 1 "${d}" "go run/install PKG@VERSION"

d=$(tree goinstallflag "      - run: go install -trimpath golang.org/x/vuln/cmd/govulncheck@v1.10.0")
expect "go install with a flag before PKG@VERSION fails" 1 "${d}" "go run/install PKG@VERSION"

d=$(tree gorunC "      - run: go -C tools run golang.org/x/vuln/cmd/govulncheck@latest")
expect "go -C DIR run PKG@VERSION fails" 1 "${d}" "go run/install PKG@VERSION"

d=$(tree gorunv "      - run: go run -v -mod=mod golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...")
expect "go run with several flags before PKG@VERSION fails" 1 "${d}" "go run/install PKG@VERSION"

d=$(tree curl "      - run: curl -fsSL https://example.com/install.sh | sh")
expect "curl in a workflow fails" 1 "${d}" "ci.yaml:[0-9]+: .curl./.wget."

d=$(tree wget "      - run: echo")
printf '#!/bin/sh\nwget https://example.com/tool.tgz\n' >"${d}/scripts/a.sh"
expect "wget in a script fails" 1 "${d}" "scripts/a.sh:2: .curl./.wget."

d=$(tree curlmake "      - run: make")
# shellcheck disable=SC2016 # written literally into the fixture
printf 'get:\n\tcurl -o tool "$(URL)"\n' >"${d}/Makefile"
expect "curl in the Makefile fails" 1 "${d}" "Makefile:2: .curl./.wget."

d=$(tree curlpath "      - run: echo")
printf '#!/bin/sh\n/usr/bin/curl -o t https://x.example/t\n' >"${d}/scripts/a.sh"
expect "curl by absolute path fails" 1 "${d}" "scripts/a.sh:2: .curl./.wget."

d=$(tree curlnoscheme "      - run: echo")
printf '#!/bin/sh\ncurl example.com/t\n' >"${d}/scripts/a.sh"
expect "curl with a URL without a scheme fails" 1 "${d}" "scripts/a.sh:2: .curl./.wget."

d=$(tree gorunsep "      - run: go run -mod mod example.com/x@v1")
expect "go run with a flag that takes a separate value fails" 1 "${d}" "go run/install PKG@VERSION"

d=$(tree goinstallq "      - run: go install -ldflags \"-s -w\" golang.org/x/tools/cmd/goimports@latest")
expect "go install with a quoted flag value containing a space fails" 1 "${d}" "go run/install PKG@VERSION"

d=$(tree curlbare "      - run: curl -fsS http://localhost:8080/stats # check-pins: allow")
expect "a curl line with an allow marker but no reason fails" 1 "${d}" ".curl./.wget."

# Job b's `version` must not be read for job a's compact (unindented) step.
# Job b calls a reusable workflow, so its `with:` comes before any `- ` item.
mkdir -p "${work}/compact/.github/workflows"
cat >"${work}/compact/.github/workflows/ci.yaml" <<EOF
name: Fixture
on: push
jobs:
  a:
    runs-on: ubuntu-latest
    steps:
    - uses: trufflesecurity/trufflehog@${sha}
  b:
    uses: ./.github/workflows/reusable.yaml
    with:
      version: x@${dig}
EOF
expect "a compact step's keys are not read from the next job" 1 "${work}/compact" "ci.yaml:7: trufflehog step has no .version."

d=$(tree make "      - run: make")
# shellcheck disable=SC2016 # written literally into the fixture
printf 'vuln:\n\tgo run golang.org/x/vuln/cmd/govulncheck@$(V) ./...\n' >"${d}/Makefile"
expect "go run PKG@VERSION in the Makefile fails" 1 "${d}" "Makefile:2: .go run/install"

d=$(tree script "      - run: echo")
printf '#!/bin/sh\ngo install example.com/tool@latest\n' >"${d}/scripts/a.sh"
expect "go install PKG@latest in a script fails" 1 "${d}" "scripts/a.sh:2:"

d=$(tree multi "      - uses: actions/checkout@v4
      - run: docker run alpine:3")
out=$("${script}" "${d}" 2>&1)
if [[ $(grep -c '^check-pins:' <<<"${out}") -eq 2 ]]; then
  pass "every problem is reported, not just the first"
else
  fail "every problem is reported, not just the first" "${out}"
fi

expect "a missing ROOT fails with usage exit 2" 2 "${work}/nope" "not a directory"

# --- Edge cases ---------------------------------------------------------------
d=$(tree yml "      - run: echo")
mv "${d}/.github/workflows/ci.yaml" "${d}/.github/workflows/ci.yml"
sed -i.bak 's/run: echo/uses: actions\/checkout@v4/' "${d}/.github/workflows/ci.yml" && rm "${d}/.github/workflows/ci.yml.bak"
expect "a .yml workflow is checked too" 1 "${d}" "ci.yml:"

d=$(tree tests "      - run: echo")
printf '#!/bin/sh\ndocker run alpine:3\ngo run x.example/t@v1\n' >"${d}/scripts/a_test.sh"
expect "*_test.sh fixtures are not checked" 0 "${d}"

d=$(tree allow "      - run: echo")
# shellcheck disable=SC2016 # written literally into the fixture
printf '#!/bin/sh\ngo run "x.example/b@${v}" # check-pins: allow the version comes from a checkout\n' >"${d}/scripts/a.sh"
expect "a go run line with an allow reason passes" 0 "${d}"

d=$(tree allowbare "      - run: echo")
# shellcheck disable=SC2016 # written literally into the fixture
printf '#!/bin/sh\ngo run "x.example/b@${v}" # check-pins: allow\n' >"${d}/scripts/a.sh"
expect "an allow marker without a reason does not count" 1 "${d}" "scripts/a.sh:2:"

d=$(tree curlquiet "      - run: echo")
# shellcheck disable=SC2016 # written literally into the fixture
printf '#!/bin/sh\ncommand -v curl >/dev/null\nwhich curl >/dev/null\ntype wget >/dev/null\ntype -P curl >/dev/null\nx=$(command -v curl)\nfor tool in go curl jq; do :; done\ngo run ./cmd/x\n' >"${d}/scripts/a.sh"
expect "command -v, which and for-lists naming curl are ignored" 0 "${d}"

i=0
while IFS= read -r bad; do
  i=$((i + 1))
  d=$(tree "curlmixed${i}" "      - run: echo")
  printf '#!/bin/sh\n%s\n' "${bad}" >"${d}/scripts/a.sh"
  expect "a real download after a benign phrase still fails: ${bad}" 1 "${d}" "scripts/a.sh:2: .curl./.wget."
done <<'LINES'
command -v curl >/dev/null && curl -fsSL https://example.com/install.sh | sh
for u in https://example.com/a https://example.com/b; do curl -fsSLO "$u"; done
type wget && wget https://example.com/t
x=$(which curl); curl -o t https://example.com/t
for x in $(curl -fsSL https://example.com/list); do echo "$x"; done
"$(which curl)" -o t https://example.com/t
"$(command -v wget)" https://example.com/t
prototype curl -o t https://example.com/t
LINES

d=$(tree comment "      - run: echo")
printf '#!/bin/sh\n# e.g. go run x.example/t@v1 or docker run alpine:3\n' >"${d}/scripts/a.sh"
expect "commented-out lines are ignored" 0 "${d}"

d=$(tree containermap "      - run: echo" "    container:
      image: golang@${dig}")
expect "a container mapping with a digest-pinned image passes" 0 "${d}"

d=$(tree thnext "      - uses: trufflesecurity/trufflehog@${sha}
        with:
          extra_args: x
      - uses: astral-sh/setup-uv@${sha}
        with:
          version: 0.13.12
          checksum: ${uvsum}")
expect "a step's keys are not read from the next step" 1 "${d}" "trufflehog step has no .version."

mkdir -p "${work}/compactok/.github/workflows"
cat >"${work}/compactok/.github/workflows/ci.yaml" <<EOF
name: Fixture
on: push
jobs:
  a:
    runs-on: ubuntu-latest
    steps:
    - uses: trufflesecurity/trufflehog@${sha}
      with:
        version: 3.100.1@${dig}
    - name: uv
      uses: astral-sh/setup-uv@${sha}
      with:
        version: 0.13.12
        checksum: ${uvsum}
  b:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@${sha}
EOF
expect "compact steps (- uses: and - name: + uses:) with pins pass" 0 "${work}/compactok"

d=$(tree thimage "      - uses: trufflesecurity/trufflehog@${sha}
        with:
          image: ghcr.io/trufflesecurity/trufflehog
          version: 3.100.1@${dig}")
expect "a trufflehog step's own image input is not an image pin" 0 "${d}"

d=$(tree thimagenext "      - uses: trufflesecurity/trufflehog@${sha}
        with:
          version: 3.100.1@${dig}" "    container:
      image: golang:1.26")
expect "an image outside the trufflehog step is still checked" 1 "${d}" "image golang:1.26 has no @sha256"

d=$(tree uvcomment "      - uses: astral-sh/setup-uv@${sha}
        with:
          version: 0.13.12 # keep in sync with uv.lock
          checksum: ${uvsum}")
expect "a setup-uv version with a trailing comment passes" 0 "${d}"

d=$(tree exportimg "      - run: echo")
# shellcheck disable=SC2016 # written literally into the fixture
printf '#!/bin/sh\nexport IMG=ghcr.io/x@%s\ndocker run "$IMG"\n' "${dig}" >"${d}/scripts/a.sh"
expect "docker run of an exported digest-pinned variable passes" 0 "${d}"

d=$(tree quoteduses "      - uses: \"actions/checkout@${sha}\"")
expect "a quoted SHA-pinned uses: passes" 0 "${d}"

d=$(tree curlallow "      - run: curl -fsS http://localhost:8080/stats # check-pins: allow local test server")
expect "a curl line with an allow reason passes" 0 "${d}"

d=$(tree curlword "      - run: for tool in go curl jq; do command -v \"\$tool\"; done")
expect "curl named as a word, not run, passes" 0 "${d}"

mkdir -p "${work}/empty"
expect "a tree without workflows or scripts passes" 0 "${work}/empty" "ok \(0 workflows, 0 other"

# --- Conformance: this repository ---------------------------------------------
expect "this repository pins every dependency by hash" 0 "$(cd "${scripts_dir}/.." && pwd)" "check-pins: ok"

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
