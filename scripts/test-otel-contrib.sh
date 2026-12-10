#!/usr/bin/env bash
#
# Runs the checks of the OpenTelemetry Collector `datasetexporter` against this
# checkout of dataset-go instead of the release contrib pins, so a change that
# would break the exporter fails here rather than in the next Renovate bump.
# The checks are contrib's own per-component make targets (Makefile.Common):
# those of the per-module checks its CI (build-and-test.yml) runs that dataset-go
# can affect, as CONTRIBUTING.md asks of a contrib PR, plus `benchmark`.
#
# Usage: scripts/test-otel-contrib.sh [--checkout-only|--prepare]
#   --checkout-only - only clone or reset CONTRIB_DIR (CI uses it to key its cache
#                     on contrib's go.sum before the checks run); no patches are applied
#   --prepare       - clone or reset CONTRIB_DIR and apply the patches, but change no
#                     go.mod and run no checks (scripts/run-collector-e2e.sh builds from it)
#
# Before the checks, every scripts/otel-contrib-patches/*.patch is applied to the
# contrib checkout, in name order. A patch adapts contrib to a dataset-go change
# that contrib has not caught up with yet (see that directory's README.md). One
# that does not apply is skipped, not fatal: contrib main moves, and the patch
# is obsolete once the matching contrib PR is merged. Each patch is logged as
# applied or skipped, and why.
#
# Environment:
#   CONTRIB_DIR   - where contrib is checked out and reused between runs
#                   (default ${XDG_CACHE_HOME:-$HOME/.cache}/dataset-go/opentelemetry-collector-contrib).
#                   EVERY RUN DISCARDS ALL LOCAL CHANGES IN IT. Do not point it at your own clone;
#                   the script refuses a directory whose origin is not CONTRIB_REPO.
#   CONTRIB_REPO  - contrib clone URL (default the upstream GitHub repo)
#   CONTRIB_REF   - what to test against (default main): a branch, tag, full commit SHA,
#                   `pull/<N>/head`, the pull request number <N> or its URL, or `<owner>:<branch>`
#                   (a pull request's head label as GitHub shows it: that branch of the fork
#                   <owner>/<repo>, <repo> being CONTRIB_REPO's repo name). A pull request
#                   from a fork is fetched from CONTRIB_REPO, so the fork needs no URL.
#   CONTRIB_TARGETS - contrib make targets run, in order, in the exporter directory after
#                   `make tidy` (default: see DEFAULT_TARGETS). Contrib's make variables,
#                   e.g. GOTEST_OPT, can be overridden through the environment.
#   GOTOOLCHAIN   - default auto: contrib's go.mod may need a newer Go than is installed
#
# Makefile.Common targets left out of the default, and why:
#   - test-with-cover, test-with-junit*, do-*-with-cover, buildtest, runbuilttest:
#     the same tests as `test` and `mod-integration-test`, plus reporting.
#   - test-twice, run-changed-tests, for-affected-components: contrib's flake
#     hunting for changed .go files; a dataset-go bump changes only go.mod, so
#     contrib does not run them on it either.
#   - mod-integration-sudo-test: needs root; the exporter has no Sudo tests.
#   - check-stability: checks the exporter's coverage profile, which is contrib's.
#   - generate, mdatagen, schemagen: outputs depend on metadata.yaml and the
#     exporter's exported Config, which uses no dataset-go types.
#   - apidiff-*: the exporter's own API (no dataset-go types), against a baseline
#     built from the base branch.
#   - fmt, gci, modernize, addlicense, misspell-correction, toolchain: rewrite
#     contrib's sources; `lint` already runs the read-only checks.
#   - govulncheck: reports on contrib's whole dependency graph, which dataset-go
#     does not control. `make govulncheck` checks this repo's code instead.
#   - checklinks (Docker, markdown links), moddownload (part of tidy), help, pwd,
#     common (= lint test).

set -euo pipefail

usage() {
  sed -n 's/^# \(Usage: .*\)/\1/p' "$0" >&2
  exit 2
}
checkout_only=false
prepare_only=false
if [[ $# -eq 1 && "$1" == --checkout-only ]]; then
  checkout_only=true
elif [[ $# -eq 1 && "$1" == --prepare ]]; then
  prepare_only=true
elif [[ $# -ne 0 ]]; then
  usage
fi

CONTRIB_DIR="${CONTRIB_DIR:-${XDG_CACHE_HOME:-${HOME}/.cache}/dataset-go/opentelemetry-collector-contrib}"
CONTRIB_REPO="${CONTRIB_REPO:-https://github.com/open-telemetry/opentelemetry-collector-contrib.git}"
CONTRIB_REF="${CONTRIB_REF:-main}"
die() {
  echo "test-otel-contrib: $*" >&2
  exit 1
}

# Where the ref is fetched from. Not always origin: an <owner>:<branch> ref is
# fetched from the fork, and origin stays CONTRIB_REPO, so a reused clone passes
# the origin check below whichever fork a run tests.
fetch_from=origin
fetch_url="${CONTRIB_REPO}"
# CONTRIB_REPO split into everything before the owner, the owner, and the repo
# (https://github.com/ + open-telemetry + opentelemetry-collector-contrib.git).
repo_re='^(.*[/:])([^/:]+)/([^/]+)$'
lower() { tr '[:upper:]' '[:lower:]' <<<"$1"; }
if [[ "${CONTRIB_REF}" =~ ^[0-9]+$ ]]; then
  CONTRIB_REF="pull/${CONTRIB_REF}/head"
elif [[ "${CONTRIB_REF}" =~ ^https://github\.com/([^/]+)/([^/]+)/pull/([0-9]+)([/?#].*)?$ ]]; then
  url_repo="${BASH_REMATCH[1]}/${BASH_REMATCH[2]}" pr="${BASH_REMATCH[3]}"
  # GitHub owner and repo names are case-insensitive.
  [[ "${CONTRIB_REPO%/}" =~ ${repo_re} ]] &&
    [[ "$(lower "${BASH_REMATCH[2]}/${BASH_REMATCH[3]%.git}")" == "$(lower "${url_repo}")" ]] ||
    die "CONTRIB_REF '${CONTRIB_REF}' is a pull request of ${url_repo}, not of CONTRIB_REPO ${CONTRIB_REPO}"
  CONTRIB_REF="pull/${pr}/head"
elif [[ "${CONTRIB_REF}" == *://* ]]; then
  # Checked before <owner>:<branch>, which would take the scheme for an owner.
  die "CONTRIB_REF '${CONTRIB_REF}' is a URL but not https://github.com/<owner>/<repo>/pull/<N>"
elif [[ "${CONTRIB_REF}" == *:* ]]; then
  # Git forbids ':' in ref names, so this cannot be a branch, tag or SHA. A
  # branch may not start with '-' either, and git fetch would take it for an option.
  [[ "${CONTRIB_REF}" =~ ^([A-Za-z0-9][A-Za-z0-9-]*):([^:/-][^:]*)$ ]] ||
    die "CONTRIB_REF '${CONTRIB_REF}' is neither a ref nor <owner>:<branch>"
  owner="${BASH_REMATCH[1]}" branch="${BASH_REMATCH[2]}"
  [[ "${CONTRIB_REPO%/}" =~ ${repo_re} ]] ||
    die "CONTRIB_REPO '${CONTRIB_REPO}' has no <owner>/<repo> to put the fork owner ${owner} in"
  fetch_url="${BASH_REMATCH[1]}${owner}/${BASH_REMATCH[3]}"
  fetch_from="${fetch_url}"
  CONTRIB_REF="${branch}"
fi

# test-no-race and benchmark find nothing in the exporter today; they are cheap
# and pick up `//go:build !race` tests or benchmarks contrib adds later.
DEFAULT_TARGETS="lint test test-no-race mod-integration-test benchmark"
CONTRIB_TARGETS="${CONTRIB_TARGETS-${DEFAULT_TARGETS}}"
export GOTOOLCHAIN="${GOTOOLCHAIN:-auto}"
EXPORTER=exporter/datasetexporter

read -r -a targets <<<"${CONTRIB_TARGETS}"
[[ ${#targets[@]} -gt 0 ]] || die "CONTRIB_TARGETS is empty, nothing would be checked"
# Run from our Makefile, these would hand our command-line variables and
# jobserver to contrib's make.
unset MAKEFLAGS MFLAGS MAKELEVEL

root="$(cd "$(dirname "$0")/.." && pwd -P)"
module="$(awk '$1 == "module" { print $2; exit }' "${root}/go.mod")"
[[ -n "${module}" ]] || die "no module line in ${root}/go.mod"

# Either clone, or reset the cached clone to the latest CONTRIB_REF. An empty
# directory counts as missing, so a pre-created CI path works.
if [[ ! -e "${CONTRIB_DIR}" ]] || [[ -d "${CONTRIB_DIR}" && -z "$(ls -A "${CONTRIB_DIR}")" ]]; then
  echo "Cloning ${fetch_url} (${CONTRIB_REF}) into ${CONTRIB_DIR}"
  # Not `git clone --branch`: it takes only a branch or a tag, and a fetch also
  # takes a SHA or pull/<N>/head.
  mkdir -p "${CONTRIB_DIR}"
  git -C "${CONTRIB_DIR}" init --quiet
  git -C "${CONTRIB_DIR}" remote add origin "${CONTRIB_REPO}"
  # On failure, drop the half-made clone: the directory was empty or missing,
  # and an empty one counts as missing, so the next run (e.g. with a fixed
  # CONTRIB_REPO) starts afresh instead of refusing the wrong origin.
  if ! git -C "${CONTRIB_DIR}" fetch --quiet --depth 1 -- "${fetch_from}" "${CONTRIB_REF}"; then
    rm -rf "${CONTRIB_DIR}/.git"
    die "cannot fetch '${CONTRIB_REF}' from ${fetch_url}"
  fi
  git -C "${CONTRIB_DIR}" checkout --quiet --detach FETCH_HEAD
else
  # The reset below is destructive, so check this is our clone: the top of its
  # own work tree (not a subdirectory of some other repo) with the expected origin.
  [[ -d "${CONTRIB_DIR}" ]] || die "${CONTRIB_DIR} exists and is not a directory"
  dir="$(cd "${CONTRIB_DIR}" && pwd -P)"
  top="$(git -C "${dir}" rev-parse --show-toplevel 2>/dev/null)" || top=""
  [[ -n "${top}" && "$(cd "${top}" && pwd -P)" == "${dir}" ]] ||
    die "${CONTRIB_DIR} is not a git clone; refusing to touch it (remove it or set CONTRIB_DIR)"
  # The stored URL, not `remote get-url`: that applies url.*.insteadOf, so a
  # user rewriting https://github.com/ to ssh would never match CONTRIB_REPO.
  origin="$(git -C "${dir}" config --get remote.origin.url)" || origin=""
  [[ "${origin}" == "${CONTRIB_REPO}" ]] ||
    die "${CONTRIB_DIR} has origin '${origin}', expected '${CONTRIB_REPO}'; refusing to reset it"
  echo "Updating ${CONTRIB_DIR} to the latest ${CONTRIB_REF}"
  git -C "${dir}" fetch --quiet --depth 1 -- "${fetch_from}" "${CONTRIB_REF}" ||
    die "cannot fetch '${CONTRIB_REF}' from ${fetch_url}"
  git -C "${dir}" checkout --quiet --force --detach FETCH_HEAD
  git -C "${dir}" clean --quiet -ffdx
fi

sha="$(git -C "${CONTRIB_DIR}" rev-parse HEAD)"
if ${checkout_only}; then
  echo "${CONTRIB_DIR} is at ${fetch_url} ${CONTRIB_REF} ${sha}"
  exit 0
fi
if ! ${prepare_only}; then
  echo "Testing ${module} from ${root}"
  echo "against ${fetch_url} ${CONTRIB_REF} at ${sha}"
fi

[[ -f "${CONTRIB_DIR}/${EXPORTER}/go.mod" ]] || die "${EXPORTER}/go.mod not found in ${CONTRIB_DIR}"

patches_dir="${root}/scripts/otel-contrib-patches"
shopt -s nullglob
patches=("${patches_dir}"/*.patch)
shopt -u nullglob
if [[ ${#patches[@]} -eq 0 ]]; then
  echo "No contrib patches in ${patches_dir}"
fi
# The ${a[@]+...} form: bash 3.2 (macOS) treats an empty array as unbound under set -u.
for patch in ${patches[@]+"${patches[@]}"}; do
  name="$(basename "${patch}")"
  # git apply is all-or-nothing, so a failed --check leaves the tree untouched.
  if git -C "${CONTRIB_DIR}" apply --check "${patch}" 2>/dev/null; then
    git -C "${CONTRIB_DIR}" apply "${patch}"
    echo "contrib patch ${name}: applied"
  elif git -C "${CONTRIB_DIR}" apply --check --reverse "${patch}" 2>/dev/null; then
    echo "contrib patch ${name}: skipped, contrib already contains it; delete the patch"
  else
    echo "contrib patch ${name}: skipped, does not apply to ${sha}"
  fi
done
if ${prepare_only}; then
  echo "${CONTRIB_DIR} is prepared at ${fetch_url} ${CONTRIB_REF} ${sha}"
  exit 0
fi
cd "${CONTRIB_DIR}/${EXPORTER}"

# A structured go.mod edit, then contrib's `make tidy` regenerates go.sum: the
# same change a version bump in contrib would make, with this checkout
# standing in for the release.
go mod edit "-replace=${module}=${root}"
for target in tidy "${targets[@]}"; do
  echo "make ${target}"
  make "${target}"
done
