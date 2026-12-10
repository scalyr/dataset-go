#!/usr/bin/env bash
#
# Tests for scripts/test-otel-contrib.sh. Runs offline: "contrib" is a local
# bare repo reached through file://, and fake `go` and `make` first on PATH
# record each call (working directory and arguments) instead of building anything.
#
# Usage: scripts/test-otel-contrib_test.sh

set -uo pipefail

script="$(cd "$(dirname "$0")" && pwd)/test-otel-contrib.sh"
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
# The default case needs it unset; actions/setup-go exports GOTOOLCHAIN=local.
unset GOTOOLCHAIN

# Fake `go` and `make`: append "<cwd>|<tool> <args>" to CALL_LOG. `go` fails
# with STUB_GO_FAIL set, and otherwise hands `go mod edit` to the real go (it
# is offline), so the go.mod edit is checked against the real tool. `make`
# records the environment it was given, and fails for the target STUB_MAKE_FAIL.
REAL_GO="$(command -v go || true)"
export REAL_GO
mkdir -p "${work}/bin"
cat >"${work}/bin/go" <<'EOF'
#!/usr/bin/env bash
echo "${PWD}|go $*" >>"${CALL_LOG}"
[[ -z "${STUB_GO_FAIL:-}" ]] || { echo "fake go: failed" >&2; exit 1; }
if [[ "$1 $2" == "mod edit" ]]; then
  [[ -n "${REAL_GO}" ]] || { echo "fake go: no real go on PATH for 'go mod edit'" >&2; exit 3; }
  exec "${REAL_GO}" "$@"
fi
EOF
cat >"${work}/bin/make" <<'EOF'
#!/usr/bin/env bash
echo "${PWD}|make $*" >>"${CALL_LOG}"
echo "make $*: GOTOOLCHAIN=${GOTOOLCHAIN-} MAKEFLAGS=${MAKEFLAGS-unset} MAKELEVEL=${MAKELEVEL-unset}" >>"${CALL_LOG}.env"
[[ "$1" != "${STUB_MAKE_FAIL:-}" ]] || { echo "fake make: $1 failed" >&2; exit 2; }
EOF
chmod +x "${work}/bin/go" "${work}/bin/make"

# The upstream "contrib" repo, and a seed clone to push new commits from.
upstream="${work}/upstream.git"
seed="${work}/seed"
git init --quiet --bare --initial-branch=main "${upstream}"
git init --quiet --initial-branch=main "${seed}"
mkdir -p "${seed}/exporter/datasetexporter"
echo "module example.com/datasetexporter" >"${seed}/exporter/datasetexporter/go.mod"
echo "v1" >"${seed}/README.md"
printf 'ignored.txt\n.tools/\n' >"${seed}/.gitignore"
git -C "${seed}" add -A
git -C "${seed}" commit --quiet -m one
git -C "${seed}" push --quiet "${upstream}" main
repo_url="file://${upstream}"

# new_tree NAME : a fixture dataset-go root holding the script; prints its path.
new_tree() {
  local dir="${work}/$1"
  mkdir -p "${dir}/scripts"
  cp "${script}" "${dir}/scripts/"
  printf 'module github.com/scalyr/dataset-go\n\ngo 1.24\n' >"${dir}/go.mod"
  echo "${dir}"
}

# run TREE CONTRIB_DIR [ARGS...] : runs the script; sets out, rc, calls (the
# go/make log) and envs (what each make saw).
run() {
  local tree="$1" dir="$2"
  shift 2
  : >"${work}/calls.log"
  : >"${work}/calls.log.env"
  out=$(PATH="${work}/bin:${PATH}" CALL_LOG="${work}/calls.log" CONTRIB_REPO="${CONTRIB_REPO:-${repo_url}}" \
    CONTRIB_DIR="${dir}" "${tree}/scripts/test-otel-contrib.sh" "$@" 2>&1)
  rc=$?
  calls=$(cat "${work}/calls.log")
  envs=$(cat "${work}/calls.log.env")
}

head_of() { git -C "$1" rev-parse HEAD; }

tree=$(new_tree "dataset go")
tree_real="$(cd "${tree}" && pwd -P)"

# --- happy path: fresh clone, then contrib's make targets in the exporter dir ---
dir="${work}/cache dir/contrib"
run "${tree}" "${dir}"
exp="${dir}/exporter/datasetexporter"
expected="${exp}|go mod edit -replace=github.com/scalyr/dataset-go=${tree_real}
${exp}|make tidy
${exp}|make lint
${exp}|make test
${exp}|make test-no-race
${exp}|make mod-integration-test
${exp}|make benchmark"
if [[ ${rc} -eq 0 && "${calls}" == "${expected}" ]]; then
  pass "fresh clone runs go mod edit, then make tidy and the default checks in the exporter dir"
else
  fail "fresh clone runs go mod edit, then make tidy and the default checks in the exporter dir" "rc=${rc} out=${out} calls=${calls}"
fi
sha1=$(git -C "${seed}" rev-parse HEAD)
if [[ "$(head_of "${dir}")" == "${sha1}" && "${out}" == *"at ${sha1}"* ]]; then
  pass "the clone is at upstream main and its SHA is printed"
else
  fail "the clone is at upstream main and its SHA is printed" "out=${out}"
fi

# --- reuse: a second run fetches the new main and discards local changes ---
echo "v2" >"${seed}/README.md"
git -C "${seed}" commit --quiet -am two
git -C "${seed}" push --quiet "${upstream}" main
sha2=$(git -C "${seed}" rev-parse HEAD)
echo "replace stale => ../stale" >>"${exp}/go.mod"
echo "junk" >"${dir}/untracked.txt"
mkdir -p "${dir}/untracked-dir" && echo x >"${dir}/untracked-dir/f"
echo "stale" >"${dir}/ignored.txt"
mkdir -p "${dir}/.tools" && echo x >"${dir}/.tools/bin"
git init --quiet "${dir}/nested-repo"
run "${tree}" "${dir}"
if [[ ${rc} -eq 0 && "${out}" == *Updating* && "${out}" != *Cloning* && "$(head_of "${dir}")" == "${sha2}" ]]; then
  pass "a second run reuses the clone and moves it to the latest main"
else
  fail "a second run reuses the clone and moves it to the latest main" "rc=${rc} out=${out}"
fi
# The stale line is gone, and the real `go mod edit` ran again after the
# reset, so exactly one replace line is expected.
if [[ "$(grep -c '^replace' "${exp}/go.mod")" == 1 && "$(grep -c stale "${exp}/go.mod")" == 0 &&
  ! -e "${dir}/untracked.txt" && ! -e "${dir}/untracked-dir" ]]; then
  pass "local edits and untracked files are discarded before testing"
else
  fail "local edits and untracked files are discarded before testing" "go.mod=$(cat "${exp}/go.mod")"
fi
if [[ ! -e "${dir}/ignored.txt" && ! -e "${dir}/.tools" && ! -e "${dir}/nested-repo" ]]; then
  pass "gitignored files and nested repos are removed too (clean -ffdx)"
else
  fail "gitignored files and nested repos are removed too (clean -ffdx)" "$(ls -A "${dir}")"
fi

# --- seam: a url.insteadOf rewrite (e.g. https -> ssh) does not break reuse ---
# CONTRIB_REPO is an https URL that git rewrites to the file:// upstream.
rewritten="${work}/rewritten"
insteadof() {
  GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="url.file://${work}/.insteadOf" \
    GIT_CONFIG_VALUE_0="https://contrib.invalid/" CONTRIB_REPO="https://contrib.invalid/upstream.git" "$@"
}
insteadof run "${tree}" "${rewritten}"
rc1=${rc}
insteadof run "${tree}" "${rewritten}"
if [[ ${rc1} -eq 0 && ${rc} -eq 0 && "${out}" == *Updating* ]]; then
  pass "a clone whose URL git rewrites with insteadOf is reused"
else
  fail "a clone whose URL git rewrites with insteadOf is reused" "rc1=${rc1} rc=${rc} out=${out}"
fi

# --- sad: a clone of another repo is refused and left untouched ---
other="${work}/other"
git init --quiet --initial-branch=main "${other}"
git -C "${other}" remote add origin https://example.com/someone/else.git
echo "precious" >"${other}/work.txt"
run "${tree}" "${other}"
if [[ ${rc} -ne 0 && "${out}" == *"refusing to reset"* && "$(cat "${other}/work.txt")" == precious && -z "${calls}" ]]; then
  pass "refuses a clone whose origin is not CONTRIB_REPO"
else
  fail "refuses a clone whose origin is not CONTRIB_REPO" "rc=${rc} out=${out}"
fi

# --- sad: a non-empty directory that is not a clone is refused ---
plain="${work}/plain"
mkdir -p "${plain}" && echo "precious" >"${plain}/work.txt"
run "${tree}" "${plain}"
if [[ ${rc} -ne 0 && "${out}" == *"not a git clone"* && -f "${plain}/work.txt" && -z "${calls}" ]]; then
  pass "refuses a directory that is not a git clone"
else
  fail "refuses a directory that is not a git clone" "rc=${rc} out=${out}"
fi

# --- sad: a subdirectory of another repo's work tree is refused ---
sub="${other}/sub"
mkdir -p "${sub}" && echo x >"${sub}/f"
CONTRIB_REPO=https://example.com/someone/else.git run "${tree}" "${sub}"
if [[ ${rc} -ne 0 && "${out}" == *"not a git clone"* && "$(cat "${other}/work.txt")" == precious ]]; then
  pass "refuses a subdirectory of another repo's work tree"
else
  fail "refuses a subdirectory of another repo's work tree" "rc=${rc} out=${out}"
fi

# --- sad: a file at CONTRIB_DIR is refused ---
echo x >"${work}/a-file"
run "${tree}" "${work}/a-file"
if [[ ${rc} -ne 0 && "${out}" == *"not a directory"* ]]; then
  pass "refuses a CONTRIB_DIR that is a file"
else
  fail "refuses a CONTRIB_DIR that is a file" "rc=${rc} out=${out}"
fi

# --- sad: a failing contrib target fails the script and stops later ones ---
STUB_MAKE_FAIL=lint run "${tree}" "${dir}"
if [[ ${rc} -ne 0 && "${out}" == *"lint failed"* && "${calls}" == *"|make lint" && "${calls}" != *"make test"* ]]; then
  pass "a failing make lint fails the script and later targets do not run"
else
  fail "a failing make lint fails the script and later targets do not run" "rc=${rc} out=${out} calls=${calls}"
fi
for target in test test-no-race mod-integration-test benchmark; do
  STUB_MAKE_FAIL="${target}" run "${tree}" "${dir}"
  if [[ ${rc} -ne 0 && "${calls}" == *"|make ${target}" ]]; then
    pass "a failing make ${target} fails the script"
  else
    fail "a failing make ${target} fails the script" "rc=${rc} out=${out}"
  fi
done
STUB_MAKE_FAIL=tidy run "${tree}" "${dir}"
if [[ ${rc} -ne 0 && "${calls}" != *"make lint"* ]]; then
  pass "a failing make tidy fails the script before any check"
else
  fail "a failing make tidy fails the script before any check" "rc=${rc} calls=${calls}"
fi

# --- edge: CONTRIB_TARGETS picks the checks, tidy always runs first ---
CONTRIB_TARGETS="test-twice" run "${tree}" "${dir}"
if [[ ${rc} -eq 0 && "$(grep -o 'make .*' <<<"${calls}")" == "make tidy
make test-twice" ]]; then
  pass "CONTRIB_TARGETS replaces the default checks, after make tidy"
else
  fail "CONTRIB_TARGETS replaces the default checks, after make tidy" "rc=${rc} calls=${calls}"
fi

# --- sad: an empty CONTRIB_TARGETS is rejected rather than passing vacuously ---
CONTRIB_TARGETS="  " run "${tree}" "${dir}"
if [[ ${rc} -ne 0 && "${out}" == *"CONTRIB_TARGETS is empty"* && -z "${calls}" ]]; then
  pass "rejects an empty CONTRIB_TARGETS"
else
  fail "rejects an empty CONTRIB_TARGETS" "rc=${rc} out=${out} calls=${calls}"
fi

# --- seam: our make's flags and variables do not leak into contrib's make ---
MAKEFLAGS="-j4 -- COUNT=5" MAKELEVEL=1 MFLAGS=-j4 run "${tree}" "${dir}"
if [[ ${rc} -eq 0 && "${envs}" == *"MAKEFLAGS=unset MAKELEVEL=unset"* && "${envs}" != *COUNT* ]]; then
  pass "MAKEFLAGS and MAKELEVEL from a parent make are not passed on"
else
  fail "MAKEFLAGS and MAKELEVEL from a parent make are not passed on" "envs=${envs}"
fi

# --- sad: an unreachable upstream fails before any go call ---
CONTRIB_REPO="file://${work}/missing.git" run "${tree}" "${work}/never-cloned"
if [[ ${rc} -ne 0 && -z "${calls}" ]]; then
  pass "an unreachable CONTRIB_REPO fails the script"
else
  fail "an unreachable CONTRIB_REPO fails the script" "rc=${rc} out=${out}"
fi

# --- sad: upstream without the exporter fails with a clear error ---
git -C "${seed}" rm --quiet -r exporter
git -C "${seed}" commit --quiet -m "drop exporter"
git -C "${seed}" push --quiet "${upstream}" main
run "${tree}" "${dir}"
if [[ ${rc} -ne 0 && "${out}" == *"exporter/datasetexporter/go.mod not found"* && -z "${calls}" ]]; then
  pass "a contrib without exporter/datasetexporter fails clearly"
else
  fail "a contrib without exporter/datasetexporter fails clearly" "rc=${rc} out=${out}"
fi
git -C "${seed}" revert --quiet --no-edit HEAD >/dev/null
git -C "${seed}" push --quiet "${upstream}" main

# --- sad: unknown arguments are rejected ---
for args in "extra" "--checkout-only extra" "--checkout" "--prepare extra" "--checkout-only --prepare"; do
  # shellcheck disable=SC2086 # split on purpose
  run "${tree}" "${dir}" ${args}
  if [[ ${rc} -eq 2 && "${out}" == *Usage* && -z "${calls}" ]]; then
    pass "rejects arguments '${args}'"
  else
    fail "rejects arguments '${args}'" "rc=${rc} out=${out}"
  fi
done

# --- happy: --checkout-only resets the clone and runs no go or make ---
echo "dirty" >>"${dir}/README.md"
run "${tree}" "${dir}" --checkout-only
if [[ ${rc} -eq 0 && "${out}" == *"is at ${repo_url} main $(git -C "${seed}" rev-parse HEAD)"* && -z "${calls}" &&
  -z "$(git -C "${dir}" status --porcelain)" ]]; then
  pass "--checkout-only resets the clone and runs no go or make"
else
  fail "--checkout-only resets the clone and runs no go or make" "rc=${rc} out=${out} calls=${calls}"
fi

# --- sad: a failing go mod edit fails the script before any make ---
STUB_GO_FAIL=1 run "${tree}" "${dir}"
if [[ ${rc} -ne 0 && "${calls}" == *"go mod edit"* && "${calls}" != *make* ]]; then
  pass "a failing go mod edit fails the script before any make"
else
  fail "a failing go mod edit fails the script before any make" "rc=${rc} calls=${calls}"
fi

# --- edge: CONTRIB_REF selects another branch, for a fresh and a reused clone ---
git -C "${seed}" checkout --quiet -b release
echo "release" >"${seed}/README.md"
git -C "${seed}" commit --quiet -am release
git -C "${seed}" push --quiet "${upstream}" release
release_sha=$(git -C "${seed}" rev-parse HEAD)
git -C "${seed}" checkout --quiet main
main_sha=$(git -C "${seed}" rev-parse HEAD)
refdir="${work}/ref"
CONTRIB_REF=release run "${tree}" "${refdir}"
rc1=${rc}
head1=$(head_of "${refdir}")
run "${tree}" "${refdir}"
if [[ ${rc1} -eq 0 && "${head1}" == "${release_sha}" && ${rc} -eq 0 && "$(head_of "${refdir}")" == "${main_sha}" ]]; then
  pass "CONTRIB_REF picks the branch, and a reused clone switches back to main"
else
  fail "CONTRIB_REF picks the branch, and a reused clone switches back to main" "rc1=${rc1} head1=${head1} rc=${rc}"
fi

# --- edge: CONTRIB_REF may be a commit SHA, pull/<N>/head or a bare PR number ---
# A pull request lives on upstream as refs/pull/<N>/head, also when it comes from a fork.
git -C "${seed}" checkout --quiet -b fork-branch
echo "from a fork" >"${seed}/README.md"
git -C "${seed}" commit --quiet -am "fork change"
pr_sha=$(git -C "${seed}" rev-parse HEAD)
git -C "${seed}" push --quiet "${upstream}" HEAD:refs/pull/7/head
git -C "${seed}" checkout --quiet main
for ref in "${release_sha}" "pull/7/head" "7"; do
  want="${pr_sha}"
  [[ "${ref}" == "${release_sha}" ]] && want="${release_sha}"
  fresh="${work}/ref-${ref//\//-}"
  CONTRIB_REF="${ref}" run "${tree}" "${fresh}" --checkout-only
  rc1=${rc}
  head1=$(head_of "${fresh}" 2>/dev/null)
  CONTRIB_REF="${ref}" run "${tree}" "${refdir}" --checkout-only
  if [[ ${rc1} -eq 0 && "${head1}" == "${want}" && ${rc} -eq 0 && "$(head_of "${refdir}")" == "${want}" ]]; then
    pass "CONTRIB_REF=${ref} is checked out in a fresh and in a reused clone"
  else
    fail "CONTRIB_REF=${ref} is checked out in a fresh and in a reused clone" "rc1=${rc1} head1=${head1} rc=${rc} out=${out}"
  fi
done
if [[ "${out}" == *"pull/7/head"* ]]; then
  pass "a bare PR number is reported as pull/<N>/head"
else
  fail "a bare PR number is reported as pull/<N>/head" "out=${out}"
fi

# --- sad: a ref that does not exist fails loudly, for a fresh and a reused clone ---
CONTRIB_REF=no-such-branch run "${tree}" "${work}/ref-missing"
rc1=${rc}
out1=${out}
CONTRIB_REF=no-such-branch run "${tree}" "${refdir}"
if [[ ${rc1} -ne 0 && "${out1}" == *"cannot fetch 'no-such-branch'"* && ${rc} -ne 0 &&
  "${out}" == *"cannot fetch 'no-such-branch'"* && -z "${calls}" ]]; then
  pass "a missing CONTRIB_REF fails with a clear error and runs nothing"
else
  fail "a missing CONTRIB_REF fails with a clear error and runs nothing" "rc1=${rc1} out1=${out1} rc=${rc} out=${out}"
fi

# --- sad: a failed fresh fetch leaves no clone behind, so a fixed CONTRIB_REPO works next ---
badrepo="${work}/ref-badrepo"
CONTRIB_REPO="file://${work}/no-such-repo" run "${tree}" "${badrepo}" --checkout-only
rc1=${rc}
out1=${out}
left=no
[[ -e "${badrepo}/.git" ]] && left=yes
run "${tree}" "${badrepo}" --checkout-only
if [[ ${rc1} -ne 0 && "${out1}" == *"cannot fetch"* && ${left} == no && ${rc} -eq 0 && -d "${badrepo}/.git" ]]; then
  pass "a failed fresh fetch is cleaned up and the next run with the right repo clones"
else
  fail "a failed fresh fetch is cleaned up and the next run with the right repo clones" "rc1=${rc1} left=${left} out1=${out1} rc=${rc} out=${out}"
fi

# --- edge: CONTRIB_REF may be a pull request URL or a fork's <owner>:<branch> ---
# GitHub URLs, rewritten by git to bare repos under ${work}/gh: upstream is
# up/upstream, and the fork someone/upstream has the branch fork-branch.
gh="${work}/gh"
mkdir -p "${gh}/up" "${gh}/someone"
git clone --quiet --mirror "${upstream}" "${gh}/up/upstream.git"
git init --quiet --bare "${gh}/someone/upstream.git"
git -C "${seed}" push --quiet "${gh}/someone/upstream.git" fork-branch
gh_run() {
  GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="url.file://${gh}/.insteadOf" GIT_CONFIG_VALUE_0="https://github.com/" \
    CONTRIB_REPO="https://github.com/up/upstream.git" run "$@"
}
ghdir="${work}/ref-gh"
n=0
for ref in "https://github.com/up/upstream/pull/7" "https://github.com/up/upstream/pull/7/files" \
  "https://github.com/up/upstream/pull/7#issuecomment-1" "https://github.com/up/upstream/pull/7?w=1" \
  "https://github.com/Up/Upstream/pull/7" "someone:fork-branch"; do
  # Numbered: names from the refs collide on a case-insensitive file system.
  n=$((n + 1))
  fresh="${work}/ref-gh-${n}"
  CONTRIB_REF="${ref}" gh_run "${tree}" "${fresh}" --checkout-only
  rc1=${rc} out1=${out}
  head1=$(head_of "${fresh}" 2>/dev/null)
  CONTRIB_REF="${ref}" gh_run "${tree}" "${ghdir}" --checkout-only
  if [[ ${rc1} -eq 0 && "${head1}" == "${pr_sha}" && ${rc} -eq 0 && "$(head_of "${ghdir}")" == "${pr_sha}" ]]; then
    pass "CONTRIB_REF=${ref} is checked out in a fresh and in a reused clone"
  else
    fail "CONTRIB_REF=${ref} is checked out in a fresh and in a reused clone" "rc1=${rc1} out1=${out1} head1=${head1} rc=${rc} out=${out}"
  fi
done
# The fork is fetched from, not made the origin: the clone stays reusable for
# upstream refs, and the output names the fork it came from.
origin=$(git -C "${ghdir}" config --get remote.origin.url)
if [[ "${origin}" == "https://github.com/up/upstream.git" &&
  "${out}" == *"https://github.com/someone/upstream.git fork-branch ${pr_sha}"* ]]; then
  pass "an <owner>:<branch> ref is fetched from the fork, and origin stays CONTRIB_REPO"
else
  fail "an <owner>:<branch> ref is fetched from the fork, and origin stays CONTRIB_REPO" "origin=${origin} out=${out}"
fi
CONTRIB_REF=main gh_run "${tree}" "${ghdir}" --checkout-only
if [[ ${rc} -eq 0 && "$(head_of "${ghdir}")" == "$(git -C "${upstream}" rev-parse main)" ]]; then
  pass "a clone used for a fork's branch is reused for upstream main"
else
  fail "a clone used for a fork's branch is reused for upstream main" "rc=${rc} out=${out}"
fi
# An ssh CONTRIB_REPO gets the fork owner in the same place.
CONTRIB_REF=someone:fork-branch CONTRIB_REPO="git@contrib.invalid:up/upstream.git" run "${tree}" "${work}/ref-ssh" --checkout-only
if [[ ${rc} -ne 0 && "${out}" == *"from git@contrib.invalid:someone/upstream.git"* ]]; then
  pass "an <owner>:<branch> ref with an ssh CONTRIB_REPO is fetched from git@host:<owner>/<repo>"
else
  fail "an <owner>:<branch> ref with an ssh CONTRIB_REPO is fetched from git@host:<owner>/<repo>" "rc=${rc} out=${out}"
fi

# --- sad: a malformed or mismatched ref fails loudly and runs nothing ---
for case in \
  "https://github.com/other/upstream/pull/7|a pull request of other/upstream, not of CONTRIB_REPO" \
  "https://github.com/up/upstream-fork/pull/7|a pull request of up/upstream-fork, not of CONTRIB_REPO" \
  "someone:a:b|neither a ref nor <owner>:<branch>" \
  ":fork-branch|neither a ref nor <owner>:<branch>" \
  "someone:|neither a ref nor <owner>:<branch>" \
  "-x:fork-branch|neither a ref nor <owner>:<branch>" \
  "someone:--upload-pack=touch-pwned|neither a ref nor <owner>:<branch>" \
  "someone:/fork-branch|neither a ref nor <owner>:<branch>" \
  "http://github.com/up/upstream/pull/7|is a URL but not https://github.com/<owner>/<repo>/pull/<N>" \
  "https://ghe.example.com/up/upstream/pull/7|is a URL but not https://github.com/<owner>/<repo>/pull/<N>" \
  "https://github.com/up/upstream/issues/7|is a URL but not https://github.com/<owner>/<repo>/pull/<N>" \
  "nobody:fork-branch|cannot fetch 'fork-branch' from https://github.com/nobody/upstream.git" \
  "someone:no-such-branch|cannot fetch 'no-such-branch' from https://github.com/someone/upstream.git"; do
  ref="${case%%|*}" want="${case#*|}"
  bad="${work}/ref-bad-${ref//[\/:]/-}"
  CONTRIB_REF="${ref}" gh_run "${tree}" "${bad}"
  if [[ ${rc} -ne 0 && "${out}" == *"${want}"* && -z "${calls}" && ! -e "${bad}/.git" ]]; then
    pass "CONTRIB_REF=${ref} fails with '${want}' and runs nothing"
  else
    fail "CONTRIB_REF=${ref} fails with '${want}' and runs nothing" "rc=${rc} out=${out} calls=${calls}"
  fi
done
# A plain ref reaches git fetch: after --, an option-like ref is not run as one.
for optdir in "${work}/ref-opt" "${refdir}"; do
  CONTRIB_REF="--upload-pack=touch ${work}/pwned" run "${tree}" "${optdir}" --checkout-only
  if [[ ${rc} -ne 0 && "${out}" == *"cannot fetch '--upload-pack="* && ! -e "${work}/pwned" ]]; then
    pass "an option-like CONTRIB_REF is fetched as a ref, not run ($(basename "${optdir}"))"
  else
    fail "an option-like CONTRIB_REF is fetched as a ref, not run ($(basename "${optdir}"))" "rc=${rc} out=${out}"
  fi
done
# A CONTRIB_REPO with a trailing slash or without .git names the same repo.
for repo in "https://github.com/up/upstream.git/" "https://github.com/up/upstream"; do
  for ref in "https://github.com/up/upstream/pull/7" "someone:fork-branch"; do
    CONTRIB_REF="${ref}" CONTRIB_REPO="${repo}" GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="url.file://${gh}/.insteadOf" \
      GIT_CONFIG_VALUE_0="https://github.com/" run "${tree}" "${work}/ref-repo-${repo//[\/:]/-}-${ref//[\/:]/-}" --checkout-only
    if [[ ${rc} -eq 0 && "${out}" == *"${pr_sha}"* ]]; then
      pass "CONTRIB_REF=${ref} works with CONTRIB_REPO=${repo}"
    else
      fail "CONTRIB_REF=${ref} works with CONTRIB_REPO=${repo}" "rc=${rc} out=${out}"
    fi
  done
done
CONTRIB_REF=someone:fork-branch CONTRIB_REPO=upstream run "${tree}" "${work}/ref-noowner"
if [[ ${rc} -ne 0 && "${out}" == *"has no <owner>/<repo> to put the fork owner someone in"* ]]; then
  pass "an <owner>:<branch> ref with a CONTRIB_REPO lacking <owner>/<repo> fails loudly"
else
  fail "an <owner>:<branch> ref with a CONTRIB_REPO lacking <owner>/<repo> fails loudly" "rc=${rc} out=${out}"
fi

# --- sad: a go.mod without a module line is rejected ---
bad=$(new_tree no-module)
echo "go 1.24" >"${bad}/go.mod"
run "${bad}" "${dir}"
if [[ ${rc} -ne 0 && "${out}" == *"no module line"* && -z "${calls}" ]]; then
  pass "rejects a dataset-go root without a module line"
else
  fail "rejects a dataset-go root without a module line" "rc=${rc} out=${out}"
fi

# --- edge: an empty pre-created CONTRIB_DIR is cloned into ---
empty="${work}/empty"
mkdir -p "${empty}"
run "${tree}" "${empty}"
if [[ ${rc} -eq 0 && "${out}" == *Cloning* && -f "${empty}/exporter/datasetexporter/go.mod" ]]; then
  pass "an empty CONTRIB_DIR is cloned into"
else
  fail "an empty CONTRIB_DIR is cloned into" "rc=${rc} out=${out}"
fi

# --- edge: GOTOOLCHAIN defaults to auto, an explicit value is kept ---
run "${tree}" "${dir}"
if [[ ${rc} -eq 0 && "${envs}" == *"make test: GOTOOLCHAIN=auto"* ]]; then
  pass "GOTOOLCHAIN defaults to auto"
else
  fail "GOTOOLCHAIN defaults to auto" "rc=${rc} envs=${envs}"
fi
GOTOOLCHAIN=local run "${tree}" "${dir}"
if [[ ${rc} -eq 0 && "${envs}" == *"GOTOOLCHAIN=local"* && "${envs}" != *"GOTOOLCHAIN=auto"* ]]; then
  pass "an explicit GOTOOLCHAIN is kept"
else
  fail "an explicit GOTOOLCHAIN is kept" "rc=${rc} envs=${envs}"
fi

# --- conformance: the replace target is absolute and declares the module ---
replace=$(grep -o 'go mod edit -replace=.*' <<<"${calls}" | head -1)
target="${replace#*-replace=github.com/scalyr/dataset-go=}"
if [[ "${target}" == /* ]] && grep -qx 'module github.com/scalyr/dataset-go' "${target}/go.mod"; then
  pass "the replace target is an absolute path whose go.mod declares the module"
else
  fail "the replace target is an absolute path whose go.mod declares the module" "replace=${replace}"
fi

# --- seam: the real go wrote that replace into the exporter's go.mod ---
# Read back through `go mod edit -json`, so the quoting go uses for a path
# with a space ("dataset go") does not matter.
if [[ -z "${REAL_GO}" ]]; then
  fail "the exporter's go.mod replaces the module with this checkout" "no go on PATH"
else
  json=$("${REAL_GO}" mod edit -json "${exp}/go.mod")
  if grep -q '"Path": "github.com/scalyr/dataset-go"' <<<"${json}" && grep -qF "\"Path\": \"${tree_real}\"" <<<"${json}"; then
    pass "the exporter's go.mod replaces the module with this checkout"
  else
    fail "the exporter's go.mod replaces the module with this checkout" "${json}"
  fi
fi

# --- conformance: the real repo's module path is what the script replaces ---
repo="$(cd "$(dirname "$0")/.." && pwd)"
if grep -qx 'module github.com/scalyr/dataset-go' "${repo}/go.mod"; then
  pass "the repo's go.mod declares github.com/scalyr/dataset-go"
else
  fail "the repo's go.mod declares github.com/scalyr/dataset-go"
fi

# --- contrib patches (scripts/otel-contrib-patches) ---
# Upstream gets files the patches edit. Each patch is made with git diff in
# the seed clone, the way a real one is made in a contrib checkout.
printf 'one\ntwo\nthree\n' >"${seed}/exporter/datasetexporter/target.txt"
printf 'alpha\n' >"${seed}/other.txt"
git -C "${seed}" add -A
git -C "${seed}" commit --quiet -m "patch target"
git -C "${seed}" push --quiet "${upstream}" main
patch_sha=$(git -C "${seed}" rev-parse HEAD)
target="exporter/datasetexporter/target.txt"

# make_patch FILE SEDEXPR [FILE SEDEXPR...] : prints a git diff of those edits
# to the seed, with a description header like the real patches, and undoes them.
make_patch() {
  printf 'TICKET-1: why this patch exists.\n\n'
  while [[ $# -gt 0 ]]; do
    sed -i.bak "$2" "${seed}/$1" && rm "${seed}/$1.bak"
    shift 2
  done
  git -C "${seed}" diff
  git -C "${seed}" checkout --quiet -- .
}

ptree=$(new_tree "patch tree")
pdir="${ptree}/scripts/otel-contrib-patches"
mkdir -p "${pdir}"
pcontrib="${work}/patch contrib"

# --- edge: no patches at all is logged, and the checks run ---
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"No contrib patches in ${pdir}"* && "${calls}" == *"make benchmark"* ]]; then
  pass "an empty patches directory is logged and the checks still run"
else
  fail "an empty patches directory is logged and the checks still run" "rc=${rc} out=${out}"
fi
rmdir "${pdir}"
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"No contrib patches"* ]]; then
  pass "a missing patches directory is logged, not an error"
else
  fail "a missing patches directory is logged, not an error" "rc=${rc} out=${out}"
fi
mkdir -p "${pdir}"

# --- happy: a patch that applies is applied before the checks and logged ---
make_patch "${target}" 's/two/TWO/' >"${pdir}/10-applies.patch"
echo "not a patch" >"${pdir}/README.md"
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"contrib patch 10-applies.patch: applied"* &&
  "$(cat "${pcontrib}/${target}")" == $'one\nTWO\nthree' && "${calls}" == *"make benchmark"* ]]; then
  pass "a patch that applies is applied to the checkout and logged"
else
  fail "a patch that applies is applied to the checkout and logged" "rc=${rc} out=${out}"
fi
if [[ "${out}" != *README* ]]; then
  pass "files other than *.patch are ignored"
else
  fail "files other than *.patch are ignored" "out=${out}"
fi
# The script echoes "make <target>" before each one, so the output order shows
# the patch went in before contrib's first make.
if [[ "${out%%make tidy*}" == *"10-applies.patch: applied"* ]]; then
  pass "patches are applied before contrib's make targets"
else
  fail "patches are applied before contrib's make targets" "out=${out}"
fi

# --- seam: the next run resets the patched file and applies the patch again ---
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"10-applies.patch: applied"* && "$(cat "${pcontrib}/${target}")" == $'one\nTWO\nthree' ]]; then
  pass "a reused checkout is reset, so the patch applies again on the next run"
else
  fail "a reused checkout is reset, so the patch applies again on the next run" "rc=${rc} out=${out}"
fi
rm "${pdir}/10-applies.patch"

# --- sad: a patch that does not apply is skipped, logged, and not fatal ---
make_patch "${target}" 's/three/THREE/' >"${work}/conflict.patch"
sed -e 's/^-three$/-gone/' "${work}/conflict.patch" >"${pdir}/20-conflicts.patch"
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"contrib patch 20-conflicts.patch: skipped, does not apply to ${patch_sha}"* &&
  "${calls}" == *"make benchmark"* ]]; then
  pass "a patch that does not apply is skipped with its contrib SHA and the checks still run"
else
  fail "a patch that does not apply is skipped with its contrib SHA and the checks still run" "rc=${rc} out=${out}"
fi
rm "${pdir}/20-conflicts.patch"

# --- edge: a patch with one good and one bad file changes nothing ---
make_patch "${target}" 's/one/ONE/' other.txt 's/alpha/ALPHA/' >"${work}/two-files.patch"
sed 's/^-alpha$/-beta/' "${work}/two-files.patch" >"${pdir}/30-partial.patch"
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"30-partial.patch: skipped, does not apply"* &&
  "$(cat "${pcontrib}/${target}")" == $'one\ntwo\nthree' && "$(cat "${pcontrib}/other.txt")" == alpha ]]; then
  pass "a patch that only partly applies is skipped and leaves the checkout untouched"
else
  fail "a patch that only partly applies is skipped and leaves the checkout untouched" "rc=${rc} out=${out}"
fi
rm "${pdir}/30-partial.patch"

# --- sad: an empty or corrupt patch file is skipped, not fatal ---
: >"${pdir}/40-empty.patch"
echo "garbage" >"${pdir}/41-garbage.patch"
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"40-empty.patch: skipped"* && "${out}" == *"41-garbage.patch: skipped"* &&
  "${calls}" == *"make benchmark"* ]]; then
  pass "empty and corrupt patch files are skipped"
else
  fail "empty and corrupt patch files are skipped" "rc=${rc} out=${out}"
fi
rm "${pdir}/40-empty.patch" "${pdir}/41-garbage.patch"

# --- happy: several patches run in name order, each logged ---
make_patch "${target}" 's/one/ONE/' >"${pdir}/b-second.patch"
make_patch other.txt 's/alpha/ALPHA/' >"${pdir}/a-first.patch"
sed -e 's/^-three$/-gone/' "${work}/conflict.patch" >"${pdir}/c-third.patch"
run "${ptree}" "${pcontrib}"
order=$(grep -o 'contrib patch [^:]*: [a-z]*' <<<"${out}")
if [[ ${rc} -eq 0 && "${order}" == "contrib patch a-first.patch: applied
contrib patch b-second.patch: applied
contrib patch c-third.patch: skipped" && "$(cat "${pcontrib}/other.txt")" == ALPHA &&
  "$(head -1 "${pcontrib}/${target}")" == ONE ]]; then
  pass "patches are applied in name order and each one is logged"
else
  fail "patches are applied in name order and each one is logged" "rc=${rc} order=${order}"
fi
rm "${pdir}"/*.patch

# --- edge: a patch contrib has already merged is reported as obsolete ---
make_patch "${target}" 's/two/TWO/' >"${pdir}/merged.patch"
sed -i.bak 's/two/TWO/' "${seed}/${target}" && rm "${seed}/${target}.bak"
git -C "${seed}" commit --quiet -am "contrib merged the change"
git -C "${seed}" push --quiet "${upstream}" main
run "${ptree}" "${pcontrib}"
if [[ ${rc} -eq 0 && "${out}" == *"contrib patch merged.patch: skipped, contrib already contains it; delete the patch"* ]]; then
  pass "a patch already in contrib is skipped and flagged for deletion"
else
  fail "a patch already in contrib is skipped and flagged for deletion" "rc=${rc} out=${out}"
fi

# --- edge: --checkout-only applies no patches ---
sed -i.bak 's/TWO/two/' "${seed}/${target}" && rm "${seed}/${target}.bak"
git -C "${seed}" commit --quiet -am "contrib reverted"
git -C "${seed}" push --quiet "${upstream}" main
run "${ptree}" "${pcontrib}" --checkout-only
if [[ ${rc} -eq 0 && "${out}" != *"contrib patch"* && -z "$(git -C "${pcontrib}" status --porcelain)" ]]; then
  pass "--checkout-only applies no patches"
else
  fail "--checkout-only applies no patches" "rc=${rc} out=${out}"
fi

# --- happy: --prepare applies the patches but edits no go.mod and runs no go or make ---
run "${ptree}" "${pcontrib}" --prepare
if [[ ${rc} -eq 0 && "${out}" == *"merged.patch: applied"* && "${out}" == *"is prepared at"* && -z "${calls}" &&
  "$(git -C "${pcontrib}" status --porcelain)" == *"${target}"* ]]; then
  pass "--prepare applies the patches and runs no go or make"
else
  fail "--prepare applies the patches and runs no go or make" "rc=${rc} out=${out} calls=${calls}"
fi

# --- sad: an applied patch does not hide a failing check ---
STUB_MAKE_FAIL="test" run "${ptree}" "${pcontrib}"
if [[ ${rc} -ne 0 && "${out}" == *"merged.patch: applied"* ]]; then
  pass "a failing check still fails the run when patches were applied"
else
  fail "a failing check still fails the run when patches were applied" "rc=${rc} out=${out}"
fi

# --- conformance: the repo's own patches are named, described git patches ---
shopt -s nullglob
repo_patches=("$(cd "$(dirname "$0")" && pwd)"/otel-contrib-patches/*.patch)
shopt -u nullglob
for p in "${repo_patches[@]}"; do
  n="$(basename "${p}")"
  if [[ "${n}" =~ ^[A-Z]+-[0-9]+-.+\.patch$ ]] && head -1 "${p}" | grep -qE '^[A-Z]+-[0-9]+: ' &&
    grep -q '^diff --git ' "${p}" && git apply --stat "${p}" >/dev/null 2>&1; then
    pass "repo patch ${n} is a named, described git patch"
  else
    fail "repo patch ${n} is a named, described git patch" "want <JIRA-KEY>-<what>.patch, first line '<JIRA-KEY>: ...', then a git diff"
  fi
done

echo
echo "${passed} passed, ${failed} failed"
[[ ${failed} -eq 0 ]]
