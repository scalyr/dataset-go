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
# Fails if CI or a make target fetches a dependency by a name that can be
# repointed (a tag or a version) instead of by its hash:
#
# - `uses:` must name a 40-hex commit SHA (or a local `./` action, or a
#   `docker://` image with a digest).
# - A container image (`docker run|pull|create`, `image:`, `container:`) must
#   carry `@sha256:<digest>`, directly or through a `${VAR}` / `${{ env.VAR }}`
#   defined in the same file. trufflesecurity/trufflehog steps run the image
#   tagged with their `version` input, which defaults to `latest`, so they need
#   a digest there too.
# - astral-sh/setup-uv steps need an exact `version` and its `checksum`;
#   without `version` the action installs the latest uv.
# - No `go run|install PKG@VERSION`: put the tool into tools/go.mod, whose
#   go.sum pins it by hash, and run it with scripts/go-tool.sh. A line whose
#   version cannot live in go.mod (it comes from a checkout at run time) ends
#   in `# check-pins: allow <reason>`. Any line with `go`, later `run` or
#   `install`, and later still a `host.tld/path...@` token counts, so flags
#   with their own value (`-mod mod`, `-ldflags "-s -w"`) are covered.
# - No `curl` / `wget` (bare or by path) followed by any argument unless the
#   line ends in `# check-pins: allow <reason>`: a download needs its checksum
#   verified, which this script cannot see. The phrases `command -v curl`,
#   `which curl`, `type curl` and `for t in go curl jq;` are deleted before the
#   line is tested, so a real download on the same line is still reported.
#
# Go modules (go.sum) and Python tools (uv.lock) are pinned by hash already.
#
# Limitation: a line that names several variables passes when any one of them
# carries a digest.
#
# Usage: scripts/check-pins.sh [ROOT]   (default: the repo root)
# Checks ROOT/.github/workflows/*.y*ml, ROOT/Makefile and ROOT/scripts/*.sh
# (not *_test.sh, whose fixtures hold bad pins on purpose).

set -euo pipefail

root="${1:-$(cd "$(dirname "$0")/.." && pwd)}"
[[ -d "${root}" ]] || {
  echo "check-pins: ${root}: not a directory" >&2
  exit 2
}

shopt -s nullglob
workflows=("${root}"/.github/workflows/*.yaml "${root}"/.github/workflows/*.yml)
others=()
[[ -f "${root}/Makefile" ]] && others+=("${root}/Makefile")
for f in "${root}"/scripts/*.sh; do
  [[ "${f}" == *_test.sh ]] || others+=("${f}")
done

problems=0
report() {
  echo "check-pins: $1" >&2
  problems=$((problems + 1))
}

digest_re='@sha256:[0-9a-f]{64}'

# pinned_value FILE TEXT : TEXT carries a digest itself, or names a variable
# (${VAR}, $VAR or ${{ env.VAR }}) that FILE defines (VAR: value or VAR=value)
# with one.
pinned_value() {
  local file="$1" text="$2" var
  grep -Eq -- "${digest_re}" <<<"${text}" && return 0
  while IFS= read -r var; do
    grep -Eq "^[[:space:]]*(export[[:space:]]+)?${var}[:=][[:space:]]*['\"]?[^[:space:]'\"]*${digest_re}" "${file}" && return 0
  done < <(grep -Eo '\$\{\{ *env\.[A-Za-z_][A-Za-z0-9_]* *\}\}|\$\{?[A-Za-z_][A-Za-z0-9_]*' <<<"${text}" |
    sed -E 's/.*env\.([A-Za-z0-9_]+).*/\1/; s/^\$\{?//')
  return 1
}

# step_with FILE LINE KEY [WHAT] : prints the value of KEY (or, with WHAT=line,
# its line number) in the step whose `uses:` is on LINE. Works for `- uses:`
# and for `- name:` followed by `uses:`, with steps indented under `steps:` or
# at its indent. The step ends at a non-blank line indented less than the
# `uses:` line (the next job, or `steps:`'s siblings) or at a `- ` item indented
# no deeper than it (the next step).
step_with() {
  awk -v start="$2" -v key="$3" -v what="${4:-value}" '
    NR == start { match($0, /^ */); indent = RLENGTH; next }
    NR > start {
      match($0, /^ */)
      if ($0 ~ /^ *- / && RLENGTH <= indent) exit
      if ($0 ~ /[^ ]/ && RLENGTH < indent) exit
      if ($0 ~ "^ *" key ":") {
        if (what == "line") { print NR; exit }
        sub("^ *" key ": *", ""); sub(/ +#.*$/, ""); print; exit
      }
    }' "$1"
}

for f in ${workflows[@]+"${workflows[@]}"}; do
  rel="${f#"${root}"/}"
  skip_images=" "
  while IFS= read -r entry; do
    n=${entry%%:*} line=${entry#*:}
    ref=$(sed -E 's/^[[:space:]]*-?[[:space:]]*uses:[[:space:]]*//; s/[[:space:]]+#.*$//; s/^["'\'']//; s/["'\'']$//' <<<"${line}")
    case "${ref}" in
    ./*) ;;
    docker://*) grep -Eq -- "${digest_re}" <<<"${ref}" || report "${rel}:${n}: ${ref} has no @sha256 digest" ;;
    *@*) grep -Eq '@[0-9a-f]{40}$' <<<"${ref}" || report "${rel}:${n}: ${ref} is not pinned to a commit SHA" ;;
    *) report "${rel}:${n}: ${ref} has no @ref" ;;
    esac

    case "${ref}" in
    trufflesecurity/trufflehog@*)
      # The action appends `:${version}` to its own `image` input, so no digest
      # can go there; the `version` check below covers it.
      img=$(step_with "${f}" "${n}" image line)
      [[ -n "${img}" ]] && skip_images="${skip_images} ${img} "
      v=$(step_with "${f}" "${n}" version)
      if [[ -z "${v}" ]]; then
        report "${rel}:${n}: trufflehog step has no \`version\`, so it runs the latest image"
      elif ! pinned_value "${f}" "${v}"; then
        report "${rel}:${n}: trufflehog \`version: ${v}\` has no @sha256 digest"
      fi
      ;;
    astral-sh/setup-uv@*)
      v=$(step_with "${f}" "${n}" version)
      c=$(step_with "${f}" "${n}" checksum)
      grep -Eq '^["'\'']?[0-9]+\.[0-9]+\.[0-9]+["'\'']?$' <<<"${v}" ||
        report "${rel}:${n}: setup-uv needs an exact \`version\` (got '${v}')"
      grep -Eq '^["'\'']?[0-9a-f]{64}["'\'']?$' <<<"${c}" ||
        report "${rel}:${n}: setup-uv needs the \`checksum\` of that version"
      ;;
    esac
  done < <(grep -nE '^[[:space:]]*-?[[:space:]]*uses:' "${f}" || true)

  # Job containers and services: `image:`, or `container:` with the image inline.
  while IFS= read -r entry; do
    n=${entry%%:*} line=${entry#*:}
    v=$(sed -E 's/^[[:space:]]*(image|container):[[:space:]]*//; s/[[:space:]]+#.*$//' <<<"${line}")
    [[ -z "${v}" ]] && continue # `container:` followed by a mapping
    [[ "${skip_images}" == *" ${n} "* ]] && continue
    pinned_value "${f}" "${v}" || report "${rel}:${n}: image ${v} has no @sha256 digest"
  done < <(grep -nE '^[[:space:]]*(image|container):' "${f}" || true)
done

for f in ${workflows[@]+"${workflows[@]}"} ${others[@]+"${others[@]}"}; do
  rel="${f#"${root}"/}"
  while IFS= read -r entry; do
    n=${entry%%:*} line=${entry#*:}
    pinned_value "${f}" "${line}" || report "${rel}:${n}: docker image without @sha256 digest: $(sed -E 's/^[[:space:]]+//' <<<"${line}")"
  done < <(grep -nE '(^|[^[:alnum:]_])docker[[:space:]]+(run|pull|create)[[:space:]]' "${f}" | grep -vE '^[0-9]+:[[:space:]]*#' || true)

  while IFS= read -r entry; do
    n=${entry%%:*} line=${entry#*:}
    report "${rel}:${n}: \`go run/install PKG@VERSION\` is pinned by version only; add the tool to tools/go.mod and run it with scripts/go-tool.sh"
  done < <(grep -nE '(^|[^[:alnum:]_])go[[:space:]]+(.*[[:space:]])?(run|install)[[:space:]]+(.*[[:space:]"'\''])?[[:alnum:].-]+\.[a-z]+/[^[:space:]"'\'']*@' "${f}" |
    grep -vE '^[0-9]+:[[:space:]]*#|# check-pins: allow [^[:space:]]' || true)

  while IFS= read -r entry; do
    n=${entry%%:*} line=${entry#*:}
    # Delete the phrases that only name the tool, then test what is left, so a
    # real download on the same line is still found. A `which|command -v|type`
    # phrase goes only when nothing runs its result (it ends the line or is
    # followed by ; & | >), and a `for` list only when it holds plain words.
    tool='(command[[:space:]]+-v|which|type([[:space:]]+-P)?)[[:space:]]+(curl|wget)'
    rest=$(sed -E \
      -e "s/(^|[^[:alnum:]_-])${tool}([[:space:]]*([;&|>]|\$))/\\1\\5/g" \
      -e 's/(^|[^[:alnum:]_])for[[:space:]]+[A-Za-z_]+[[:space:]]+in([[:space:]]+[A-Za-z0-9_.-]+)+[[:space:]]*;//g' <<<"${line}")
    # `"$(which curl)" -o t URL` runs what the substitution found.
    if ! grep -Eq '(^|[^[:alnum:]_.-])(curl|wget)[[:space:]]+[^[:space:]]' <<<"${rest}" &&
      ! grep -Eq '\$\((command[[:space:]]+-v|which|type([[:space:]]+-P)?)[[:space:]]+(curl|wget)\)"?[[:space:]]+[^][:space:];&|)]' <<<"${line}"; then
      continue
    fi
    report "${rel}:${n}: \`curl\`/\`wget\` cannot be checked for a pin; verify what it downloads by checksum (or say why nothing needs it) and end the line with \`# check-pins: allow <reason>\`"
  done < <(grep -nE '(curl|wget)' "${f}" |
    grep -vE '^[0-9]+:[[:space:]]*#|# check-pins: allow [^[:space:]]' || true)
done

if [[ ${problems} -gt 0 ]]; then exit 1; fi
echo "check-pins: ok (${#workflows[@]} workflows, ${#others[@]} other files)"
