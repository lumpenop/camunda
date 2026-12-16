#!/usr/bin/env bash
# Live Docker Verify for the OC nightly fix agent, run by the workflow rather
# than by the agent: for every fix change, run its tests on the unmodified base
# (the reproduce gate), apply the change, and run them again.
#
# Usage: nightly-fix-verify.sh <repo-root> <agent-output-dir> <test_specs.json> <out.json>
#
# <repo-root> is a clean checkout of the commit the agent branched from, with
# main's start/stop-verify-env.sh already copied into the suite's scripts/.
# Writes {"<change id>": {"verify": ..., "detail": ...}} to <out.json>:
#   verified        -- reproduced on the base, green with the change
#   unverified      -- reproduced on the base, still red (or flaky) with the change
#   not-reproduced  -- green on the base: the change is not published
#   skipped         -- nothing could be run (no matching test, environment down)
# A single attempt each: there is no agent here to refine the change.
set -uo pipefail

repo="$1"
out_dir="$2"
specs="$3"
out="$4"
suite="${repo}/qa/c8-orchestration-cluster-e2e-test-suite"
checker="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/nightly-fix-check-patch.sh"
meta="${out_dir}/fix-meta.json"

echo '{}' > "$out"
record() {
  jq --arg id "$1" --arg v "$2" --arg d "$3" '.[$id] = {verify: $v, detail: $d}' "$out" > "$out.tmp" \
    && mv "$out.tmp" "$out"
}

# Every test the change names, joined to its dispatched entry, which says where
# it failed: an e2e test in its Tasklist mode against Elasticsearch, an API test
# against Elasticsearch or, for any RDBMS database, against H2 as the on-demand
# workflow does. A test that was not dispatched cannot be placed, and is dropped.
plan=$(jq -c --slurpfile specs "$specs" '
  [(.changes // [])[] | select(type == "object" and .kind == "fix") | . as $c
   | ($c.tests // [])[] | select(type == "object") | . as $t
   | ($specs[0][] | select(.file == $t.file and .test_name == $t.test_name)) as $s
   | {id: $c.id, file: $s.file, test_name: $s.test_name, type: $s.test_type,
      env: (if $s.test_type == "api" and ($s.database // "") != "" and $s.database != "elasticsearch"
            then "h2" else "es" end),
      mode: (if $s.test_type == "e2e" then ($s.tasklist_mode // "v2") else "v2" end)}]
  | unique' "$meta")

mapfile -t fix_ids < <(jq -r '(.changes // [])[] | select(type == "object" and .kind == "fix") | .id // empty' "$meta")
declare -A checked=()
for id in "${fix_ids[@]}"; do
  patch="${out_dir}/changes/${id}.patch"
  if [ ! -f "$patch" ]; then
    record "$id" skipped "no patch was exported for this change"
    continue
  fi
  if ! reason=$("$checker" "$patch" fix); then
    record "$id" rejected "$reason"
    continue
  fi
  if [ "$(jq --arg id "$id" '[.[] | select(.id == $id)] | length' <<< "$plan")" -eq 0 ]; then
    record "$id" skipped "the change names no dispatched test to run"
    continue
  fi
  checked[$id]=1
done

reset_base() {
  git -C "$repo" checkout -q -- . && git -C "$repo" clean -fdq -- "$suite"
}

# Status of each named test in the last report: passed, failed, flaky or missing.
# Each test may run in several projects; one failure is enough.
statuses() {
  local tests_json="$1"
  jq -c --argjson tests "$tests_json" '
    def specs: (.specs[]?), (.suites[]? | specs);
    [.suites[]? | specs] as $all
    | [$tests[] | . as $t
       | [$all[] | select(.title == $t.test_name and .file == $t.file) | .tests[]?.status] as $st
       | {key: "\($t.file)::\($t.test_name)",
          value: (if ($st | length) == 0 then "missing"
                  elif any($st[]; . == "unexpected") then "failed"
                  elif any($st[]; . == "flaky") then "flaky"
                  elif all($st[]; . == "expected") then "passed"
                  else "missing" end)}]
    | from_entries' "${suite}/json-report/results.json" 2>/dev/null \
    || jq -cn --argjson tests "$tests_json" '[$tests[] | {key: "\(.file)::\(.test_name)", value: "missing"}] | from_entries'
}

run_tests() {
  local tests_json="$1" files=() pattern projects=() v2_stateless=false
  mapfile -t files < <(jq -r '[.[].file] | unique[]' <<< "$tests_json")
  # Titles are matched literally: --grep takes a regular expression.
  pattern=$(jq -r '[.[].test_name | gsub("(?<c>[.*+?^${}()|\\[\\]\\\\/])"; "\\\(.c)")] | join("|")' <<< "$tests_json")
  case "$(jq -r 'first.type' <<< "$tests_json")" in
    api) projects=(--project=api-tests --project=api-tests-subset) ;;
    *) projects=(--project=chromium --project=chromium-subset) ;;
  esac
  if [[ "${files[0]}" == v2-stateless-tests/* ]]; then
    v2_stateless=true
    projects=(--project=request-validation-tests)
  fi
  rm -rf "${suite}/json-report"
  (cd "$suite" && V2_STATELESS_TESTS="$v2_stateless" npx playwright test "${projects[@]}" \
     --grep "$pattern" --forbid-only "${files[@]}") || true
}

# Elasticsearch groups first: an H2 group builds Camunda from source, the most
# expensive step there is.
mapfile -t groups < <(jq -r '[.[] | "\(.env) \(.mode)"] | unique | sort_by(startswith("h2")) | .[]' <<< "$plan")
declare -A reproduced_any=() failed_after=() reproduced_set=()
for group in "${groups[@]}"; do
  read -r env mode <<< "$group"
  echo "::group::Verify environment ${env} ${mode}"
  reset_base
  if ! (cd "$suite" && ./scripts/start-verify-env.sh "$env" "$mode"); then
    echo "::warning::the ${env} ${mode} environment did not start"
    for id in "${!checked[@]}"; do
      if jq -e --arg id "$id" --arg e "$env" --arg m "$mode" \
           'any(.[]; .id == $id and .env == $e and .mode == $m)' <<< "$plan" >/dev/null; then
        failed_after[$id]="environment ${env} ${mode} did not start"
      fi
    done
    (cd "$suite" && ./scripts/stop-verify-env.sh) || true
    echo "::endgroup::"
    continue
  fi
  for id in "${!checked[@]}"; do
    tests=$(jq -c --arg id "$id" --arg e "$env" --arg m "$mode" \
      '[.[] | select(.id == $id and .env == $e and .mode == $m) | {file, test_name, type}]' <<< "$plan")
    [ "$(jq length <<< "$tests")" -gt 0 ] || continue

    reset_base
    run_tests "$tests"
    base=$(statuses "$tests")
    echo "${id} on the base (${env} ${mode}): ${base}"
    repro=$(jq -c --argjson s "$base" '[.[] | select($s["\(.file)::\(.test_name)"] != "passed")]' <<< "$tests")
    [ "$(jq length <<< "$repro")" -gt 0 ] || continue
    reproduced_any[$id]=1
    reproduced_set[$id]="${reproduced_set[$id]:-}$(jq -r '.[] | "\(.file) › \(.test_name)"' <<< "$repro")"$'\n'

    if ! git -C "$repo" apply "${out_dir}/changes/${id}.patch"; then
      failed_after[$id]="the change does not apply to the base"
      continue
    fi
    run_tests "$tests"
    after=$(statuses "$tests")
    echo "${id} with the change (${env} ${mode}): ${after}"
    red=$(jq -r --argjson s "$after" '[.[] | select($s["\(.file)::\(.test_name)"] != "passed")
      | "\(.file) › \(.test_name): \($s["\(.file)::\(.test_name)"])"] | join("; ")' <<< "$tests")
    [ -z "$red" ] || failed_after[$id]="${failed_after[$id]:+${failed_after[$id]}; }${red}"
  done
  reset_base
  (cd "$suite" && ./scripts/stop-verify-env.sh) || true
  echo "::endgroup::"
done

for id in "${!checked[@]}"; do
  if [ -n "${failed_after[$id]:-}" ] && [ -z "${reproduced_any[$id]:-}" ] \
     && [[ "${failed_after[$id]}" == environment* ]]; then
    record "$id" skipped "${failed_after[$id]}"
  elif [ -n "${failed_after[$id]:-}" ]; then
    record "$id" unverified "still red with the change: ${failed_after[$id]}"
  elif [ -n "${reproduced_any[$id]:-}" ]; then
    record "$id" verified "red on the base, green with the change: $(printf '%s' "${reproduced_set[$id]}" | paste -sd ';' -)"
  else
    record "$id" not-reproduced "every test of the change passed on the unmodified base"
  fi
done

cat "$out"
