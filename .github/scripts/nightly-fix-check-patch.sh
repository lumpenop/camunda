#!/usr/bin/env bash
# Checks one change the OC nightly fix agent or the unskip verify agent wrote
# (as a patch) before any job with a token or a live environment applies it.
#
# Usage: nightly-fix-check-patch.sh <patch> <kind>
#   kind: fix  -- may not add test.skip/fixme/only or Playwright retries
#         skip -- may add test.skip only behind the bug annotation the
#                 publisher fills in ("// Skipped due to bug #{{BUG:<id>}}: {{BUG_URL:<id>}}")
#
# Prints the reason and exits 1 when the patch is refused, exits 0 otherwise.
# Mirrors the review round's guard in c8-orchestration-cluster-review-round.yml.
set -uo pipefail

patch="$1"
kind="$2"
suite="qa/c8-orchestration-cluster-e2e-test-suite"

refuse() {
  echo "$1"
  exit 1
}

[ -s "$patch" ] || refuse "the change is empty"

allowed="^${suite}/(tests|pages|utils|resources|v2-stateless-tests)/|^${suite}/(fixtures|test-setup)\.ts$"
# Tool configuration is looked up per directory, so a dotfile, a package
# manifest, a *.config.* or a plain JavaScript file is refused even inside the
# allowed directories: a later lint or test run would load it.
tool_config='(^|/)(\.[^/]*|package\.(json5?|ya?ml)|[^/]*\.config\.[cm]?[jt]s|[^/]*\.[cm]?js)$'

mapfile -t entries < <(git apply --numstat "$patch" 2>/dev/null | cut -f3)
[ "${#entries[@]}" -gt 0 ] || refuse "the patch does not parse or lists no files"
for entry in "${entries[@]}"; do
  case "$entry" in
    \"*) refuse "the patch contains a quoted path (${entry})" ;;
  esac
  # Renames print as "old => new", sometimes with braces around the
  # differing segment: both sides must be allowed.
  entry=${entry//\{/}
  entry=${entry//\}/}
  for f in ${entry//=>/ }; do
    if ! [[ "$f" =~ $allowed ]] || [[ "$f" =~ $tool_config ]]; then
      refuse "the change touches ${f}, which it may not change"
    fi
  done
done

grep -qE '^(new file|new|old) mode 120000' "$patch" && refuse "the change adds a symlink"
grep -qE '^(GIT binary patch|Binary files .* differ$)' "$patch" && refuse "the change carries a binary file"

# Added lines are read from the hunks: a header ends at the first @@, so a
# source line starting with "++ " is not mistaken for a "+++ b/" header.
added=$(awk '/^diff --git /{h=0} /^@@ /{h=1; next} h && /^\+/' "$patch")
if grep -qE 'configure\([^)]*retries' <<< "$added" \
   || { grep -qE 'configure\(' <<< "$added" && grep -qE '^\+\s*retries\s*:' <<< "$added"; }; then
  refuse "the change sets Playwright retries"
fi
# test.fail() turns a still-failing test into an "expected" result, and the
# testInfo forms skip or invert a test from inside its body.
if grep -qE '\b(test|it|describe)(\.[A-Za-z]+)*\.(fixme|only|fail)\b|\b(testInfo|info\(\))\.(skip|fixme|fail)\b' <<< "$added"; then
  refuse "the change adds test.fixme, test.fail, .only or a testInfo skip"
fi

skips=$(grep -cE '\b(test|it|describe)(\.[A-Za-z]+)*\.skip\b' <<< "$added" || true)
case "$kind" in
  fix)
    [ "$skips" -eq 0 ] || refuse "a fix change adds test.skip; only a product-bug skip change may"
    ;;
  skip)
    [ "$skips" -gt 0 ] || refuse "a skip change adds no test.skip"
    # Every added skip sits directly under the annotation, so each one is
    # tied to the issue the publisher files.
    annotation='^\+\s*// Skipped due to bug #\{\{BUG:[a-z0-9-]+\}\}: \{\{BUG_URL:[a-z0-9-]+\}\}\s*$'
    prev=""
    while IFS= read -r line; do
      if [[ "$line" =~ ^\+ ]] && grep -qE '\b(test|it|describe)(\.[A-Za-z]+)*\.skip\b' <<< "$line"; then
        grep -qE "$annotation" <<< "$prev" \
          || refuse "a test.skip is not directly under the bug annotation"
      fi
      prev="$line"
    done < "$patch"
    # Any other change rides along unverified, because a skip is never run, so
    # an added line is either the annotation or a test declaration turned into
    # test.skip, and nothing else may share that line.
    decl='(test|it|describe)(\.[A-Za-z]+)*'
    while IFS= read -r line; do
      [[ "$line" =~ ^\+ ]] || continue
      grep -qE "$annotation" <<< "$line" && continue
      grep -qE "^\+\s*${decl}\.skip\(" <<< "$line" \
        || refuse "a skip change may only add skip annotations and test.skip declarations"
      [ "$(grep -oE '\.skip\b' <<< "$line" | wc -l)" -eq 1 ] \
        || refuse "a test.skip line names .skip more than once"
    done <<< "$added"
    grep -qE '^(deleted file mode|rename from|copy from|new file mode) ' "$patch" \
      && refuse "a skip change may not add, delete, rename or copy a file"
    # Each test.skip line must replace the same declaration without .skip, e.g.
    # test('x', ...) -> test.skip('x', ...), one removed line per added skip.
    mapfile -t unskipped < <(grep -E "^\+\s*${decl}\.skip\(" <<< "$added" \
      | sed -E 's/^\+//; s/\.skip\(/(/')
    while IFS= read -r line; do
      grep -qE "^\s*${decl}\(" <<< "$line" \
        || refuse "a skip change removes a line that is not a test declaration: ${line:0:120}"
      found=""
      for i in "${!unskipped[@]}"; do
        if [ "${unskipped[$i]}" = "$line" ]; then
          found=1
          unset 'unskipped[i]'
          break
        fi
      done
      [ -n "$found" ] || refuse "a skip change removes a line that is not replaced by its test.skip: ${line:0:120}"
    done < <(grep -E '^-' "$patch" | grep -vE '^--- (a/|/dev/null)' | sed -E 's/^-//')
    [ "${#unskipped[@]}" -eq 0 ] \
      || refuse "a test.skip line does not replace an existing test declaration"
    ;;
  *)
    refuse "unknown change kind '${kind}'"
    ;;
esac

exit 0
