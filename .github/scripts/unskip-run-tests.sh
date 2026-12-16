#!/usr/bin/env bash
# Runs the unskip-verify cell's scoped Playwright command as the unprivileged
# `agent` user, for the baseline, for the agent's own re-runs and for the final
# run. Installed root-owned as /usr/local/bin/unskip-run-tests by
# oc-agent-sandbox-setup.sh; it takes no arguments, so the agent can run exactly
# this command and nothing else that executes test code.
#
# The agent user holds no credential and reaches nothing but loopback, where the
# verify environment listens. It cannot write to the workspace either: each run
# copies the suite to /home/agent/run and runs there, so the reports land in
# that copy (/home/agent/run/json-report/results.json and friends).
#
# Reads /etc/oc-agent/{suite,path} and /etc/unskip-run/{args,tasklist_v2}.
# Exits with Playwright's status.
set -uo pipefail

suite=$(cat /etc/oc-agent/suite)
node_path=$(cat /etc/oc-agent/path)
tasklist_v2=$(cat /etc/unskip-run/tasklist_v2)
read -ra args < /etc/unskip-run/args
run=/home/agent/run

as_agent() {
  sudo -n -u agent -- env -i \
    HOME=/home/agent \
    PATH="$node_path" \
    CI=true \
    PLAYWRIGHT_BROWSERS_PATH=/opt/ms-playwright \
    CAMUNDA_TASKLIST_V2_MODE_ENABLED="$tasklist_v2" \
    "$@" 9>&-
}

# One sandbox call at a time (see oc-agent-sandbox-setup.sh). The lock's fd is
# closed for the agent user's processes, so none of them can keep holding it.
exec 9>/run/oc-agent/sandbox.lock || exit 1
flock -w 1900 9 || { echo "unskip-run-tests: another sandbox call is still running" >&2; exit 1; }

as_agent rm -rf "$run" || exit 1
as_agent mkdir -p "$run" || exit 1
tar -C "$suite" --exclude=./node_modules --exclude=./html-report --exclude=./json-report \
    --exclude=./test-results -cf - . | as_agent tar -C "$run" -xf - || exit 1
as_agent ln -s "$suite/node_modules" "$run/node_modules" || exit 1

cd "$run" || exit 1
status=0
as_agent timeout --kill-after=30 1800 npx --no-install playwright test "${args[@]}" || status=$?

# Nothing the tests started may outlive the run, so no process of the agent
# user is left to watch or change what the next step reads.
/usr/local/bin/oc-agent-kill || exit 1
exit "$status"
