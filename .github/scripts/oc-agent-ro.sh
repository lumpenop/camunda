#!/usr/bin/env bash
# Runs a read-only command for an OC fix agent as the unprivileged `agent` user
# (see oc-agent-sandbox-setup.sh), so an option that runs or writes something,
# such as `git grep -O<cmd>` or `git log --output=<file>`, gets nothing: the
# agent user holds no credential, cannot write the workspace and has no network.
# Installed as /usr/local/bin/agent-ro.
#
# Usage: agent-ro <command> [args...]
set -uo pipefail

cmd="${1:-}"
shift || true
case "$cmd" in
  git)
    case "${1:-}" in
      log | show | diff | status | blame | grep | rev-parse | ls-files | ls-tree) ;;
      *)
        echo "agent-ro: git ${1:-} is not offered" >&2
        exit 2
        ;;
    esac
    ;;
  jq | head | tail | ls | wc | unzip | cat | find | sort | uniq | cut | grep) ;;
  *)
    echo "agent-ro: '${cmd}' is not offered (git, jq, head, tail, ls, wc, unzip, cat, find, sort, uniq, cut, grep)" >&2
    exit 2
    ;;
esac

status=0
sudo -n -u agent -- env -i \
  HOME=/home/agent \
  PATH="$(cat /etc/oc-agent/path)" \
  LANG=C.UTF-8 \
  GIT_CONFIG_NOSYSTEM=1 \
  GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0='*' \
  GIT_OPTIONAL_LOCKS=0 GIT_PAGER=cat PAGER=cat \
  timeout --kill-after=10 120 "$cmd" "$@" || status=$?
sudo -n pkill -KILL -u agent 2>/dev/null || true
exit "$status"
