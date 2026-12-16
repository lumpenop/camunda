#!/usr/bin/env bash
# The git commands an OC fix agent may run to record its changes, which have to
# write the workspace and so run as the runner user, not the sandbox user.
# Installed root-owned as /usr/local/bin/agent-git by oc-agent-sandbox-setup.sh.
#
# Usage: agent-git branch|switch|add|commit [<args>...]
#        agent-git --verify   (used by the job: only checks the config)
#
# Git runs code named in its configuration (filters, hooks, fsmonitor, diff
# drivers, transports). The agent is denied edits under .git/, and this wrapper
# also refuses to run when .git/config differs from the copy taken before the
# agent started (/etc/oc-agent/git-config.sha256). It ignores the global and
# system config and the caller's environment, turns hooks off and blocks every
# transport, so .gitattributes or .gitmodules in the workspace reach nothing.
# There is no `restore`: its --source takes any tree, so a subtree committed
# under tests/ could be restored over the suite-root .prettierrc.
set -uo pipefail

repo=$(cat /etc/oc-agent/repo 2>/dev/null) || { echo "agent-git: no workspace is set up" >&2; exit 2; }
if [ ! -f /etc/oc-agent/git-config.sha256 ] \
   || ! sha256sum --quiet --check /etc/oc-agent/git-config.sha256 >/dev/null 2>&1; then
  echo "agent-git: ${repo}/.git/config changed since the agent started; refusing to run git" >&2
  exit 1
fi
if [ -e "${repo}/.git/config.worktree" ]; then
  echo "agent-git: ${repo}/.git/config.worktree exists; refusing to run git" >&2
  exit 1
fi

sub="${1:-}"
case "$sub" in
  --verify) exit 0 ;;
  branch|switch|add|commit) ;;
  *)
    echo "usage: agent-git branch|switch|add|commit [<args>...]" >&2
    exit 2
    ;;
esac
shift

cd "$repo" || exit 1
exec env -i HOME=/nonexistent PATH=/usr/bin:/bin LANG=C.UTF-8 \
  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_EDITOR=true GIT_TERMINAL_PROMPT=0 \
  git -c core.hooksPath=/dev/null -c core.fsmonitor=false -c protocol.allow=never \
      -c submodule.recurse=false "$sub" "$@"
