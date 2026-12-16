#!/usr/bin/env bash
# Fail when a file an AI agent wrote carries something that looks like a
# credential. The agent jobs hold the model key, and whatever the agent writes
# (patch, summary, review replies) is published to this public repository by a
# later job, so that job scans it first.
#
#   agent-output-secret-scan.sh <file>...
#
# Exit 0: clean. Exit 1: a match (the file and pattern name are printed, never
# the match itself). Missing files are skipped.
set -euo pipefail

declare -A patterns=(
  [anthropic-key]='sk-ant-[A-Za-z0-9_-]{20,}'
  [github-token]='(gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,})'
  [slack-token]='xox[abposr]-[A-Za-z0-9-]{10,}'
  [vault-token]='\bhv[sbr]\.[A-Za-z0-9_-]{20,}'
  [private-key]='-----BEGIN [A-Z ]*PRIVATE KEY-----'
  [aws-key]='\b(AKIA|ASIA)[A-Z0-9]{16}\b'
  [gcp-key]='AIza[0-9A-Za-z_-]{35}'
)

found=0
for file in "$@"; do
  [[ -f "$file" ]] || continue
  for name in "${!patterns[@]}"; do
    if grep -qE -- "${patterns[$name]}" "$file"; then
      echo "::error::${file} contains something that looks like a ${name}; not publishing it."
      found=1
    fi
  done
done
exit "$found"
