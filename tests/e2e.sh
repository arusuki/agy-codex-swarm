#!/usr/bin/env bash
# Run the same isolated acceptance cases locally and on macOS and Linux runners.
set -euo pipefail
bundle=${1:-bin/agy-codex-swarm}
agy_bin=$(command -v agy)
command -v codex >/dev/null
command -v tmux >/dev/null

run_swarm_case() {
  echo "Running $*"
  python3 -B tests/offline.py "$bundle" "$agy_bin" --mode "$@"
}

for mode in bare normal repeat steer kill resume tokens limit restart group-kill code-cancel code-finish; do
  run_swarm_case "$mode"
done
run_swarm_case bare --switch-wait
run_swarm_case bare --inherit
run_swarm_case bare --default-effort
run_swarm_case bare --switch-wait --default-effort
run_swarm_case normal --retry-relay
run_swarm_case normal --conflict
for workspace in inherit branch share; do
  run_swarm_case builtin --workspace "$workspace"
  run_swarm_case nested --workspace "$workspace"
done
