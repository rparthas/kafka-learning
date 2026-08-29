#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
EXPERIMENT="${1:-}"

if [[ -z "$EXPERIMENT" ]]; then
  echo "Usage: ./experiment.sh <experiment-name>"
  echo ""
  echo "Available experiments:"
  find "$ROOT/experiments" -mindepth 1 -maxdepth 1 -type d -exec basename {} \; | sort
  exit 1
fi

EXPERIMENT_DIR="$ROOT/experiments/$EXPERIMENT"

if [[ ! -d "$EXPERIMENT_DIR" ]]; then
  echo "Experiment not found: $EXPERIMENT"
  exit 1
fi

if [[ -x "$EXPERIMENT_DIR/setup.sh" ]]; then
  (cd "$EXPERIMENT_DIR" && ./setup.sh)
fi

(cd "$EXPERIMENT_DIR" && ./run.sh)
