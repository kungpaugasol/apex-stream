#!/usr/bin/env bash
# Apply one named chaos scenario to the running Toxiproxy instance.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

scenario="${1:-}"
if [ -z "$scenario" ]; then
  echo "usage: apply.sh <scenario>" >&2
  echo "available: $(find "$CHAOS_DIR/scenarios" -name '*.sh' -printf '%f\n' | sed 's/\.sh$//' | sort | tr '\n' ' ')" >&2
  exit 2
fi

file="$CHAOS_DIR/scenarios/$scenario.sh"
if [ ! -f "$file" ]; then
  echo "unknown chaos scenario: $scenario" >&2
  echo "available: $(find "$CHAOS_DIR/scenarios" -name '*.sh' -printf '%f\n' | sed 's/\.sh$//' | sort | tr '\n' ' ')" >&2
  exit 2
fi

wait_toxiproxy
reset_all
"$file"
echo "chaos: applied $scenario"
