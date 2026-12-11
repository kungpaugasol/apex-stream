#!/usr/bin/env bash
# Cut the Redis link. The consumer fails the batch, does not commit, exits, and
# is restarted; after healing it replays the uncommitted batch.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
disable_proxy redis
