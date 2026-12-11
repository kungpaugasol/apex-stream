#!/usr/bin/env bash
# Return Toxiproxy to its baseline state: no toxics, every proxy enabled.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

wait_toxiproxy
reset_all
echo "chaos: cleared toxics and enabled all proxies"
