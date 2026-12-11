#!/usr/bin/env bash
# Baseline control: no fault. The bench harness has already reset all toxics.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
:
