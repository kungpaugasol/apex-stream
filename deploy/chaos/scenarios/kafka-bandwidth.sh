#!/usr/bin/env bash
# Throttle the Kafka link to 500 KB/s. The pipeline stays up but backpressures;
# consumer lag should grow and then drain after the toxic is removed.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
add_toxic kafka '{"name":"kafka_bandwidth","type":"bandwidth","stream":"downstream","attributes":{"rate":500}}'
