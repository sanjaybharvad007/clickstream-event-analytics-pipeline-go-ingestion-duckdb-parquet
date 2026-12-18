#!/usr/bin/env bash
# The whole system once: start the collector, send simulated traffic, stop it, run the batch pipeline,
# and compare the result with what the simulator says the answer is.
set -euo pipefail
cd "$(dirname "$0")/.."

rm -rf data warehouse
mkdir -p data
./bin/ingestd -addr 127.0.0.1:8080 -dir data/raw -segment-mb 8 &
collector=$!
trap 'kill $collector 2>/dev/null || true' EXIT
for _ in $(seq 50); do curl -sf 127.0.0.1:8080/health >/dev/null && break; sleep 0.1; done

./bin/loadgen -url http://127.0.0.1:8080 -users 5000 -days 14 -dup 0.02 -truth data/truth.json -report data/load.json
kill -TERM $collector
wait $collector || true
trap - EXIT

python -m eventpipe run --raw data/raw --warehouse warehouse
python -m eventpipe verify --warehouse warehouse --truth data/truth.json
echo "dashboard: warehouse/dashboard.html"
