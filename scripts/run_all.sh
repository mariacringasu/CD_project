#!/usr/bin/env bash
# One-command reproduction of the whole project.
#
#   ./scripts/run_all.sh          full 50-run matrix (~2.5 h)
#   ./scripts/run_all.sh --quick  6-minute smoke matrix, for a demo
#
# Generates the QBFT network, boots the stack, deploys the contract, runs the
# experiment matrix, runs the tamper test, and writes every plot.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> 1/7  generating the QBFT network"
./scripts/gen_qbft_network.sh

echo "==> 2/7  building images"
docker compose build validator1
docker compose build gateway contracts

echo "==> 3/7  starting broker, database, dashboards and the 4 validators"
docker compose up -d mosquitto influxdb grafana validator1 validator2 validator3 validator4

echo "==> 4/7  deploying the Anchor contract"
docker compose run --rm contracts

echo "==> 5/7  verifying the Merkle implementation"
docker compose run --rm tools python /app/tests/test_merkle.py

echo "==> 6/7  running the experiment matrix"
python3 scripts/run_matrix.py --yes "$@"

echo "==> 7/7  tamper-evidence test"
# The test needs anchored records to attack and a live gateway to reject the
# in-flight forgery, so it gets its own short dedicated run.
export RUN_ID=_tamper MODE=anchoring N_DEVICES=20 SEED=1 BATCH_MS=500 DURATION_S=20
docker compose rm -fs gateway sensors >/dev/null 2>&1 || true
docker compose up -d gateway

for _ in $(seq 60); do
  docker compose logs gateway --no-log-prefix 2>/dev/null | grep -q "\[gateway\] ready" && break
  sleep 1
done

docker compose up -d sensors
while [ "$(docker inspect -f '{{.State.Running}}' sensors 2>/dev/null)" = "true" ]; do
  sleep 2
done
sleep 10   # let the last batches confirm on chain

docker compose run --rm -e RUN_ID=_tamper tools python /app/src/tamper_test.py

docker compose rm -fs gateway sensors >/dev/null 2>&1 || true

echo
echo "Done."
echo "  plots    : results/plots/"
echo "  per run  : results/runs_summary.csv"
echo "  matrix   : results/matrix_summary.csv"
echo "  tamper   : results/_tamper/tamper_test.json"
echo "  Grafana  : http://localhost:3000  (dashboard 'IoT anchoring')"
