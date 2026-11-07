#!/usr/bin/env bash
# Generates the QBFT genesis block and the 4 validator node keys using Besu's
# own operator tool, then lays them out as besu/validatorN/key for docker-compose.
set -euo pipefail

BESU_IMAGE="${BESU_IMAGE:-hyperledger/besu:24.1.0}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BESU_DIR="$ROOT/besu"

if [[ -f "$BESU_DIR/genesis.json" && "${FORCE:-0}" != "1" ]]; then
  echo "[qbft] besu/genesis.json already exists, nothing to do (FORCE=1 to regenerate)."
  exit 0
fi

echo "[qbft] Generating QBFT genesis and 4 validator keys..."
rm -rf "$BESU_DIR/networkFiles" "$BESU_DIR/validator1" "$BESU_DIR/validator2" \
       "$BESU_DIR/validator3" "$BESU_DIR/validator4" "$BESU_DIR/genesis.json" "$BESU_DIR/bootnode.env"

docker run --rm -v "$BESU_DIR:/opt/besu/qbft" "$BESU_IMAGE" \
  operator generate-blockchain-config \
  --config-file=/opt/besu/qbft/qbft-config.json \
  --to=/opt/besu/qbft/networkFiles \
  --private-key-file-name=key >/dev/null

# The operator tool writes networkFiles/keys/<0xaddress>/{key,key.pub}.
mv "$BESU_DIR/networkFiles/genesis.json" "$BESU_DIR/genesis.json"

i=0
for keydir in "$BESU_DIR"/networkFiles/keys/*/; do
  i=$((i + 1))
  mkdir -p "$BESU_DIR/validator$i"
  cp "$keydir/key" "$BESU_DIR/validator$i/key"
  cp "$keydir/key.pub" "$BESU_DIR/validator$i/key.pub"
done

if [[ "$i" -ne 4 ]]; then
  echo "[qbft] Expected 4 validator keys, got $i" >&2
  exit 1
fi

# validator1 is the bootnode; its public key is the enode id.
PUBKEY="$(sed 's/^0x//' "$BESU_DIR/validator1/key.pub")"
ENODE="enode://${PUBKEY}@172.28.0.11:30303"
echo "BOOTNODE_ENODE=$ENODE" > "$BESU_DIR/bootnode.env"

# docker compose interpolates ${BOOTNODE_ENODE} from the project .env file.
python3 - "$ROOT/.env" "$ENODE" <<'PY'
import sys, os
path, enode = sys.argv[1], sys.argv[2]
lines = []
if os.path.exists(path):
    lines = [l for l in open(path).read().splitlines() if not l.startswith("BOOTNODE_ENODE=")]
lines.append(f"BOOTNODE_ENODE={enode}")
open(path, "w").write("\n".join(lines) + "\n")
PY

rm -rf "$BESU_DIR/networkFiles"

# A brand-new genesis invalidates any chain already stored in the validator
# volumes, and Besu then refuses to start with "Supplied genesis block does not
# match chain data stored in /opt/besu/data". Named volumes survive
# `docker compose down`, so drop these four explicitly and start from block 0.
# InfluxDB and Grafana data are deliberately left alone.
PROJECT="$(awk '/^name:/{print $2; exit}' "$ROOT/docker-compose.yml")"
if [[ -n "$PROJECT" ]]; then
  echo "[qbft] Clearing stale validator chain data..."
  (cd "$ROOT" && docker compose rm -fs validator1 validator2 validator3 validator4) >/dev/null 2>&1 || true
  for n in 1 2 3 4; do
    docker volume rm -f "${PROJECT}_besu${n}-data" >/dev/null 2>&1 || true
  done
fi

echo "[qbft] Done. Validators:"
for n in 1 2 3 4; do
  echo "  validator$n -> $BESU_DIR/validator$n/key"
done
echo "[qbft] Bootnode: $(cat "$BESU_DIR/bootnode.env")"
