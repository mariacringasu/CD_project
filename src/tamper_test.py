"""Mandatory tamper test.

Two independent attacks, two independent detection mechanisms:

  1. Record tampered at rest in InfluxDB  -> Merkle proof no longer reproduces
     the root that is anchored on chain.
  2. Payload tampered in flight over MQTT -> HMAC-SHA256 signature check fails
     at the gateway, so the record never reaches InfluxDB at all.

Run it with the gateway live, e.g.
    docker compose run --rm tools python /app/src/tamper_test.py --run-id smoke
"""

import argparse
import json
import os
import sys
import time

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from web3 import Web3

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import common as c
import merkle

INFLUX_URL = c.env_str("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = c.env_str("INFLUX_TOKEN", "my-super-secret-auth-token")
INFLUX_ORG = c.env_str("INFLUX_ORG", "etti")
INFLUX_BUCKET = c.env_str("INFLUX_BUCKET", "iot_data")
BESU_RPC_URL = c.env_str("BESU_RPC_URL", "http://localhost:8545")
CONTRACT_FILE = c.env_str("CONTRACT_FILE", "/config/contract.json")

OK = "PASS"
BAD = "FAIL"


def fetch_records(influx, run_id, limit=200, window="-2h"):
    flux = f'''
from(bucket: "{INFLUX_BUCKET}")
  |> range(start: {window})
  |> filter(fn: (r) => r._measurement == "telemetry" and r.run_id == "{run_id}")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> limit(n: {limit})
'''
    tables = influx.query_api().query(flux, org=INFLUX_ORG)
    out = []
    for table in tables:
        for rec in table.records:
            v = rec.values
            if v.get("merkle_root") and v.get("leaf_hash"):
                out.append(v)
    return out


def root_is_on_chain(contract, root_bytes):
    """Look for the Anchored event carrying this root."""
    try:
        logs = contract.events.Anchored.get_logs(
            from_block=0, argument_filters={"root": root_bytes}
        )
        return len(logs) > 0
    except Exception:
        # Fall back to a linear scan of the records array.
        n = contract.functions.getRecordCount().call()
        for i in range(n - 1, max(-1, n - 2000), -1):
            if contract.functions.records(i).call()[0] == root_bytes:
                return True
        return False


def rebuild(rec):
    """Reconstruct the signed message exactly as the device sent it."""
    return {
        "device_id": rec["device_id"],
        "ts_device": float(rec["ts_device"]),
        "seq": int(rec["seq"]),
        "payload": rec["payload"],
        "sig": rec["sig"],
    }


def test_at_rest(influx, contract, run_id, results):
    print("\n=== Test 1: record tampered at rest in InfluxDB ===")
    recs = fetch_records(influx, run_id)
    if not recs:
        print(f"  {BAD}: no anchored records found for run_id={run_id}")
        results.append(("at-rest", False, "no records"))
        return

    rec = recs[len(recs) // 2]
    msg = rebuild(rec)
    leaf = merkle.leaf_hash(msg)
    proof = merkle.decode_proof(rec["proof"])
    root = bytes.fromhex(rec["merkle_root"])

    print(f"  device={msg['device_id']} seq={msg['seq']} batch={rec.get('batch_id')}")
    print(f"  signature valid ............ {c.verify_message(msg)}")
    print(f"  stored leaf == recomputed .. {leaf.hex() == rec['leaf_hash']}")

    clean_ok = merkle.verify_proof(leaf, proof, root)
    on_chain = root_is_on_chain(contract, root)
    print(f"  proof -> root (untampered) . {clean_ok}")
    print(f"  root anchored on chain ..... {on_chain}")

    # Proof size: the stored encoding, and the information-theoretic size
    # (32 bytes of sibling hash + 1 byte of direction per step).
    enc_bytes = len(rec["proof"].encode())
    raw_bytes = len(proof) * 33
    print(f"  proof steps ................ {len(proof)}")
    print(f"  proof size (stored hex) .... {enc_bytes} B")
    print(f"  proof size (raw binary) .... {raw_bytes} B")

    # Tamper: overwrite the payload field of the very same point.
    #
    # The point must be addressed by its exact nanosecond timestamp. The _time
    # value returned by Flux is a datetime, which only carries microseconds, so
    # reusing it would write a *new* point 'near' the original instead of
    # overwriting it. Recomputing from ts_device reproduces the exact key the
    # gateway used.
    ts_ns = int(float(rec["ts_device"]) * 1e9)
    write = influx.write_api(write_options=SYNCHRONOUS)
    tampered_payload = "X" + rec["payload"][1:]

    def overwrite(payload_value):
        p = (
            Point("telemetry")
            .tag("device_id", rec["device_id"])
            .tag("dev_class", rec.get("dev_class", ""))
            .tag("run_id", rec["run_id"])
            .tag("mode", rec["mode"])
            .field("payload", payload_value)
            .time(ts_ns, WritePrecision.NS)
        )
        write.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=p)

    def reread():
        for r in fetch_records(influx, run_id, limit=1000):
            if (r["device_id"] == rec["device_id"]
                    and int(r["seq"]) == int(rec["seq"])
                    and int(float(r["ts_device"]) * 1e9) == ts_ns):
                return r
        return None

    overwrite(tampered_payload)
    time.sleep(2)

    t = reread()
    if t is None:
        print(f"  {BAD}: could not re-read the tampered record")
        results.append(("at-rest", False, "re-read failed"))
        return

    print(f"  payload changed in store ... {t['payload'] != rec['payload']}")
    t_msg = rebuild(t)
    t_leaf = merkle.leaf_hash(t_msg)
    t_ok = merkle.verify_proof(t_leaf, merkle.decode_proof(t["proof"]), root)
    sig_ok = c.verify_message(t_msg)

    print(f"  leaf changed ............... {t_leaf.hex() != rec['leaf_hash']}")
    print(f"  proof -> root (tampered) ... {t_ok}   <- must be False")
    print(f"  signature (tampered) ....... {sig_ok}   <- must be False")

    detected = (clean_ok and on_chain and t["payload"] != rec["payload"]
                and not t_ok and not sig_ok)
    print(f"  RESULT: {OK if detected else BAD} (tampering at rest detected)")

    # Leave the store consistent so later analysis is not polluted.
    overwrite(rec["payload"])
    time.sleep(2)
    restored = reread()
    if restored is not None:
        r_ok = merkle.verify_proof(
            merkle.leaf_hash(rebuild(restored)),
            merkle.decode_proof(restored["proof"]), root
        )
        print(f"  restored original, proof ok  {r_ok}")

    results.append(("at-rest", detected,
                    f"proof_steps={len(proof)} proof_hex_bytes={enc_bytes} "
                    f"proof_raw_bytes={raw_bytes}"))


def test_in_flight(influx, run_id, results):
    print("\n=== Test 2: payload tampered in flight over MQTT ===")
    stamp = int(time.time())
    good_id = f"tamper_good_{stamp}"
    evil_id = f"tamper_evil_{stamp}"

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"tamper-{stamp}")
    client.connect(c.MQTT_HOST, c.MQTT_PORT, 60)
    client.loop_start()

    def publish(device_id, mutate):
        ts = time.time()
        payload = f"legit-reading-{stamp}-" + "A" * 64
        sig = c.sign_message(device_id, ts, 1, payload)
        # The attacker rewrites the payload after the device signed it.
        sent_payload = ("TAMPERED-" + payload[9:]) if mutate else payload
        msg = {"device_id": device_id, "ts_device": ts, "seq": 1,
               "payload": sent_payload, "sig": sig}
        client.publish(f"{c.TOPIC_PREFIX}/traffic/{device_id}",
                       json.dumps(msg, separators=(",", ":")), qos=1)
        return msg

    publish(good_id, mutate=False)
    evil = publish(evil_id, mutate=True)
    time.sleep(1)
    client.loop_stop()
    client.disconnect()

    print(f"  local signature check on tampered message: {c.verify_message(evil)}"
          "   <- must be False")

    # Give the gateway time to batch, anchor and write.
    time.sleep(12)
    recs = fetch_records(influx, run_id, limit=1000, window="-10m")
    ids = {r["device_id"] for r in recs}
    good_stored = good_id in ids
    evil_stored = evil_id in ids

    print(f"  untampered message stored .. {good_stored}   <- must be True")
    print(f"  tampered message stored .... {evil_stored}   <- must be False")

    detected = (not c.verify_message(evil)) and good_stored and not evil_stored
    print(f"  RESULT: {OK if detected else BAD} (tampering in flight rejected)")
    results.append(("in-flight", detected,
                    "rejected by HMAC-SHA256 verification at the gateway"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default=c.RUN_ID)
    ap.add_argument("--skip-in-flight", action="store_true",
                    help="skip the MQTT test (needs a live gateway on the same run id)")
    args = ap.parse_args()

    influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    w3 = Web3(Web3.HTTPProvider(BESU_RPC_URL, request_kwargs={"timeout": 30}))
    meta = json.load(open(CONTRACT_FILE))
    contract = w3.eth.contract(address=meta["address"], abi=meta["abi"])

    print(f"run_id={args.run_id}  contract={meta['address']}  block={w3.eth.block_number}")

    results = []
    test_at_rest(influx, contract, args.run_id, results)
    if not args.skip_in_flight:
        test_in_flight(influx, args.run_id, results)

    print("\n=== Summary ===")
    for name, ok, detail in results:
        print(f"  {name:10s} {OK if ok else BAD}  {detail}")

    out = os.path.join(c.RESULTS_DIR, args.run_id, "tamper_test.json")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, "w") as fh:
        json.dump(
            [{"test": n, "detected": ok, "detail": d} for n, ok, d in results],
            fh, indent=2,
        )
    print(f"\nWrote {out}")

    influx.close()
    sys.exit(0 if all(ok for _, ok, _ in results) else 1)


if __name__ == "__main__":
    main()
