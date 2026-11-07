"""MQTT -> gateway -> (Merkle anchor on Besu QBFT) -> InfluxDB.

Modes
-----
no-chain     Baseline. Verify, store in InfluxDB. No blockchain involvement.
anchoring    Batch by time delta, build a Merkle tree, submit one anchor()
             transaction per batch, store each record with its inclusion proof.
full-record  One anchor() transaction per message (root = that message's leaf,
             count = 1). The brief expects this to saturate the chain at 200
             devices; the backlog curve is the result, not a failure.

Pipeline
--------
  MQTT thread --> ingest_q --> batcher --> chain_q --> sender pool
                                   |                       |
                                   +--> influx_q           +--> receipt_q
                                        influx writers          receipt pool

Sending and receipt-waiting are separated because signing plus submission takes
~1 ms while waiting for a block takes seconds. Mixing them would make submission
rate a function of block period and hide the real backlog.
"""

import json
import os
import queue
import signal
import sys
import threading
import time

import paho.mqtt.client as mqtt
import psutil
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from web3 import Web3

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import common as c
import merkle

MODE = c.env_str("MODE", "anchoring")
assert MODE in ("no-chain", "anchoring", "full-record"), f"bad MODE {MODE}"

BATCH_S = c.env_float("BATCH_MS", 500) / 1000.0
CHAIN_WORKERS = c.env_int("CHAIN_WORKERS", 8)
SENDER_WORKERS = c.env_int("SENDER_WORKERS", 4)
INFLUX_WORKERS = c.env_int("INFLUX_WORKERS", 2)
INFLUX_CHUNK = c.env_int("INFLUX_CHUNK", 500)
MAX_QUEUE = c.env_int("MAX_QUEUE", 400000)
TX_GAS = c.env_int("TX_GAS", 300000)
RECEIPT_TIMEOUT_S = c.env_float("RECEIPT_TIMEOUT_S", 120.0)
HARD_CAP_S = c.env_float("DURATION_S", 120.0) + c.env_float("HARD_CAP_EXTRA_S", 600.0)

INFLUX_URL = c.env_str("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = c.env_str("INFLUX_TOKEN", "my-super-secret-auth-token")
INFLUX_ORG = c.env_str("INFLUX_ORG", "etti")
INFLUX_BUCKET = c.env_str("INFLUX_BUCKET", "iot_data")

BESU_RPC_URL = c.env_str("BESU_RPC_URL", "http://localhost:8545")
CONTRACT_FILE = c.env_str("CONTRACT_FILE", "/config/contract.json")
PRIVATE_KEY = c.env_str(
    "DEPLOYER_PRIVATE_KEY",
    "0xc888c9ce79edd16e22167171566a40a8463a01170fc8406a992e64515f1d0528",
)

USE_CHAIN = MODE in ("anchoring", "full-record")
CHAIN_ID = None

stop_event = threading.Event()
# Set after the drain grace period so a saturated full-record run cannot hang
# the harness while the chain works through an enormous backlog.
hard_stop = threading.Event()
DRAIN_GRACE_S = c.env_float("DRAIN_GRACE_S", 60.0)


# --- counters -------------------------------------------------------------

class Counters:
    def __init__(self):
        self.lock = threading.Lock()
        self.received = 0
        self.rejected_sig = 0
        self.rejected_late = 0
        self.rejected_parse = 0
        self.dropped_queue = 0
        self.tx_sent = 0
        self.tx_confirmed = 0
        self.tx_failed = 0
        self.sigverify_ns = 0

    def inc(self, name, n=1):
        with self.lock:
            setattr(self, name, getattr(self, name) + n)


CNT = Counters()


# --- nonce allocation -----------------------------------------------------

class NonceAllocator:
    """Hands out strictly increasing nonces to the sender pool.

    A failed send leaves a gap that stalls every later transaction, so failures
    trigger a resync against the chain's pending count.
    """

    def __init__(self, w3, address):
        self.w3 = w3
        self.address = address
        self.lock = threading.Lock()
        self.next = w3.eth.get_transaction_count(address, "pending")

    def take(self):
        with self.lock:
            n = self.next
            self.next += 1
            return n

    def resync(self):
        with self.lock:
            try:
                self.next = self.w3.eth.get_transaction_count(self.address, "pending")
            except Exception:
                pass


# --- gateway --------------------------------------------------------------

def main():
    run = c.run_dir()

    msg_log = c.CsvLogger(
        os.path.join(run, "messages.csv"),
        [
            "device_id", "dev_class", "seq", "t_pub", "t_gw", "sig_verify_us",
            "batch_id", "t_batch_close", "t_db", "leaf_hash", "proof_steps",
            "proof_bytes", "wire_bytes",
        ],
    )
    batch_log = c.CsvLogger(
        os.path.join(run, "batches.csv"),
        [
            "batch_id", "mode", "n_msgs", "t_batch_close", "merkle_root",
            "t_tx_sent", "t_confirmed", "block_number", "gas_used", "tx_hash",
            "status", "error",
        ],
    )
    stats_log = c.CsvLogger(
        os.path.join(run, "gateway_stats.csv"),
        [
            "t", "backlog_total", "q_ingest", "q_chain", "q_receipt", "q_influx",
            "cpu_pct", "rss_mb", "received", "rejected_sig", "rejected_late",
            "rejected_parse", "dropped_queue", "tx_sent", "tx_confirmed",
            "tx_failed", "sigverify_us_mean",
        ],
    )

    ingest_q = queue.Queue(maxsize=MAX_QUEUE)
    chain_q = queue.Queue(maxsize=MAX_QUEUE)
    receipt_q = queue.Queue(maxsize=MAX_QUEUE)
    influx_q = queue.Queue(maxsize=MAX_QUEUE)

    # --- chain setup ---
    w3 = None
    contract = None
    account = None
    nonces = None
    if USE_CHAIN:
        w3 = Web3(Web3.HTTPProvider(BESU_RPC_URL, request_kwargs={"timeout": 30}))
        if not w3.is_connected():
            raise SystemExit(f"[gateway] cannot reach Besu at {BESU_RPC_URL}")
        meta = json.load(open(CONTRACT_FILE))
        contract = w3.eth.contract(address=meta["address"], abi=meta["abi"])
        account = w3.eth.account.from_key(PRIVATE_KEY)
        nonces = NonceAllocator(w3, account.address)
        global CHAIN_ID
        CHAIN_ID = w3.eth.chain_id
        print(
            f"[gateway] chain ok: contract={meta['address']} sender={account.address} "
            f"chainId={CHAIN_ID} block={w3.eth.block_number}",
            flush=True,
        )

    influx = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
    write_apis = [influx.write_api(write_options=SYNCHRONOUS) for _ in range(INFLUX_WORKERS)]

    # --- MQTT ingest ---
    def on_connect(client, userdata, flags, reason_code, properties):
        client.subscribe(f"{c.TOPIC_PREFIX}/#", qos=c.MQTT_QOS)
        print(f"[gateway] ready mode={MODE} batch={BATCH_S * 1000:.0f}ms", flush=True)

    def on_message(client, userdata, msg):
        t_gw = time.time()
        CNT.inc("received")
        try:
            raw = msg.payload
            data = json.loads(raw.decode())
        except Exception:
            CNT.inc("rejected_parse")
            return

        ts_device = data.get("ts_device")
        if not isinstance(ts_device, (int, float)):
            CNT.inc("rejected_parse")
            return

        # Reject stale messages before spending CPU on the HMAC.
        if t_gw - ts_device > c.MAX_AGE_S:
            CNT.inc("rejected_late")
            return

        t0 = time.perf_counter_ns()
        ok = c.verify_message(data)
        dt_ns = time.perf_counter_ns() - t0
        CNT.inc("sigverify_ns", dt_ns)
        if not ok:
            CNT.inc("rejected_sig")
            return

        data["t_gw"] = t_gw
        data["sig_verify_us"] = dt_ns / 1000.0
        data["wire_bytes"] = len(raw)
        data["dev_class"] = msg.topic.split("/")[-2] if "/" in msg.topic else ""
        try:
            ingest_q.put_nowait(data)
        except queue.Full:
            CNT.inc("dropped_queue")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"gateway-{c.RUN_ID}")
    client.max_inflight_messages_set(5000)
    client.max_queued_messages_set(0)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(c.MQTT_HOST, c.MQTT_PORT, keepalive=60)
    client.loop_start()

    # --- batcher ---
    def batcher():
        batch_id = 0
        while not hard_stop.is_set() and (not stop_event.is_set() or not ingest_q.empty()):
            time.sleep(BATCH_S)
            items = []
            while True:
                try:
                    items.append(ingest_q.get_nowait())
                except queue.Empty:
                    break
            if not items:
                continue

            batch_id += 1
            t_batch_close = time.time()

            if MODE == "no-chain":
                # Baseline carries no integrity machinery beyond the signature
                # check, so no tree is built.
                roots = [None] * len(items)
                proofs = [[] for _ in items]
                leaves = [b""] * len(items)
                batch_log.write({
                    "batch_id": batch_id, "mode": MODE, "n_msgs": len(items),
                    "t_batch_close": t_batch_close, "status": "no-chain",
                })
            elif MODE == "full-record":
                # Each message is its own single-leaf tree and its own tx.
                leaves = [merkle.leaf_hash(m) for m in items]
                roots = leaves
                proofs = [[] for _ in items]
                for i, (m, leaf) in enumerate(zip(items, leaves)):
                    _put_chain({
                        "batch_id": f"{batch_id}.{i}", "t_batch_close": t_batch_close,
                        "n_msgs": 1, "root": leaf,
                    })
            else:
                leaves = [merkle.leaf_hash(m) for m in items]
                root, proofs = merkle.build_tree(leaves)
                roots = [root] * len(items)
                _put_chain({
                    "batch_id": str(batch_id), "t_batch_close": t_batch_close,
                    "n_msgs": len(items), "root": root,
                })

            # One InfluxDB job per batch in every mode: a write per message
            # would make the database, not the chain, the bottleneck.
            try:
                influx_q.put_nowait({
                    "batch_id": str(batch_id), "t_batch_close": t_batch_close,
                    "items": items, "leaves": leaves, "roots": roots,
                    "proofs": proofs,
                })
            except queue.Full:
                CNT.inc("dropped_queue", len(items))

    def _put_chain(job):
        try:
            chain_q.put_nowait(job)
        except queue.Full:
            CNT.inc("dropped_queue", job["n_msgs"])

    # --- chain sender pool ---
    def sender():
        while not hard_stop.is_set() and (not stop_event.is_set() or not chain_q.empty()):
            try:
                job = chain_q.get(timeout=0.2)
            except queue.Empty:
                continue
            root = job["root"]
            try:
                nonce = nonces.take()
                tx = contract.functions.anchor(
                    root, job["n_msgs"], int(job["t_batch_close"] * 1000)
                ).build_transaction({
                    "from": account.address,
                    "nonce": nonce,
                    "gas": TX_GAS,
                    "gasPrice": 0,
                    "chainId": CHAIN_ID,
                })
                signed = w3.eth.account.sign_transaction(tx, PRIVATE_KEY)
                raw = getattr(signed, "raw_transaction", None) or signed.rawTransaction
                t_tx_sent = time.time()
                tx_hash = w3.eth.send_raw_transaction(raw)
                CNT.inc("tx_sent")
                job["t_tx_sent"] = t_tx_sent
                job["tx_hash"] = tx_hash
                receipt_q.put(job)
            except Exception as e:
                CNT.inc("tx_failed")
                nonces.resync()
                batch_log.write({
                    "batch_id": job["batch_id"], "mode": MODE,
                    "n_msgs": job["n_msgs"], "t_batch_close": job["t_batch_close"],
                    "merkle_root": root.hex() if root else "",
                    "status": "send-failed", "error": repr(e)[:200],
                })

    # --- receipt pool ---
    def receipts():
        while not hard_stop.is_set() and (not stop_event.is_set() or not receipt_q.empty()):
            try:
                job = receipt_q.get(timeout=0.2)
            except queue.Empty:
                continue
            root = job["root"]
            try:
                rcpt = w3.eth.wait_for_transaction_receipt(
                    job["tx_hash"], timeout=RECEIPT_TIMEOUT_S, poll_latency=0.1
                )
                t_conf = time.time()
                CNT.inc("tx_confirmed")
                batch_log.write({
                    "batch_id": job["batch_id"], "mode": MODE,
                    "n_msgs": job["n_msgs"], "t_batch_close": job["t_batch_close"],
                    "merkle_root": root.hex() if root else "",
                    "t_tx_sent": job["t_tx_sent"], "t_confirmed": t_conf,
                    "block_number": rcpt["blockNumber"], "gas_used": rcpt["gasUsed"],
                    "tx_hash": job["tx_hash"].hex(),
                    "status": "ok" if rcpt["status"] == 1 else "reverted",
                })
            except Exception as e:
                CNT.inc("tx_failed")
                batch_log.write({
                    "batch_id": job["batch_id"], "mode": MODE,
                    "n_msgs": job["n_msgs"], "t_batch_close": job["t_batch_close"],
                    "merkle_root": root.hex() if root else "",
                    "t_tx_sent": job.get("t_tx_sent"),
                    "tx_hash": job["tx_hash"].hex(),
                    "status": "receipt-timeout", "error": repr(e)[:200],
                })

    # --- InfluxDB writers ---
    def influx_writer(api):
        while not hard_stop.is_set() and (not stop_event.is_set() or not influx_q.empty()):
            try:
                job = influx_q.get(timeout=0.2)
            except queue.Empty:
                continue

            points, meta = [], []
            for m, leaf, root, proof in zip(
                job["items"], job["leaves"], job["roots"], job["proofs"]
            ):
                enc = merkle.encode_proof(proof)
                p = (
                    Point("telemetry")
                    .tag("device_id", m["device_id"])
                    .tag("dev_class", m.get("dev_class", ""))
                    .tag("run_id", c.RUN_ID)
                    .tag("mode", MODE)
                    # Everything needed to re-derive the leaf offline and check
                    # it against the anchored root.
                    .field("seq", int(m["seq"]))
                    .field("payload", m["payload"])
                    .field("sig", m["sig"])
                    .field("ts_device", float(m["ts_device"]))
                    .field("leaf_hash", leaf.hex() if leaf else "")
                    .field("merkle_root", root.hex() if root else "")
                    .field("proof", enc)
                    .field("batch_id", str(job["batch_id"]))
                    .field("t_gw", float(m["t_gw"]))
                    .field("t_batch_close", float(job["t_batch_close"]))
                    .time(int(m["ts_device"] * 1e9), WritePrecision.NS)
                )
                points.append(p)
                meta.append((m, leaf, proof, enc))

                if len(points) >= INFLUX_CHUNK:
                    _flush(api, points, meta, job)
                    points, meta = [], []
            if points:
                _flush(api, points, meta, job)

    def _flush(api, points, meta, job):
        try:
            api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=points)
        except Exception as e:
            print(f"[gateway] influx write failed: {e!r}", flush=True)
        # t_db is the acknowledgement time of the write batch containing the
        # record (L2 is defined on write batches, stated once in the report).
        t_db = time.time()
        for m, leaf, proof, enc in meta:
            msg_log.write({
                "device_id": m["device_id"], "dev_class": m.get("dev_class", ""),
                "seq": m["seq"], "t_pub": m["ts_device"], "t_gw": m["t_gw"],
                "sig_verify_us": round(m["sig_verify_us"], 3),
                "batch_id": job["batch_id"], "t_batch_close": job["t_batch_close"],
                "t_db": t_db, "leaf_hash": leaf.hex() if leaf else "",
                "proof_steps": len(proof), "proof_bytes": len(enc.encode()),
                "wire_bytes": m["wire_bytes"],
            })

    # --- stats sampler ---
    def sampler():
        proc = psutil.Process()
        proc.cpu_percent(None)
        last_sig = (0, 0)
        while not stop_event.is_set():
            time.sleep(1.0)
            with CNT.lock:
                recv, sig_ns = CNT.received, CNT.sigverify_ns
                snap = (CNT.rejected_sig, CNT.rejected_late, CNT.rejected_parse,
                        CNT.dropped_queue, CNT.tx_sent, CNT.tx_confirmed, CNT.tx_failed)
            d_n = recv - last_sig[0]
            d_ns = sig_ns - last_sig[1]
            last_sig = (recv, sig_ns)
            qi, qc, qr, qf = (ingest_q.qsize(), chain_q.qsize(),
                              receipt_q.qsize(), influx_q.qsize())
            stats_log.write({
                "t": time.time(), "backlog_total": qi + qc + qr + qf,
                "q_ingest": qi, "q_chain": qc, "q_receipt": qr, "q_influx": qf,
                "cpu_pct": proc.cpu_percent(None),
                "rss_mb": proc.memory_info().rss / 1e6,
                "received": recv, "rejected_sig": snap[0], "rejected_late": snap[1],
                "rejected_parse": snap[2], "dropped_queue": snap[3],
                "tx_sent": snap[4], "tx_confirmed": snap[5], "tx_failed": snap[6],
                "sigverify_us_mean": round(d_ns / d_n / 1000.0, 3) if d_n else 0.0,
            })

    threads = [threading.Thread(target=batcher, daemon=True),
               threading.Thread(target=sampler, daemon=True)]
    for api in write_apis:
        threads.append(threading.Thread(target=influx_writer, args=(api,), daemon=True))
    if USE_CHAIN:
        threads += [threading.Thread(target=sender, daemon=True)
                    for _ in range(SENDER_WORKERS)]
        threads += [threading.Thread(target=receipts, daemon=True)
                    for _ in range(CHAIN_WORKERS)]
    for t in threads:
        t.start()

    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())

    started = time.time()
    while not stop_event.is_set() and time.time() - started < HARD_CAP_S:
        time.sleep(0.5)
    stop_event.set()

    print("[gateway] draining...", flush=True)
    client.loop_stop()
    client.disconnect()

    drain_until = time.time() + DRAIN_GRACE_S
    while time.time() < drain_until:
        if (ingest_q.empty() and chain_q.empty()
                and receipt_q.empty() and influx_q.empty()):
            break
        time.sleep(0.5)
    hard_stop.set()

    for t in threads:
        t.join(timeout=15)

    with CNT.lock:
        summary = {
            "run_id": c.RUN_ID, "mode": MODE, "batch_ms": BATCH_S * 1000,
            "n_devices": c.N_DEVICES, "seed": c.SEED, "duration_s": c.DURATION_S,
            "received": CNT.received, "rejected_sig": CNT.rejected_sig,
            "rejected_late": CNT.rejected_late, "rejected_parse": CNT.rejected_parse,
            "dropped_queue": CNT.dropped_queue, "tx_sent": CNT.tx_sent,
            "tx_confirmed": CNT.tx_confirmed, "tx_failed": CNT.tx_failed,
            "sigverify_us_mean": (CNT.sigverify_ns / CNT.received / 1000.0)
                                 if CNT.received else 0.0,
        }
    with open(os.path.join(run, "run_meta.json"), "w") as fh:
        json.dump(summary, fh, indent=2)

    msg_log.close()
    batch_log.close()
    stats_log.close()
    influx.close()
    print(f"[gateway] done {json.dumps(summary)}", flush=True)


if __name__ == "__main__":
    main()
