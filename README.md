# Blockchain-anchored IoT data over MQTT: integrity vs overhead

Project 5. Python publishers → Mosquitto → Python gateway (HMAC-SHA256 +
Merkle) → Hyperledger Besu QBFT devnet, with InfluxDB for storage and Grafana
for live monitoring.

The question the project answers: **what does tamper-evidence actually cost?**
The same workload is run through three pipelines and compared on latency,
throughput, delivery ratio and gateway cost.

| mode | what the gateway does |
|---|---|
| `no-chain` | verify signature → InfluxDB. The baseline. |
| `anchoring` | verify → batch every Δ → Merkle root → one `anchor()` tx per batch |
| `full-record` | verify → one `anchor()` tx **per message** |

---

## Run everything

```bash
./scripts/run_all.sh --quick     # ~6 min, 4 runs. Start here.
./scripts/run_all.sh             # the full 50-run matrix, ~2.5 h
```

Requirements: Docker (with Compose v2) and Python 3 on the host. Nothing else
is installed on the machine — every component runs in a container.

Output:

```
results/plots/              7 figures
results/runs_summary.csv    one row per run, 48 KPI columns
results/matrix_summary.csv  one row per matrix point, mean + 95 % CI
results/tamper_test.json    tamper-evidence result
http://localhost:3000       Grafana, live dashboard
```

---

## The experiment matrix

**Core (mandatory), 30 runs** — 3 modes × {50, 200} devices × 5 seeds × 120 s.

**One factor at a time, 20 runs** — `anchoring` at 200 devices, varying one
knob at a time away from the defaults (Δ = 500 ms, block period = 2 s):

* block period ∈ {1, 5} s × 5 seeds
* batch interval Δ ∈ {250, 1000} ms × 5 seeds

50 runs in total. Each matrix point is repeated with 5 different seeds and
reported as mean ± 95 % CI (Student-t, n−1 d.o.f.).

Runs are ordered so the QBFT block period changes three times rather than
fifty; changing it wipes the chain and redeploys the contract, so the matrix
deliberately ends on the default 2 s chain — the anchors from the core matrix
are still on it, which is what the tamper test verifies against.

---

## KPI definitions

Stated once here, computed once in `src/analyze.py`, never retyped.

| KPI | definition |
|---|---|
| **L1** | `t_gw − t_pub` — device to gateway, over the impaired link |
| **L2** | `t_db − t_gw` — gateway to InfluxDB acknowledgement |
| **L3** | `t_confirmed − t_batch_close` — batch close to on-chain confirmation |
| **E2E** | `t_confirmed − t_pub` in chain modes, `t_db − t_pub` in `no-chain` |
| **PDR** | unique messages received ÷ messages published |
| **throughput** | messages/s ingested, and anchor tx/s |
| **backlog** | depth of the pending-anchor queue, sampled at 1 Hz |
| **gateway cost** | CPU %, RSS, signature-verification µs |
| **overhead** | gas per tx, proof bytes, wire bytes per message |

Two deliberate choices, both worth defending in the Q&A:

* `t_db` is the ack time of the InfluxDB **write batch** containing the record,
  not of an individual point. Writing points one at a time would make the
  database, not the chain, the bottleneck — the measurement would be about
  InfluxDB rather than about anchoring.
* The first 20 % of each run is discarded as warm-up (MQTT connect, route
  setup, interpreter warm-up, nonce priming).

All components run inside containers on one Docker network, so every timestamp
comes from the same clock. Putting the publishers in containers and the
gateway on the host would compare a Linux VM clock against the macOS host
clock, and L1 would be meaningless.

---

## Workload

| class | share | payload | pattern | rate |
|---|---|---|---|---|
| traffic | 75 % | 200 B | periodic | 2 Hz |
| vibration | 10 % | 300 B | bursty | 20 msgs at 20 Hz, then 4 s idle |
| air quality | 10 % | 300 B | periodic | 0.5 Hz |
| alerts | 5 % | 500 B | Poisson | mean 20 s |

**Declared deviation.** The brief's example mix produces ≈75 msgs/s at 50
devices, below its own ≈100–500 msgs/s target band. The mix above was chosen
to land inside the band: **98.6 msgs/s at 50 devices, 390.5 at 200**. The
class definitions, payload sizes and patterns are unchanged; only the
population shares were adjusted.

Each device is driven by its own seeded RNG and a random phase offset, so runs
are reproducible but devices are not synchronised. Publishing uses a single
heap-based scheduler thread with absolute deadlines (not one thread per
device, and not `sleep(period)`, which accumulates drift).

**Network impairment** — `tc netem delay 20ms 5ms distribution normal loss 1%`
is applied to the sensors container's **egress only**. This impairs the
device → broker path, as the brief specifies, and deliberately leaves the
gateway → chain and gateway → database paths clean so the measured anchoring
cost is not confounded with artificial network loss.

---

## Integrity design

Each device signs `device_id|ts_device|seq|payload` with HMAC-SHA256 using a
per-device key. The gateway verifies every message in **every** mode,
including `no-chain` — signature verification is part of the gateway's job,
not part of the anchoring feature, so keeping it in the baseline isolates the
cost of *anchoring* rather than the cost of *authentication*.

The Merkle leaf is hashed over **device-signed fields only**:

```
leaf = H(0x00 ‖ device_id ‖ ts_device ‖ seq ‖ payload ‖ sig)
node = H(0x01 ‖ left ‖ right)
```

This matters. If the leaf covered any gateway-added field (an arrival
timestamp, say), an auditor holding only the stored record could not
re-derive it, and the anchor would prove nothing independently verifiable.
Domain separation (`0x00` / `0x01`) prevents second-preimage attacks that
confuse a leaf for an internal node, and odd nodes are **promoted, not
duplicated** — duplicating the last node is the CVE-2012-2459 flaw that lets
two distinct trees share a root.

`src/merkle.py` is property-tested against every tree size from 1 to 64.

### Contract

```solidity
function anchor(bytes32 root, uint32 count, uint64 ts) external;
```

32 lines including comments. It stores the root, the leaf count and the batch
timestamp, and emits an event. `count` (uint32) and `timestamp` (uint64) share
one storage slot, so an anchor writes two slots rather than three: **73,031
gas instead of 95,008**, a 23 % reduction, measured on the devnet. Deliberately
minimal: the chain is an integrity anchor, not a database.

### Tamper-evidence test (mandatory KPI)

```bash
docker compose run --rm tools python /app/src/tamper_test.py
```

Two attacks, both must be detected:

1. **At rest** — a stored payload in InfluxDB is modified in place. The
   recomputed leaf no longer matches, the stored inclusion proof no longer
   reproduces the anchored root, and the HMAC fails. Detected.
2. **In flight** — a message is published with a corrupted payload. The
   gateway rejects it on signature verification; it never reaches InfluxDB,
   while a control message published at the same time does. Detected.

The test restores the original record afterwards and reports the proof size in
bytes, which is the storage overhead of making a record independently
auditable.

---

## Layout

```
src/sensor_sim.py     publishers: heap scheduler, seeded, HMAC signing
src/gateway.py        subscribe → verify → batch → Merkle → anchor → InfluxDB
src/merkle.py         tree, inclusion proofs, verification
src/common.py         config, device classes, HMAC, CSV logging
src/analyze.py        every KPI and every plot
src/tamper_test.py    the mandatory tamper-evidence test
contracts/Anchor.sol  the contract
scripts/gen_qbft_network.sh  generates validator keys + QBFT genesis
scripts/run_matrix.py        the experiment harness
scripts/run_all.sh           one command, end to end
besu/qbft-config.json        genesis input (chain id, forks, block period)
docker-compose.yml           the whole stack
```

### Gateway internals

`MQTT → ingest_q → batcher → chain_q → sender pool → receipt_q → receipt pool`
with a parallel `influx_q → writer pool`.

Submitting a transaction takes about a millisecond; waiting for it to be
included takes seconds. They are therefore **separate thread pools** — if one
pool did both, the submission rate would be a function of the block period and
the real backlog would be invisible. Nonces are handed out by a single
allocator that resynchronises with the node on failure.

On shutdown the gateway drains for a bounded grace period and then stops; a
saturated `full-record` run must not be able to hang the harness while the
chain works through an enormous backlog. Whatever is still queued is reported
as backlog, which is the honest result.

---

## Reproducing a single run

```bash
export RUN_ID=demo MODE=anchoring N_DEVICES=50 SEED=1 BATCH_MS=500 DURATION_S=120
docker compose up -d gateway
docker compose up sensors
docker compose stop -t 120 gateway
docker compose run --rm tools python /app/src/analyze.py --results-dir /results
```

Every run writes `params.json`, `run_meta.json`, `publisher.csv`,
`messages.csv`, `batches.csv` and `gateway_stats.csv` into `results/<RUN_ID>/`.

---

## Known limitations

* Everything runs on one laptop. At 200 devices in `full-record` mode the
  bottleneck may be the host rather than the chain; the CPU and backlog series
  in `results/plots/07_gateway_cost.png` are reported so this can be judged
  rather than assumed.
* Signature verification measures ≈37 µs per message under load, well above
  the ≈4 µs HMAC-SHA256 costs in isolation. The difference is GIL contention
  between the verifying threads, not cryptographic cost. It is reported as
  measured, under load, because that is the number that matters for capacity.
* `netem` is applied on egress only; return-path impairment is not modelled.
* Secrets (InfluxDB token, device key seed, deployer key) are committed in
  plain text. This is a throwaway devnet. It would be indefensible anywhere
  else.

---

## Declarations

* **Contributions** — _(fill in: who did which component)_
* **AI assistance** — the assignment brief states that AI assistants are not
  permitted and that any use must be declared. Declare honestly here before
  submitting.
