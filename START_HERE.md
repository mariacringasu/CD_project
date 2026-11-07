# START HERE

This is the **complete** project, for the final presentation in week 13–14.

There is a second folder, `proiect_iot_blockchain_midterm`, which is a trimmed
version containing only what the midterm checkpoint needs. **If the midterm is
what is coming up, start there instead** — it is smaller, faster to run, and
has less to explain.

The two folders use the same ports and container names, so **only one can run
at a time**.

---

## 1 · What this project actually is

The question it answers: **how much does it cost to make IoT sensor data
tamper-evident by putting it on a blockchain?**

Simulated sensors send readings over a lossy network. A gateway receives them,
verifies each one is authentic, and stores them. The project runs this in
three different modes and compares them:

| mode | what the gateway does | the point |
|---|---|---|
| **no-chain** | verify, then store | the baseline — no blockchain at all |
| **anchoring** | verify, batch every 500 ms, put one fingerprint of the whole batch on the blockchain | the realistic design |
| **full-record** | verify, then put *every single message* on the blockchain | the deliberately naive design, to show why batching matters |

It then varies the number of devices, the blockchain block period and the
batch interval, measures latency and throughput for each combination, and
finally runs a **tamper test**: it edits a stored record and proves the
blockchain detects it.

Everything runs on your own computer, in Docker. Nothing touches a real
blockchain and nothing costs money.

---

## 2 · What you need installed

**Docker Desktop** — everything else runs inside it.
<https://www.docker.com/products/docker-desktop/>

Open it after installing and leave it running. In Settings → Resources, give
it at least **6 GB of memory**, ideally 8. This project starts about ten
containers and the full-record mode works them hard.

**A terminal that understands bash**, plus Python 3:

* **macOS / Linux** — you already have both.
* **Windows** — install WSL2 (Ubuntu) and work inside it. In Docker Desktop,
  Settings → Resources → WSL Integration, enable your Ubuntu distro.
  PowerShell and CMD will not run these scripts.

Check:

```bash
docker --version
docker compose version    # must be v2 — "compose", not "docker-compose"
python3 --version
```

Nothing else to install. No Python packages, no Node, no blockchain software —
it is all inside the containers.

---

## 3 · Running it

**Always start with the quick version:**

```bash
./scripts/run_all.sh --quick
```

The first run takes **about 20–25 minutes**, nearly all of it downloading and
building images. After that, `--quick` takes about 6 minutes. This proves the
whole pipeline works, end to end, including the tamper test.

**Then the real thing:**

```bash
./scripts/run_all.sh
```

This runs the full 50-experiment matrix and takes **about 2.5 hours**. Start
it and leave the laptop alone — plugged in, sleep disabled, nothing else
heavy running. It has never been run to completion yet, so budget an evening
for it and expect to look at the output afterwards rather than watching.

### What it does

The script announces 7 steps:

1. generates the 4-node blockchain network from nothing (keys, genesis block)
2. builds the container images
3. starts broker, database, Grafana and the 4 validators
4. deploys the `Anchor` smart contract
5. runs the Merkle unit tests — if these fail, stop and investigate
6. runs the experiment matrix (this is the 2.5 hours)
7. runs the tamper test

### Where the output lands

```
results/plots/01_e2e_latency.png      end-to-end latency by mode
results/plots/02_latency_segments.png where the time actually goes
results/plots/03_throughput_pdr.png   throughput and delivery ratio
results/plots/04_backlog.png          queue depth
results/plots/05_backlog_timeseries.png
results/plots/06_sweeps.png           block period and batch interval sweeps
results/plots/07_gateway_cost.png     CPU and signature cost
results/runs_summary.csv              one row per experiment
results/matrix_summary.csv            averages with 95 % confidence intervals
results/_tamper/tamper_test.json      the tamper test verdict
```

The tamper test should print **PASS** twice. That is the headline result of
the whole project: data altered after the fact is detected.

Grafana is at <http://localhost:3000> while things run. No password.

### Stopping

```bash
docker compose down        # stop
docker compose down -v     # stop and wipe the blockchain + database
```

---

## 4 · Map of the folder

```
scripts/
  run_all.sh            ← the one command. Does everything.
  run_matrix.py         ← decides which 50 experiments to run, and in what order
  gen_qbft_network.sh   ← creates the blockchain keys and genesis block
src/
  sensor_sim.py         ← the simulated devices
  gateway.py            ← receives, verifies, batches, anchors, stores
  merkle.py             ← the fingerprint (Merkle tree) maths
  tamper_test.py        ← edits stored data and proves the chain catches it
  analyze.py            ← turns raw CSVs into every chart
  common.py             ← shared settings and helpers
contracts/
  Anchor.sol            ← the smart contract. 32 lines.
tests/
  test_merkle.py        ← proves the fingerprint code is correct
results/                ← output. See the warning below.
docker-compose.yml      ← all the containers and how they wire together
README.md               ← the technical write-up: KPI definitions, deviations,
                          limitations. This is itself worth 10 points.
```

> ⚠️ **The `results/` folder currently contains a quick smoke run, not real
> results.** It used 20 devices and short durations so you can see the shape
> of the output. The real matrix (50 runs, 2.5 hours) has not been run yet.
> Everything on a slide must come from a full run.

---

## 5 · Relationship to the midterm folder

`proiect_iot_blockchain_midterm` is a copy of this project with full-record
mode, the sweeps, the big matrix and the tamper test removed. It exists so the
midterm presentation shows exactly what the midterm asks for and nothing more
— the Q&A is individual and you only want to put things on screen that you can
defend.

Work done in one folder does **not** appear in the other. If you change the
gateway here, the midterm copy keeps its own version.

They cannot run simultaneously: same ports, same container names. Run
`docker compose down` in one before starting the other.

---

## 6 · If something goes wrong

| What you see | What it means | Fix |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop is not running | Start it, wait for it to settle |
| `container name "/mosquitto" is already in use` | The midterm folder is running | `cd ../proiect_iot_blockchain_midterm && docker compose down` |
| `port is already allocated` | Something uses 1883, 3000, 8086 or 8545 | `lsof -i :8545`, quit that program |
| `permission denied: ./scripts/run_all.sh` | Lost executable bit | `chmod +x scripts/*.sh` |
| Validators unhealthy, head block not moving | Blockchain lost quorum — needs 3 of 4 | `docker compose up -d validator1 validator2 validator3 validator4` |
| Gateway exits at once | Contract not deployed | `docker compose run --rm contracts` |
| `Supplied genesis block does not match chain data` | The blockchain was regenerated but old data survived | `docker compose down -v` then run the script again |
| Tamper test fails | Usually no anchored data to attack | Re-run step 7, or the whole `--quick` |
| The matrix is taking much longer than 2.5 h | Not enough memory for Docker | Raise it to 8 GB and restart Docker Desktop |

**Full reset:**

```bash
docker compose down -v --remove-orphans
rm -rf besu/validator* besu/genesis.json besu/contract.json besu/bootnode.env .env results
./scripts/run_all.sh --quick
```

---

## 7 · What is still outstanding

The code is finished and verified. The *project* is not. Still to do:

- [ ] **Run the real matrix.** `./scripts/run_all.sh`, ~2.5 h. Until this is
      done there are no results with confidence intervals to present.
- [ ] **The final slide deck** — 15 minutes plus 10 minutes of Q&A.
- [ ] **The report**, and the contribution statement saying who did what.
- [ ] **Extensions**, if you want the bonus points. Up to +10 is available.
      The cheapest is comparing signature schemes (HMAC vs Ed25519 vs ECDSA),
      because the gateway already isolates signature verification and the
      library is already in the toolchain.
- [ ] **The AI-usage declaration.** The assignment forbids AI assistants for
      code and text and requires a declaration. The Q&A is graded per person
      and the brief states you must be able to explain every line you present.
      Settle this before the presentation, not during it.
