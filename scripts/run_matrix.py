#!/usr/bin/env python3
"""Runs the whole experiment matrix and produces every plot.

Core matrix (mandatory)
    mode {no-chain, anchoring, full-record} x scale {50, 200} x 5 seeds x 120 s
    = 30 runs

One factor at a time, anchoring at 200 devices
    block period {1, 5} s  (2 s is the default)
    batch delta  {250, 1000} ms (500 ms is the default)
    = 4 points x 5 seeds = 20 runs

50 runs in total. Runs are ordered by block period so the chain is restarted
twice, not fifty times.

    python3 scripts/run_matrix.py              # full matrix
    python3 scripts/run_matrix.py --quick      # ~6 min smoke matrix
"""

import argparse
import itertools
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "results")
GENESIS = os.path.join(ROOT, "besu", "genesis.json")
VALIDATORS = ["validator1", "validator2", "validator3", "validator4"]
RPC = "http://localhost:8545"

DEFAULT_BLOCK_PERIOD = 2
DEFAULT_BATCH_MS = 500


def sh(args, **kw):
    kw.setdefault("cwd", ROOT)
    return subprocess.run(args, **kw)


def compose(*args, env=None, capture=False, check=True, timeout=None):
    full_env = {**os.environ, **(env or {})}
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT, env=full_env, check=check, timeout=timeout,
        capture_output=capture, text=True,
    )


def rpc(method, params=None):
    body = json.dumps({"jsonrpc": "2.0", "method": method,
                       "params": params or [], "id": 1}).encode()
    req = urllib.request.Request(RPC, data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r).get("result")


def wait_for_chain(timeout=240):
    """Wait until the chain is reachable and actually producing blocks."""
    deadline = time.time() + timeout
    first, first_t = None, None
    while time.time() < deadline:
        try:
            n = int(rpc("eth_blockNumber"), 16)
            if first is None:
                first, first_t = n, time.time()
            elif n > first:
                print(f"[matrix] chain producing blocks (height {n})")
                return True
        except Exception:
            pass
        time.sleep(2)
    raise SystemExit("[matrix] chain did not start producing blocks")


def set_block_period(seconds):
    """Rewrite the QBFT block period and restart the devnet from genesis."""
    g = json.load(open(GENESIS))
    if g["config"]["qbft"]["blockperiodseconds"] == seconds:
        try:
            if int(rpc("eth_blockNumber"), 16) >= 0:
                return
        except Exception:
            pass

    print(f"\n[matrix] === setting QBFT block period to {seconds}s ===")
    g["config"]["qbft"]["blockperiodseconds"] = seconds
    json.dump(g, open(GENESIS, "w"), indent=2)

    compose("stop", *VALIDATORS, check=False)
    compose("rm", "-f", *VALIDATORS, check=False)
    for i in range(1, 5):
        sh(["docker", "volume", "rm", f"iot-anchor_besu{i}-data"],
           capture_output=True, check=False)

    compose("up", "-d", *VALIDATORS)
    wait_for_chain()

    print("[matrix] redeploying Anchor contract on the fresh chain")
    compose("run", "--rm", "contracts")


def gateway_ready(timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        out = compose("logs", "gateway", "--no-log-prefix",
                      capture=True, check=False).stdout or ""
        if "[gateway] ready" in out:
            return True
        if "Traceback" in out or "cannot reach Besu" in out:
            print(out[-2000:])
            raise SystemExit("[matrix] gateway failed to start")
        time.sleep(1)
    raise SystemExit("[matrix] gateway did not become ready")


def wait_container_exit(name, timeout):
    """Polls a container until it stops. Raises on timeout so the harness can
    abandon one run without losing the rest of the matrix."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        out = sh(["docker", "inspect", "-f", "{{.State.Running}}", name],
                 capture_output=True, text=True, check=False)
        if out.returncode != 0 or out.stdout.strip() != "true":
            return
        time.sleep(2)
    raise subprocess.TimeoutExpired(f"wait {name}", timeout)


def run_one(run_id, mode, n_devices, seed, batch_ms, block_period, duration,
            drain_s, netem):
    run_dir = os.path.join(RESULTS, run_id)
    shutil.rmtree(run_dir, ignore_errors=True)
    os.makedirs(run_dir, exist_ok=True)

    env = {
        "RUN_ID": run_id,
        "MODE": mode,
        "N_DEVICES": str(n_devices),
        "SEED": str(seed),
        "BATCH_MS": str(batch_ms),
        "DURATION_S": str(duration),
        "NETEM_ENABLED": "1" if netem else "0",
    }

    t0 = time.time()
    compose("rm", "-fs", "gateway", "sensors", env=env, check=False)
    compose("up", "-d", "gateway", env=env)
    gateway_ready()

    compose("up", "-d", "sensors", env=env)
    wait_container_exit("sensors", timeout=duration + 600)

    print(f"[matrix]   draining for {drain_s}s")
    time.sleep(drain_s)
    compose("stop", "-t", "120", "gateway", env=env, check=False)

    json.dump(
        {
            "run_id": run_id, "mode": mode, "n_devices": n_devices, "seed": seed,
            "batch_ms": batch_ms, "block_period_s": block_period,
            "duration_s": duration, "netem": bool(netem),
        },
        open(os.path.join(run_dir, "params.json"), "w"), indent=2,
    )

    compose("rm", "-fs", "gateway", "sensors", env=env, check=False)
    print(f"[matrix]   finished in {time.time() - t0:.0f}s")


def build_plan(args):
    """Returns the list of runs, ordered so block period changes are rare."""
    plan = []
    seeds = list(range(1, args.seeds + 1))

    for mode, scale, seed in itertools.product(args.modes, args.scales, seeds):
        plan.append({
            "mode": mode, "n_devices": scale, "seed": seed,
            "batch_ms": DEFAULT_BATCH_MS, "block_period": DEFAULT_BLOCK_PERIOD,
        })

    if not args.no_sweeps:
        big = max(args.scales)
        for batch_ms, seed in itertools.product(args.batch_sweep, seeds):
            plan.append({
                "mode": "anchoring", "n_devices": big, "seed": seed,
                "batch_ms": batch_ms, "block_period": DEFAULT_BLOCK_PERIOD,
            })
        for bp, seed in itertools.product(args.block_sweep, seeds):
            plan.append({
                "mode": "anchoring", "n_devices": big, "seed": seed,
                "batch_ms": DEFAULT_BATCH_MS, "block_period": bp,
            })

    # Non-default block periods first so the matrix ends on the documented
    # 2 s chain. That chain then still holds the anchors of the core matrix,
    # which is what the tamper-evidence test verifies against.
    plan.sort(key=lambda r: (r["block_period"] == DEFAULT_BLOCK_PERIOD,
                             r["block_period"]))
    return plan


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true",
                    help="short smoke matrix for a demo")
    ap.add_argument("--duration", type=int, default=120)
    ap.add_argument("--seeds", type=int, default=5)
    ap.add_argument("--scales", type=int, nargs="+", default=[50, 200])
    ap.add_argument("--modes", nargs="+",
                    default=["no-chain", "anchoring", "full-record"])
    ap.add_argument("--batch-sweep", type=int, nargs="+", default=[250, 1000])
    ap.add_argument("--block-sweep", type=int, nargs="+", default=[1, 5])
    ap.add_argument("--no-sweeps", action="store_true")
    ap.add_argument("--no-netem", action="store_true")
    ap.add_argument("--drain", type=int, default=25)
    ap.add_argument("--keep", action="store_true",
                    help="keep existing run directories")
    ap.add_argument("--yes", "-y", action="store_true")
    args = ap.parse_args()

    if args.quick:
        args.duration = 30
        args.seeds = 1
        args.scales = [20]
        args.batch_sweep = [1000]
        args.block_sweep = []
        args.drain = 20

    plan = build_plan(args)
    est_min = len(plan) * (args.duration + args.drain + 35) / 60

    print(f"[matrix] {len(plan)} runs, estimated {est_min:.0f} min")
    print(f"[matrix] modes={args.modes} scales={args.scales} seeds={args.seeds} "
          f"duration={args.duration}s netem={not args.no_netem}")
    if not args.yes:
        if input("[matrix] proceed? [y/N] ").strip().lower() != "y":
            return

    os.makedirs(RESULTS, exist_ok=True)
    if not args.keep:
        for d in os.listdir(RESULTS):
            p = os.path.join(RESULTS, d)
            if os.path.isdir(p):
                shutil.rmtree(p, ignore_errors=True)

    print("[matrix] starting infrastructure")
    compose("up", "-d", "mosquitto", "influxdb", "grafana", *VALIDATORS)
    wait_for_chain()
    if not os.path.exists(os.path.join(ROOT, "besu", "contract.json")) or \
            os.path.getsize(os.path.join(ROOT, "besu", "contract.json")) == 0:
        compose("run", "--rm", "contracts")

    current_bp = None
    for i, r in enumerate(plan, 1):
        if r["block_period"] != current_bp:
            set_block_period(r["block_period"])
            current_bp = r["block_period"]

        run_id = (f"{r['mode']}_n{r['n_devices']}_b{r['batch_ms']}"
                  f"_bp{r['block_period']}_s{r['seed']}")
        print(f"\n[matrix] ({i}/{len(plan)}) {run_id}")
        try:
            run_one(run_id, r["mode"], r["n_devices"], r["seed"], r["batch_ms"],
                    r["block_period"], args.duration, args.drain,
                    netem=not args.no_netem)
        except subprocess.TimeoutExpired:
            print(f"[matrix] !! {run_id} timed out, continuing")
            compose("rm", "-fs", "gateway", "sensors", check=False)
        except subprocess.CalledProcessError as e:
            print(f"[matrix] !! {run_id} failed ({e}), continuing")
            compose("rm", "-fs", "gateway", "sensors", check=False)

    print("\n[matrix] analysing")
    compose("run", "--rm", "tools", "python", "/app/src/analyze.py",
            "--results-dir", "/results")
    print(f"\n[matrix] done. Plots in {os.path.join(RESULTS, 'plots')}")


if __name__ == "__main__":
    main()
