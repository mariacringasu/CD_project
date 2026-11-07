"""KPI computation and plotting.

Every number in the report comes out of this script; nothing is typed by hand.

KPI definitions (stated once, used everywhere)
----------------------------------------------
L1   device -> gateway            t_gw          - t_pub
L2   gateway -> InfluxDB ack      t_db          - t_gw
L3   batch close -> on-chain      t_confirmed   - t_batch_close   (per batch)
E2E  device -> durable + anchored t_confirmed   - t_pub           (chain modes)
                                  t_db          - t_pub           (no-chain)

t_db is the acknowledgement time of the InfluxDB write batch containing the
record, so L2 is defined on write batches rather than single points.

Warm-up: the first WARMUP_FRAC of each run's wall-clock window is discarded
(route setup, MQTT connect, JIT, chain nonce priming).

Aggregation across seeds reports mean and a 95 % confidence interval using the
Student-t critical value for n-1 degrees of freedom.
"""

import argparse
import glob
import json
import math
import os

import numpy as np
import pandas as pd

WARMUP_FRAC = float(os.environ.get("WARMUP_FRAC", "0.2"))

FACTORS = ["mode", "n_devices", "batch_ms", "block_period_s"]


def pct(series, q):
    if len(series) == 0:
        return float("nan")
    # Experimental rules: p99 is only meaningful once a run yields at least
    # 1,000 samples, so below that it is reported as missing rather than as a
    # number read off the tail of a handful of points.
    if q >= 99 and len(series) < 1000:
        return float("nan")
    return float(np.percentile(series, q))


def load_params(run_dir):
    params = {}
    for name in ("run_meta.json", "params.json"):
        p = os.path.join(run_dir, name)
        if os.path.exists(p):
            try:
                params.update(json.load(open(p)))
            except Exception:
                pass
    return params


def summarize_run(run_dir):
    """Reduce one run's raw logs to a single row of KPIs."""
    msg_path = os.path.join(run_dir, "messages.csv")
    pub_path = os.path.join(run_dir, "publisher.csv")
    if not (os.path.exists(msg_path) and os.path.exists(pub_path)):
        return None

    msgs = pd.read_csv(msg_path)
    pubs = pd.read_csv(pub_path)
    if msgs.empty or pubs.empty:
        return None

    params = load_params(run_dir)
    mode = params.get("mode", "unknown")

    # --- warm-up window, defined on the publisher clock ---
    t_start, t_end = pubs["t_pub"].min(), pubs["t_pub"].max()
    span = t_end - t_start
    cut = t_start + WARMUP_FRAC * span
    pubs_w = pubs[pubs["t_pub"] >= cut]
    msgs_w = msgs[msgs["t_pub"] >= cut].copy()
    measured_s = t_end - cut

    if msgs_w.empty or pubs_w.empty:
        return None

    # --- duplicates and PDR from sequence numbers ---
    key = ["device_id", "seq"]
    n_recv_rows = len(msgs_w)
    uniq = msgs_w.drop_duplicates(subset=key)
    duplicates = n_recv_rows - len(uniq)
    published = len(pubs_w.drop_duplicates(subset=key))
    pdr = 100.0 * len(uniq) / published if published else float("nan")

    # --- latency segments ---
    uniq = uniq.assign(
        L1_ms=(uniq["t_gw"] - uniq["t_pub"]) * 1e3,
        L2_ms=(uniq["t_db"] - uniq["t_gw"]) * 1e3,
    )

    row = {
        "run_id": os.path.basename(run_dir),
        "mode": mode,
        "n_devices": params.get("n_devices"),
        "seed": params.get("seed"),
        "batch_ms": params.get("batch_ms"),
        "block_period_s": params.get("block_period_s"),
        "duration_s": params.get("duration_s"),
        "measured_s": round(measured_s, 2),
        "offered_msgs_s": round(published / measured_s, 2) if measured_s else float("nan"),
        "published": published,
        "received_unique": len(uniq),
        "duplicates": duplicates,
        "pdr_pct": round(pdr, 3),
        "ingest_msgs_s": round(len(uniq) / measured_s, 2) if measured_s else float("nan"),
    }

    for seg in ("L1", "L2"):
        v = uniq[f"{seg}_ms"].dropna().values
        row[f"{seg}_mean_ms"] = round(float(np.mean(v)), 3) if len(v) else float("nan")
        for q in (50, 95, 99):
            row[f"{seg}_p{q}_ms"] = round(pct(v, q), 3)

    # --- chain KPIs ---
    bpath = os.path.join(run_dir, "batches.csv")
    batches = pd.read_csv(bpath) if os.path.exists(bpath) else pd.DataFrame()
    confirmed = pd.DataFrame()
    if not batches.empty and "t_confirmed" in batches.columns:
        b = batches[batches["t_batch_close"] >= cut]
        confirmed = b[(b["status"] == "ok") & b["t_confirmed"].notna()].copy()

    if not confirmed.empty:
        confirmed["L3_ms"] = (confirmed["t_confirmed"] - confirmed["t_batch_close"]) * 1e3
        v = confirmed["L3_ms"].values
        row["L3_mean_ms"] = round(float(np.mean(v)), 3)
        for q in (50, 95, 99):
            row[f"L3_p{q}_ms"] = round(pct(v, q), 3)
        row["tx_confirmed"] = int(len(confirmed))
        row["tx_per_s"] = round(len(confirmed) / measured_s, 3)
        row["msgs_anchored_per_s"] = round(
            float(confirmed["n_msgs"].sum()) / measured_s, 2
        )
        row["gas_used_mean"] = round(float(confirmed["gas_used"].mean()), 1)
        row["batch_size_mean"] = round(float(confirmed["n_msgs"].mean()), 2)
    else:
        for k in ("L3_mean_ms", "L3_p50_ms", "L3_p95_ms", "L3_p99_ms",
                  "tx_per_s", "msgs_anchored_per_s", "gas_used_mean",
                  "batch_size_mean"):
            row[k] = float("nan")
        row["tx_confirmed"] = 0

    if not batches.empty:
        bad = batches[batches["status"].isin(["send-failed", "receipt-timeout", "reverted"])]
        row["tx_failed"] = int(len(bad))
    else:
        row["tx_failed"] = 0

    # --- end to end ---
    if mode == "no-chain" or confirmed.empty:
        e2e = (uniq["t_db"] - uniq["t_pub"]).dropna().values * 1e3
    else:
        # Attach each message to the confirmation of the batch that anchored it.
        conf = confirmed[["batch_id", "t_confirmed"]].copy()
        conf["batch_id"] = conf["batch_id"].astype(str)
        m = uniq.copy()
        m["batch_id"] = m["batch_id"].astype(str)
        if mode == "full-record":
            # Chain batch ids are "<batch>.<index>"; message rows carry "<batch>".
            conf["batch_id"] = conf["batch_id"].str.split(".").str[0]
            conf = conf.groupby("batch_id", as_index=False)["t_confirmed"].max()
        m = m.merge(conf, on="batch_id", how="inner")
        e2e = (m["t_confirmed"] - m["t_pub"]).dropna().values * 1e3
        row["anchored_fraction_pct"] = round(100.0 * len(m) / len(uniq), 2) if len(uniq) else 0.0

    row["E2E_mean_ms"] = round(float(np.mean(e2e)), 3) if len(e2e) else float("nan")
    for q in (50, 95, 99):
        row[f"E2E_p{q}_ms"] = round(pct(e2e, q), 3)
    row["e2e_samples"] = int(len(e2e))

    # --- backlog, CPU, signature cost ---
    spath = os.path.join(run_dir, "gateway_stats.csv")
    if os.path.exists(spath):
        st = pd.read_csv(spath)
        st = st[st["t"] >= cut]
        if not st.empty:
            row["backlog_mean"] = round(float(st["backlog_total"].mean()), 2)
            row["backlog_max"] = int(st["backlog_total"].max())
            row["cpu_pct_mean"] = round(float(st["cpu_pct"].mean()), 2)
            row["cpu_pct_max"] = round(float(st["cpu_pct"].max()), 2)
            row["rss_mb_mean"] = round(float(st["rss_mb"].mean()), 1)
            row["dropped_queue"] = int(st["dropped_queue"].max())

    sv = msgs_w["sig_verify_us"].dropna().values
    row["sigverify_us_mean"] = round(float(np.mean(sv)), 3) if len(sv) else float("nan")
    row["sigverify_us_p95"] = round(pct(sv, 95), 3)

    pr = msgs_w["proof_bytes"].dropna().values
    row["proof_bytes_mean"] = round(float(np.mean(pr)), 2) if len(pr) else float("nan")
    row["wire_bytes_mean"] = round(float(msgs_w["wire_bytes"].mean()), 1)

    return row


def ci95(values):
    """Mean and half-width of the 95 % confidence interval."""
    v = np.asarray([x for x in values if not (x is None or (isinstance(x, float) and math.isnan(x)))],
                   dtype=float)
    n = len(v)
    if n == 0:
        return float("nan"), float("nan"), 0
    if n == 1:
        return float(v[0]), float("nan"), 1
    from scipy import stats
    mean = float(np.mean(v))
    sem = float(np.std(v, ddof=1) / math.sqrt(n))
    half = float(stats.t.ppf(0.975, n - 1) * sem)
    return mean, half, n


def aggregate(df):
    """Mean and 95 % CI over the repetitions of each matrix point."""
    metrics = [c for c in df.columns
               if c not in ("run_id", "seed") + tuple(FACTORS)
               and pd.api.types.is_numeric_dtype(df[c])]

    rows = []
    for key, grp in df.groupby(FACTORS, dropna=False):
        row = dict(zip(FACTORS, key))
        row["n_seeds"] = len(grp)
        for m in metrics:
            mean, half, n = ci95(grp[m].values)
            row[f"{m}_mean"] = round(mean, 3) if not math.isnan(mean) else float("nan")
            row[f"{m}_ci95"] = round(half, 3) if not math.isnan(half) else float("nan")
        rows.append(row)
    return pd.DataFrame(rows).sort_values(FACTORS)


# --- plots ----------------------------------------------------------------

def _bar_with_ci(ax, agg, metric, title, ylabel):
    if f"{metric}_mean" not in agg.columns:
        ax.set_title(f"{title}\n(no data)")
        ax.set_ylabel(ylabel)
        return
    modes = [m for m in ["no-chain", "anchoring", "full-record"]
             if m in agg["mode"].unique()]
    scales = sorted(agg["n_devices"].dropna().unique())
    width = 0.8 / max(len(modes), 1)
    x = np.arange(len(scales))

    for i, mode in enumerate(modes):
        means, errs = [], []
        for s in scales:
            sel = agg[(agg["mode"] == mode) & (agg["n_devices"] == s)]
            means.append(sel[f"{metric}_mean"].iloc[0] if len(sel) else np.nan)
            e = sel[f"{metric}_ci95"].iloc[0] if len(sel) else np.nan
            errs.append(0 if (isinstance(e, float) and math.isnan(e)) else e)
        ax.bar(x + i * width, means, width, yerr=errs, capsize=4, label=mode)

    ax.set_xticks(x + width * (len(modes) - 1) / 2)
    ax.set_xticklabels([f"{int(s)} devices" for s in scales])
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.legend()
    ax.grid(axis="y", alpha=0.3)


def make_plots(df, agg, results_dir, out_dir):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    os.makedirs(out_dir, exist_ok=True)

    core = agg[agg["batch_ms"].isin([500, 500.0]) & agg["block_period_s"].isin([2, 2.0])]
    if core.empty:
        core = agg

    # 1. End-to-end latency, the headline comparison.
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    _bar_with_ci(axes[0], core, "E2E_p50_ms", "End-to-end latency p50", "ms")
    _bar_with_ci(axes[1], core, "E2E_p95_ms", "End-to-end latency p95", "ms")
    for ax in axes:
        ax.set_yscale("log")
    fig.suptitle("Integrity cost: end-to-end latency by mode and scale (95 % CI)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "01_e2e_latency.png"), dpi=140)
    plt.close(fig)

    # 2. Latency decomposition L1 / L2 / L3.
    fig, axes = plt.subplots(1, 3, figsize=(17, 5))
    for ax, seg, name in zip(axes, ["L1", "L2", "L3"],
                             ["L1 device -> gateway", "L2 gateway -> InfluxDB",
                              "L3 batch close -> on chain"]):
        _bar_with_ci(ax, core, f"{seg}_p50_ms", f"{name} (p50)", "ms")
    fig.suptitle("Latency segments (95 % CI)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "02_latency_segments.png"), dpi=140)
    plt.close(fig)

    # 3. Throughput and delivery.
    fig, axes = plt.subplots(1, 3, figsize=(17, 5))
    _bar_with_ci(axes[0], core, "ingest_msgs_s", "Ingest throughput", "msgs/s")
    _bar_with_ci(axes[1], core, "msgs_anchored_per_s", "Messages anchored", "msgs/s")
    _bar_with_ci(axes[2], core, "pdr_pct", "Packet delivery ratio", "%")
    fig.suptitle("Throughput and delivery (95 % CI)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "03_throughput_pdr.png"), dpi=140)
    plt.close(fig)

    # 4. Backlog, the saturation evidence for full-record.
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    _bar_with_ci(axes[0], core, "backlog_mean", "Gateway backlog (mean)", "queued msgs")
    _bar_with_ci(axes[1], core, "backlog_max", "Gateway backlog (max)", "queued msgs")
    for ax in axes:
        ax.set_yscale("symlog")
    fig.suptitle("Gateway backlog by mode and scale (95 % CI)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "04_backlog.png"), dpi=140)
    plt.close(fig)

    # 5. Backlog over time, one representative run per mode at the largest scale.
    fig, ax = plt.subplots(figsize=(11, 5))
    plotted = False
    if not df.empty and df["n_devices"].notna().any():
        big = df["n_devices"].max()
        for mode in ["no-chain", "anchoring", "full-record"]:
            sel = df[(df["mode"] == mode) & (df["n_devices"] == big)]
            if sel.empty:
                continue
            rid = sel.iloc[0]["run_id"]
            p = os.path.join(results_dir, rid, "gateway_stats.csv")
            if not os.path.exists(p):
                continue
            st = pd.read_csv(p)
            if st.empty:
                continue
            ax.plot(st["t"] - st["t"].min(), st["backlog_total"], label=f"{mode}")
            plotted = True
        ax.set_title(f"Gateway backlog over time at {int(big)} devices")
        ax.set_xlabel("time since gateway start (s)")
        ax.set_ylabel("queued messages")
        ax.grid(alpha=0.3)
        if plotted:
            ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "05_backlog_timeseries.png"), dpi=140)
    plt.close(fig)

    # 6. One-factor-at-a-time sweeps on the anchoring mode.
    anch = agg[agg["mode"] == "anchoring"]
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))

    def series(frame, metric):
        m = frame.get(f"{metric}_mean")
        e = frame.get(f"{metric}_ci95")
        if m is None:
            return None, None
        return m, (e.fillna(0) if e is not None else 0)

    bp = anch[anch["batch_ms"].isin([500, 500.0])].sort_values("block_period_s")
    if not bp.empty and bp["block_period_s"].notna().any():
        for metric, marker, label in (("L3_p50_ms", "o", "L3 p50"),
                                      ("L3_p95_ms", "s", "L3 p95")):
            m, e = series(bp, metric)
            if m is not None:
                axes[0].errorbar(bp["block_period_s"], m, yerr=e, marker=marker,
                                 capsize=4, label=label)
        # Confirmation cannot be faster than half a block period on average.
        xs = bp["block_period_s"].astype(float).values
        axes[0].plot(xs, xs * 1000 / 2, "k--", alpha=0.6, label="half block period")
        axes[0].legend()
    axes[0].set_title("Block period sweep (anchoring)")
    axes[0].set_xlabel("block period (s)")
    axes[0].set_ylabel("L3 (ms)")
    axes[0].grid(alpha=0.3)

    bd = anch[anch["block_period_s"].isin([2, 2.0])].sort_values("batch_ms")
    if not bd.empty and bd["batch_ms"].notna().any():
        for metric, marker, label in (("E2E_p50_ms", "o", "E2E p50"),
                                      ("E2E_p95_ms", "s", "E2E p95")):
            m, e = series(bd, metric)
            if m is not None:
                axes[1].errorbar(bd["batch_ms"], m, yerr=e, marker=marker,
                                 capsize=4, label=label)
        bs, _ = series(bd, "batch_size_mean")
        if bs is not None:
            ax2 = axes[1].twinx()
            ax2.plot(bd["batch_ms"], bs, "g^--", alpha=0.7, label="messages per batch")
            ax2.set_ylabel("messages per anchor tx")
            ax2.legend(loc="lower right")
        axes[1].legend(loc="upper left")
    axes[1].set_title("Batch interval sweep (anchoring)")
    axes[1].set_xlabel("batch delta (ms)")
    axes[1].set_ylabel("end-to-end latency (ms)")
    axes[1].grid(alpha=0.3)

    fig.suptitle("One factor at a time, 200 devices (95 % CI)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "06_sweeps.png"), dpi=140)
    plt.close(fig)

    # 7. Signature verification cost and CPU.
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    _bar_with_ci(axes[0], core, "sigverify_us_mean",
                 "HMAC-SHA256 verification cost", "microseconds per message")
    _bar_with_ci(axes[1], core, "cpu_pct_mean", "Gateway CPU", "% of one core")
    fig.suptitle("Gateway cost (95 % CI)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "07_gateway_cost.png"), dpi=140)
    plt.close(fig)

    print(f"[analyze] plots written to {out_dir}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results-dir", default=os.environ.get("RESULTS_DIR", "results"))
    ap.add_argument("--out-dir", default=None)
    args = ap.parse_args()

    results_dir = args.results_dir
    out_dir = args.out_dir or os.path.join(results_dir, "plots")

    rows = []
    for run_dir in sorted(glob.glob(os.path.join(results_dir, "*"))):
        name = os.path.basename(run_dir)
        # Directories starting with "_" are side experiments (the tamper test),
        # not matrix points, so they must not pollute the aggregates.
        if not os.path.isdir(run_dir) or name == "plots" or name.startswith("_"):
            continue
        try:
            r = summarize_run(run_dir)
        except Exception as e:
            print(f"[analyze] skipping {run_dir}: {e!r}")
            continue
        if r:
            rows.append(r)

    if not rows:
        print("[analyze] no usable runs found")
        return

    df = pd.DataFrame(rows)
    per_run = os.path.join(results_dir, "runs_summary.csv")
    df.to_csv(per_run, index=False)
    print(f"[analyze] {len(df)} runs -> {per_run}")

    agg = aggregate(df)
    matrix = os.path.join(results_dir, "matrix_summary.csv")
    agg.to_csv(matrix, index=False)
    print(f"[analyze] {len(agg)} matrix points -> {matrix}")

    cols = ["mode", "n_devices", "batch_ms", "block_period_s", "n_seeds",
            "E2E_p50_ms_mean", "E2E_p50_ms_ci95", "E2E_p95_ms_mean",
            "L3_p50_ms_mean", "ingest_msgs_s_mean", "pdr_pct_mean",
            "backlog_max_mean", "tx_failed_mean"]
    present = [c for c in cols if c in agg.columns]
    print("\n" + agg[present].to_string(index=False))

    make_plots(df, agg, results_dir, out_dir)


if __name__ == "__main__":
    main()
