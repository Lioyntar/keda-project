"""
Ανάλυση πειραμάτων Online Boutique.

    python scripts/analyze_boutique.py results/boutique-none_...                 # ένα πείραμα
    python scripts/analyze_boutique.py results/boutique-keda_... results/boutique-hpa_...   # σύγκριση

Για κάθε πείραμα: <run>/timeline.png και <run>/phases.csv (μέσοι όροι ανά φάση: αιτήματα/s,
καθυστέρηση, CPU κάθε υπηρεσίας ως % του limit της). Με πολλά πειράματα και
results/boutique_comparison.png + results/boutique_summary.md
"""
import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402
import numpy as np                # noqa: E402
import pandas as pd               # noqa: E402

SERVICES = ["frontend", "productcatalogservice", "currencyservice", "cartservice", "recommendationservice",
            "adservice", "checkoutservice", "shippingservice", "paymentservice", "emailservice", "redis-cart"]
CPU_LIMIT = {s: 0.2 for s in SERVICES} | {"adservice": 0.3, "cartservice": 0.3, "redis-cart": 0.125}
SLO_MS = 300          # στόχος QoS: p95 καθυστέρηση κάτω από 300 ms
COLORS = {"keda": "#2E8B8B", "hpa": "#D1495B", "none": "#555555"}


def load(run_dir):
    s = pd.read_csv(os.path.join(run_dir, "samples.csv"))
    meta = json.load(open(os.path.join(run_dir, "meta.json")))
    scen = json.load(open(os.path.join(run_dir, os.path.basename(meta["scenario"]))))
    bounds, t = [], 0.0
    for ph in scen["phases"]:
        bounds.append((ph["name"], t, t + ph["duration"]))
        t += ph["duration"]
    name = os.path.basename(run_dir.rstrip("/\\"))
    return dict(dir=run_dir, name=name, mode=meta["mode"], s=s, phases=bounds, end=t)


def cols(s, prefix):
    return [c for c in s.columns if c.startswith(prefix) and s[c].notna().any()]


def shade(ax, run, label=False):
    pal = ["#eef3f4", "#fde9d6", "#fbe0e0", "#efe6f7", "#f2f2f2", "#e8f1e4", "#f6efe0"]
    for i, (name, a, b) in enumerate(run["phases"]):
        ax.axvspan(a, b, color=pal[i % len(pal)], zorder=0)
        if label:
            ax.text((a + b) / 2, 0.96, name, transform=ax.get_xaxis_transform(), ha="center", va="top",
                    fontsize=8, color="#555")


def phase_table(run):
    s = run["s"]
    rows = []
    for name, a, b in run["phases"]:
        seg = s[(s["t"] >= a + (b - a) / 2) & (s["t"] < b)]       # δεύτερο μισό της φάσης (σταθεροποίηση)
        if not len(seg):
            continue
        r = dict(phase=name, users=int(seg["users"].median()), rps=round(seg["rps"].mean(), 1),
                 p50_ms=round(seg["p50_ms"].mean(), 0), p95_ms=round(seg["p95_ms"].mean(), 0),
                 err_rps=round(seg["err_rps"].mean(), 2))
        for svc in SERVICES:
            c = f"cpu_{svc}"
            if c in seg and seg[c].notna().any():
                reps = seg[f"rep_{svc}"].replace(0, np.nan)
                per_pod = (seg[c] / reps).mean()
                r[f"cpu%_{svc}"] = round(100 * per_pod / CPU_LIMIT[svc], 0)
                r[f"rep_{svc}"] = round(seg[f"rep_{svc}"].mean(), 1)
        rows.append(r)
    return pd.DataFrame(rows)


def plot_run(run):
    s, mode = run["s"], run["mode"]
    fig, ax = plt.subplots(5, 1, figsize=(12, 14), sharex=True)
    fig.suptitle(run["name"], fontsize=14)
    for i, a in enumerate(ax):
        shade(a, run, label=(i == 0))
        a.grid(alpha=0.3)

    a = ax[0]
    a.plot(s["t"], s["users"], color="#333", lw=1.5, label="χρήστες")
    a.set_ylabel("χρήστες")
    a2 = a.twinx()
    a2.plot(s["t"], s["rps"], color="#2E8B8B", lw=1.5, label="αιτήματα/s")
    a2.set_ylabel("αιτήματα / s")
    a.set_title("1. Χρήστες και αιτήματα/s στην πύλη", loc="left", fontsize=11)
    h1, l1 = a.get_legend_handles_labels()
    h2, l2 = a2.get_legend_handles_labels()
    a.legend(h1 + h2, l1 + l2, loc="upper right", fontsize=9)

    a = ax[1]
    a.plot(s["t"], s["p50_ms"], lw=1.2, label="p50")
    a.plot(s["t"], s["p95_ms"], lw=1.5, label="p95")
    a.axhline(SLO_MS, color="#D1495B", ls="--", lw=1, label=f"στόχος QoS ({SLO_MS} ms)")
    a.set_ylabel("ms")
    a.set_yscale("symlog", linthresh=100)
    a.set_ylim(bottom=0)
    a.set_title("2. Καθυστέρηση απόκρισης (QoS)", loc="left", fontsize=11)
    a.legend(loc="upper right", fontsize=9)

    a = ax[2]
    a.plot(s["t"], s["err_rps"], color="#D1495B", lw=1.5)
    a.set_ylabel("σφάλματα / s")
    a.set_title("3. Σφάλματα (HTTP 5xx)", loc="left", fontsize=11)

    a = ax[3]
    for c in cols(s, "rep_"):
        if s[c].max() > 1 or c == "rep_frontend":
            a.step(s["t"], s[c], where="post", lw=1.5, label=c[4:])
    a.set_ylabel("replicas")
    a.set_title("4. Replicas ανά υπηρεσία", loc="left", fontsize=11)
    a.legend(loc="upper right", fontsize=8, ncol=2)

    a = ax[4]
    cpu_cols = sorted(cols(s, "cpu_"), key=lambda c: -s[c].max())[:6]
    for c in cpu_cols:
        a.plot(s["t"], s[c], lw=1.2, label=c[4:])
    a.set_ylabel("πυρήνες")
    a.set_title("5. CPU ανά υπηρεσία (οι 6 μεγαλύτερες)", loc="left", fontsize=11)
    a.set_xlabel("χρόνος (s)")
    a.legend(loc="upper right", fontsize=8, ncol=2)

    fig.tight_layout()
    out = os.path.join(run["dir"], "timeline.png")
    fig.savefig(out, dpi=120)
    plt.close(fig)
    return out


def summary(run):
    s = run["s"]
    win = s[(s["t"] >= 0) & (s["t"] <= run["end"])]
    out = dict(run=run["name"], mode=run["mode"])
    out["rps_max"] = round(win["rps"].max(), 1)
    out["p95_ms_median"] = round(win["p95_ms"].median(), 0)
    out["p95_ms_max"] = round(win["p95_ms"].max(), 0)
    out["time_over_slo_pct"] = round(100 * (win["p95_ms"] > SLO_MS).mean(), 1)
    out["errors_total"] = int(np.trapezoid(win["err_rps"].fillna(0), win["t"]))
    rep_cols = cols(win, "rep_")
    total = win[rep_cols].sum(axis=1)
    out["replica_seconds_total"] = int(np.trapezoid(total, win["t"]))
    out["max_total_replicas"] = int(total.max())
    out["frontend_max_replicas"] = int(win["rep_frontend"].max())
    return out


def main():
    dirs = [d for d in sys.argv[1:] if os.path.isdir(d)]
    if not dirs:
        sys.exit(__doc__)
    runs = [load(d) for d in dirs]
    rows = []
    for r in runs:
        print(f"{r['name']}: {plot_run(r)}")
        pt = phase_table(r)
        pt.to_csv(os.path.join(r["dir"], "phases.csv"), index=False)
        show = ["phase", "users", "rps", "p50_ms", "p95_ms", "err_rps"] + \
               [c for c in pt.columns if c.startswith("cpu%_")]
        print(pt[show].to_string(index=False))
        rows.append(summary(r))
    df = pd.DataFrame(rows).set_index("run").T
    print("\n" + df.to_string())
    if len(runs) > 1:
        fig, ax = plt.subplots(3, 1, figsize=(12, 10), sharex=True)
        for a in ax:
            shade(a, runs[0])
            a.grid(alpha=0.3)
        for r in runs:
            c = COLORS.get(r["mode"])
            rep = r["s"][cols(r["s"], "rep_")].sum(axis=1)
            ax[0].plot(r["s"]["t"], r["s"]["rps"], color=c, label=r["mode"])
            ax[1].plot(r["s"]["t"], r["s"]["p95_ms"], color=c, label=r["mode"])
            ax[2].step(r["s"]["t"], rep, where="post", color=c, label=r["mode"])
        ax[1].axhline(SLO_MS, color="#333", ls="--", lw=1)
        ax[1].set_yscale("symlog", linthresh=100)
        ax[1].set_ylim(bottom=0)
        ax[0].set_title("Αιτήματα/s", loc="left"); ax[1].set_title("p95 καθυστέρηση (ms)", loc="left")
        ax[2].set_title("Συνολικά replicas", loc="left"); ax[2].set_xlabel("χρόνος (s)")
        for a in ax:
            a.legend(loc="upper right", fontsize=9)
        fig.tight_layout()
        fig.savefig("results/boutique_comparison.png", dpi=120)
        df.to_csv("results/boutique_summary.csv")
        print("\nComparison -> results/boutique_comparison.png, results/boutique_summary.csv")


if __name__ == "__main__":
    main()
