"""Turn results/*.json into the figures and the summary table used in the README."""
import json
import pathlib

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = pathlib.Path(__file__).resolve().parents[1]
RESULTS, FIGURES = ROOT / "results", ROOT / "results" / "figures"
BLUE, ORANGE, AQUA, INK, MUTED, GRID, REF = "#257de0", "#f47230", "#00b894", "#191919", "#666666", "#e6e6e6", "#9a9a9a"

plt.rcParams.update({"font.size": 10, "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "axes.axisbelow": True, "figure.dpi": 130, "savefig.bbox": "tight"})


def load(name):
    return json.loads((RESULTS / f"{name}.json").read_text())


def finish(fig, name):
    FIGURES.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIGURES / f"{name}.png")
    plt.close(fig)
    print("wrote", f"results/figures/{name}.png")


def ingestion():
    runs = load("ingestion")["runs"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for sync, color, label in ((True, BLUE, "Acknowledge after fsync"), (False, ORANGE, "Acknowledge on enqueue")):
        part = [r for r in runs if r["sync"] == sync]
        axes[0].plot([r["batch"] for r in part], [r["events_per_second"] / 1000 for r in part], "o-", color=color, lw=2, label=label)
        axes[1].plot([r["batch"] for r in part], [r["p99_ms"] for r in part], "o-", color=color, lw=2, label=label)
    for ax in axes:
        ax.set_xscale("log"); ax.set_xlabel("Events per request"); ax.set_xticks([1, 10, 100, 1000], ["1", "10", "100", "1000"]); ax.minorticks_off()
    axes[0].set_ylim(0, None); axes[0].set_ylabel("Thousand events per second"); axes[0].set_title("Throughput", loc="left"); axes[0].legend(frameon=False)
    axes[1].set_yscale("log"); axes[1].set_ylabel("99th percentile request latency (ms)"); axes[1].set_title("Tail latency", loc="left")
    finish(fig, "ingestion")


def durability():
    trials = load("durability")["trials"]
    fig, ax = plt.subplots(figsize=(6, 3.8))
    for k, (sync, color, label) in enumerate(((True, BLUE, "Acknowledge after fsync"), (False, ORANGE, "Acknowledge on enqueue"))):
        part = [t for t in trials if t["sync"] == sync]
        xs = [t["trial"] + (k - 0.5) * 0.38 for t in part]
        ax.bar(xs, [t["acknowledged_but_lost"] for t in part], width=0.36, color=color, label=label)
        for x, t in zip(xs, part):
            ax.text(x, t["acknowledged_but_lost"], str(t["acknowledged_but_lost"]), ha="center", va="bottom", color=INK)
    ax.grid(axis="x", visible=False)
    ax.set_xticks(range(5), [f"Crash {i + 1}" for i in range(5)])
    ax.set_ylabel("Acknowledged events missing after restart")
    ax.set_title("Events lost when the collector is killed mid-load", loc="left")
    ax.legend(frameon=False, loc="upper left")
    finish(fig, "durability")
