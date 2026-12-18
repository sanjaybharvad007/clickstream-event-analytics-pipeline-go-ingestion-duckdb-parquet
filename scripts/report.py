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


def correctness():
    runs = load("correctness")["runs"]
    fig, ax = plt.subplots(figsize=(6, 3.8))
    x = [100 * r["duplicate_rate"] for r in runs]
    ax.plot(x, [100 * r["without_dedup"]["revenue_error"] for r in runs], "o-", color=ORANGE, lw=2, label="Revenue, no deduplication")
    ax.plot(x, [100 * r["without_dedup"]["sessions_error"] for r in runs], "o-", color=REF, lw=2, label="Session count, no deduplication")
    ax.plot(x, [100 * r["with_dedup"]["revenue_error"] for r in runs], "o--", color=BLUE, lw=2, label="Revenue, with deduplication")
    ax.set_xlabel("Events delivered twice (%)"); ax.set_ylabel("Error against the true value (%)")
    ax.set_title("What duplicate deliveries do to the numbers", loc="left")
    ax.legend(frameon=False, loc="upper left")
    finish(fig, "correctness")


def storage():
    b = load("batch")
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.6))
    names = ["NDJSON", "gzip NDJSON", "Parquet (zstd)"]
    size = [b["storage"][k] for k in ("ndjson_bytes_per_event", "gzip_bytes_per_event", "parquet_bytes_per_event")]
    secs = [1000 * b["query_seconds"][k] for k in ("ndjson", "gzip_ndjson", "parquet")]
    for ax, values, unit, title in ((axes[0], size, "Bytes per event", "Storage"), (axes[1], secs, "Milliseconds", "One aggregate query over all events")):
        ax.bar(names, values, color=[REF, REF, BLUE], width=0.6)
        ax.grid(axis="x", visible=False)
        for i, v in enumerate(values):
            ax.text(i, v, f"{v:.0f}" if v >= 10 else f"{v:.1f}", ha="center", va="bottom", color=INK)
        ax.set_ylabel(unit); ax.set_title(title, loc="left")
    finish(fig, "storage_and_query")


def summary():
    i, d, c, b, p = load("ingestion")["runs"], load("durability")["trials"], load("correctness")["runs"], load("batch"), load("backpressure")
    lines = ["| Measurement | Value |", "|---|---|"]
    for r in i:
        lines.append(f"| Ingest, {'sync' if r['sync'] else 'async'}, {r['batch']} events/request | {r['events_per_second']:,.0f} events/s, p50 {r['p50_ms']:.1f} ms, p99 {r['p99_ms']:.1f} ms |")
    for sync in (True, False):
        lost = [t["acknowledged_but_lost"] for t in d if t["sync"] == sync]
        lines.append(f"| Acknowledged events lost in 5 crashes, {'sync' if sync else 'async'} | {lost} |")
    for r in c:
        lines.append(f"| Duplicates {100 * r['duplicate_rate']:.0f}%: numbers wrong with / without dedup (of {r['with_dedup']['numbers_checked']}) | {r['with_dedup']['numbers_that_differ']} / {r['without_dedup']['numbers_that_differ']} |")
    lines.append(f"| Backpressure: requests refused with 429, then lost | {p['refused_with_429']} of {p['requests']}, {p['failed_requests']} |")
    lines.append(f"| Compaction speed | {b['compact_events_per_second']:,.0f} events/s |")
    lines.append(f"| Bytes per event: NDJSON / gzip / Parquet | {b['storage']['ndjson_bytes_per_event']:.0f} / {b['storage']['gzip_bytes_per_event']:.1f} / {b['storage']['parquet_bytes_per_event']:.1f} |")
    (RESULTS / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    for step in (ingestion, durability, correctness, storage, summary):
        step()
