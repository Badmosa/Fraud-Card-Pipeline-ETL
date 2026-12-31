import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

# Draw the README charts from the finished tables and the saved run history.
#   python -m src.charts                          all charts
#   python -m src.charts rows_per_layer daily_volume   just the ones named
import argparse
import json
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
from pyspark.sql import functions as F

from src import benchmark, config, gold

BLUE, ORANGE, GREEN, RED = "#257de0", "#f47230", "#008a17", "#dc3c3d"
NAVY, INK, MUTED, GRID = "#1B2A49", "#191919", "#666666", "#E3E6EB"
PALE_BLUE = "#b6d5f8"
CHARTS = config.ROOT / "charts"

plt.rcParams.update({
    "font.family": ["Segoe UI", "DejaVu Sans"], "font.size": 11, "text.color": INK, "axes.labelcolor": MUTED,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.edgecolor": GRID, "axes.spines.top": False,
    "axes.spines.right": False, "axes.spines.left": False, "xtick.major.size": 0, "ytick.major.size": 0,
    "axes.grid": False, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
})


def titled(fig, title, subtitle):
    """Title and subtitle at a fixed distance from the top edge, whatever the figure size."""
    height = fig.get_figheight()
    fig.text(0.02, 1 - 0.32 / height, title, fontsize=16, fontweight="bold", color=NAVY, va="center")
    fig.text(0.02, 1 - 0.66 / height, subtitle, fontsize=11, color=MUTED, va="center")


def save(fig, name):
    CHARTS.mkdir(exist_ok=True)
    fig.savefig(CHARTS / f"{name}.png", dpi=150, facecolor="white")
    plt.close(fig)
    print(f"charts/{name}.png")


def run_history():
    with open(config.Paths().output / "logs" / "runs.jsonl", encoding="utf-8") as history:
        return [json.loads(line) for line in history]


def rows_per_layer(spark, paths):
    tables = run_history()[-1]["tables"]
    names = ["bronze", "silver", "silver_rejects", *gold.TABLES]
    values = [tables[n] for n in names]
    labels = ["Bronze", "Silver", "Silver rejects"] + [f"Gold: {t}" for t in gold.TABLES]
    fig, ax = plt.subplots(figsize=(10, 5))
    fig.subplots_adjust(left=0.22, right=0.9, top=0.8, bottom=0.05)
    ax.barh(labels, values, color=[NAVY, BLUE, RED] + [ORANGE] * 4, height=0.58)
    for i, v in enumerate(values):
        ax.text(v + max(values) * 0.01, i, f"{v:,}", va="center", color=INK)
    ax.invert_yaxis()
    ax.set_xticks([])
    ax.spines["bottom"].set_visible(False)
    ax.tick_params(axis="y", labelsize=11, labelcolor=INK)
    lost = values[0] - values[1] - values[2]
    gold_rows = sum(values[3:])
    titled(fig, "Rows per layer" if lost else "Every bronze row is accounted for in silver",
           f"{values[1]:,} kept + {values[2]:,} rejected = {values[0]:,} in bronze. "
           f"Gold condenses them into {gold_rows:,} summary rows.")
    save(fig, "rows_per_layer")


def daily_volume(spark, paths):
    rows = (spark.read.parquet(str(paths.gold("daily_summary")))
            .select("txn_date", "transactions", "fraud_count").orderBy("txn_date").collect())
    days = [r.txn_date for r in rows]
    volume = [r.transactions for r in rows]
    fraud = [r.fraud_count for r in rows]
    window = 28

    def rolling(numerator, denominator):
        return [sum(numerator[i - window + 1:i + 1]) / sum(denominator[i - window + 1:i + 1])
                for i in range(window - 1, len(rows))]

    volume_avg, rate_avg = rolling(volume, [1] * len(rows)), [100 * r for r in rolling(fraud, volume)]
    fig, (top, low) = plt.subplots(2, 1, figsize=(10, 6.6), sharex=True, height_ratios=[1.2, 1])
    fig.subplots_adjust(left=0.07, right=0.97, top=0.81, bottom=0.07, hspace=0.32)
    for ax, daily, average, color, pale, heading in [
        (top, volume, volume_avg, BLUE, PALE_BLUE, "Transactions per day"),
        (low, [100 * f / v for f, v in zip(fraud, volume)], rate_avg, ORANGE, "#fbd3bd", "Fraud rate per day, %"),
    ]:
        ax.plot(days, daily, color=pale, lw=1, label="Daily")
        ax.plot(days[window - 1:], average, color=color, lw=2.2, label=f"{window}-day average")
        ax.set_title(heading, loc="left", fontsize=11.5, fontweight="bold", color=INK, pad=8)
        ax.legend(loc="lower right", bbox_to_anchor=(1, 1), ncols=2, frameon=False, fontsize=10, borderaxespad=0.1)
        ax.set_ylim(0)
        ax.grid(axis="y")
    top.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    low.xaxis.set_major_locator(mdates.MonthLocator(bymonth=(1, 4, 7, 10)))
    low.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
    low.set_xlim(days[0], days[-1])
    low.tick_params(axis="x", pad=8)

    def december(year):
        picked = [i for i, d in enumerate(days) if (d.year, d.month) == (year, 12)]
        v, f = sum(volume[i] for i in picked), sum(fraud[i] for i in picked)
        return v / len(picked), 100 * f / v
    everyday = 100 * sum(fraud) / sum(volume)
    (v19, r19), (v20, r20) = december(2019), december(2020)
    titled(fig, "December is by far the busiest month, with a below-average fraud rate"
           if max(r19, r20) < everyday else "Daily transactions and fraud rate",
           f"December averages {v19:,.0f} (2019) and {v20:,.0f} (2020) transactions a day; its fraud rate is "
           f"{r19:.2f}% and {r20:.2f}%, against {everyday:.2f}% overall.")
    save(fig, "daily_volume")


def bars_with_runs(ax, labels, runs, colors, heading):
    medians = [statistics.median(r) for r in runs]
    top = max(max(r) for r in runs)
    ax.barh(labels, medians, color=colors, height=0.5)
    for i, (m, r) in enumerate(zip(medians, runs)):
        ax.plot(r, [i] * len(r), "o", color="white", mec=INK, mew=1.2, ms=6, zorder=3, clip_on=False)
        ax.text(max(r) + top * 0.03, i, f"{m:,.1f} s" if m >= 10 else f"{m:.2f} s", va="center", fontweight="bold")
    ax.invert_yaxis()
    ax.set_xlim(0, top * 1.18)
    ax.set_xticks([])
    ax.spines["bottom"].set_visible(False)
    ax.tick_params(axis="y", labelcolor=INK)
    ax.set_title(heading, loc="left", fontsize=11.5, fontweight="bold", color=INK, pad=8)


def benchmark_comparison(spark, paths):
    timings = {k: [sum(r.values()) for r in v] for k, v in benchmark.read_timings().items()}
    fig, axes = plt.subplots(3, 1, figsize=(10, 6.8))
    fig.subplots_adjust(left=0.24, right=0.97, top=0.81, bottom=0.07, hspace=0.6)
    load = [timings[benchmark.FULL], timings[benchmark.INCREMENTAL]]
    bars_with_runs(axes[0], [benchmark.FULL, benchmark.INCREMENTAL], load, [NAVY, BLUE], "Loading, checks included")
    for ax, question in zip(axes[1:], ("One day", "All days")):
        layouts = ["Unpartitioned", "Partitioned by date"]
        bars_with_runs(ax, layouts, [timings[f"{question}, {x}"] for x in layouts], [NAVY, BLUE],
                       f"Query on {question.lower()} of silver, opening the table included")
    middle = {k: statistics.median(v) for k, v in timings.items()}
    ratio = middle[benchmark.FULL] / middle[benchmark.INCREMENTAL]

    def verdict(question):
        a, b = middle[f"{question}, Partitioned by date"], middle[f"{question}, Unpartitioned"]
        return f"{max(a, b) / min(a, b):.1f}x {'faster' if a < b else 'slower'}"
    titled(fig, f"Loading one new day is {ratio:.1f}x faster than reloading everything",
           f"Partitioning by date made the one-day query {verdict('One day')} and the all-days query "
           f"{verdict('All days')}. Bars are medians, dots are the three runs.")
    save(fig, "benchmark_comparison")


def dq_results(spark, paths):
    runs = [r["run_id"] for r in run_history() if r["layer"] == "all" and not any(r.get("dates", []))][-2:]
    rows = (spark.read.parquet(str(paths.dq_results)).where(F.col("run_id").isin(runs))
            .orderBy("checked_at").collect())
    status = {(r.run_id, r.layer, r.check_name): r.status for r in rows}
    checks = list(dict.fromkeys((r.layer, r.check_name) for r in rows))
    passed = sum(s == "PASS" for s in status.values())
    fig, ax = plt.subplots(figsize=(10, 0.4 * len(checks) + 1.9))
    fig.subplots_adjust(left=0.02, right=0.98, top=1 - 1.35 / fig.get_figheight(), bottom=0.03)
    ax.set(xlim=(0, 10), ylim=(len(checks) - 0.5, -0.5))
    ax.axis("off")
    for x, text in [(0.1, "Layer"), (1.4, "Check")]:
        ax.text(x, -0.85, text, fontweight="bold", color=MUTED, va="center")
    columns = [(7.3, "First run"), (9.1, "Second run")][:len(runs)]
    for x, text in columns:
        ax.text(x, -0.85, text, fontweight="bold", color=MUTED, ha="center", va="center")
    for i, (layer, name) in enumerate(checks):
        if i == 0 or checks[i - 1][0] != layer:
            ax.axhline(i - 0.5, color=GRID, lw=1)
            ax.text(0.1, i, layer.capitalize(), fontweight="bold", color=NAVY, va="center")
        ax.text(1.4, i, name, va="center")
        for (x, _), run in zip(columns, runs):
            good = status[run, layer, name] == "PASS"
            ax.plot(x - 0.32, i, "o", ms=11, color=GREEN if good else RED)
            ax.text(x - 0.1, i, "Pass" if good else "FAIL", va="center")
    failed = len(status) - passed
    titled(fig, f"All {len(checks)} data quality checks passed on both runs" if not failed else f"{failed} checks failed",
           f"{passed} of {len(status)} results passed. A single failure would stop the pipeline before the next layer.")
    save(fig, "dq_results")


def fraud_by_category(spark, paths):
    rows = (spark.read.parquet(str(paths.gold("category_summary")))
            .select("category", "transactions", "fraud_count", "fraud_rate_pct").orderBy(F.desc("fraud_rate_pct")).collect())
    overall = 100 * sum(r.fraud_count for r in rows) / sum(r.transactions for r in rows)
    rates = [r.fraud_rate_pct for r in rows]
    above = [r for r in rows if r.fraud_rate_pct > overall]
    fig, ax = plt.subplots(figsize=(10, 6))
    fig.subplots_adjust(left=0.16, right=0.95, top=0.83, bottom=0.04)
    ax.barh([r.category for r in rows], rates, height=0.62, color=[ORANGE if r in above else PALE_BLUE for r in rows])
    for i, v in enumerate(rates):
        ax.text(v + max(rates) * 0.01, i, f"{v:.2f}%", va="center")
    ax.axvline(overall, color=MUTED, lw=1, ls=(0, (4, 3)))
    ax.text(overall + max(rates) * 0.01, len(rows) - 0.35, f"All transactions: {overall:.2f}%", color=MUTED, va="center")
    ax.set_ylim(len(rows) - 0.1, -0.6)
    ax.set_xticks([])
    ax.spines["bottom"].set_visible(False)
    ax.tick_params(axis="y", labelcolor=INK)
    share = 100 * sum(r.fraud_count for r in above) / sum(r.fraud_count for r in rows)
    titled(fig, f"{len(above)} of {len(rows)} categories sit above the overall fraud rate",
           f"Together they hold {share:.0f}% of all fraud transactions. Source: gold category_summary.")
    save(fig, "fraud_by_category")


ALL_CHARTS = {f.__name__: f for f in
              (rows_per_layer, daily_volume, benchmark_comparison, dq_results, fraud_by_category)}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Draw the README charts.")
    parser.add_argument("names", nargs="*", choices=[*ALL_CHARTS, []], help="charts to draw (default: all)")
    session = config.get_spark("charts")
    for chart in parser.parse_args().names or ALL_CHARTS:
        ALL_CHARTS[chart](session, config.Paths())
    session.stop()
