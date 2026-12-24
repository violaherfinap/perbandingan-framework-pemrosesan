from __future__ import annotations

import sys
from pathlib import Path

if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from common.config import TASK2_RESULTS
from common.queries import QUERY_ORDER

FRAMEWORKS = ["Pandas", "Dask", "Polars"]
FRAMEWORK_COLORS = {
    "Pandas": "#404040",
    "Dask": "#8C8C8C",
    "Polars": "#C8C8C8",
}
QUERY_LABELS_WRAP = {
    "Q1_full_scan": "Q1\nFull scan",
    "Q2_filter_aggregation": "Q2\nFilter + agregasi",
    "Q3_projection": "Q3\nProjeksi",
    "Q4_time_series": "Q4\nTime series",
    "Q5_top_n": "Q5\nTop-N",
}

plt.rcParams.update(
    {
        "font.family": "Times New Roman",
        "font.size": 10.5,
        "text.color": "black",
        "axes.labelcolor": "black",
        "axes.titlesize": 13,
        "axes.titleweight": "bold",
        "axes.labelsize": 11,
        "xtick.color": "black",
        "ytick.color": "black",
        "axes.edgecolor": "#000000",
        "axes.linewidth": 0.8,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "legend.frameon": False,
        "savefig.bbox": "tight",
        "savefig.dpi": 200,
    }
)


def style_axis(ax):
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.grid(axis="y", linestyle="--", linewidth=0.6, alpha=0.45)
    ax.set_axisbelow(True)


def save(fig, path):
    fig.savefig(path, dpi=200)
    plt.close(fig)


def chart_query_time(summary: pd.DataFrame, out_path):
    pivot = summary.pivot(index="query", columns="framework", values="median_s").loc[QUERY_ORDER, FRAMEWORKS]
    fig, ax = plt.subplots(figsize=(10.2, 5.2))
    x = np.arange(len(pivot.index))
    width = 0.8 / len(FRAMEWORKS)
    for i, group in enumerate(FRAMEWORKS):
        offset = (i - (len(FRAMEWORKS) - 1) / 2) * width
        vals = pivot[group].values
        bars = ax.bar(
            x + offset,
            vals,
            width * 0.92,
            label=group,
            color=FRAMEWORK_COLORS[group],
            edgecolor="black",
            linewidth=0.5,
        )
        for bar, val in zip(bars, vals):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                val * 1.12,
                f"{val:.2f}" if val >= 0.01 else f"{val:.3f}",
                ha="center",
                va="bottom",
                fontsize=7.6,
            )
    ax.set_xticks(x, [QUERY_LABELS_WRAP[q] for q in pivot.index])
    ax.set_ylabel("Waktu end-to-end median (detik, skala log)")
    ax.set_title("Waktu Pemrosesan End-to-End per Framework (Format Parquet)")
    ax.set_yscale("log")
    ax.set_ylim(pivot.values.min() * 0.5, pivot.values.max() * 4.5)
    ax.legend(ncol=len(FRAMEWORKS), loc="upper center", bbox_to_anchor=(0.5, 1.02), fontsize=9.5)
    style_axis(ax)
    save(fig, out_path)


def chart_speedup(summary: pd.DataFrame, out_path):
    pivot = summary.pivot(index="query", columns="framework", values="speedup_vs_pandas").loc[QUERY_ORDER, FRAMEWORKS]
    fig, ax = plt.subplots(figsize=(10.2, 5.0))
    x = np.arange(len(pivot.index))
    width = 0.8 / len(FRAMEWORKS)
    for i, group in enumerate(FRAMEWORKS):
        offset = (i - (len(FRAMEWORKS) - 1) / 2) * width
        vals = pivot[group].values
        bars = ax.bar(
            x + offset,
            vals,
            width * 0.92,
            label=group,
            color=FRAMEWORK_COLORS[group],
            edgecolor="black",
            linewidth=0.5,
        )
        for bar, val in zip(bars, vals):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                val * 1.1,
                f"{val:.2f}x",
                ha="center",
                va="bottom",
                fontsize=7.6,
            )
    ax.axhline(1.0, color="#333333", linestyle="--", linewidth=1, label="Baseline (1x)")
    ax.set_xticks(x, [QUERY_LABELS_WRAP[q] for q in pivot.index])
    ax.set_ylabel("Speedup terhadap Pandas (kali, skala log)")
    ax.set_title("Speedup Framework Relatif terhadap Pandas")
    ax.set_yscale("log")
    ax.set_ylim(0.3, max(1.0, pivot.values.max() * 4.0))
    handles, labels = ax.get_legend_handles_labels()
    dedup = dict(zip(labels, handles))
    ax.legend(dedup.values(), dedup.keys(), ncol=len(FRAMEWORKS) + 1, loc="upper center", bbox_to_anchor=(0.5, 1.03), fontsize=8.8)
    style_axis(ax)
    save(fig, out_path)


def main() -> None:
    summary = pd.read_csv(TASK2_RESULTS / "query_summary.csv")
    chart_query_time(summary, TASK2_RESULTS / "fig_waktu_query.png")
    chart_speedup(summary, TASK2_RESULTS / "fig_speedup_query.png")
    print("Grafik Tugas 2 tersimpan di", TASK2_RESULTS)


if __name__ == "__main__":
    main()
