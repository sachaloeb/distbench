#!/usr/bin/env python3
"""Generate PDF plots from RCO sweep results.

Reads results/rco_sweeps/vs_n.csv and produces plots in figures_a2/:
  - rco_vs_n_latency.pdf   (RCO + BRB latency vs N)
  - rco_vs_n_messages.pdf   (total link messages vs N)

Usage:  python scripts/plot_rco.py
"""

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

RESULTS_DIR = Path(__file__).resolve().parent.parent / "results" / "rco_sweeps"
FIGURES_DIR = Path(__file__).resolve().parent.parent.parent / "figures_a2"

COLORS = {"rco": "#2176AE", "brb": "#F46036"}
MARKERS = {"rco": "o", "brb": "s"}


def setup_style():
    plt.rcParams.update({
        "figure.figsize": (5.5, 4),
        "font.size": 10,
        "axes.labelsize": 11,
        "axes.titlesize": 12,
        "legend.fontsize": 9,
        "lines.linewidth": 1.5,
        "lines.markersize": 6,
        "errorbar.capsize": 3,
        "figure.dpi": 150,
        "savefig.bbox": "tight",
        "savefig.pad_inches": 0.1,
    })


def plot_latency(df: pd.DataFrame, figures_dir: Path):
    fig, ax = plt.subplots()

    for metric, label, color, marker in [
        ("rco_avg_latency", "RCO (causal) latency", COLORS["rco"], MARKERS["rco"]),
        ("brb_avg_latency", "BRB (Bracha) latency", COLORS["brb"], MARKERS["brb"]),
    ]:
        grouped = df.groupby("N")[metric]
        means = grouped.mean()
        stds = grouped.std().fillna(0)
        ax.errorbar(
            means.index, means.values, yerr=stds.values,
            label=label, color=color, marker=marker, capsize=3,
        )

    ax.set_xlabel("Number of processes $N$")
    ax.set_ylabel("Latency [s]")
    ax.set_title("RCO delivery latency vs. number of processes")
    ax.legend()
    ax.grid(True, alpha=0.3)
    out = figures_dir / "rco_vs_n_latency.pdf"
    fig.savefig(out, format="pdf")
    plt.close(fig)
    print(f"  -> {out}")


def plot_messages(df: pd.DataFrame, figures_dir: Path):
    fig, ax = plt.subplots()

    grouped = df.groupby("N")["total_messages"]
    means = grouped.mean()
    stds = grouped.std().fillna(0)
    ax.errorbar(
        means.index, means.values, yerr=stds.values,
        label="Total link messages", color=COLORS["rco"], marker=MARKERS["rco"], capsize=3,
    )

    ax.set_xlabel("Number of processes $N$")
    ax.set_ylabel("Messages sent")
    ax.set_title("Message complexity vs. number of processes (RCO)")
    ax.legend()
    ax.grid(True, alpha=0.3)
    out = figures_dir / "rco_vs_n_messages.pdf"
    fig.savefig(out, format="pdf")
    plt.close(fig)
    print(f"  -> {out}")


def main():
    parser = argparse.ArgumentParser(description="Generate RCO plots from sweep results")
    parser.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    parser.add_argument("--figures-dir", type=Path, default=FIGURES_DIR)
    args = parser.parse_args()

    csv_path = args.results_dir / "vs_n.csv"
    if not csv_path.exists():
        print(f"SKIP: {csv_path} not found. Run run_rco_sweeps.py first.")
        return

    args.figures_dir.mkdir(parents=True, exist_ok=True)
    setup_style()

    df = pd.read_csv(csv_path)
    print("Generating RCO plots...")
    plot_latency(df, args.figures_dir)
    plot_messages(df, args.figures_dir)
    print("Done.")


if __name__ == "__main__":
    main()
