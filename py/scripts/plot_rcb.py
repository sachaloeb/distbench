#!/usr/bin/env python3
"""Plot the Part B figures of the Assignment 2 report from results/rcb_sweep/vs_n.csv.

Writes to ../figures_a2/ (mean over the runs, error bars = 1 standard deviation;
latency = time until all nodes have delivered):
  brb_echoamp_{latency,messages}.pdf     base vs. Echo amplification
  brb_singlehop_{latency,messages}.pdf   base vs. Echo amplification vs. + Single-hop Send
  brb_mbd11_{latency,messages}.pdf       base vs. MBD.11
Also prints the means, so the numbers in the report can be checked.

Usage:  python scripts/plot_rcb.py
"""

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

PY_DIR = Path(__file__).resolve().parent.parent
CSV = PY_DIR / "results" / "rcb_sweep" / "vs_n.csv"
OUT = PY_DIR.parent / "figures_a2"

# A variant keeps its colour, marker and dash in every figure.
STYLE = {  # label, colour, marker, line style
    "base": ("Bracha (base)", "#257de0", "o", "-"),
    "echo_amp": ("Echo amplification", "#f47230", "s", "--"),
    "single_hop": ("Single-hop Send + Echo ampl.", "#00b894", "^", "-."),
    "mbd11": ("MBD.11", "#f2a600", "D", "--"),
}
FIGURES = {
    "echoamp": ("Echo amplification", ["base", "echo_amp"]),
    "singlehop": ("Single-hop Send", ["base", "echo_amp", "single_hop"]),
    "mbd11": ("MBD.11", ["base", "mbd11"]),
}
METRICS = {
    # time until the last node has delivered (one broadcast per run), as in Bonomi et al. 2021
    "latency": ("max_latency_s", "Latency until all delivered [s]", "latency"),
    "messages": ("messages", "Messages per broadcast", "message complexity"),
}


def plot(df: pd.DataFrame, variants: list[str], col: str, ylabel: str, title: str,
         path: Path) -> None:
    fig, ax = plt.subplots(figsize=(5, 3.7))
    for v in variants:
        label, color, marker, ls = STYLE[v]
        g = df[df["variant"] == v].groupby("n")[col]
        mean, std = g.mean(), g.std().fillna(0)
        ax.errorbar(mean.index, mean, yerr=std, fmt="none", ecolor=color, capsize=2.5,
                    elinewidth=1)
        ax.plot(mean.index, mean, label=label, color=color, marker=marker, linestyle=ls,
                linewidth=1.8, markersize=6.5, markeredgecolor="white", markeredgewidth=0.8)
    ax.set_xlabel("Number of nodes $N$")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.set_xticks(sorted(df["n"].unique()))
    ax.set_ylim(bottom=0)
    if col == "messages":
        ax.yaxis.set_major_formatter(matplotlib.ticker.StrMethodFormatter("{x:,.0f}"))
    ax.grid(True, axis="y", color="0.9", linewidth=0.8)
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, loc="upper left")
    fig.savefig(path)
    plt.close(fig)
    print(f"wrote {path}")


def main() -> None:
    plt.rcParams.update({"font.size": 11, "axes.titlesize": 12, "legend.fontsize": 10,
                         "savefig.bbox": "tight", "pdf.fonttype": 42})
    df = pd.read_csv(CSV)
    bad = df[~df["all_or_none"] | df["max_latency_s"].isna() | (df["reports"] != df["n"])]
    if len(bad):
        print(f"WARNING: {len(bad)} runs incomplete or not delivered everywhere:\n{bad}")
    OUT.mkdir(exist_ok=True)
    for name, (title, variants) in FIGURES.items():
        for metric, (col, ylabel, what) in METRICS.items():
            plot(df, variants, col, ylabel, f"{title}: {what}", OUT / f"brb_{name}_{metric}.pdf")
    for col in ("messages", "max_latency_s", "avg_latency_s"):
        print(f"\n{col}: mean (std)")
        g = df.groupby(["n", "variant"])[col]
        table = g.mean().round(3).astype(str) + " (" + g.std().round(3).astype(str) + ")"
        print(table.unstack()[list(STYLE)].to_string())
    print("\nruns per point:", sorted(df.groupby(["n", "variant"]).size().unique()))


if __name__ == "__main__":
    main()
