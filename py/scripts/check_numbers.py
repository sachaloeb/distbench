#!/usr/bin/env python3
"""Independent check of the Sec. 5 numbers and Table 2 against the sweep CSVs.

Reads results/sweeps/{vs_n,vs_byz,vs_conn}.csv (written by run_sweeps.py) and prints:
  1. Table 2 as found in the data: N, f, k, b values, variants, runs per config.
  2. Per sweep point: mean/sd of total_messages and avg_latency for base and
     optimized, the optimized/base message ratio, and the delivery ratio.
  3. Warnings for runs with missing node reports or incomplete delivery.

Latency definition (see run_sweeps.run_config): per run, the mean of the
per-node avg_latency_s over CORRECT nodes with avg_latency_s > 0. That drops
the source (latency 0 by construction, since it delivers at broadcast time)
and every node that never delivered (reports 0.0). Byzantine nodes are dropped
too. A run where some correct nodes do not deliver therefore reports the
latency of the nodes that did, so read latency together with delivery_ratio.

Usage:  python scripts/check_numbers.py [--results-dir results/sweeps]
"""

import argparse
import sys
from pathlib import Path

import pandas as pd

RESULTS_DIR = Path(__file__).resolve().parent.parent / "results" / "sweeps"
SWEEP_PARAM = {"vs_n": "N", "vs_byz": "b", "vs_conn": "k"}


def load(results_dir: Path) -> dict[str, pd.DataFrame]:
    data = {}
    for family in SWEEP_PARAM:
        path = results_dir / f"{family}.csv"
        if not path.exists():
            print(f"!! missing {path}", file=sys.stderr)
            continue
        df = pd.read_csv(path)
        # Correct nodes = N - b. delivered counts one message per correct node.
        df["expected_correct"] = df["N"] - df["b"]
        df["delivery_ratio"] = df["total_delivered"] / df["expected_correct"]
        data[family] = df
    return data


def table2(data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    rows = []
    for family, df in data.items():
        runs = df.groupby(["variant", "N", "f", "k", "b"]).size()
        rows.append({
            "sweep": family,
            "N": sorted(df["N"].unique().tolist()),
            "f": sorted(df["f"].unique().tolist()),
            "k": sorted(df["k"].unique().tolist()),
            "b": sorted(df["b"].unique().tolist()),
            "variants": sorted(df["variant"].unique().tolist()),
            "runs_per_config": sorted(runs.unique().tolist()),
        })
    return pd.DataFrame(rows)


def summarise(df: pd.DataFrame, param: str) -> pd.DataFrame:
    g = df.groupby([param, "variant"])
    s = g.agg(
        runs=("run", "size"),
        msgs_mean=("total_messages", "mean"),
        msgs_sd=("total_messages", "std"),
        lat_mean=("avg_latency", "mean"),
        lat_sd=("avg_latency", "std"),
        delivery_ratio=("delivery_ratio", "mean"),
    ).reset_index()
    wide = s.pivot(index=param, columns="variant")
    wide.columns = [f"{a}_{b}" for a, b in wide.columns]
    if {"msgs_mean_base", "msgs_mean_optimized"} <= set(wide.columns):
        wide["opt/base msgs"] = wide["msgs_mean_optimized"] / wide["msgs_mean_base"]
        wide["msgs saved %"] = 100 * (1 - wide["opt/base msgs"])
    if {"lat_mean_base", "lat_mean_optimized"} <= set(wide.columns):
        wide["opt/base lat"] = wide["lat_mean_optimized"] / wide["lat_mean_base"]
    return wide.reset_index()


def anomalies(family: str, df: pd.DataFrame) -> list[str]:
    out = []
    bad_reports = df[df["num_reports"] != df["N"]]
    for _, r in bad_reports.iterrows():
        out.append(f"{family}: {r['variant']} N={r['N']} k={r['k']} b={r['b']} run={r['run']}: "
                   f"{r['num_reports']}/{r['N']} node reports")
    bad_corr = df[df["correct_nodes"] != df["expected_correct"]]
    for _, r in bad_corr.iterrows():
        out.append(f"{family}: {r['variant']} N={r['N']} b={r['b']} run={r['run']}: "
                   f"correct_nodes={r['correct_nodes']} expected {r['expected_correct']}")
    partial = df[df["delivery_ratio"] < 1]
    for _, r in partial.iterrows():
        out.append(f"{family}: {r['variant']} N={r['N']} k={r['k']} b={r['b']} run={r['run']}: "
                   f"delivered {r['total_delivered']}/{r['expected_correct']}")
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    args = parser.parse_args()

    data = load(args.results_dir)
    if not data:
        sys.exit(f"No sweep CSVs in {args.results_dir}")

    def show(d: pd.DataFrame) -> str:
        return d.to_string(index=False, float_format=lambda x: f"{x:.3f}")

    print("== Table 2 as found in the CSVs (timeout is not recorded; run_sweeps default 30 s)")
    print(show(table2(data)))

    for family, df in data.items():
        print(f"\n== {family}: per {SWEEP_PARAM[family]}")
        print(show(summarise(df, SWEEP_PARAM[family])))

    problems = [p for family, df in data.items() for p in anomalies(family, df)]
    print(f"\n== Anomalies: {len(problems)}")
    for p in problems:
        print("  " + p)


if __name__ == "__main__":
    main()
