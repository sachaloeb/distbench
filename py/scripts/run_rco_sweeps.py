#!/usr/bin/env python3
"""Run RCO sweep configs and collect results into CSV.

Reads YAML configs from configs/rco_sweeps/, runs each R times, and writes
summary CSV to results/rco_sweeps/vs_n.csv.

Usage:  python scripts/run_rco_sweeps.py [--runs 3] [--timeout 30]
"""

import argparse
import contextlib
import csv
import os
import re
import subprocess
import sys
from collections import Counter  # noqa: F401 - needed to eval reports
from pathlib import Path

PY_DIR = Path(__file__).resolve().parent.parent
CONFIGS_DIR = PY_DIR / "configs" / "rco_sweeps"
RESULTS_DIR = PY_DIR / "results" / "rco_sweeps"
DISTBENCH = PY_DIR / ".venv" / ("Scripts" if sys.platform == "win32" else "bin") / "distbench"
ALGO = "Reliable_Causal_Broadcast.CausalBroadcast"


def run_config(config_path: Path, timeout: int) -> dict:
    """Run one config and return aggregated RCO metrics."""
    # Use path relative to PY_DIR without .resolve() (configs/ may be a symlink)
    try:
        rel_config = config_path.relative_to(PY_DIR)
    except ValueError:
        rel_config = config_path
    result = subprocess.run(
        [str(DISTBENCH), "-c", str(rel_config), "-a", ALGO, "-t", str(timeout), "-v"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        cwd=str(PY_DIR), timeout=timeout + 60,
    )
    output = result.stdout + result.stderr

    reports = {}
    for line in output.splitlines():
        m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
        if m:
            with contextlib.suppress(Exception):
                reports[m.group(1)] = eval(m.group(2))  # noqa: S307

    total_messages = 0
    rco_latencies = []
    brb_latencies = []
    rco_delivered_total = 0
    held_back_total = 0
    correct_count = 0

    for _node_id, report in reports.items():
        d = report.get("details", {})
        is_byz = d.get("byzantine") == "True"
        total_messages += int(d.get("messages_sent", "0"))

        if not is_byz:
            correct_count += 1
            rco_count = int(d.get("rco_delivered_count", "0"))
            rco_delivered_total += rco_count
            held_back_total += int(d.get("rco_held_back", "0"))

            rco_lat = float(d.get("rco_avg_latency_s", "0"))
            if rco_count > 0 and rco_lat > 0:
                rco_latencies.append(rco_lat)

            brb_count = int(d.get("delivered_count", "0"))
            brb_lat = float(d.get("avg_latency_s", "0"))
            if brb_count > 0 and brb_lat > 0:
                brb_latencies.append(brb_lat)

    return {
        "total_messages": total_messages,
        "rco_delivered": rco_delivered_total,
        "rco_avg_latency": sum(rco_latencies) / len(rco_latencies) if rco_latencies else 0.0,
        "brb_avg_latency": sum(brb_latencies) / len(brb_latencies) if brb_latencies else 0.0,
        "held_back": held_back_total,
        "correct_nodes": correct_count,
        "num_reports": len(reports),
    }


def parse_config_name(name: str) -> dict:
    """Extract parameters from config filename."""
    params = {}
    for part in name.replace(".yaml", "").split("_"):
        if part.startswith("N") and part[1:].isdigit():
            params["N"] = int(part[1:])
        elif part.startswith("f") and part[1:].isdigit():
            params["f"] = int(part[1:])
        elif part.startswith("k") and part[1:].isdigit():
            params["k"] = int(part[1:])
    return params


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()

    if not CONFIGS_DIR.exists():
        print(f"No configs dir: {CONFIGS_DIR}. Run gen_rco_sweep_configs.py first.")
        sys.exit(1)

    configs = sorted(CONFIGS_DIR.glob("sweep_*.yaml"))
    if not configs:
        print(f"No sweep configs in {CONFIGS_DIR}. Run gen_rco_sweep_configs.py first.")
        sys.exit(1)

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = RESULTS_DIR / "vs_n.csv"
    fields = [
        "N", "f", "k", "run",
        "total_messages", "rco_delivered", "rco_avg_latency",
        "brb_avg_latency", "held_back", "correct_nodes", "num_reports",
    ]

    with open(csv_path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for config_path in configs:
            params = parse_config_name(config_path.name)
            label = config_path.stem
            print(f"  {label} ({args.runs} runs)...", end=" ", flush=True)

            for run_idx in range(args.runs):
                try:
                    metrics = run_config(config_path, args.timeout)
                    if metrics["num_reports"] == 0:
                        sys.exit(f"{label} run {run_idx}: no reports; aborting")
                    row = {**params, "run": run_idx, **metrics}
                    w.writerow(row)
                    fh.flush()
                except subprocess.TimeoutExpired:
                    print(f"TIMEOUT(run{run_idx})", end=" ")
                except Exception as e:
                    print(f"ERR({e})", end=" ")

            print("done")

    print(f"\n-> {csv_path}")


if __name__ == "__main__":
    main()
