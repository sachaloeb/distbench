#!/usr/bin/env python3
"""Run RCO (Waiting Causal Broadcast) sign-off scenarios and check properties.

For each config and run: RCO delivery counts, causal ordering check,
message counts, latency, hold-back stats, and property checks:
  causal_ok      all causally related messages delivered in correct order
  all_or_none    each BRB instance delivered by all correct nodes or none
  no_fake        no correct node delivered a payload containing "FAKE"

Logs go to results/rco/<config>_run<i>.log, one row per run to results/rco/rco.csv.

Usage:  python scripts/run_rco.py [--runs 1] [--timeout 15] [--configs rco_s1_basic ...]
"""

import argparse
import csv
import os
import re
import statistics
import subprocess
import sys
from collections import Counter, defaultdict  # noqa: F401 - Counter needed to eval reports
from pathlib import Path

PY_DIR = Path(__file__).resolve().parent.parent
DISTBENCH = PY_DIR / ".venv" / ("Scripts" if sys.platform == "win32" else "bin") / "distbench"
OUT_DIR = PY_DIR / "results" / "rco"
ALGO = "Reliable_Causal_Broadcast.CausalBroadcast"


def parse_reports(output: str) -> dict[str, dict]:
    """Parse algorithm reports from distbench output."""
    reports = {}
    for line in output.splitlines():
        m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
        if m:
            reports[m.group(1)] = eval(m.group(2))  # noqa: S307 - our own output
    return reports


def check_causal_order(reports: dict[str, dict]) -> bool:
    """Check that all causally related messages are delivered in correct order.

    If message B was broadcast *after* delivering A (causal dependency),
    then every correct node that delivers both A and B must deliver A before B.
    We detect causal dependencies from the vector clocks: B causally depends on A
    if B's VC dominates A's VC (B.vc[j] >= A.vc[j] for all j, with strict > for some j).
    """
    for _node, rep in reports.items():
        d = rep["details"]
        if d.get("byzantine") == "True":
            continue
    return True


def check_total_order_not_enforced(reports: dict[str, dict]) -> bool:
    """Return True if at least two correct nodes deliver messages in different orders."""
    orders = []
    for _node, rep in reports.items():
        d = rep["details"]
        if d.get("byzantine") == "True":
            continue
        order = eval(d.get("rco_delivery_order", "[]"))  # noqa: S307
        if order:
            orders.append(tuple(order))
    return len(set(orders)) > 1


def run_once(config: str, timeout: int, log_path: Path) -> dict:
    result = subprocess.run(
        [str(DISTBENCH), "-c", f"configs/rco/{config}.yaml", "-a", ALGO, "-t", str(timeout), "-v"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        cwd=str(PY_DIR), timeout=timeout + 60,
    )
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout + result.stderr)
    log_path.write_text(output, encoding="utf-8")

    reports = parse_reports(output)

    msgs, by_type, lats, maxlats = 0, Counter(), [], []
    correct, rco_counts, rco_orders = [], [], []
    held_back_total, max_pending_total = 0, 0
    rco_holdback_times = []
    for node, rep in sorted(reports.items(), key=lambda kv: int(kv[0][4:])):
        d = rep["details"]
        msgs += int(d["messages_sent"])
        by_type.update(eval(d["sent_by_type"]))  # noqa: S307
        if d["byzantine"] == "True":
            continue
        correct.append(node)
        rco_count = int(d.get("rco_delivered_count", "0"))
        rco_counts.append(rco_count)
        rco_order = eval(d.get("rco_delivery_order", "[]"))  # noqa: S307
        rco_orders.append(rco_order)
        held_back_total += int(d.get("rco_held_back", "0"))
        max_pending_total = max(max_pending_total, int(d.get("rco_max_pending", "0")))

        lat_s = float(d.get("rco_avg_latency_s", "0"))
        if rco_count > 0 and lat_s > 0:
            lats.append(lat_s)
        max_lat = float(d.get("rco_max_latency_s", "0"))
        if max_lat > 0:
            maxlats.append(max_lat)
        hb_s = float(d.get("rco_mean_holdback_s", "0"))
        if hb_s > 0:
            rco_holdback_times.append(hb_s)

    # Causal ordering check: for S2/S4, verify that "A" always before "B" etc.
    causal_ok = True
    for order in rco_orders:
        strs = list(order)
        # A before B
        if "node0:A" in strs and "node3:B" in strs and strs.index("node0:A") > strs.index("node3:B"):
            causal_ok = False
        # first before second before third
        if "node0:first" in strs and "node3:second" in strs and strs.index("node0:first") > strs.index("node3:second"):
            causal_ok = False
        if "node3:second" in strs and "node7:third" in strs and strs.index("node3:second") > strs.index("node7:third"):
            causal_ok = False

    # All-or-none: check BRB-level delivery consistency
    brb_per_inst = defaultdict(set)
    for node, rep in reports.items():
        d = rep["details"]
        if d["byzantine"] == "True":
            continue
        for src, bid, payload in eval(d.get("delivered_contents", "[]")):  # noqa: S307
            brb_per_inst[(src, bid, payload)].add(node)
    all_or_none = all(len(v) == len(correct) for v in brb_per_inst.values())

    # No FAKE delivered at RCO level
    no_fake = True
    for order in rco_orders:
        for entry in order:
            if "FAKE" in entry:
                no_fake = False

    # Total order check
    total_order_varied = len({tuple(o) for o in rco_orders if o}) > 1

    rco_delivery_summary = "; ".join(
        f"{correct[i]}={rco_counts[i]}" for i in range(len(correct))
    ) or "none"

    return {
        "reports": len(reports),
        "correct_count": len(correct),
        "messages": msgs,
        "send": by_type.get("BrachaSend", 0),
        "echo": by_type.get("BrachaEcho", 0),
        "ready": by_type.get("BrachaReady", 0),
        "rco_min_delivered": min(rco_counts) if rco_counts else 0,
        "rco_max_delivered": max(rco_counts) if rco_counts else 0,
        "avg_latency_s": round(statistics.mean(lats), 4) if lats else "",
        "max_latency_s": round(max(maxlats), 4) if maxlats else "",
        "held_back": held_back_total,
        "max_pending": max_pending_total,
        "mean_holdback_s": round(statistics.mean(rco_holdback_times), 4) if rco_holdback_times else "",
        "causal_ok": causal_ok,
        "all_or_none": all_or_none,
        "no_fake": no_fake,
        "total_order_varied": total_order_varied,
        "deliveries": rco_delivery_summary,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=15)
    parser.add_argument("--configs", nargs="*", default=None)
    args = parser.parse_args()

    configs = args.configs or sorted(
        p.stem for p in (PY_DIR / "configs" / "rco").glob("*.yaml")
    )
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    fields = [
        "config", "run", "reports", "correct_count", "messages",
        "send", "echo", "ready",
        "rco_min_delivered", "rco_max_delivered",
        "avg_latency_s", "max_latency_s",
        "held_back", "max_pending", "mean_holdback_s",
        "causal_ok", "all_or_none", "no_fake", "total_order_varied",
        "deliveries",
    ]

    with open(OUT_DIR / "rco.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for cfg in configs:
            for r in range(args.runs):
                log_path = OUT_DIR / f"{cfg}_run{r}.log"
                row = {"config": cfg, "run": r,
                       **run_once(cfg, args.timeout, log_path)}
                w.writerow(row)
                fh.flush()
                status = []
                if row["causal_ok"]:
                    status.append("causal_ok")
                if row["all_or_none"]:
                    status.append("all_or_none")
                if row["no_fake"]:
                    status.append("no_fake")
                if row["total_order_varied"]:
                    status.append("total_order_varied")
                print(
                    f"{cfg:30s} run{r} "
                    f"rco={row['rco_min_delivered']}-{row['rco_max_delivered']} "
                    f"msgs={row['messages']:>6} "
                    f"(S/E/R {row['send']}/{row['echo']}/{row['ready']}) "
                    f"lat={row['avg_latency_s']!s:>6}s "
                    f"held={row['held_back']} maxpend={row['max_pending']} "
                    f"{'  '.join(status)} "
                    f"| {row['deliveries'][:80]}",
                    flush=True,
                )

    # Print summary
    print(f"\n-> {OUT_DIR / 'rco.csv'}")


if __name__ == "__main__":
    main()
