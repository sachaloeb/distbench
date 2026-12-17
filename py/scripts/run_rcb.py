#!/usr/bin/env python3
"""Run Bracha-over-Dolev scenarios (configs/rcb/*.yaml) and check BRB properties.

For each config and run: total link messages (by type), mean / max latency,
which correct nodes delivered what, and two checks:
  all-or-none  every broadcast instance is delivered by all correct nodes or by none
  no-fake      no correct node delivered a payload containing "FAKE"

Logs go to results/rcb/<config>_run<i>.log, one row per run to results/rcb/rcb.csv.

Usage:  python scripts/run_rcb.py [--runs 1] [--timeout 10] [--configs rcb_base rcb_echo_amp ...]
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
OUT_DIR = PY_DIR / "results" / "rcb"
ALGO = "Reliable_Causal_Broadcast.Bracha"


def run_once(config: str, timeout: int, log_path: Path,
             config_path: Path | None = None) -> dict:
    result = subprocess.run(
        [str(DISTBENCH), "-c", str(config_path or f"configs/rcb/{config}.yaml"), "-a", ALGO,
         "-t", str(timeout), "-v"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        cwd=str(PY_DIR), timeout=timeout + 60,
    )
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout + result.stderr)
    log_path.write_text(output, encoding="utf-8")

    reports = {}
    for line in output.splitlines():
        m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
        if m:
            reports[m.group(1)] = eval(m.group(2))  # noqa: S307 - our own output

    msgs, by_type, lats, maxlats = 0, Counter(), [], []
    correct, per_inst = [], defaultdict(set)
    for node, rep in reports.items():
        d = rep["details"]
        msgs += int(d["messages_sent"])
        by_type.update(eval(d["sent_by_type"]))  # noqa: S307
        if d["byzantine"] == "True":
            continue
        correct.append(node)
        for src, bid, payload in eval(d["delivered_contents"]):  # noqa: S307
            per_inst[(src, bid, payload)].add(node)
        if int(d["delivered_count"]):
            lats.append(float(d["avg_latency_s"]))
            maxlats.append(float(d["max_latency_s"]))

    insts = {(s, b) for s, b, _ in per_inst}
    all_or_none = all(len(v) == len(correct) for v in per_inst.values()) and all(
        len({p for s, b, p in per_inst if (s, b) == i}) == 1 for i in insts
    )
    summary = "; ".join(
        f"{s}:{b} '{p}' -> {len(v)}/{len(correct)}" for (s, b, p), v in sorted(per_inst.items())
    ) or f"nothing delivered (0/{len(correct)})"
    return {
        "reports": len(reports),
        "messages": msgs,
        "send": by_type.get("BrachaSend", 0),
        "echo": by_type.get("BrachaEcho", 0),
        "ready": by_type.get("BrachaReady", 0),
        "avg_latency_s": round(statistics.mean(lats), 4) if lats else "",
        "max_latency_s": round(max(maxlats), 4) if maxlats else "",
        "deliveries": summary,
        "all_or_none": all_or_none,
        "fake_delivered": any("FAKE" in p for _, _, p in per_inst),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=10)
    parser.add_argument("--configs", nargs="*", default=None)
    args = parser.parse_args()

    configs = args.configs or sorted(p.stem for p in (PY_DIR / "configs" / "rcb").glob("*.yaml"))
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    fields = ["config", "run", "reports", "messages", "send", "echo", "ready",
              "avg_latency_s", "max_latency_s", "all_or_none", "fake_delivered", "deliveries"]
    with open(OUT_DIR / "rcb.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for cfg in configs:
            for r in range(args.runs):
                row = {"config": cfg, "run": r,
                       **run_once(cfg, args.timeout, OUT_DIR / f"{cfg}_run{r}.log")}
                w.writerow(row)
                fh.flush()
                print(f"{cfg:28} run{r} msgs={row['messages']:>6} "
                      f"(S/E/R {row['send']}/{row['echo']}/{row['ready']}) "
                      f"lat={row['avg_latency_s']!s:>6}s all_or_none={row['all_or_none']} "
                      f"fake={row['fake_delivered']} | {row['deliveries']}", flush=True)


if __name__ == "__main__":
    main()
