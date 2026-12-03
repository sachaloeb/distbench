#!/usr/bin/env python3
"""Run every scenario config R times and summarise the outcomes (Sec. 4 and Table tab:opt).

For each configs/dolev*.yaml and each run, saves the full log to
results/scenarios/<config>_run<i>.log and writes one row per run to
results/scenarios/scenarios.csv with:
  total messages sent, total bytes received, which correct nodes delivered,
  the delivered (sender, msg_id, content) triples, and whether FAKE was delivered.

Usage:  python scripts/run_scenarios.py [--runs 3] [--timeout 15] [--configs dolev dolev_optimized ...]
"""

import argparse
import csv
import os
import re
import statistics
import subprocess
import sys
from collections import Counter  # noqa: F401 - needed to eval reports
from pathlib import Path

PY_DIR = Path(__file__).resolve().parent.parent
DISTBENCH = PY_DIR / ".venv" / ("Scripts" if sys.platform == "win32" else "bin") / "distbench"
OUT_DIR = PY_DIR / "results" / "scenarios"


def run_once(config: str, timeout: int, log_path: Path) -> dict:
    result = subprocess.run(
        [str(DISTBENCH), "-c", f"configs/{config}.yaml", "-a", "dolev", "-t", str(timeout), "-v"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        cwd=str(PY_DIR), timeout=timeout + 60,
    )
    output = result.stdout + result.stderr
    log_path.write_text(output, encoding="utf-8")

    reports = {}
    for line in output.splitlines():
        m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
        if m:
            reports[m.group(1)] = eval(m.group(2))  # noqa: S307 - our own output

    msgs = bytes_rx = 0
    delivered_nodes, byz_nodes, contents = [], [], set()
    for node, rep in sorted(reports.items(), key=lambda kv: int(kv[0][4:])):
        d = rep["details"]
        msgs += int(d["messages_sent"])
        bytes_rx += int(rep.get("bytes_received", 0))
        if d["byzantine"] == "True":
            byz_nodes.append(node)
            continue
        triples = eval(d.get("delivered_contents", "[]"))  # noqa: S307
        if triples:
            delivered_nodes.append(f"{node}:{len(triples)}")
        contents |= {t[2] for t in triples}
    return {
        "reports": len(reports),
        "messages": msgs,
        "bytes_received": bytes_rx,
        "byzantine": " ".join(byz_nodes),
        "correct_delivered": len(delivered_nodes),
        "correct_total": len(reports) - len(byz_nodes),
        "deliveries": " ".join(delivered_nodes),
        "contents": " | ".join(sorted(contents)),
        "fake_delivered": any("FAKE" in c for c in contents),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=15)
    parser.add_argument("--configs", nargs="*", default=None)
    args = parser.parse_args()

    configs = args.configs or sorted(p.stem for p in (PY_DIR / "configs").glob("dolev*.yaml"))
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    fields = ["config", "run", "reports", "messages", "bytes_received", "byzantine",
              "correct_delivered", "correct_total", "deliveries", "contents", "fake_delivered"]

    summary = []
    with open(OUT_DIR / "scenarios.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fields)
        w.writeheader()
        for cfg in configs:
            msgs = []
            print(f"  {cfg} ({args.runs} runs)...", end=" ", flush=True)
            for i in range(args.runs):
                row = {"config": cfg, "run": i,
                       **run_once(cfg, args.timeout, OUT_DIR / f"{cfg}_run{i}.log")}
                w.writerow(row)
                fh.flush()
                msgs.append(row["messages"])
                summary.append(row)
            print(f"messages {msgs}")

    print(f"\n{'config':32s} {'msgs (mean)':>11s} {'bytes rx':>10s}  correct delivered   contents")
    for cfg in configs:
        rows = [r for r in summary if r["config"] == cfg]
        m = statistics.mean(r["messages"] for r in rows)
        b = statistics.mean(r["bytes_received"] for r in rows)
        deliv = sorted({f"{r['correct_delivered']}/{r['correct_total']}" for r in rows})
        cont = sorted({r["contents"] for r in rows})
        fake = " FAKE DELIVERED!" if any(r["fake_delivered"] for r in rows) else ""
        print(f"{cfg:32s} {m:11.1f} {b:10.0f}  {','.join(deliv):18s} {cont}{fake}")
    print(f"\n-> {OUT_DIR}")


if __name__ == "__main__":
    main()
