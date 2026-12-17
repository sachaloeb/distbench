#!/usr/bin/env python3
"""Sweep N for the Bracha variants (Assignment 2, Part B) and write one CSV.

One correct source broadcasts one message; no Byzantine nodes.  All variants use
Dolev's own MD.1-MD.5 (dolev_optimized), because plain Dolev floods far too many
messages for the larger N.  Variants are interleaved within each repetition, so
slow drift of the machine affects all of them alike.

Output: results/rcb_sweep/vs_n.csv (one row per run), logs and configs next to it.
Finished rows are kept, so an interrupted sweep can be resumed; delete the CSV to
start over.

Usage:  python scripts/run_rcb_sweep.py [--runs 5] [--timeout 6] [--ns 6 8 10 ...]
"""

import argparse
import csv

import yaml
from gen_rcb_configs import make
from run_rcb import PY_DIR, run_once

OUT_DIR = PY_DIR / "results" / "rcb_sweep"
VARIANTS = {
    "base": {},
    "echo_amp": {"echo_amplification": True},
    "single_hop": {"echo_amplification": True, "single_hop_send": True},
    "mbd11": {"mbd11": True},
}
FIELDS = ["variant", "n", "f", "k", "run", "reports", "messages", "send", "echo", "ready",
          "avg_latency_s", "max_latency_s", "all_or_none", "fake_delivered", "deliveries"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--timeout", type=int, default=6)
    parser.add_argument("--ns", type=int, nargs="*", default=list(range(6, 25, 2)))
    parser.add_argument("--f", type=int, default=1)
    parser.add_argument("--k", type=int, default=3)
    args = parser.parse_args()
    if args.k % 2 and any(n % 2 for n in args.ns):
        parser.error("odd k needs even N (circulant graph with antipodal links)")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = OUT_DIR / "vs_n.csv"
    done = set()
    new_file = not csv_path.exists()
    if not new_file:
        with open(csv_path, newline="") as fh:
            done = {(r["variant"], int(r["n"]), int(r["f"]), int(r["k"]), int(r["run"]))
                    for r in csv.DictReader(fh)}
    with open(csv_path, "a", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        if new_file:
            w.writeheader()
        for run in range(args.runs):
            for n in args.ns:
                for variant, opts in VARIANTS.items():
                    if (variant, n, args.f, args.k, run) in done:
                        continue
                    name = f"{variant}_N{n}_f{args.f}_k{args.k}"
                    cfg = OUT_DIR / f"{name}.yaml"
                    cfg.write_text(yaml.safe_dump(make(
                        n=n, k=args.k, f=args.f, opts={**opts, "dolev_optimized": True},
                        nodes={0: {"broadcaster": True, "messages": ["m0 from node0"]}})))
                    row = run_once(name, args.timeout, OUT_DIR / f"{name}_run{run}.log", cfg)
                    w.writerow({"variant": variant, "n": n, "f": args.f, "k": args.k,
                                "run": run, **row})
                    fh.flush()
                    print(f"run{run} N={n:>2} {variant:10} msgs={row['messages']:>6} "
                          f"lat={row['avg_latency_s']}s {row['deliveries']}", flush=True)


if __name__ == "__main__":
    main()
