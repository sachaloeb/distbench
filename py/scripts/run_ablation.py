#!/usr/bin/env python3
"""MD.1-MD.5 ablation: run one topology with each modification switched off in turn.

Variants: all-off (base Dolev), all-on (optimized), and "no MDx" for x = 1..5
(the other four on). Writes results/ablation/ablation.csv and prints mean messages.

Note: the md flags are set explicitly with optimized=False. Setting
optimized=True together with mdX=False would NOT disable mdX, because
_init_md_flags turns all five on whenever none of them is True.
"""

import argparse
import csv
import statistics
import subprocess
from pathlib import Path

import yaml

from gen_configs import make_config
from run_sweeps import PY_DIR, run_config

MDS = ["md1", "md2", "md3", "md4", "md5"]


def variants() -> dict[str, dict[str, bool]]:
    v = {"all_off": {m: False for m in MDS}, "all_on": {m: True for m in MDS}}
    for off in MDS:
        v[f"no_{off}"] = {m: (m != off) for m in MDS}
    return v


def main() -> None:
    parser = argparse.ArgumentParser(description="MD.1-MD.5 ablation")
    parser.add_argument("--n", type=int, default=20)
    parser.add_argument("--k", type=int, default=3)
    parser.add_argument("--f", type=int, default=1)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=30)
    args = parser.parse_args()

    cfg_dir = PY_DIR / "configs" / "ablation"
    out_dir = PY_DIR / "results" / "ablation"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    csv_path = out_dir / "ablation.csv"
    fields = ["variant", "run", "total_messages", "total_delivered",
              "correct_nodes", "avg_latency"]
    summary = {}

    with open(csv_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()

        for name, flags in variants().items():
            cfg = make_config(args.n, args.f, args.k, b=0, optimized=False)
            for node in cfg.values():
                node.update(flags)
            path = cfg_dir / f"ablation_{name}_N{args.n}_f{args.f}_k{args.k}.yaml"
            with open(path, "w") as fh_cfg:
                yaml.dump(cfg, fh_cfg, default_flow_style=False, sort_keys=False)

            msgs, ok, failed = [], 0, 0
            print(f"  {name} ({args.runs} runs)...", end=" ", flush=True)
            for run_idx in range(args.runs):
                try:
                    m = run_config(path, timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    print(f"TIMEOUT (run {run_idx})", end=" ")
                    failed += 1
                    continue
                if m["num_reports"] != args.n:
                    # A crashed run would silently count as "fewer messages".
                    print(f"[run {run_idx}: {m['num_reports']}/{args.n} reports, skipped]", end=" ")
                    failed += 1
                    continue
                writer.writerow({"variant": name, "run": run_idx, **m})
                msgs.append(m["total_messages"])
                # Every correct node should deliver exactly once.
                if m["total_delivered"] == m["correct_nodes"]:
                    ok += 1
                else:
                    print(f"[run {run_idx}: only {m['total_delivered']}/"
                          f"{m['correct_nodes']} delivered]", end=" ")
            summary[name] = (msgs, ok, failed)
            print("done")

    base = statistics.mean(summary["all_on"][0]) if summary["all_on"][0] else float("nan")
    sum_path = out_dir / "ablation_summary.csv"
    with open(sum_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["variant", "runs", "mean_msgs", "sd_msgs", "min", "max",
                    "vs_all_on_pct", "runs_all_delivered", "failed_runs"])
        print(f"\n{'variant':8s} {'n':>2s} {'mean':>8s} {'sd':>6s} {'vs all_on':>10s}  "
              f"{'all deliv':>9s}  runs")
        for name, (msgs, ok, failed) in summary.items():
            mean = statistics.mean(msgs) if msgs else float("nan")
            sd = statistics.stdev(msgs) if len(msgs) > 1 else 0.0
            pct = 100 * (mean - base) / base
            w.writerow([name, len(msgs), f"{mean:.1f}", f"{sd:.1f}",
                        min(msgs, default=""), max(msgs, default=""),
                        f"{pct:+.1f}", ok, failed])
            print(f"{name:8s} {len(msgs):2d} {mean:8.1f} {sd:6.1f} {pct:+9.1f}%  "
                  f"{ok:>4d}/{len(msgs):<4d}  {msgs}")
    print(f"\n-> {csv_path}\n-> {sum_path}")


if __name__ == "__main__":
    main()
