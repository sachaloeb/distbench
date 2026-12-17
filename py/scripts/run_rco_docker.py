#!/usr/bin/env python3
"""Run RCO scenarios via Docker Compose (one container per node, network mode).

Generates a docker-compose.yaml, builds images, runs all RCO configs, and
collects reports from stdout.  Results go to results/rco_docker/.

Usage:
  python scripts/run_rco_docker.py [--configs rco_s1_basic ...] [--timeout 30]
  python scripts/run_rco_docker.py --build-only   # just build the image
"""

import argparse
import contextlib
import re
import subprocess
import sys
from collections import Counter  # noqa: F401 - needed to eval reports
from pathlib import Path

import yaml

PY_DIR = Path(__file__).resolve().parent.parent
OUT_DIR = PY_DIR / "results" / "rco_docker"
ALGO = "Reliable_Causal_Broadcast.CausalBroadcast"
IMAGE = "distbench-py:latest"
COMPOSE_FILE = PY_DIR / "docker-compose-rco.yaml"
PORT = 8000


def generate_compose(config_path: Path, timeout: int) -> Path:
    """Generate a docker-compose.yaml for one RCO config."""
    cfg = yaml.safe_load(config_path.read_text())
    cfg = {k: v for k, v in cfg.items() if not k.startswith("#") and not k.startswith("_")}
    nodes = list(cfg.keys())

    services = {}
    for node_id in nodes:
        services[node_id] = {
            "image": IMAGE,
            "hostname": node_id,
            "container_name": f"rco-{node_id}",
            "networks": ["rco-net"],
            "command": [
                "--config", "/config/config.yaml",
                "--algorithm", ALGO,
                "--mode", "network",
                "--id", node_id,
                "--format", "json",
                "--timeout", str(timeout),
                "--port-base", str(PORT),
                "--startup-delay", "3000",
                "-v",
            ],
            "volumes": [
                f"{config_path.resolve()}:/config/config.yaml:ro",
            ],
            "environment": [f"NODE_ID={node_id}", f"PORT={PORT}"],
        }

    compose = {
        "services": services,
        "networks": {"rco-net": {"driver": "bridge"}},
    }
    COMPOSE_FILE.write_text(yaml.dump(compose, default_flow_style=False, sort_keys=False))
    return COMPOSE_FILE


def run_compose(compose_file: Path, timeout: int) -> str:
    """Run docker-compose up and capture output."""
    result = subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "up", "--abort-on-container-exit"],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=timeout + 180,
    )
    # Clean up containers
    subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "down"],
        capture_output=True, timeout=30,
    )
    return result.stdout + result.stderr


def parse_reports(output: str) -> dict[str, dict]:
    """Parse algorithm reports from docker-compose output."""
    output = re.sub(r"\x1b\[[0-9;]*m", "", output)
    reports = {}
    for line in output.splitlines():
        m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
        if m:
            with contextlib.suppress(Exception):
                reports[m.group(1)] = eval(m.group(2))  # noqa: S307
    return reports


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--configs", nargs="*", default=None)
    parser.add_argument("--timeout", type=int, default=30)
    parser.add_argument("--build-only", action="store_true")
    args = parser.parse_args()

    # Build image first
    print("Building Docker image...")
    build_result = subprocess.run(
        ["docker", "build", "-t", IMAGE, "."],
        cwd=str(PY_DIR), capture_output=True, text=True,
    )
    if build_result.returncode != 0:
        print(f"Build failed:\n{build_result.stderr}", file=sys.stderr)
        sys.exit(1)
    print("Image built successfully.")

    if args.build_only:
        return

    configs = args.configs or sorted(
        p.stem for p in (PY_DIR / "configs" / "rco").glob("*.yaml")
    )
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    for cfg_name in configs:
        config_path = PY_DIR / "configs" / "rco" / f"{cfg_name}.yaml"
        if not config_path.exists():
            print(f"  SKIP: {config_path} not found")
            continue

        print(f"\n{'='*60}")
        print(f"Running {cfg_name} (timeout={args.timeout}s)")
        print(f"{'='*60}")

        compose_file = generate_compose(config_path, args.timeout)
        output = run_compose(compose_file, args.timeout)

        log_path = OUT_DIR / f"{cfg_name}.log"
        log_path.write_text(output, encoding="utf-8")

        reports = parse_reports(output)
        n_reports = len(reports)
        correct = [n for n, r in reports.items() if r.get("details", {}).get("byzantine") != "True"]
        rco_counts = []
        for node in correct:
            d = reports[node].get("details", {})
            rco_counts.append(int(d.get("rco_delivered_count", "0")))

        fake = any(
            "FAKE" in entry
            for node in correct
            for entry in eval(  # noqa: S307
                reports[node].get("details", {}).get("rco_delivery_order", "[]")
            )
        )

        print(f"  Reports: {n_reports}, Correct: {len(correct)}")
        if rco_counts:
            print(f"  RCO delivered: min={min(rco_counts)} max={max(rco_counts)}")
        print(f"  FAKE delivered: {fake}")
        print(f"  Log: {log_path}")

    # Clean up compose file
    if COMPOSE_FILE.exists():
        COMPOSE_FILE.unlink()

    print(f"\n-> Logs in {OUT_DIR}")


if __name__ == "__main__":
    main()
