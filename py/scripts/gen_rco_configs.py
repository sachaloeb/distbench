#!/usr/bin/env python3
"""Generate configs/rco/*.yaml for RCO (Waiting Causal Broadcast) sign-off scenarios.

Topology: circulant graph on N nodes; node i connects to i±1 .. i±(k//2), plus
i+N/2 if k is odd (N even).  For N=10, k=3 this is the Assignment 1 graph.

Scenarios (S1-S8):
  S1  basic              Correct single-sender, all correct nodes deliver in causal order
  S2  causal_chain       Two-sender causal chain (node0 → node3), enforces causal delivery
  S3  concurrent         Two independent senders, total order NOT enforced
  S4  multi_sender       Three senders with causal dependencies
  S5  byz_vc_inflate     Byzantine node sends inflated VC
  S6  byz_vc_zero        Byzantine node sends zero VC (looks "early", delivered immediately)
  S7  byz_replay         Byzantine node replays same message 3x
  S8  byz_forge_collude  Two Byzantine nodes collude to forge a message from a correct node

Usage:  python scripts/gen_rco_configs.py
"""

from pathlib import Path

import yaml

OUT = Path(__file__).resolve().parent.parent / "configs" / "rco"


def neighbours(i: int, n: int, k: int) -> list[str]:
    nb = set()
    for d in range(1, k // 2 + 1):
        nb |= {(i + d) % n, (i - d) % n}
    if k % 2 == 1:
        nb.add((i + n // 2) % n)
    return [f"node{j}" for j in sorted(nb)]


def make(n=10, k=3, f=1, opts=None, nodes=None, delay_max=0.1) -> dict:
    """opts: flags for every node; nodes: {index: per-node overrides}."""
    base = {
        "f": f,
        "broadcaster": False,
        "messages": [],
        "delay_min": 0.0,
        "delay_max": delay_max,
        "echo_amplification": False,
        "single_hop_send": False,
        "mbd11": False,
        "dolev_optimized": False,
        "byzantine": False,
        "broadcast_interval": 0.2,
        "causal_messages": [],
    }
    base.update(opts or {})
    cfg = {}
    for i in range(n):
        node = dict(base)
        node.update((nodes or {}).get(i, {}))
        node["neighbours"] = neighbours(i, n, k)
        cfg[f"node{i}"] = node
    return cfg


def scenarios() -> dict[str, dict]:
    s = {}

    # S1: Basic single-sender RCO delivery
    s["rco_s1_basic"] = make(nodes={
        0: {"broadcaster": True, "messages": ["m0", "m1", "m2"]},
    })

    # S2: Causal chain — node0 broadcasts "A", node3 broadcasts "B" after delivering "A"
    # This uses the declarative causal_messages field.
    s["rco_s2_causal_chain"] = make(nodes={
        0: {"broadcaster": True, "messages": ["A"]},
        3: {"causal_messages": [
            {"after_source": "node0", "after_payload": "A", "broadcast": "B"},
        ]},
    })

    # S3: Concurrent senders — node0 and node5 broadcast independently (no causal relation)
    # Different correct nodes may deliver in different orders → total order NOT enforced
    s["rco_s3_concurrent"] = make(nodes={
        0: {"broadcaster": True, "messages": ["X"]},
        5: {"broadcaster": True, "messages": ["Y"]},
    })

    # S4: Multi-sender causal dependencies
    # node0 sends "first", node3 sends "second" after delivering "first",
    # node7 sends "third" after delivering "second"
    s["rco_s4_multi_sender"] = make(nodes={
        0: {"broadcaster": True, "messages": ["first"]},
        3: {"causal_messages": [
            {"after_source": "node0", "after_payload": "first", "broadcast": "second"},
        ]},
        7: {"causal_messages": [
            {"after_source": "node3", "after_payload": "second", "broadcast": "third"},
        ]},
    })

    # S5: Byzantine VC inflation — node9 sends a message with VC[0]=999
    # Correct nodes will hold it back (pending) since VC condition is never met
    s["rco_s5_byz_vc_inflate"] = make(nodes={
        0: {"broadcaster": True, "messages": ["correct_msg"]},
        9: {
            "byzantine": True, "byzantine_mode": "vc_inflate",
            "messages": ["inflated_vc_msg"],
        },
    })

    # S6: Byzantine VC zero — node9 sends with zero VC (delivered immediately by all)
    s["rco_s6_byz_vc_zero"] = make(nodes={
        0: {"broadcaster": True, "messages": ["correct_msg"]},
        9: {
            "byzantine": True, "byzantine_mode": "vc_zero",
            "messages": ["zero_vc_msg"],
        },
    })

    # S7: Byzantine replay — node9 replays the same message 3 times
    # BRB de-duplicates, so correct nodes deliver at most once
    s["rco_s7_byz_replay"] = make(nodes={
        0: {"broadcaster": True, "messages": ["correct_msg"]},
        9: {
            "byzantine": True, "byzantine_mode": "replay",
            "messages": ["replayed_msg"],
        },
    })

    # S8: Byzantine forge collusion — nodes 4 and 8 collude to forge a message
    # allegedly from node1; f=2, k=5 for 2f+1 connectivity
    # node1 also broadcasts a real message
    real = {"broadcaster": True, "messages": ["REAL from node1"]}
    forger = {
        "byzantine": True, "byzantine_mode": "forge",
        "byzantine_target": "node1", "byzantine_bid": 0,
        "byzantine_content": "FAKE",
    }
    s["rco_s8_byz_forge_collude"] = make(k=5, f=2, nodes={
        1: real, 4: forger, 8: forger,
    })

    return s


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name, cfg in scenarios().items():
        path = OUT / f"{name}.yaml"
        header = (
            f"# Generated by scripts/gen_rco_configs.py\n"
            f"# Run: distbench -c configs/rco/{name}.yaml "
            f"-a Reliable_Causal_Broadcast.CausalBroadcast -t 15 -v\n"
        )
        path.write_text(header + yaml.safe_dump(cfg, sort_keys=False, width=120))
        print(f"wrote {path.relative_to(OUT.parent.parent)}")


if __name__ == "__main__":
    main()
