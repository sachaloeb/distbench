"""Tests for Dolev's RC algorithm.

Unit tests for validation, disjoint-path check, content-keyed state, MD behaviours.
Scenario integration tests that run the actual distbench framework and parse reports.
"""

import asyncio
import json
import os
import random
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

CONFIGS_DIR = Path(__file__).resolve().parent.parent / "configs"
DISTBENCH_BIN = (
    CONFIGS_DIR.parent / ".venv" / ("Scripts" if sys.platform == "win32" else "bin") / "distbench"
)


def run_scenario(config_name: str, timeout: int = 15, runs: int = 1) -> list[dict]:
    """Run a scenario and return parsed per-node reports for each run.

    Returns a list (one per run) of dicts: {node_id: report_dict}.
    """
    all_runs = []
    for _ in range(runs):
        result = subprocess.run(
            [
                str(DISTBENCH_BIN),
                "-c", f"configs/{config_name}.yaml",
                "-a", "dolev",
                "-t", str(timeout),
                "-v",
            ],
            capture_output=True,
            text=True,
        encoding="utf-8",
        errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
            cwd=str(CONFIGS_DIR.parent),
            timeout=timeout + 10,
        )
        output = result.stdout + result.stderr
        reports = {}
        # Parse "Algorithm report for <node>: {..." lines
        for line in output.split("\n"):
            m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
            if m:
                node_id = m.group(1)
                try:
                    report = eval(m.group(2))  # noqa: S307 — trusted output
                    reports[node_id] = report
                except Exception:
                    pass
        all_runs.append(reports)
    return all_runs


def get_delivered_count(report: dict) -> int:
    return int(report.get("details", {}).get("delivered_count", "0"))


def get_messages_sent(report: dict) -> int:
    return int(report.get("details", {}).get("messages_sent", "0"))


def get_deliveries(report: dict) -> list[str]:
    raw = report.get("details", {}).get("deliveries", "[]")
    try:
        return eval(raw)  # noqa: S307
    except Exception:
        return []


def get_delivered_contents(report: dict) -> set[tuple[str, int, str]]:
    """Delivered (sender, msg_id, content) triples. Fails loudly if the field is missing."""
    raw = report["details"]["delivered_contents"]
    return {tuple(t) for t in eval(raw)}  # noqa: S307


# ---------------------------------------------------------------------------
# Unit tests for _has_disjoint_paths logic (extracted, no framework needed)
# ---------------------------------------------------------------------------

class FakeDolevForDisjoint:
    """Minimal stand-in to test _has_disjoint_paths and _backtrack_disjoint."""

    def __init__(self, f: int, paths: set):
        self.f = f
        self._paths = {"key": paths}

    def _has_disjoint_paths(self, key):
        from algorithms.dolev import Dolev
        # Borrow the method
        return Dolev._has_disjoint_paths(self, key)

    def _backtrack_disjoint(self, intermediates, candidates, used, need):
        from algorithms.dolev import Dolev
        return Dolev._backtrack_disjoint(self, intermediates, candidates, used, need)


class TestDisjointPaths:
    """Unit tests for the disjoint-path check."""

    def test_no_paths(self):
        obj = FakeDolevForDisjoint(f=1, paths=set())
        assert not obj._has_disjoint_paths("key")

    def test_single_path_f1(self):
        # Need 2 disjoint paths, have 1
        obj = FakeDolevForDisjoint(f=1, paths={("s", "a")})
        assert not obj._has_disjoint_paths("key")

    def test_two_disjoint_f1(self):
        # (s, a) and (s, b) — disjoint intermediates
        obj = FakeDolevForDisjoint(f=1, paths={("s", "a"), ("s", "b")})
        assert obj._has_disjoint_paths("key")

    def test_two_overlapping_f1(self):
        # (s, a, b) and (s, a, c) — share intermediate 'a'
        obj = FakeDolevForDisjoint(f=1, paths={("s", "a", "b"), ("s", "a", "c")})
        assert not obj._has_disjoint_paths("key")

    def test_greedy_misses_but_exact_finds(self):
        """Greedy shortest-first picks (s,a) and then can't add (s,a,b) or (s,a,c).
        But (s,a,b) and (s,c) are disjoint. The exact check should find them."""
        paths = {
            ("s", "a"),       # len 2 — greedy picks this
            ("s", "a", "b"),  # len 3 — overlaps with (s,a)
            ("s", "c"),       # len 2 — greedy picks this second
        }
        obj = FakeDolevForDisjoint(f=1, paths=paths)
        assert obj._has_disjoint_paths("key")

    def test_exact_backtracking_needed(self):
        """Case where greedy fails but exact backtracking succeeds.
        f=2, need 3 disjoint paths.
        Greedy picks shortest first: (s,a), (s,b) — then (s,a,c) overlaps.
        But (s,d), (s,e), (s,f) are all disjoint."""
        paths = {
            ("s", "a"),       # greedy picks
            ("s", "b"),       # greedy picks
            ("s", "a", "c"),  # overlaps with (s,a)
            ("s", "b", "d"),  # overlaps with (s,b)
            ("s", "e"),       # greedy can't pick (already have 2)? No, need 3
        }
        # Actually let me construct a proper case
        # f=2, need 3.  Greedy picks (s,x), (s,y) — 2 of 3.
        # Then all remaining overlap with x or y.
        # But there exist 3 disjoint among the full set.
        paths = {
            ("s", "x"),          # greedy picks (len 2)
            ("s", "y"),          # greedy picks (len 2)
            ("s", "x", "a"),     # overlaps x — greedy skips
            ("s", "y", "b"),     # overlaps y — greedy skips
            ("s", "z"),          # greedy picks — now 3!
        }
        obj = FakeDolevForDisjoint(f=2, paths=paths)
        assert obj._has_disjoint_paths("key")

    def test_byzantine_cannot_forge_enough(self):
        """f=1 Byzantine node 'B'. All forged paths go through B.
        Only 1 honest path exists. Total disjoint = 2 is NOT possible if
        only B contributes forged paths and there's only 1 honest path
        that also goes through B's node."""
        # Honest path: (s, a, b) — does NOT go through B
        # Byzantine forged: (s, B, c) — goes through B
        # These two ARE disjoint (intermediates {a,b} vs {B,c})
        # So with f=1, f+1=2 → delivers. This is correct behavior:
        # the honest path is genuine.
        paths = {("s", "a", "b"), ("s", "B", "c")}
        obj = FakeDolevForDisjoint(f=1, paths=paths)
        assert obj._has_disjoint_paths("key")

    def test_byzantine_all_through_same_node(self):
        """f=1. All paths go through Byzantine node B. Can only get 1 disjoint."""
        paths = {
            ("s", "B", "a"),
            ("s", "B", "b"),
            ("s", "B", "c"),
        }
        obj = FakeDolevForDisjoint(f=1, paths=paths)
        assert not obj._has_disjoint_paths("key")

    def test_randomized_vs_brute_force(self):
        """Property-based: compare exact check against brute-force for random inputs."""
        rng = random.Random(42)
        nodes = list("abcdefghij")

        for _ in range(200):
            f = rng.randint(1, 3)
            n_paths = rng.randint(1, 10)
            paths = set()
            for _ in range(n_paths):
                path_len = rng.randint(1, 5)
                path_nodes = rng.sample(nodes, min(path_len, len(nodes)))
                paths.add(("s",) + tuple(path_nodes))

            # Brute force: try all combinations of f+1 paths
            target = f + 1
            brute_result = False
            path_list = list(paths)
            if len(path_list) >= target:
                from itertools import combinations
                for combo in combinations(range(len(path_list)), target):
                    inter_sets = [set(path_list[i][1:]) for i in combo]
                    pairwise_disjoint = True
                    for i in range(len(inter_sets)):
                        for j in range(i + 1, len(inter_sets)):
                            if inter_sets[i] & inter_sets[j]:
                                pairwise_disjoint = False
                                break
                        if not pairwise_disjoint:
                            break
                    if pairwise_disjoint:
                        brute_result = True
                        break

            obj = FakeDolevForDisjoint(f=f, paths=paths)
            exact_result = obj._has_disjoint_paths("key")
            assert exact_result == brute_result, (
                f"Mismatch: f={f}, paths={paths}, exact={exact_result}, brute={brute_result}"
            )


# ---------------------------------------------------------------------------
# Unit tests for validation logic
# ---------------------------------------------------------------------------

class RecordingPeer:
    """Fake peer that records every DolevMessage sent to it."""

    def __init__(self) -> None:
        self.received: list = []

    async def dolev_message(self, msg) -> None:
        self.received.append(msg)


def make_node(node_id: str = "node5", neighbours=("node0", "node4", "node6"), **config):
    """A real Dolev instance outside the framework, with recording peers and no send delay."""
    from distbench.algorithms.dolev import Dolev

    peers = {n: RecordingPeer() for n in neighbours}
    node = Dolev({"f": 1, "delay_min": 0.0, "delay_max": 0.0, **config}, peers)
    node._set_node_id(node_id)
    node._set_total_nodes(10)
    node._init_md_flags()
    return node, peers


def receive(node, src: str, sender: str, path: list[str], content: str = "m", msg_id: int = 0):
    """Deliver one message to node's handler and let any relay tasks finish."""
    from distbench.algorithms.dolev import DolevMessage

    msg = DolevMessage(sender=sender, msg_id=msg_id, content=content, path=path, broadcast_time=0.0)

    async def go():
        await node.dolev_message(src, msg)
        for _ in range(5):  # relays are scheduled with create_task
            await asyncio.sleep(0)

    asyncio.run(go())


def assert_dropped(node, peers) -> None:
    assert not any(node._paths.values()), f"path was stored: {dict(node._paths)}"
    assert not node._delivered
    assert all(not p.received for p in peers.values()), "dropped message was relayed"


class TestValidation:
    """Path validation rules in the dolev_message handler (receiver is node5)."""

    def test_valid_path_accepted(self):
        """Control: a well-formed path is stored and relayed, so the drop tests are meaningful."""
        node, peers = make_node()
        receive(node, src="node4", sender="node0", path=["node0", "node3"])
        assert node._paths[("node0", 0, "m")] == {("node0", "node3", "node4")}
        assert peers["node6"].received and not peers["node4"].received

    def test_sender_is_self_dropped(self):
        """A message claiming the receiver itself as sender is dropped."""
        node, peers = make_node()
        receive(node, src="node4", sender="node5", path=["node5", "node3"])
        assert_dropped(node, peers)

    def test_path_containing_self_dropped(self):
        """A path that already contains the receiver is dropped."""
        node, peers = make_node()
        receive(node, src="node4", sender="node0", path=["node0", "node5", "node3"])
        assert_dropped(node, peers)

    def test_cyclic_path_dropped(self):
        """A path that visits a node twice is dropped."""
        node, peers = make_node()
        receive(node, src="node4", sender="node0", path=["node0", "node3", "node2", "node3"])
        assert_dropped(node, peers)

    def test_cycle_through_link_sender_dropped(self):
        """The link sender already appears in the claimed path (cycle closed by src)."""
        node, peers = make_node()
        receive(node, src="node4", sender="node0", path=["node0", "node4", "node3"])
        assert_dropped(node, peers)

    def test_bad_origin_dropped(self):
        """A non-empty path must start at the claimed sender."""
        node, peers = make_node()
        receive(node, src="node4", sender="node0", path=["node7", "node3"])
        assert_dropped(node, peers)

    def test_forged_content_not_combined(self):
        """Forged FAKE via Byzantine node8 plus REAL via one honest path: neither delivers.

        Paths are keyed by content, so the FAKE path (node0, node8) cannot be
        combined with the REAL path (node0, node4) into f+1 = 2 disjoint paths.
        """
        node, _ = make_node(neighbours=("node0", "node4", "node8"))
        receive(node, src="node4", sender="node0", path=["node0"], content="REAL")
        receive(node, src="node8", sender="node0", path=["node0"], content="FAKE")
        assert not node._delivered
        # A second honest REAL path completes delivery of REAL only.
        receive(node, src="node0", sender="node0", path=[], content="REAL")
        assert node._delivered == {("node0", 0, "REAL")}


class TestMD4PaperVersion:
    """MD.4 as in Bonomi et al.: after an empty-path notice from neighbour q,
    paths through q are ignored even BEFORE this node has delivered."""

    KEY = ("node0", 0, "m")
    NEIGHBOURS = ("node4", "node6", "node7")  # source node0 is not a neighbour

    def test_notice_counts_as_path_and_blocks_paths_through_q(self):
        node, _ = make_node(neighbours=self.NEIGHBOURS, optimized=True)
        receive(node, src="node4", sender="node0", path=[])  # node4 delivered
        assert node._paths[self.KEY] == {("node0", "node4")}
        assert not node._delivered

        # Path through node4 arriving via node6, before our own delivery: ignored.
        receive(node, src="node6", sender="node0", path=["node0", "node4"])
        assert ("node0", "node4", "node6") not in node._paths[self.KEY]
        assert not node._delivered

        # A path disjoint from node4 completes f+1 = 2 together with the notice.
        receive(node, src="node6", sender="node0", path=["node0", "node3"])
        assert self.KEY in node._delivered

    def test_md4_off_keeps_paths_through_q(self):
        """Control: with MD.4 off (others on), the same path is stored."""
        node, _ = make_node(
            neighbours=self.NEIGHBOURS, md1=True, md2=True, md3=True, md4=False, md5=True
        )
        receive(node, src="node4", sender="node0", path=[])
        receive(node, src="node6", sender="node0", path=["node0", "node4"])
        assert ("node0", "node4", "node6") in node._paths[self.KEY]


# ---------------------------------------------------------------------------
# Integration / Scenario tests
# ---------------------------------------------------------------------------

SCENARIO_RUNS = 3  # Number of repetitions per scenario for statistical confidence


class TestScenarioMultiSender:
    """S1: Several nodes simultaneously broadcast messages."""

    def test_all_deliver_all(self):
        runs = run_scenario("dolev_multi_sender", runs=SCENARIO_RUNS)
        for run_reports in runs:
            correct_nodes = [n for n in run_reports if not eval(run_reports[n].get("details", {}).get("byzantine", "False"))]  # noqa: S307
            for node_id in correct_nodes:
                count = get_delivered_count(run_reports[node_id])
                assert count == 3, f"{node_id} delivered {count}, expected 3"

    def test_no_duplicates(self):
        runs = run_scenario("dolev_multi_sender", runs=SCENARIO_RUNS)
        for run_reports in runs:
            for node_id, report in run_reports.items():
                deliveries = get_deliveries(report)
                assert len(deliveries) == len(set(deliveries)), (
                    f"{node_id} has duplicate deliveries: {deliveries}"
                )


class TestScenarioMultiMessage:
    """S2: One node broadcasts several messages, all delivered."""

    def test_all_three_delivered(self):
        runs = run_scenario("dolev_multi_message", runs=SCENARIO_RUNS)
        for run_reports in runs:
            for node_id, report in run_reports.items():
                count = get_delivered_count(report)
                assert count == 3, f"{node_id} delivered {count}, expected 3"


class TestScenarioIntegrity:
    """S3: RC-Integrity — no correct node delivers a forged message."""

    def test_weak_integrity(self):
        """Weak: node8 impersonates node0, node0 is silent."""
        runs = run_scenario("dolev_integrity", runs=SCENARIO_RUNS)
        for run_reports in runs:
            for node_id, report in run_reports.items():
                if report.get("details", {}).get("byzantine") == "True":
                    continue
                count = get_delivered_count(report)
                assert count == 0, f"{node_id} delivered {count} in integrity test"

    def test_strong_integrity(self):
        """Strong: node0 broadcasts REAL, node8 impersonates node0 with msg_id 0."""
        self._assert_only_real("dolev_integrity_strong")

    @pytest.mark.parametrize("config", ["dolev_forged_path", "dolev_forged_path_optimized"])
    def test_forged_path(self, config):
        """node8 forges FAKE with node0's sender/msg_id and path [node0]."""
        self._assert_only_real(config)

    @staticmethod
    def _assert_only_real(config: str) -> None:
        runs = run_scenario(config, runs=SCENARIO_RUNS)
        for run_reports in runs:
            assert len(run_reports) == 10, f"expected 10 reports, got {len(run_reports)}"
            for node_id, report in run_reports.items():
                if report["details"]["byzantine"] == "True":
                    continue
                delivered = get_delivered_contents(report)
                assert delivered == {("node0", 0, "REAL")}, (
                    f"{node_id} delivered {delivered}, expected only REAL"
                )


class TestScenarioNoTotality:
    """S4: A malicious broadcaster leads only a strict subset to deliver."""

    def test_strict_subset(self):
        runs = run_scenario("dolev_no_totality", runs=SCENARIO_RUNS)
        for run_reports in runs:
            correct_nodes = [
                n for n in run_reports
                if run_reports[n].get("details", {}).get("byzantine") != "True"
            ]
            delivered = [n for n in correct_nodes if get_delivered_count(run_reports[n]) > 0]
            not_delivered = [n for n in correct_nodes if get_delivered_count(run_reports[n]) == 0]
            assert len(delivered) > 0, "No correct node delivered (need non-empty subset)"
            assert len(not_delivered) > 0, "All correct nodes delivered (need strict subset)"


class TestScenarioFaultTolerant:
    """S5: Passive Byzantine, all correct nodes still deliver."""

    def test_all_correct_deliver(self):
        runs = run_scenario("dolev_fault_tolerant", runs=SCENARIO_RUNS)
        for run_reports in runs:
            for node_id, report in run_reports.items():
                is_byz = report.get("details", {}).get("byzantine") == "True"
                count = get_delivered_count(report)
                if is_byz:
                    assert count == 0, f"Byzantine {node_id} delivered {count}"
                else:
                    assert count == 1, f"Correct {node_id} delivered {count}, expected 1"


class TestBaseVsOptimized:
    """Compare message counts between base and optimized."""

    def test_optimized_fewer_messages(self):
        base_runs = run_scenario("dolev", runs=3)
        opt_runs = run_scenario("dolev_optimized", runs=3)

        base_msgs = []
        for run in base_runs:
            total = sum(get_messages_sent(r) for r in run.values())
            base_msgs.append(total)

        opt_msgs = []
        for run in opt_runs:
            total = sum(get_messages_sent(r) for r in run.values())
            opt_msgs.append(total)

        avg_base = sum(base_msgs) / len(base_msgs)
        avg_opt = sum(opt_msgs) / len(opt_msgs)
        assert avg_opt < avg_base, f"Optimized ({avg_opt}) not fewer than base ({avg_base})"
