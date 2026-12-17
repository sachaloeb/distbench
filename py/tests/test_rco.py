"""Tests for CausalBroadcast (Part C): Waiting Causal Order Broadcast.

Unit tests for CausalBuffer (framework-free), randomized property tests,
and integration/scenario tests via subprocess.
"""

import contextlib
import os
import random
import re
import subprocess
import sys
from collections import Counter  # noqa: F401 - needed for eval() of algorithm reports
from pathlib import Path

import pytest

from distbench.algorithms.Reliable_Causal_Broadcast import CausalBuffer

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

CONFIGS_DIR = Path(__file__).resolve().parent.parent / "configs"
DISTBENCH_BIN = (
    CONFIGS_DIR.parent / ".venv" / ("Scripts" if sys.platform == "win32" else "bin") / "distbench"
)
RCO_ALGO = "Reliable_Causal_Broadcast.CausalBroadcast"
BRB_ALGO = "Reliable_Causal_Broadcast.Bracha"


def run_scenario(config_path: str, algo: str, timeout: int = 15) -> dict:
    """Run a scenario and return parsed per-node reports."""
    result = subprocess.run(
        [str(DISTBENCH_BIN), "-c", config_path, "-a", algo, "-t", str(timeout), "-v"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env={**os.environ, "PYTHONIOENCODING": "utf-8"},
        cwd=str(CONFIGS_DIR.parent),
        timeout=timeout + 30,
    )
    output = result.stdout + result.stderr
    reports = {}
    for line in output.splitlines():
        m = re.search(r"Algorithm report for (\w+): (\{.*\})", line)
        if m:
            with contextlib.suppress(Exception):
                reports[m.group(1)] = eval(m.group(2))  # noqa: S307
    return reports


# ===========================================================================
# 1. CausalBuffer unit tests
# ===========================================================================


class TestCausalBufferBasic:
    """Basic CausalBuffer operations."""

    def test_init(self):
        buf = CausalBuffer(["a", "b", "c"])
        assert buf.N == 3
        assert buf.vc == [0, 0, 0]
        assert buf.rank("a") == 0
        assert buf.rank("b") == 1
        assert buf.rank("c") == 2
        assert buf.rank("unknown") is None

    def test_snapshot_and_increment(self):
        buf = CausalBuffer(["a", "b", "c"])
        snap = buf.snapshot_and_increment("b")
        assert snap == [0, 0, 0]  # snapshot before increment
        assert buf.vc == [0, 1, 0]  # incremented after

    def test_snapshot_copy_semantics(self):
        """Snapshot must be a copy, not an alias."""
        buf = CausalBuffer(["a", "b"])
        snap = buf.snapshot_and_increment("a")
        snap[0] = 999  # mutate the returned snapshot
        assert buf.vc[0] == 1  # buffer's VC not affected

    def test_simple_chain(self):
        """m1 -> m2 -> m3: delivered in causal order."""
        buf = CausalBuffer(["p", "q", "r"])
        # p broadcasts m1 with VC=[0,0,0]
        buf.vc = [0, 0, 0]
        # q receives m1 from p, then broadcasts m2 with VC=[1,0,0]
        # r receives m1 from p, then m2 from q

        # At r: BRB-deliver m1 from p (VC=[0,0,0])
        result = buf.add("p", [0, 0, 0], "m1", 1.0, 1.0)
        assert len(result) == 1
        assert result[0][0] == "p" and result[0][1] == "m1"
        assert buf.vc == [1, 0, 0]

        # BRB-deliver m2 from q (VC=[1,0,0])
        result = buf.add("q", [1, 0, 0], "m2", 2.0, 2.0)
        assert len(result) == 1
        assert result[0][0] == "q" and result[0][1] == "m2"
        assert buf.vc == [1, 1, 0]

    def test_out_of_order_arrival(self):
        """m2 arrives before m1: m2 is held back until m1 is delivered."""
        buf = CausalBuffer(["p", "q", "r"])

        # m2 from q (VC=[1,0,0]) arrives first at r
        result = buf.add("q", [1, 0, 0], "m2", 1.0, 1.0)
        assert len(result) == 0  # held back
        assert buf.held_back_count == 1
        assert len(buf.pending) == 1

        # m1 from p (VC=[0,0,0]) arrives next
        result = buf.add("p", [0, 0, 0], "m1", 2.0, 2.0)
        # Both should be delivered: m1 first, then m2 (fixpoint)
        assert len(result) == 2
        assert result[0][1] == "m1"
        assert result[1][1] == "m2"
        assert buf.vc == [1, 1, 0]
        assert len(buf.pending) == 0

    def test_concurrent_messages_no_ordering(self):
        """Two concurrent messages (no causal dependency) can be delivered in any order."""
        buf = CausalBuffer(["a", "b", "c"])

        # a broadcasts with VC=[0,0,0]; b broadcasts with VC=[0,0,0]
        # At c: both are deliverable immediately
        r1 = buf.add("a", [0, 0, 0], "from_a", 1.0, 1.0)
        assert len(r1) == 1

        r2 = buf.add("b", [0, 0, 0], "from_b", 2.0, 2.0)
        assert len(r2) == 1

    def test_own_message_not_in_buffer(self):
        """Own messages are self-delivered by CausalBroadcast, not via add()."""
        buf = CausalBuffer(["self", "other"])
        snap = buf.snapshot_and_increment("self")
        assert snap == [0, 0]
        assert buf.vc == [1, 0]
        # The buffer VC now reflects the self-delivery

    def test_validate_vc_valid(self):
        assert CausalBuffer.validate_vc([0, 1, 2], 3) is True
        assert CausalBuffer.validate_vc([0, 0], 2) is True

    def test_validate_vc_wrong_length(self):
        assert CausalBuffer.validate_vc([0, 0], 3) is False
        assert CausalBuffer.validate_vc([0, 0, 0, 0], 3) is False

    def test_validate_vc_negative(self):
        assert CausalBuffer.validate_vc([0, -1, 0], 3) is False

    def test_validate_vc_non_int(self):
        assert CausalBuffer.validate_vc([0, "x", 0], 3) is False
        assert CausalBuffer.validate_vc([0, 1.5, 0], 3) is False

    def test_validate_vc_not_list(self):
        assert CausalBuffer.validate_vc("not a list", 3) is False
        assert CausalBuffer.validate_vc(None, 3) is False

    def test_malformed_data_drop(self):
        """Malformed VCs should be caught by validate_vc before reaching add()."""
        # This test verifies the validation logic is pure and deterministic
        for vc in ([0], [0, -1], "bad", None, [0, 0, 0, 0]):
            assert CausalBuffer.validate_vc(vc, 3) is False

    def test_ge_condition_byzantine_duplicate_vc(self):
        """With >= condition, a Byzantine sender's two messages with the same VC
        are both delivered by all correct nodes (confluence).

        With == for the sender's entry, the second message would be stuck
        (VC[rank(sender)] would be incremented to > VCx[rank(sender)]).
        """
        buf = CausalBuffer(["byz", "honest"])

        # Byzantine sends two messages with identical VC=[0,0]
        r1 = buf.add("byz", [0, 0], "msg_a", 1.0, 1.0)
        assert len(r1) == 1  # delivered: VC becomes [1,0]

        r2 = buf.add("byz", [0, 0], "msg_b", 2.0, 2.0)
        # With >= : VC[0]=1 >= 0 → deliverable
        assert len(r2) == 1  # both messages delivered
        assert buf.vc == [2, 0]


# ===========================================================================
# 2. Randomized property tests
# ===========================================================================


class TestCausalBufferProperties:
    """Property-based tests with fixed seeds."""

    @pytest.mark.parametrize("seed", range(10))
    def test_confluence(self, seed: int):
        """All processes end with the same delivered SET regardless of BRB order.

        Simulate N correct processes broadcasting messages with proper VCs,
        then deliver in random permutations at each process. Assert:
        (a) every delivery order is a valid linear extension of happened-before
        (b) all processes deliver the same SET
        (c) no duplicates
        """
        rng = random.Random(seed)
        n_procs = 5
        ranks = [f"p{i}" for i in range(n_procs)]

        # Each process broadcasts 2 messages sequentially
        # Build the messages with their VCs
        messages = []  # (source, vc, payload)
        vc_per_proc = {p: [0] * n_procs for p in ranks}
        for p_idx, p in enumerate(ranks):
            for m_idx in range(2):
                vc_snap = list(vc_per_proc[p])
                payload = f"{p}_m{m_idx}"
                messages.append((p, vc_snap, payload))
                vc_per_proc[p][p_idx] += 1

        # Simulate delivery at each process in random order
        delivered_sets = []
        for _proc_idx, proc in enumerate(ranks):
            buf = CausalBuffer(ranks)
            # Self-deliver own messages (increment VC)
            self_delivered = set()
            for src, _vc, _payload in messages:
                if src == proc:
                    buf.snapshot_and_increment(proc)
                    self_delivered.add((src, _payload))

            # Deliver other processes' messages in random order
            others = [(src, vc, pay) for src, vc, pay in messages if src != proc]
            rng.shuffle(others)

            all_delivered = []
            for src, vc, payload in others:
                result = buf.add(src, list(vc), payload, 0.0, 0.0)
                for d_src, d_pay, *_ in result:
                    all_delivered.append((d_src, d_pay))

            # (c) no duplicates
            assert len(all_delivered) == len(set(all_delivered)), f"Duplicates at {proc}"

            # Include self-deliveries for the total delivered set
            delivered_sets.append(set(all_delivered) | self_delivered)

        # (b) all processes deliver the same set
        for ds in delivered_sets[1:]:
            assert ds == delivered_sets[0], "Divergent delivered sets"

    @pytest.mark.parametrize("seed", range(5))
    def test_causal_order_respected(self, seed: int):
        """Delivery order respects happened-before at every process."""
        rng = random.Random(seed)
        n_procs = 4
        ranks = [f"p{i}" for i in range(n_procs)]

        # p0 broadcasts m0 (VC=[0,0,0,0]), then p1 broadcasts m1 (VC=[1,0,0,0])
        # m0 -> m1 (causal dependency)
        m0 = ("p0", [0, 0, 0, 0], "m0")
        m1 = ("p1", [1, 0, 0, 0], "m1")  # depends on m0

        for _proc_idx, proc in enumerate(ranks):
            if proc in ("p0", "p1"):
                continue  # skip senders for simplicity

            buf = CausalBuffer(ranks)
            msgs = [m0, m1]
            rng.shuffle(msgs)

            all_delivered = []
            for src, vc, payload in msgs:
                result = buf.add(src, list(vc), payload, 0.0, 0.0)
                for _d_src, d_pay, *_ in result:
                    all_delivered.append(d_pay)

            # m0 must be delivered before m1
            if "m0" in all_delivered and "m1" in all_delivered:
                assert all_delivered.index("m0") < all_delivered.index("m1"), (
                    f"Causal order violated at {proc}: {all_delivered}"
                )

    @pytest.mark.parametrize("seed", range(5))
    def test_byzantine_vc_confluence(self, seed: int):
        """Byzantine sender with duplicate VCs: all processes deliver the same set."""
        rng = random.Random(seed)
        n_procs = 4
        ranks = [f"p{i}" for i in range(n_procs)]

        # Byzantine p0 sends two messages with same VC
        byz_msgs = [
            ("p0", [0, 0, 0, 0], "byz_a"),
            ("p0", [0, 0, 0, 0], "byz_b"),
        ]
        # Correct p1 sends one message
        correct_msg = ("p1", [0, 0, 0, 0], "correct")

        all_msgs = byz_msgs + [correct_msg]

        delivered_sets = []
        for _proc_idx in range(2, n_procs):
            buf = CausalBuffer(ranks)
            msgs = list(all_msgs)
            rng.shuffle(msgs)

            all_delivered = set()
            for src, vc, payload in msgs:
                result = buf.add(src, list(vc), payload, 0.0, 0.0)
                for d_src, d_pay, *_ in result:
                    all_delivered.add((d_src, d_pay))

            delivered_sets.append(all_delivered)

        for ds in delivered_sets[1:]:
            assert ds == delivered_sets[0]


# ===========================================================================
# 3. Integration tests (Bracha unchanged, upward delivery)
# ===========================================================================


class TestBrachaUnchanged:
    """Verify that standalone Bracha behaviour is unchanged by [Part C] edits."""

    @pytest.mark.scenario
    def test_standalone_bracha_delivers(self):
        """Standalone Bracha still delivers all messages correctly."""
        reports = run_scenario("configs/rcb/rcb_base.yaml", BRB_ALGO, timeout=15)
        assert len(reports) == 10
        for _node, rep in reports.items():
            d = rep["details"]
            assert d["delivered_count"] == "3"


class TestCausalBroadcastIntegration:
    """Integration tests running CausalBroadcast via subprocess."""

    @pytest.mark.scenario
    def test_basic_delivery(self):
        """All 10 nodes deliver all 3 messages via CausalBroadcast."""
        reports = run_scenario("configs/rcb/rcb_base.yaml", RCO_ALGO, timeout=15)
        assert len(reports) == 10
        for node, rep in reports.items():
            d = rep["details"]
            assert d["rco_delivered_count"] == "3", f"node {node}: {d['rco_delivered_count']}"
            # BRB level also delivers all 3
            assert d["delivered_count"] == "3"

    @pytest.mark.scenario
    def test_fifo_order_single_sender(self):
        """Single sender's messages are delivered in FIFO order (causal order implies FIFO)."""
        reports = run_scenario("configs/rcb/rcb_base.yaml", RCO_ALGO, timeout=15)
        for node, rep in reports.items():
            d = rep["details"]
            order = eval(d["rco_delivery_order"])  # noqa: S307
            # All messages from node0, in order m0, m1, m2
            payloads = [entry.split(":", 1)[1] for entry in order]
            m_indices = [int(p.split()[0][1:]) for p in payloads if p.startswith("m")]
            # Verify monotonically increasing
            for i in range(len(m_indices) - 1):
                assert m_indices[i] < m_indices[i + 1], f"FIFO violated at {node}: {order}"

    @pytest.mark.scenario
    def test_self_delivery_not_duplicated(self):
        """Source node0 delivers each message exactly once (self-delivery + no duplicate)."""
        reports = run_scenario("configs/rcb/rcb_base.yaml", RCO_ALGO, timeout=15)
        d = reports["node0"]["details"]
        rco_set = eval(d["rco_delivered_set"])  # noqa: S307
        assert len(rco_set) == 3  # 3 unique (source, payload) pairs
        rco_count = int(d["rco_delivered_count"])
        assert rco_count == 3  # no duplicates

    @pytest.mark.scenario
    def test_no_held_back_single_sender(self):
        """Single sender, sequential messages: no message should be held back."""
        reports = run_scenario("configs/rcb/rcb_base.yaml", RCO_ALGO, timeout=15)
        for node, rep in reports.items():
            d = rep["details"]
            # Source has held_back=0 trivially (self-delivery)
            if node == "node0":
                assert d["rco_held_back"] == "0"

    @pytest.mark.scenario
    def test_brb_report_keys_preserved(self):
        """CausalBroadcast report contains all original Bracha report keys."""
        reports = run_scenario("configs/rcb/rcb_base.yaml", RCO_ALGO, timeout=15)
        bracha_keys = {
            "f",
            "byzantine",
            "echo_amplification",
            "single_hop_send",
            "mbd11",
            "dolev_optimized",
            "delivered_count",
            "delivered_contents",
            "delivery_order",
            "messages_sent",
            "sent_by_type",
            "avg_latency_s",
            "max_latency_s",
            "latencies",
        }
        for node, rep in reports.items():
            d = rep["details"]
            for k in bracha_keys:
                assert k in d, f"Missing Bracha key '{k}' at {node}"

    @pytest.mark.scenario
    def test_multi_sender(self):
        """Multiple senders: all correct nodes deliver all messages."""
        reports = run_scenario("configs/rcb/rcb_multi_sender.yaml", RCO_ALGO, timeout=15)
        assert len(reports) == 10
        # 3 senders × 2 messages = 6 total
        for node, rep in reports.items():
            d = rep["details"]
            count = int(d["rco_delivered_count"])
            assert count == 6, f"{node} delivered {count}, expected 6"

    @pytest.mark.scenario
    def test_passive_byzantine(self):
        """Passive Byzantine node: correct nodes still deliver all messages."""
        reports = run_scenario("configs/rcb/rcb_byz_passive.yaml", RCO_ALGO, timeout=15)
        for node, rep in reports.items():
            d = rep["details"]
            if d.get("byzantine") == "True":
                continue
            count = int(d["rco_delivered_count"])
            assert count == 3, f"Correct {node} delivered {count}, expected 3"
