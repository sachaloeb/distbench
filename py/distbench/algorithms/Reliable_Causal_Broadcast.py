"""Byzantine Reliable Broadcast: Bracha's algorithm layered on Dolev's algorithm.

CS4545 Assignment 2.  The file is self-contained and has these parts:

  0. DOLEV  `Dolev`
     The Dolev algorithm of Assignment 1, copied verbatim from dolev.py
     (between the BEGIN/END VERBATIM markers).  Not modified.

  1. LOWER LAYER  `DolevLayer`
     Subclasses `Dolev` and adds only what Bracha needs from a link layer
     (a `broadcast` interface and delivery to the parent).  Everything in
     that subclass is an extension; nothing of Dolev's logic is redefined.

  2a. PART A  `Bracha`
     Algorithm 1 of the assignment (SEND / ECHO / READY), where every
     "forall q in Pi: send" is one Dolev broadcast.  Dolev authenticates the
     origin of each delivered message, so Bracha can count who sent an ECHO
     or a READY even though the network is not fully connected.

  2b. PART B  optimisations (section "PART B" inside `Bracha`)
     Each is behind its own config flag and is a no-op when the flag is off.
     Every place where Part B touches the Part A code is tagged `[Part B ...]`.
       echo_amplification   f+1 ECHOs -> own ECHO; a READY from p counts as
                            p's ECHO; if ECHO and READY are both due, send
                            only the READY.
       single_hop_send      [MBD.2] SEND goes one hop, to the source's
                            neighbours only (needs echo_amplification).
       mbd11                [MBD.11] only ceil((N+f+1)/2)+f processes after the
                            source echo, only 3f+1 after it send READYs.
     `dolev_optimized` switches on Dolev's own MD.1-MD.5 (Assignment 1).

Run:
    cd py
    .venv/Scripts/distbench -c configs/rcb/rcb_base.yaml -a Reliable_Causal_Broadcast.Bracha -t 10 -v
"""

import asyncio
import base64
import logging
import random
import re
import time
from collections import Counter, defaultdict
from typing import Any

from distbench.algorithm import Algorithm, Peer
from distbench.community import PeerId
from distbench.decorators import (
    child_algorithm,
    config_field,
    distbench,
    handler,
    interface,
    message,
)
from distbench.messages import AlgorithmMessage

logger = logging.getLogger(__name__)


def node_sort_key(node_id: str) -> list[Any]:
    """Natural sort key, so node2 < node10."""
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", str(node_id))]


# =============================================================================
# 0. DOLEV (Assignment 1), COPIED VERBATIM FROM dolev.py
# =============================================================================
#
# Everything from here down to section 1 is identical to dolev.py (from the
# `MsgKey` alias to the end of that file), so this module does not depend on
# it.  Do not edit it here: all Assignment 2 additions are in section 1.
# BEGIN VERBATIM dolev.py

# Type alias for the content-aware message key: (sender, msg_id, content)
MsgKey = tuple[str, int, str]


@message
class DolevMessage:
    """A Dolev RC protocol message.

    Sent between nodes to propagate a broadcast message along with the
    sequence of intermediate nodes through which it passed.
    """

    sender: str           # original source node ID (the broadcaster)
    msg_id: int           # sequence number at the sender (unique per sender)
    content: str          # message payload (part of the message identity)
    path: list[str]       # nodes that relayed this message, NOT including current receiver
    broadcast_time: float  # physical-clock timestamp set by the source (metrics only)


@distbench
class Dolev(Algorithm):
    """Dolev's Reliable Communication algorithm.

    Part A (base): delivers when f+1 node-disjoint paths from the source
    have been received.

    Part B (optimized): all five Bonomi et al. modifications enabled together:
      MD.1  Deliver immediately on direct receipt from source.
      MD.2  After delivery, relay with empty path only (discard stored paths).
      MD.3  Only relay paths to neighbors that have not yet delivered.
      MD.4  Ignore future paths that pass through a neighbor known to have delivered.
      MD.5  Stop all relaying after delivery + empty-path forwarded.
    """

    # --- Configuration fields ---
    f: int = config_field(default=1)                           # max Byzantine faults
    broadcaster: bool = config_field(default=False)            # this node initiates a broadcast
    messages: list[str] = config_field(default_factory=list)   # messages to broadcast
    optimized: bool = config_field(default=False)              # enable all MD.1-MD.5
    byzantine: bool = config_field(default=False)              # this node is Byzantine
    # byzantine_mode: "passive" | "impersonate" | "partial"
    #   passive:     drop all received messages silently (models a crash-like node)
    #   impersonate: send a fake message claiming to be another node (tests RC-Integrity)
    #   partial:     broadcast to only half of neighbors (tests no-totality)
    #   forge_path:  send content `byzantine_content` with the same sender and
    #                msg_id as a real broadcast by `byzantine_target`, with the
    #                forged path [target] (tests strong RC-Integrity)
    byzantine_mode: str = config_field(default="passive")
    byzantine_target: str = config_field(default="")          # node to impersonate
    byzantine_msg_id: int = config_field(default=0)           # forge_path: msg_id to forge
    byzantine_content: str = config_field(default="FAKE")     # forge_path: forged content
    delay_min: float = config_field(default=0.0)              # min send delay (seconds)
    delay_max: float = config_field(default=0.5)              # max send delay (seconds)
    # Per-modification flags (default to the value of `optimized`).
    # Setting them individually enables ablation studies.
    md1: bool = config_field(default=False)
    md2: bool = config_field(default=False)
    md3: bool = config_field(default=False)
    md4: bool = config_field(default=False)
    md5: bool = config_field(default=False)
    # How many neighbors the partial-Byzantine mode contacts (0 = auto = half)
    byzantine_reach: int = config_field(default=0)

    def __init__(self, config: dict[str, Any], peers: dict[PeerId, Any]) -> None:
        super().__init__()
        self._msg_counter: int = 0

        # Per-message state, keyed by (sender, msg_id, content)
        self._delivered: set[MsgKey] = set()
        self._paths: dict[MsgKey, set[tuple[str, ...]]] = defaultdict(set)

        # Timing for latency measurement
        self._broadcast_time: dict[MsgKey, float] = {}   # from DolevMessage.broadcast_time
        self._delivery_time: dict[MsgKey, float] = {}

        # Optimisation state (Part B)
        self._delivered_neighbors: dict[MsgKey, set[str]] = defaultdict(set)  # MD.3/4
        self._empty_path_sent: set[MsgKey] = set()                            # MD.5

        # Metrics
        self._messages_sent: int = 0
        self._lock = asyncio.Lock()

    def _init_md_flags(self) -> None:
        """Resolve per-MD flags: if none were explicitly set, fall back to `optimized`."""
        # If the user set optimized=true but left md1..md5 at their defaults (False),
        # we turn them all on.  If ANY md flag was set explicitly in config, we
        # leave them alone so the user can do ablation.
        if self.optimized and not any([self.md1, self.md2, self.md3, self.md4, self.md5]):
            self.md1 = self.md2 = self.md3 = self.md4 = self.md5 = True

    # Convenience predicates
    @property
    def _use_md1(self) -> bool:
        return self.md1

    @property
    def _use_md2(self) -> bool:
        return self.md2

    @property
    def _use_md3(self) -> bool:
        return self.md3

    @property
    def _use_md4(self) -> bool:
        return self.md4

    @property
    def _use_md5(self) -> bool:
        return self.md5

    # -------------------------------------------------------------------------
    # Lifecycle hooks
    # -------------------------------------------------------------------------

    async def on_start(self) -> None:
        self._init_md_flags()
        logger.info(
            f"Dolev RC starting | f={self.f} optimized={self.optimized} "
            f"md1={self.md1} md2={self.md2} md3={self.md3} md4={self.md4} md5={self.md5} "
            f"byzantine={self.byzantine} broadcaster={self.broadcaster}"
        )

        if self.byzantine:
            await self._run_byzantine()
            return

        if self.broadcaster:
            for content in self.messages:
                await self._broadcast(content)
                await asyncio.sleep(0.05)

    async def on_exit(self) -> None:
        logger.info(
            f"Dolev RC exit | delivered={len(self._delivered)} "
            f"messages_sent={self._messages_sent}"
        )

    async def report(self) -> dict[str, str]:
        # Compute per-message latencies using the source's broadcast_time.
        latencies: list[float] = []
        per_msg: list[str] = []
        for key in sorted(self._delivered):
            sender, msg_id, content = key
            dt = self._delivery_time.get(key)
            bt = self._broadcast_time.get(key)
            if dt is not None and bt is not None:
                lat_s = dt - bt
                latencies.append(lat_s)
                per_msg.append(f"{sender}:{msg_id}={lat_s:.4f}s")
            else:
                per_msg.append(f"{sender}:{msg_id}=?")

        avg_latency_s = (sum(latencies) / len(latencies)) if latencies else 0.0

        return {
            "f": str(self.f),
            "optimized": str(self.optimized),
            "byzantine": str(self.byzantine),
            "delivered_count": str(len(self._delivered)),
            "messages_sent": str(self._messages_sent),
            "avg_latency_s": f"{avg_latency_s:.6f}",
            "deliveries": str([f"{k[0]}:{k[1]}" for k in sorted(self._delivered)]),
            # Full (sender, msg_id, content) so tests can assert on the content.
            "delivered_contents": str(sorted(self._delivered)),
            "latencies": str(per_msg),
        }

    # -------------------------------------------------------------------------
    # Byzantine node behaviour
    # -------------------------------------------------------------------------

    async def _run_byzantine(self) -> None:
        """Simulate a Byzantine node according to byzantine_mode."""
        logger.warning(f"[BYZANTINE] mode='{self.byzantine_mode}'")

        if self.byzantine_mode == "passive":
            return

        elif self.byzantine_mode == "impersonate" and self.byzantine_target:
            await asyncio.sleep(random.uniform(0.5, 1.5))
            fake = DolevMessage(
                sender=self.byzantine_target,
                msg_id=0,
                content="[BYZANTINE FAKE MESSAGE - should never be delivered]",
                path=[],
                broadcast_time=time.time(),
            )
            logger.warning(
                f"[BYZANTINE] Impersonating {self.byzantine_target}, "
                f"broadcasting fake message to {len(self.peers)} neighbors"
            )
            for peer_id, peer in self.peers.items():
                try:
                    await peer.dolev_message(fake)
                except Exception as e:
                    logger.error(f"[BYZANTINE] Send error to {peer_id}: {e}")

        elif self.byzantine_mode == "forge_path" and self.byzantine_target:
            # Forge a message with the same (sender, msg_id) as the target's real
            # broadcast but different content, and claim it came via the target.
            # Receivers append the real link sender (this node), so every copy
            # of the forgery carries a path through this node: at most one of
            # the f+1 disjoint paths, never enough to deliver.
            # Sent twice, so it arrives both before and after the real message.
            for wait in (0.0, random.uniform(0.5, 1.0)):
                await asyncio.sleep(wait)
                fake = DolevMessage(
                    sender=self.byzantine_target,
                    msg_id=self.byzantine_msg_id,
                    content=self.byzantine_content,
                    path=[self.byzantine_target],
                    broadcast_time=time.time(),
                )
                logger.warning(
                    f"[BYZANTINE] Forging path [{self.byzantine_target}] for "
                    f"msg_id={self.byzantine_msg_id} content='{self.byzantine_content}' "
                    f"to {len(self.peers)} neighbors"
                )
                for peer_id, peer in self.peers.items():
                    try:
                        await peer.dolev_message(fake)
                    except Exception as e:
                        logger.error(f"[BYZANTINE] Send error to {peer_id}: {e}")

        elif self.byzantine_mode == "partial":
            if not self.messages:
                return
            content = self.messages[0]
            reach = self.byzantine_reach if self.byzantine_reach > 0 else max(1, len(self.peers) // 2)
            # Deterministic: sort peers by id string so the test is reproducible.
            sorted_peers = sorted(self.peers.items(), key=lambda x: str(x[0]))
            partial = sorted_peers[:reach]
            logger.warning(
                f"[BYZANTINE] Partial broadcast to {len(partial)}/{len(self.peers)} peers: "
                f"{[str(p[0]) for p in partial]}"
            )
            for peer_id, peer in partial:
                try:
                    await peer.dolev_message(DolevMessage(
                        sender=str(self.id),
                        msg_id=0,
                        content=content,
                        path=[],
                        broadcast_time=time.time(),
                    ))
                except Exception as e:
                    logger.error(f"[BYZANTINE] Send error to {peer_id}: {e}")

    # -------------------------------------------------------------------------
    # Broadcast
    # -------------------------------------------------------------------------

    async def _broadcast(self, content: str) -> None:
        """RC-Broadcast: source delivers to itself immediately and sends to neighbours."""
        msg_id = self._msg_counter
        self._msg_counter += 1
        key: MsgKey = (str(self.id), msg_id, content)
        now = time.time()

        async with self._lock:
            self._delivered.add(key)
            self._delivery_time[key] = now
            self._broadcast_time[key] = now

        logger.info(
            f"RC-Deliver (self-broadcast) | sender={self.id} msg_id={msg_id} content='{content}'"
        )

        for peer_id, peer in self.peers.items():
            asyncio.create_task(self._send_delayed(peer_id, peer, DolevMessage(
                sender=str(self.id),
                msg_id=msg_id,
                content=content,
                path=[],
                broadcast_time=now,
            )))

    # -------------------------------------------------------------------------
    # Sending helpers
    # -------------------------------------------------------------------------

    async def _send_delayed(self, peer_id: PeerId, peer: Peer, msg: DolevMessage) -> None:
        """Send with a random delay to simulate network conditions (requirement 4)."""
        delay = random.uniform(self.delay_min, self.delay_max)
        if delay > 0:
            await asyncio.sleep(delay)
        try:
            await peer.dolev_message(msg)
            self._messages_sent += 1
            logger.debug(
                f"→ {peer_id} | sender={msg.sender} id={msg.msg_id} path_len={len(msg.path)}"
            )
        except Exception as e:
            logger.error(f"Send error to {peer_id}: {e}")

    def _relay(
        self,
        key: MsgKey,
        msg: DolevMessage,
        full_path: tuple[str, ...],
        exclude: set[str],
    ) -> None:
        """Schedule relay of msg to all neighbours not in exclude."""
        sender, msg_id, content = key
        for peer_id, peer in self.peers.items():
            if str(peer_id) not in exclude:
                asyncio.create_task(self._send_delayed(peer_id, peer, DolevMessage(
                    sender=sender,
                    msg_id=msg_id,
                    content=content,
                    path=list(full_path),
                    broadcast_time=msg.broadcast_time,
                )))

    def _relay_empty(
        self,
        key: MsgKey,
        content: str,
        broadcast_time: float,
        exclude: set[str],
    ) -> None:
        """MD.2: schedule an empty-path delivery notification to all neighbours not in exclude."""
        if key in self._empty_path_sent:
            return  # MD.5: send empty path only once
        self._empty_path_sent.add(key)

        sender, msg_id, _content = key
        for peer_id, peer in self.peers.items():
            if str(peer_id) not in exclude:
                asyncio.create_task(self._send_delayed(peer_id, peer, DolevMessage(
                    sender=sender,
                    msg_id=msg_id,
                    content=content,
                    path=[],
                    broadcast_time=broadcast_time,
                )))

    # -------------------------------------------------------------------------
    # Message handler
    # -------------------------------------------------------------------------

    @handler
    async def dolev_message(self, src: PeerId, msg: DolevMessage) -> None:
        """Handle an incoming Dolev message from neighbour src."""
        if self.byzantine:
            return  # Byzantine node ignores all received messages

        full_path = tuple(msg.path + [str(src)])

        # --- Path validation (Byzantine robustness) ---

        # P6: message claiming we are the sender is dropped (we know what we sent).
        if msg.sender == str(self.id):
            logger.debug(f"Drop: message claims sender is self ({self.id}) from {src}")
            return

        # P6: path containing the receiver's own id is dropped.
        if str(self.id) in full_path:
            logger.debug(f"Drop: path contains self ({self.id}): {full_path}")
            return

        # Non-empty paths must start with the claimed original sender.
        if msg.path and full_path[0] != msg.sender:
            logger.debug(f"Drop: bad origin in path from {src}: {full_path} ≠ {msg.sender}")
            return

        # No repeated nodes in path (no cycles / Byzantine crafted loops).
        if len(set(full_path)) != len(full_path):
            logger.debug(f"Drop: cyclic path from {src}: {full_path}")
            return

        # P6: absurdly long paths (longer than N-1 intermediates) cannot be valid.
        try:
            max_path_len = self.N
        except RuntimeError:
            max_path_len = 100  # fallback if N not set
        if len(full_path) > max_path_len:
            logger.debug(f"Drop: path too long ({len(full_path)} > {max_path_len}) from {src}")
            return

        # In the base algorithm, only the source broadcasts with an empty path.
        if not self._use_md2 and not msg.path and str(src) != msg.sender:
            logger.debug(f"Drop: empty-path from non-source {src} in base mode")
            return

        # Key includes content — P1 fix: prevents mixing paths across contents.
        key: MsgKey = (msg.sender, msg.msg_id, msg.content)

        async with self._lock:
            # Empty-path message from a non-source neighbour = MD.2 delivery notification
            if self._use_md2 and not msg.path and str(src) != msg.sender:
                await self._handle_delivery_notification(src, msg, key)
                return

            await self._handle_relay_message(src, msg, key, full_path)

    async def _handle_delivery_notification(
        self,
        src: PeerId,
        msg: DolevMessage,
        key: MsgKey,
    ) -> None:
        """Process an MD.2 empty-path notification: src has already delivered key."""
        # MD.4: record that src has delivered; future paths through src are ignorable.
        self._delivered_neighbors[key].add(str(src))
        # Paper: the empty-path message carries the content, so it counts as
        # receiving the content via src. Store it as the path (sender, src).
        await self._handle_relay_message(
            src, msg, key, (msg.sender, str(src)), is_notice=True
        )

        # Record broadcast_time if we haven't seen it yet (from the notification).
        if key not in self._broadcast_time:
            self._broadcast_time[key] = msg.broadcast_time

        # If we have already delivered and not yet sent empty path, do it now (MD.5 guard).
        if key in self._delivered and key not in self._empty_path_sent:
            self._relay_empty(
                key, msg.content, msg.broadcast_time,
                exclude=self._delivered_neighbors[key],
            )

    async def _handle_relay_message(
        self,
        src: PeerId,
        msg: DolevMessage,
        key: MsgKey,
        full_path: tuple[str, ...],
        is_notice: bool = False,
    ) -> None:
        """Process a regular (possibly first-hop) Dolev message."""
        now = time.time()

        # Cache broadcast_time (set once by source, propagated unchanged).
        if key not in self._broadcast_time:
            self._broadcast_time[key] = msg.broadcast_time

        # --- MD.4: ignore paths through a neighbour known to have delivered.
        #     The neighbour's empty-path notice was already stored as the path
        #     (source, neighbour), so later paths through it are redundant.
        #     The notice's own path is exempt (is_notice=True). ---
        if self._use_md4 and not is_notice:
            path_nodes = set(full_path)
            if path_nodes & self._delivered_neighbors[key]:
                logger.debug(f"MD.4 drop (post-delivery): path {full_path} through delivered neighbours")
                return

        # Deduplicate: only process each path once.
        if full_path in self._paths[key]:
            return
        self._paths[key].add(full_path)

        logger.debug(
            f"← {src} | sender={key[0]} id={key[1]} "
            f"path={full_path} total_paths={len(self._paths[key])}"
        )

        # --- Relay to neighbours not already on the path (Algorithm 1, line 17-18) ---
        # MD.5: stop all relaying once empty path has been forwarded.
        if not (self._use_md5 and key in self._empty_path_sent):
            excluded = set(msg.path) | {str(src)}
            if self._use_md3:
                excluded |= self._delivered_neighbors[key]  # MD.3

            self._relay(key, msg, full_path, exclude=excluded)

        # --- Delivery check ---
        if key in self._delivered:
            # Already delivered; in the optimised version, trigger MD.2 relay if needed.
            if self._use_md2 and key not in self._empty_path_sent:
                self._relay_empty(
                    key, msg.content, msg.broadcast_time,
                    exclude=self._delivered_neighbors[key],
                )
            return

        deliver = False
        reason = ""

        # MD.1: Deliver immediately if received directly from the source.
        if self._use_md1 and str(src) == key[0] and not msg.path:
            deliver = True
            reason = "MD.1 (direct from source)"

        # Base check: f+1 node-disjoint paths from source.
        if not deliver and self._has_disjoint_paths(key):
            deliver = True
            reason = f"f+1={self.f + 1} node-disjoint paths"

        if deliver:
            self._delivered.add(key)
            self._delivery_time[key] = now
            self._log_delivery(key, msg.content, reason=reason)

            if self._use_md2:
                # MD.2: discard stored paths (free memory, stop analysing).
                self._paths[key] = set()
                # Relay once with empty path.
                exclude = {str(src)} | self._delivered_neighbors[key]
                self._relay_empty(key, msg.content, msg.broadcast_time, exclude=exclude)

    # -------------------------------------------------------------------------
    # Disjoint-paths check (P5: exact check with bounded backtracking)
    # -------------------------------------------------------------------------

    def _has_disjoint_paths(self, key: MsgKey) -> bool:
        """Return True if f+1 node-disjoint paths from source to self exist.

        Uses an exact set-packing check over the STORED paths (not max-flow on
        the union graph — stitching segments of different paths would break the
        Byzantine robustness argument that every path forged by a Byzantine node
        must contain that node's label).

        Algorithm:
          1. Fast-path: greedy (shortest-first) — O(P log P) where P = #paths.
          2. If greedy falls short, bounded backtracking over remaining paths.
             Since f is small (typically 1–4), the search space is tractable.

        Byzantine robustness: each of the f Byzantine nodes can contribute at
        most one independent forged path (they all share the Byzantine node as
        intermediate).  Requiring f+1 disjoint paths ensures at least one is
        from honest relaying.
        """
        paths = list(self._paths[key])
        if not paths:
            return False

        target = self.f + 1

        # Extract intermediate-node sets (skip the source at index 0).
        intermediates = [frozenset(p[1:]) for p in paths]

        # --- Greedy fast-path: sort by size, greedily pick non-overlapping ---
        order = sorted(range(len(intermediates)), key=lambda i: len(intermediates[i]))
        selected: list[int] = []
        used: set[str] = set()
        remaining: list[int] = []

        for i in order:
            nodes = intermediates[i]
            if not nodes & used:
                selected.append(i)
                used |= nodes
                if len(selected) >= target:
                    return True
            else:
                remaining.append(i)

        # --- Exact backtracking over ALL paths from scratch ---
        # The greedy selection may block valid solutions, so we must search
        # the full candidate set without committing to greedy's choices.
        all_indices = list(range(len(intermediates)))
        if len(all_indices) < target:
            return False

        return self._backtrack_disjoint(intermediates, all_indices, set(), target)

    def _backtrack_disjoint(
        self,
        intermediates: list[frozenset[str]],
        candidates: list[int],
        used: set[str],
        need: int,
    ) -> bool:
        """Bounded backtracking to find `need` more disjoint paths from candidates."""
        if need <= 0:
            return True
        if len(candidates) < need:
            return False

        for i, idx in enumerate(candidates):
            nodes = intermediates[idx]
            if nodes & used:
                continue
            # Try selecting this path.
            new_used = used | nodes
            if self._backtrack_disjoint(
                intermediates, candidates[i + 1:], new_used, need - 1
            ):
                return True

        return False

    # -------------------------------------------------------------------------
    # Logging helper
    # -------------------------------------------------------------------------

    def _log_delivery(
        self, key: MsgKey, content: str, reason: str = ""
    ) -> None:
        sender, msg_id, _content = key
        bt = self._broadcast_time.get(key)
        dt = self._delivery_time.get(key)
        latency_s = (dt - bt) if (dt is not None and bt is not None) else 0.0

        logger.info(
            f"RC-Deliver | sender={sender} msg_id={msg_id} content='{content}' "
            f"reason={reason} paths_stored={len(self._paths[key])} "
            f"latency={latency_s:.4f}s"
        )

# END VERBATIM dolev.py


# =============================================================================
# 1. LOWER LAYER: Dolev (unchanged) + Assignment 2 extensions
# =============================================================================
#
# Dolev's messages carry `content: str`.  Upper-layer messages are bytes, so they
# are carried base64-encoded in `content`.  Dolev's identity (sender, msg_id,
# content) therefore still includes the full upper-layer message.


def _to_content(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _from_content(content: str) -> bytes:
    return base64.b64decode(content)


class DolevLayer(Dolev):
    """Dolev's algorithm used as Bracha's authenticated-link layer.

    Not re-decorated with @distbench on purpose: it inherits Dolev's config
    fields, its `dolev_message` handler and its dispatch as they are.
    (Re-decorating a subclass makes the framework's generated __init__ recurse.)
    """

    def __init__(self, config: dict[str, Any], peers: dict[PeerId, Any]) -> None:
        super().__init__(config, peers)
        self._up_tasks: set[asyncio.Task] = set()
        self._type_cache: dict[str, str] = {}
        self.sent_by_type: Counter = Counter()

    # --- EXTENSION 1: interface for the parent ---------------------------------

    @interface
    async def broadcast(self, msg: bytes) -> None:
        """Dolev-broadcast an upper-layer message; it is also delivered locally."""
        content = _to_content(msg)
        await self._broadcast(content)                    # unchanged Dolev broadcast
        await self._deliver_up(str(self.id), content)     # local delivery to Bracha

    # --- EXTENSION 2: hand every Dolev delivery to the parent --------------------

    def _log_delivery(self, key: tuple[str, int, str], content: str, reason: str = "") -> None:
        """Dolev calls this exactly once per new delivery; pass it upwards.

        Delivery runs as a task: Dolev holds its lock here, and Bracha may react
        by broadcasting, which takes the same lock.
        """
        super()._log_delivery(key, content, reason)
        task = asyncio.create_task(self._deliver_up(key[0], content))
        self._up_tasks.add(task)
        task.add_done_callback(self._up_tasks.discard)

    async def _deliver_up(self, origin: str, content: str) -> None:
        try:
            await self.deliver(PeerId(origin), _from_content(content))
        except Exception as e:  # malformed payload, e.g. from a Byzantine node
            logger.warning(f"Dolev: could not deliver message from {origin} upwards: {e}")

    # --- EXTENSION 3: metrics per Bracha message type ---------------------------

    async def _send_delayed(self, peer_id: PeerId, peer: Peer, msg: DolevMessage) -> None:
        before = self._messages_sent
        await super()._send_delayed(peer_id, peer, msg)   # unchanged Dolev send
        if self._messages_sent > before:
            self.sent_by_type[self._type_of(msg.content)] += 1

    @property
    def messages_sent(self) -> int:
        return self._messages_sent

    def _type_of(self, content: str) -> str:
        t = self._type_cache.get(content)
        if t is None:
            try:
                t = self.format.deserialize(_from_content(content), AlgorithmMessage).type_id
            except Exception:
                t = "?"
            self._type_cache[content] = t
        return t

    # --- EXTENSION 4: Byzantine test helpers (used only by faulty nodes) ----------

    @interface
    async def encode(self, msg: bytes) -> str:
        """Upper-layer message -> Dolev content string."""
        return _to_content(msg)

    async def inject(self, content: str, targets: list[str] | None, origin: str) -> None:
        """Send a Dolev message with an empty path to chosen neighbours,
        claiming any origin.  No local delivery."""
        msg_id = self._msg_counter
        self._msg_counter += 1
        for peer_id, peer in self.peers.items():
            if targets is None or str(peer_id) in targets:
                asyncio.create_task(self._send_delayed(peer_id, peer, DolevMessage(
                    sender=origin, msg_id=msg_id, content=content, path=[],
                    broadcast_time=time.time(),
                )))


# =============================================================================
# 2. PART A: Bracha's reliable broadcast (Algorithm 1)
# =============================================================================


@message
class BrachaSend:
    source: str            # process that BRB-broadcast the payload
    bid: int               # broadcast id at the source
    payload: str
    broadcast_time: float  # set by the source; latency metrics only


@message
class BrachaEcho:
    source: str
    bid: int
    payload: str
    broadcast_time: float


@message
class BrachaReady:
    source: str
    bid: int
    payload: str
    broadcast_time: float


BrachaMsg = BrachaSend | BrachaEcho | BrachaReady
InstKey = tuple[str, int]        # (source, bid): one broadcast instance
ValKey = tuple[str, int, str]    # (source, bid, payload): one candidate value


@distbench
class Bracha(Algorithm):
    """Bracha's BRB over Dolev (Part A) with optional Part B optimisations."""

    # --- Part A configuration ---
    f: int = config_field(default=1)
    broadcaster: bool = config_field(default=False)
    messages: list[str] = config_field(default_factory=list)
    broadcast_interval: float = config_field(default=0.05)  # seconds between own broadcasts
    delay_min: float = config_field(default=0.0)            # random send delay (seconds)
    delay_max: float = config_field(default=0.1)

    # --- Part B configuration (all off = plain Algorithm 1) ---
    echo_amplification: bool = config_field(default=False)
    single_hop_send: bool = config_field(default=False)     # MBD.2
    mbd11: bool = config_field(default=False)               # MBD.11
    dolev_optimized: bool = config_field(default=False)     # Dolev MD.1-MD.5

    # --- Byzantine behaviour (testing; see section 3) ---
    byzantine: bool = config_field(default=False)
    byzantine_mode: str = config_field(default="passive")
    byzantine_reach: int = config_field(default=0)          # partial: 0 = half the neighbours
    byzantine_target: str = config_field(default="")        # forge: impersonated source
    byzantine_bid: int = config_field(default=0)
    byzantine_content: str = config_field(default="FAKE")

    # --- Lower layer ---
    dolev: DolevLayer = child_algorithm(DolevLayer)

    def __init__(self, config: dict[str, Any], peers: dict[PeerId, Any]) -> None:
        super().__init__()
        # Algorithm 1 state (per broadcast instance / per candidate value)
        self._send_received: set[ValKey] = set()
        self._echos: dict[ValKey, set[str]] = defaultdict(set)
        self._readys: dict[ValKey, set[str]] = defaultdict(set)
        self._sent_echo: set[InstKey] = set()
        self._sent_ready: set[InstKey] = set()
        self._delivered: dict[InstKey, str] = {}
        # bookkeeping
        self._bid_counter = 0
        self._delivery_order: list[ValKey] = []
        self._bcast_time: dict[InstKey, float] = {}
        self._deliver_time: dict[InstKey, float] = {}
        # Part B state
        self._all_ids: list[str] = []
        self._role_cache: dict[tuple[str, int], set[str]] = {}
        self._tasks: set[asyncio.Task] = set()
        self._single_hop_sent = 0

    # ------------------------------------------------------------------ lifecycle

    async def on_start(self) -> None:
        if self.single_hop_send and not self.echo_amplification:
            logger.warning("single_hop_send requires echo_amplification: enabling it")
            self.echo_amplification = True

        # Configure and start the Dolev layer (the framework only starts the top layer).
        d = self.dolev
        d.f, d.delay_min, d.delay_max = self.f, self.delay_min, self.delay_max
        d.optimized = d.optimized or self.dolev_optimized
        await d.on_start()
        d.byzantine = self.byzantine          # a Byzantine node relays nothing

        self._all_ids = sorted({str(n) for n in self.nodes} | {str(self.id)}, key=node_sort_key)
        if self.N <= 3 * self.f:
            logger.warning(f"Bracha needs N > 3f, got N={self.N} f={self.f}")
        logger.info(
            f"Bracha starting | N={self.N} f={self.f} echo_quorum={self._echo_quorum} "
            f"echo_amp={self.echo_amplification} single_hop={self.single_hop_send} "
            f"mbd11={self.mbd11} dolev_opt={self.dolev_optimized} "
            f"byzantine={self.byzantine} broadcaster={self.broadcaster}"
        )

        if self.byzantine:
            await self._run_byzantine()
        elif self.broadcaster:
            for content in self.messages:
                await self.brb_broadcast(content)
                await asyncio.sleep(self.broadcast_interval)

    async def on_exit(self) -> None:
        logger.info(f"Bracha exit | delivered={len(self._delivered)}")

    # ------------------------------------------------ Algorithm 1, lines 11-12

    async def brb_broadcast(self, content: str) -> None:
        """<Bracha, Broadcast | m>: send [SEND, m] to all processes."""
        me = str(self.id)
        bid = self._bid_counter
        self._bid_counter += 1
        now = time.time()
        self._bcast_time[(me, bid)] = now
        msg = BrachaSend(me, bid, content, now)
        logger.info(f"BRB-Broadcast | source={me} bid={bid} payload='{content}'")

        if self.single_hop_send:                   # [Part B - MBD.2]
            await self._single_hop_send(msg)
        else:
            await self.dolev.broadcast(msg)        # reaches everyone, incl. ourselves

    # -------------------------------------- <al, Deliver | p, ...> from Dolev

    @handler(from_child="dolev")
    async def bracha_send(self, src: PeerId, msg: BrachaSend) -> None:
        await self._on_send(str(src), msg)

    @handler(from_child="dolev")
    async def bracha_echo(self, src: PeerId, msg: BrachaEcho) -> None:
        await self._on_echo(str(src), msg)

    @handler(from_child="dolev")
    async def bracha_ready(self, src: PeerId, msg: BrachaReady) -> None:
        await self._on_ready(str(src), msg)

    async def _on_send(self, p: str, msg: BrachaSend) -> None:
        """Lines 14-16 (condition checked in _evaluate)."""
        if self.byzantine:
            return
        if p != msg.source:   # only the source itself may send its SEND
            logger.warning(f"Drop SEND claiming source={msg.source} but sent by {p}")
            return
        key = self._on_message(msg)
        self._send_received.add(key)
        self._part_b_on_receive("SEND", p, key)    # [Part B]
        await self._evaluate(key)

    async def _on_echo(self, p: str, msg: BrachaEcho) -> None:
        """Lines 18-19: echos.insert(p)."""
        if self.byzantine:
            return
        key = self._on_message(msg)
        self._echos[key].add(p)
        self._part_b_on_receive("ECHO", p, key)    # [Part B]
        await self._evaluate(key)

    async def _on_ready(self, p: str, msg: BrachaReady) -> None:
        """Lines 25-26: readys.insert(p)."""
        if self.byzantine:
            return
        key = self._on_message(msg)
        self._readys[key].add(p)
        self._part_b_on_receive("READY", p, key)   # [Part B]
        await self._evaluate(key)

    # ----------------------------------------------- the "upon event" conditions

    @property
    def _echo_quorum(self) -> int:
        return (self.N + self.f + 2) // 2   # ceil((N + f + 1) / 2)

    async def _evaluate(self, key: ValKey) -> None:
        source, bid, payload = key
        inst = (source, bid)
        echos, readys = self._echos[key], self._readys[key]
        if self.mbd11:                                            # [Part B - MBD.11]
            echos, readys = self._mbd11_count_only_roles(source, echos, readys)
        n_echo, n_ready = len(echos), len(readys)

        # Lines 14-16: upon SEND and not sentEcho -> send ECHO
        do_echo = inst not in self._sent_echo and key in self._send_received
        # Lines 21-23 / 28-30: >= ceil((N+f+1)/2) ECHOs or >= f+1 READYs -> send READY
        do_ready = inst not in self._sent_ready and (
            n_echo >= self._echo_quorum or n_ready >= self.f + 1
        )
        # Lines 32-34: >= 2f+1 READYs -> deliver
        do_deliver = inst not in self._delivered and n_ready >= 2 * self.f + 1

        do_echo, do_ready = self._part_b_rules(key, n_echo, do_echo, do_ready)   # [Part B]

        # Set the flags before any await: our own broadcasts are delivered back
        # to us and re-enter this method, which must see them already set.
        if do_echo:
            self._sent_echo.add(inst)
        if do_ready:
            self._sent_ready.add(inst)
        if do_deliver:
            self._brb_deliver(key)

        bt = self._bcast_time.get(inst, 0.0)
        if do_echo:
            logger.debug(f"Send ECHO  | {source}:{bid} (echos={n_echo})")
            await self.dolev.broadcast(BrachaEcho(source, bid, payload, bt))
        if do_ready:
            logger.debug(f"Send READY | {source}:{bid} (echos={n_echo} readys={n_ready})")
            await self.dolev.broadcast(BrachaReady(source, bid, payload, bt))

    def _brb_deliver(self, key: ValKey) -> None:
        """<Bracha, Deliver | s, m>."""
        source, bid, payload = key
        inst = (source, bid)
        now = time.time()
        self._delivered[inst] = payload
        self._deliver_time[inst] = now
        self._delivery_order.append(key)
        bt = self._bcast_time.get(inst)
        lat = f"{now - bt:.4f}s" if bt is not None else "?"
        logger.info(
            f"BRB-Deliver | source={source} bid={bid} payload='{payload}' latency={lat}"
        )

    def _on_message(self, msg: BrachaMsg) -> ValKey:
        self._bcast_time.setdefault((msg.source, msg.bid), msg.broadcast_time)
        return (msg.source, msg.bid, msg.payload)

    # =========================================================================
    # 3. PART B: optimisations (each a no-op when its flag is off)
    # =========================================================================

    def _part_b_on_receive(self, kind: str, p: str, key: ValKey) -> None:
        """Extra information extracted from a received SEND / ECHO / READY."""
        source = key[0]

        # MBD.2 single-hop Send: the SEND is no longer relayed, so recover it:
        #   a SEND from the source also stands for the source's ECHO, and an
        #   ECHO or READY from the source also stands for its SEND.
        if self.single_hop_send:
            if kind == "SEND":
                self._echos[key].add(source)
            elif p == source:
                self._send_received.add(key)

        # Echo amplification: a READY from p implies p's ECHO.
        if self.echo_amplification and kind == "READY":
            self._echos[key].add(p)

    def _part_b_rules(
        self, key: ValKey, n_echo: int, do_echo: bool, do_ready: bool
    ) -> tuple[bool, bool]:
        """Adjust Algorithm 1's ECHO / READY decisions."""
        source, bid, _ = key
        inst = (source, bid)
        me = str(self.id)

        # Echo amplification: f+1 ECHOs -> send our own ECHO too.
        if self.echo_amplification and inst not in self._sent_echo and n_echo >= self.f + 1:
            do_echo = True

        # MBD.11: only the designated processes generate ECHOs / READYs.
        # Exception with MBD.2: the source still echoes, because its ECHO
        # carries the SEND to processes that are not its neighbours.
        if self.mbd11:
            source_carries_send = self.single_hop_send and me == source
            do_echo = do_echo and (me in self._mbd11_echoers(source) or source_carries_send)
            do_ready = do_ready and me in self._mbd11_readiers(source)

        # Echo amplification: if both are due, send only the READY
        # (it counts as our ECHO everywhere).
        if self.echo_amplification and do_ready and inst not in self._sent_echo:
            do_echo = False
            self._sent_echo.add(inst)

        return do_echo, do_ready

    # --- MBD.2: single-hop SEND over the direct links (bypasses Dolev) ---------

    async def _single_hop_send(self, msg: BrachaSend, targets: list[str] | None = None) -> None:
        for peer_id, peer in self.peers.items():
            if targets is None or str(peer_id) in targets:
                task = asyncio.create_task(self._send_direct(peer, msg))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
        if not self.byzantine:
            await self._on_send(str(self.id), msg)   # the source processes its own SEND

    async def _send_direct(self, peer: Peer, msg: BrachaSend) -> None:
        delay = random.uniform(self.delay_min, self.delay_max)
        if delay > 0:
            await asyncio.sleep(delay)
        try:
            await peer.bracha_single_hop_send(msg)
            self._single_hop_sent += 1
        except Exception as e:
            logger.error(f"Single-hop send error: {e}")

    @handler
    async def bracha_single_hop_send(self, src: PeerId, msg: BrachaSend) -> None:
        # Direct link, so src is authenticated; not relayed any further.
        await self._on_send(str(src), msg)

    # --- MBD.11: which processes echo / send READY for a given source ----------

    def _mbd11_echoers(self, source: str) -> set[str]:
        return self._after(source, self._echo_quorum + self.f)

    def _mbd11_readiers(self, source: str) -> set[str]:
        return self._after(source, 2 * self.f + 1 + self.f)

    def _mbd11_count_only_roles(
        self, source: str, echos: set[str], readys: set[str]
    ) -> tuple[set[str], set[str]]:
        return echos & self._mbd11_echoers(source), readys & self._mbd11_readiers(source)

    def _after(self, source: str, k: int) -> set[str]:
        """The k processes following `source` in ID order, cyclically."""
        cached = self._role_cache.get((source, k))
        if cached is None:
            ids = self._all_ids
            i = ids.index(source) if source in ids else -1
            cached = {ids[(i + j) % len(ids)] for j in range(1, min(k, len(ids)) + 1)}
            self._role_cache[(source, k)] = cached
        return cached

    # =========================================================================
    # 4. Byzantine behaviour (testing only)
    # =========================================================================
    #   passive     sends and relays nothing
    #   partial     as source, sends its SEND to only `byzantine_reach` neighbours
    #   equivocate  as source, one payload to half its neighbours, another to the rest
    #   equivocate_vote  equivocate, and also ECHO and READY both payloads
    #   forge       tries to get `byzantine_content` delivered as broadcast
    #               `byzantine_bid` of `byzantine_target`

    async def _run_byzantine(self) -> None:
        mode = self.byzantine_mode
        logger.warning(f"[BYZANTINE] mode='{mode}'")
        if mode == "passive":
            return
        await asyncio.sleep(0.1)
        me, now = str(self.id), time.time()
        nbrs = sorted((str(p) for p in self.peers), key=node_sort_key)
        content = self.messages[0] if self.messages else "Byzantine payload"

        if mode == "partial":
            targets = nbrs[: self.byzantine_reach or max(1, len(nbrs) // 2)]
            logger.warning(f"[BYZANTINE] SEND '{content}' to only {targets}")
            await self._byz_send(BrachaSend(me, 0, content, now), targets)

        elif mode in ("equivocate", "equivocate_vote"):
            half = max(1, len(nbrs) // 2)
            other = content + " (EQUIVOCATED)"
            logger.warning(f"[BYZANTINE] '{content}' to {nbrs[:half]}, '{other}' to {nbrs[half:]}")
            await self._byz_send(BrachaSend(me, 0, content, now), nbrs[:half])
            await self._byz_send(BrachaSend(me, 0, other, now), nbrs[half:])
            if mode == "equivocate_vote":
                for p in (content, other):
                    await self.dolev.broadcast(BrachaEcho(me, 0, p, now))
                    await self.dolev.broadcast(BrachaReady(me, 0, p, now))

        elif mode == "forge" and self.byzantine_target:
            t, bid, fake = self.byzantine_target, self.byzantine_bid, self.byzantine_content
            logger.warning(f"[BYZANTINE] forging '{fake}' as {t}:{bid}")
            send, echo, ready = (BrachaSend(t, bid, fake, now), BrachaEcho(t, bid, fake, now),
                                 BrachaReady(t, bid, fake, now))
            # Own ECHO and READY for the fake value: they count once, as ours.
            await self.dolev.broadcast(echo)
            await self.dolev.broadcast(ready)
            # Impersonate the target in Dolev: every path runs through us.
            for m in (send, echo, ready):
                await self.dolev.inject(await self.dolev.encode(m), None, origin=t)
            # Single-hop SEND claiming the target: the link shows it is us.
            await self._single_hop_send(send)

    async def _byz_send(self, msg: BrachaSend, targets: list[str]) -> None:
        if self.single_hop_send:
            await self._single_hop_send(msg, targets)
        else:
            await self.dolev.inject(await self.dolev.encode(msg), targets, origin=str(self.id))

    # =========================================================================
    # Report
    # =========================================================================

    async def report(self) -> dict[str, str]:
        lat, per_msg = [], []
        for inst in sorted(self._delivered, key=lambda k: (node_sort_key(k[0]), k[1])):
            bt, dt = self._bcast_time.get(inst), self._deliver_time.get(inst)
            if bt is not None and dt is not None:
                lat.append(dt - bt)
                per_msg.append(f"{inst[0]}:{inst[1]}={dt - bt:.4f}s")
        by_type = Counter(self.dolev.sent_by_type)
        by_type["BrachaSend"] += self._single_hop_sent
        return {
            "f": str(self.f),
            "byzantine": str(self.byzantine),
            "echo_amplification": str(self.echo_amplification),
            "single_hop_send": str(self.single_hop_send),
            "mbd11": str(self.mbd11),
            "dolev_optimized": str(self.dolev_optimized),
            "delivered_count": str(len(self._delivered)),
            "delivered_contents": str(sorted(
                ((s, b, p) for (s, b), p in self._delivered.items()),
                key=lambda t: (node_sort_key(t[0]), t[1]),
            )),
            "delivery_order": str([f"{s}:{b}" for s, b, _ in self._delivery_order]),
            "echo_votes": str({f"{s}:{b}:{p}": sorted(v, key=node_sort_key)
                               for (s, b, p), v in self._echos.items() if v}),
            "messages_sent": str(self.dolev.messages_sent + self._single_hop_sent),
            "sent_by_type": str(dict(by_type)),
            "avg_latency_s": f"{(sum(lat) / len(lat)) if lat else 0.0:.6f}",
            "max_latency_s": f"{max(lat) if lat else 0.0:.6f}",
            "latencies": str(per_msg),
        }
