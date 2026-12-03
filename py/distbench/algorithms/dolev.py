"""Dolev's Reliable Communication (RC) algorithm.

Part A: Basic Dolev RC algorithm (Dolev, FOCS 1981).
Part B: Optimizations MD.1-MD.5 (Bonomi et al. 2019).

The algorithm guarantees reliable broadcast in a (2f+1)-connected network
even with up to f Byzantine processes, using authenticated point-to-point links.

Properties guaranteed:
  RC-Validity:    If a correct process broadcasts m, every correct process delivers m.
  RC-No-Duplication: No correct process delivers m more than once.
  RC-Integrity:   If a correct process delivers m with sender s, then s broadcast m.

Key design decisions:
  - Message identity is (sender, msg_id, content) following Dolev's original
    protocol where the "content" is part of the message identity.  This prevents
    a Byzantine node from mixing paths across different contents.
  - The broadcast_time field in DolevMessage is set once by the source and
    propagated unchanged.  It is used ONLY for latency metrics, never for
    protocol decisions.  A Byzantine node can forge this field; latency numbers
    involving Byzantine senders should be treated as untrusted.
  - MD.4 follows the paper (Bonomi et al. 2019, Modification 4): once a node
    receives the content with an empty path from neighbour q, it ignores all
    further paths containing q, whether or not it has delivered yet.  This is
    safe because the empty-path message is itself stored as the path
    (source, q), following the normal receive rule of appending the sender.
    The node therefore already holds a path through q, and at most one of
    the f+1 disjoint paths can pass through q, so later paths through q add
    nothing.  A Byzantine q can forge such a notice, but the resulting path
    contains q, so it counts as at most one path, as with any forged path.
"""

import asyncio
import logging
import random
import time
from collections import defaultdict
from itertools import combinations
from typing import Any

from distbench.algorithm import Algorithm, Peer
from distbench.community import PeerId
from distbench.decorators import config_field, distbench, handler, message

logger = logging.getLogger(__name__)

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
