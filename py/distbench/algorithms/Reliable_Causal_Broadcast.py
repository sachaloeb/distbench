"""Byzantine Reliable Broadcast: Bracha's algorithm layered on Dolev's algorithm.

CS4545 Assignment 2.  The file has three clearly separated parts:

  1. LOWER LAYER  `DolevLayer`
     The Dolev algorithm of Assignment 1 is imported UNCHANGED from dolev.py.
     `DolevLayer` subclasses it and adds only what Bracha needs from a link
     layer (an `broadcast` interface and delivery to the parent).  Everything
     in that subclass is an extension; nothing of Dolev's logic is redefined.

  2. PART A  `Bracha`
     Algorithm 1 of the assignment (SEND / ECHO / READY), where every
     "forall q in Pi: send" is one Dolev broadcast.  Dolev authenticates the
     origin of each delivered message, so Bracha can count who sent an ECHO
     or a READY even though the network is not fully connected.

  3. PART B  optimisations (section "PART B" inside `Bracha`)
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
from distbench.algorithms.dolev import Dolev, DolevMessage  # Assignment 1, unchanged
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

        elif mode == "equivocate":
            half = max(1, len(nbrs) // 2)
            other = content + " (EQUIVOCATED)"
            logger.warning(f"[BYZANTINE] '{content}' to {nbrs[:half]}, '{other}' to {nbrs[half:]}")
            await self._byz_send(BrachaSend(me, 0, content, now), nbrs[:half])
            await self._byz_send(BrachaSend(me, 0, other, now), nbrs[half:])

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
            "messages_sent": str(self.dolev.messages_sent + self._single_hop_sent),
            "sent_by_type": str(dict(by_type)),
            "avg_latency_s": f"{(sum(lat) / len(lat)) if lat else 0.0:.6f}",
            "max_latency_s": f"{max(lat) if lat else 0.0:.6f}",
            "latencies": str(per_msg),
        }
