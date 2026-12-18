"""Deterministic simulated network with latency, drops, partitions and node crashes.

Every message is scheduled at a future tick. The cluster driver calls deliver(tick)
to release all messages due at that tick, which makes the whole simulation
reproducible from a seed -- essential for testing consensus code.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class Message:
    src: int
    dst: int
    rpc: Any
    deliver_tick: int
    rpc_name: str = ""


class SimNetwork:
    def __init__(self, latency: Tuple[int, int] = (1, 3), drop_rate: float = 0.0,
                 seed: int = 0) -> None:
        self.latency = latency
        self.drop_rate = drop_rate
        self.rng = random.Random(seed)
        self.pending: List[Message] = []
        self.dead: Set[int] = set()
        self.partitions: List[Set[int]] = []
        self.sent = 0
        self.dropped = 0
        self.delivered = 0

    # ---- topology & faults --------------------------------------------
    def crash(self, node_id: int) -> None:
        self.dead.add(node_id)

    def revive(self, node_id: int) -> None:
        self.dead.discard(node_id)

    def is_dead(self, node_id: int) -> bool:
        return node_id in self.dead

    def partition(self, groups: List[Set[int]]) -> None:
        """Split nodes into isolated groups; cross-group RPCs are dropped."""
        self.partitions = [set(g) for g in groups]

    def heal(self) -> None:
        self.partitions = []

    def _same_partition(self, a: int, b: int) -> bool:
        if not self.partitions:
            return True
        ga = next((g for g in self.partitions if a in g), None)
        gb = next((g for g in self.partitions if b in g), None)
        return ga is not None and ga is gb

    # ---- message plumbing ---------------------------------------------
    def send(self, src: int, dst: int, rpc: Any, now: int) -> None:
        self.sent += 1
        name = type(rpc).__name__
        if self.is_dead(src) or self.is_dead(dst):
            self.dropped += 1
            return
        if not self._same_partition(src, dst):
            self.dropped += 1
            return
        if self.drop_rate and self.rng.random() < self.drop_rate:
            self.dropped += 1
            return
        lo, hi = self.latency
        delay = self.rng.randint(lo, hi)
        self.pending.append(Message(src, dst, rpc, now + delay, name))

    def deliver(self, now: int) -> Dict[int, List[Tuple[int, Any]]]:
        """Release messages due at ``now``; return {dst: [(src, rpc), ...]}."""
        due = [m for m in self.pending if m.deliver_tick <= now]
        if not due:
            return {}
        self.pending = [m for m in self.pending if m.deliver_tick > now]
        out: Dict[int, List[Tuple[int, Any]]] = {}
        for m in due:
            if self.is_dead(m.dst) or not self._same_partition(m.src, m.dst):
                self.dropped += 1
                continue
            self.delivered += 1
            out.setdefault(m.dst, []).append((m.src, m.rpc))
        return out

    def stats(self) -> Dict[str, int]:
        return {
            "sent": self.sent, "delivered": self.delivered,
            "dropped": self.dropped, "in_flight": len(self.pending),
        }
