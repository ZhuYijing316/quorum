"""Cluster driver: advances logical time, delivers RPCs and injects faults."""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from .network import SimNetwork
from .protocol import RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply, StateMachine
from .raft import RaftNode, LEADER


class Cluster:
    """A simulated Raft cluster with deterministic tick-based execution."""

    def __init__(self, size: int = 5, latency: tuple = (1, 3),
                 drop_rate: float = 0.0, election_timeout: int = 15,
                 heartbeat_interval: int = 4, seed: int = 7) -> None:
        self.size = size
        self.network = SimNetwork(latency=latency, drop_rate=drop_rate, seed=seed)
        self.ids = list(range(size))
        self.sms: Dict[int, StateMachine] = {i: StateMachine() for i in self.ids}
        self.nodes: Dict[int, RaftNode] = {
            i: RaftNode(i, self.ids, self.network, self.sms[i],
                        election_timeout=election_timeout,
                        heartbeat_interval=heartbeat_interval, seed=seed)
            for i in self.ids
        }
        self.now = 0
        self.checkpoints: Dict[int, Any] = {}

    # ---- time ----------------------------------------------------------
    def tick(self, steps: int = 1) -> None:
        for _ in range(steps):
            self.now += 1
            delivered = self.network.deliver(self.now)
            for dst, msgs in delivered.items():
                node = self.nodes[dst]
                for src, rpc in msgs:
                    self._dispatch(node, src, rpc, self.now)
            for node in self.nodes.values():
                if not self.network.is_dead(node.id):
                    node.tick(self.now)

    @staticmethod
    def _dispatch(node: RaftNode, src: int, rpc: Any, now: int) -> None:
        if isinstance(rpc, RequestVote):
            node.on_request_vote(rpc, src, now)
        elif isinstance(rpc, RequestVoteReply):
            node.on_request_vote_reply(rpc, src, now)
        elif isinstance(rpc, AppendEntries):
            node.on_append_entries(rpc, src, now)
        elif isinstance(rpc, AppendEntriesReply):
            node.on_append_entries_reply(rpc, src, now)
        else:
            raise TypeError(f"unknown RPC {rpc!r}")

    def advance_until(self, predicate: Callable[["Cluster"], bool],
                      max_ticks: int = 2000) -> bool:
        """Tick until ``predicate`` holds. Returns True on success."""
        for _ in range(max_ticks):
            if predicate(self):
                return True
            self.tick()
        return predicate(self)

    # ---- convenience predicates ---------------------------------------
    def leader(self) -> Optional[int]:
        leaders = [n.id for n in self.nodes.values()
                   if n.role == LEADER and not self.network.is_dead(n.id)]
        return leaders[0] if len(leaders) == 1 else None

    def has_single_leader(self) -> bool:
        return self.leader() is not None

    def all_alive_commit(self, n: int) -> bool:
        return all(node.commit_index >= n for node in self.nodes.values()
                   if not self.network.is_dead(node.id))

    def committed_value(self, key: str) -> Any:
        leader = self.leader()
        if leader is None:
            return None
        return self.sms[leader].get(key)

    # ---- faults --------------------------------------------------------
    def crash(self, node_id: int) -> None:
        self.network.crash(node_id)
        self.checkpoints[node_id] = self.nodes[node_id].checkpoint()

    def revive(self, node_id: int) -> None:
        self.network.revive(node_id)
        node = self.nodes[node_id]
        # A real restart reloads persisted state and loses in-memory data.
        if node_id in self.checkpoints:
            node.restore(self.checkpoints[node_id])
        self.sms[node_id] = StateMachine()
        node.sm = self.sms[node_id]
        node.on_revive(self.now)

    def partition(self, groups: List[set]) -> None:
        self.network.partition(groups)

    def heal(self) -> None:
        self.network.heal()

    # ---- client --------------------------------------------------------
    def write(self, key: str, value: Any, max_ticks: int = 1000) -> bool:
        leader = self.leader()
        if leader is None:
            return False
        accepted = self.nodes[leader].submit(("set", key, value), self.now)
        if not accepted:
            return False
        # entry index is the leader's last log index at submit time
        target = self.nodes[leader].last_log_index
        return self.advance_until(lambda c: c.all_alive_commit(target), max_ticks)

    def delete(self, key: str, max_ticks: int = 1000) -> bool:
        leader = self.leader()
        if leader is None:
            return False
        self.nodes[leader].submit(("delete", key), self.now)
        target = self.nodes[leader].last_log_index
        return self.advance_until(lambda c: c.all_alive_commit(target), max_ticks)

    # ---- observation ---------------------------------------------------
    def snapshot(self) -> List[Dict[str, Any]]:
        return [dict(n.status(), dead=self.network.is_dead(n.id))
                for n in self.nodes.values()]

    def stats(self) -> Dict[str, int]:
        return self.network.stats()
