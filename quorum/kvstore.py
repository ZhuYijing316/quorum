"""Client-facing, linearly-consistent key-value store on top of Raft."""
from __future__ import annotations

from typing import Any, Optional

from .cluster import Cluster
from .raft import LEADER


class KVStore:
    """A thin client that routes reads/writes through the Raft leader.

    Writes go through the replicated log (linearizable). Reads are served by
    the leader's state machine, which is safe as long as the leader is valid.
    """

    def __init__(self, cluster: Cluster, timeout: int = 1500) -> None:
        self.cluster = cluster
        self.timeout = timeout

    def _leader_node(self):
        leader = self.cluster.leader()
        return self.cluster.nodes[leader] if leader is not None else None

    def put(self, key: str, value: Any) -> bool:
        return self.cluster.write(key, value, max_ticks=self.timeout)

    def delete(self, key: str) -> bool:
        return self.cluster.delete(key, max_ticks=self.timeout)

    def get(self, key: str) -> Any:
        node = self._leader_node()
        if node is None:
            return None
        return node.sm.get(key)

    def wait_stable_leader(self, max_ticks: int = 1500) -> Optional[int]:
        self.cluster.advance_until(lambda c: c.has_single_leader(), max_ticks)
        return self.cluster.leader()

    def committed_on_all(self, key: str, value: Any) -> bool:
        """Verify the value has been applied on every live replica."""
        for node in self.cluster.nodes.values():
            if self.cluster.network.is_dead(node.id):
                continue
            if node.sm.get(key) != value:
                return False
        return True

    def majority(self) -> int:
        return self.cluster.size // 2 + 1
