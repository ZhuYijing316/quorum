"""quorum - a from-scratch Raft consensus engine with a replicated KV store.

All logic is pure Python with no external dependencies. Time is logical
(ticks) and the network is simulated, so elections and failures are fully
deterministic and reproducible from a seed.
"""
from .protocol import (
    LogEntry, PersistentState, StateMachine,
    RequestVote, RequestVoteReply, AppendEntries, AppendEntriesReply,
)
from .network import SimNetwork, Message
from .raft import RaftNode, FOLLOWER, CANDIDATE, LEADER
from .cluster import Cluster
from .kvstore import KVStore

__version__ = "0.1.0"

__all__ = [
    "LogEntry", "PersistentState", "StateMachine",
    "RequestVote", "RequestVoteReply", "AppendEntries", "AppendEntriesReply",
    "SimNetwork", "Message",
    "RaftNode", "FOLLOWER", "CANDIDATE", "LEADER",
    "Cluster", "KVStore",
]
