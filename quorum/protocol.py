"""Core data structures shared by the Raft node, network and state machine."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class LogEntry:
    """A single replicated-log entry. Indexes are 1-based."""
    index: int
    term: int
    command: Any = None

    def __repr__(self) -> str:
        cmd = "" if self.command is None else f" {self.command!r}"
        return f"L{self.index}/t{self.term}{cmd}"


@dataclass
class PersistentState:
    """The state a Raft node must persist before responding to an RPC."""
    current_term: int = 0
    voted_for: Optional[int] = None
    log: List[LogEntry] = field(default_factory=list)


@dataclass
class RequestVote:
    term: int
    candidate_id: int
    last_log_index: int
    last_log_term: int


@dataclass
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass
class AppendEntries:
    term: int
    leader_id: int
    prev_log_index: int
    prev_log_term: int
    entries: List[LogEntry]
    leader_commit: int


@dataclass
class AppendEntriesReply:
    term: int
    success: bool
    match_index: int = 0
    conflict_index: int = 0
    conflict_term: int = 0


class StateMachine:
    """Deterministic KV state machine that applies committed log entries."""

    def __init__(self) -> None:
        self.data: Dict[str, Any] = {}
        self.applied: List[Any] = []
        self.apply_count = 0

    def apply(self, command: Any) -> None:
        if command is None:
            return
        op = command[0]
        if op == "set":
            self.data[command[1]] = command[2]
        elif op == "delete":
            self.data.pop(command[1], None)
        elif op == "noop":
            pass
        else:
            raise ValueError(f"unknown state-machine command: {command!r}")
        self.applied.append(command)
        self.apply_count += 1

    def get(self, key: str) -> Any:
        return self.data.get(key)

    def snapshot(self) -> Dict[str, Any]:
        return dict(self.data)
