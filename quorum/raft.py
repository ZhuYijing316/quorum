"""Raft consensus node: leader election, log replication, commit and apply.

Implements the Raft algorithm (Ongaro & Ousterhout) as a tick-driven state
machine.  Time is logical (integer ticks) and all RPCs travel through
:class:`~quorum.network.SimNetwork`, so behaviour is fully deterministic.
"""
from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .network import SimNetwork
from .protocol import (
    AppendEntries, AppendEntriesReply, LogEntry, PersistentState,
    RequestVote, RequestVoteReply, StateMachine,
)

FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"


class RaftNode:
    """A single Raft replica."""

    def __init__(self, node_id: int, peers: List[int], network: SimNetwork,
                 state_machine: Optional[StateMachine] = None,
                 election_timeout: int = 15, election_jitter: int = 12,
                 heartbeat_interval: int = 4, seed: int = 0) -> None:
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.network = network
        self.sm = state_machine if state_machine is not None else StateMachine()
        self.rng = random.Random(seed + node_id * 1009)

        self.election_timeout = election_timeout
        self.election_jitter = election_jitter
        self.heartbeat_interval = heartbeat_interval

        # ---- persistent state -----------------------------------------
        self.current_term = 0
        self.voted_for: Optional[int] = None
        self.log: List[LogEntry] = []

        # ---- volatile state -------------------------------------------
        self.role = FOLLOWER
        self.leader_id: Optional[int] = None
        self.commit_index = 0
        self.last_applied = 0
        self.votes: set = set()
        self.next_index: Dict[int, int] = {}
        self.match_index: Dict[int, int] = {}
        self.election_deadline = self._new_election_deadline(0)
        self.heartbeat_deadline = 0

        # ---- observability --------------------------------------------
        self.election_count = 0
        self.elected_count = 0
        self.entries_appended = 0
        self.entries_applied = 0
        self.persist_writes = 0

    # ---- helpers -------------------------------------------------------
    def _new_election_deadline(self, now: int) -> int:
        return now + self.election_timeout + self.rng.randint(0, self.election_jitter)

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def term_at(self, index: int) -> int:
        return self.log[index - 1].term if 0 < index <= len(self.log) else 0

    def persist(self) -> None:
        self.persist_writes += 1

    def checkpoint(self) -> PersistentState:
        return PersistentState(self.current_term, self.voted_for, list(self.log))

    def restore(self, state: PersistentState) -> None:
        self.current_term = state.current_term
        self.voted_for = state.voted_for
        self.log = list(state.log)
        self.commit_index = 0
        self.last_applied = 0
        self.role = FOLLOWER
        self.leader_id = None
        self.votes = set()

    # ---- role transitions ---------------------------------------------
    def _become_follower(self, term: int, now: int) -> None:
        self.role = FOLLOWER
        self.current_term = term
        self.voted_for = None
        self.leader_id = None
        self.votes = set()
        self.election_deadline = self._new_election_deadline(now)
        self.persist()

    def _become_candidate(self, now: int) -> None:
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self.election_deadline = self._new_election_deadline(now)
        self.election_count += 1
        self.persist()
        req = RequestVote(self.current_term, self.id,
                          self.last_log_index, self.last_log_term)
        for peer in self.peers:
            self.network.send(self.id, peer, req, now)

    def _become_leader(self, now: int) -> None:
        self.role = LEADER
        self.leader_id = self.id
        self.elected_count += 1
        self.next_index = {p: self.last_log_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.heartbeat_deadline = now + self.heartbeat_interval
        # A leader immediately commits a no-op entry from its own term so that
        # prior-term entries can be safely committed (Raft section 5.4.2).
        self._append_local(("noop",), now)
        self._broadcast_append(now)

    def _append_local(self, command: Any, now: int) -> LogEntry:
        entry = LogEntry(self.last_log_index + 1, self.current_term, command)
        self.log.append(entry)
        self.entries_appended += 1
        self.persist()
        return entry

    # ---- election RPCs -------------------------------------------------
    def on_request_vote(self, req: RequestVote, src: int, now: int) -> None:
        granted = False
        if req.term > self.current_term:
            self._become_follower(req.term, now)
        if req.term == self.current_term:
            up_to_date = (req.last_log_term > self.last_log_term or
                          (req.last_log_term == self.last_log_term and
                           req.last_log_index >= self.last_log_index))
            can_vote = self.voted_for in (None, req.candidate_id)
            if can_vote and up_to_date:
                self.voted_for = req.candidate_id
                self.election_deadline = self._new_election_deadline(now)
                self.persist()
                granted = True
        self.network.send(self.id, src,
                          RequestVoteReply(self.current_term, granted), now)

    def on_request_vote_reply(self, rep: RequestVoteReply, src: int,
                              now: int) -> None:
        if rep.term > self.current_term:
            self._become_follower(rep.term, now)
            return
        if self.role != CANDIDATE or rep.term != self.current_term:
            return
        if rep.vote_granted:
            self.votes.add(src)
            if len(self.votes) > len(self.peers) // 2:
                self._become_leader(now)

    # ---- log replication RPCs -----------------------------------------
    def on_append_entries(self, ae: AppendEntries, src: int, now: int) -> None:
        ok = False
        if ae.term > self.current_term:
            self._become_follower(ae.term, now)
        if ae.term == self.current_term:
            self.role = FOLLOWER
            self.leader_id = ae.leader_id
            self.election_deadline = self._new_election_deadline(now)
            # consistency check
            if ae.prev_log_index == 0 or (
                ae.prev_log_index <= len(self.log) and
                self.term_at(ae.prev_log_index) == ae.prev_log_term
            ):
                idx = ae.prev_log_index
                for entry in ae.entries:
                    idx += 1
                    if idx <= len(self.log):
                        if self.term_at(idx) != entry.term:
                            self.log = self.log[:idx - 1]
                            self.log.append(entry)
                            self.entries_appended += 1
                    else:
                        self.log.append(entry)
                        self.entries_appended += 1
                self.persist()
                if ae.leader_commit > self.commit_index:
                    self.commit_index = min(ae.leader_commit, self.last_log_index)
                    self._apply_committed()
                ok = True
                reply = AppendEntriesReply(self.current_term, True,
                                           match_index=len(self.log))
            else:
                conflict_index = min(ae.prev_log_index, self.last_log_index + 1)
                conflict_term = self.term_at(conflict_index)
                reply = AppendEntriesReply(self.current_term, False,
                                           conflict_index=conflict_index,
                                           conflict_term=conflict_term)
        else:
            reply = AppendEntriesReply(self.current_term, False)
        self.network.send(self.id, src, reply, now)

    def on_append_entries_reply(self, rep: AppendEntriesReply, src: int,
                                now: int) -> None:
        if rep.term > self.current_term:
            self._become_follower(rep.term, now)
            return
        if self.role != LEADER or rep.term != self.current_term:
            return
        if rep.success:
            self.match_index[src] = max(self.match_index.get(src, 0),
                                        rep.match_index)
            self.next_index[src] = self.match_index[src] + 1
            self._advance_commit()
        else:
            # fast backup using conflict hints
            if rep.conflict_term > 0:
                local = [i for i, e in enumerate(self.log, 1)
                         if e.term == rep.conflict_term]
                if local:
                    self.next_index[src] = local[-1] + 1
                else:
                    self.next_index[src] = max(1, rep.conflict_index)
            else:
                self.next_index[src] = max(1, self.next_index.get(src, 2) - 1)
            self.next_index[src] = max(1, self.next_index[src])
            self._send_append(src, now)

    def _advance_commit(self) -> None:
        for n in range(self.last_log_index, self.commit_index, -1):
            if self.term_at(n) != self.current_term:
                continue
            count = 1 + sum(1 for p in self.peers
                            if self.match_index.get(p, 0) >= n)
            if count > len(self.peers) // 2:
                self.commit_index = n
                self._apply_committed()
                break

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied - 1]
            self.sm.apply(entry.command)
            self.entries_applied += 1

    # ---- leader->follower replication ----------------------------------
    def _send_append(self, peer: int, now: int) -> None:
        nxt = self.next_index.get(peer, self.last_log_index + 1)
        prev = nxt - 1
        entries = list(self.log[nxt - 1:]) if nxt <= self.last_log_index else []
        ae = AppendEntries(self.current_term, self.id, prev,
                           self.term_at(prev), entries, self.commit_index)
        self.network.send(self.id, peer, ae, now)

    def _broadcast_append(self, now: int) -> None:
        for peer in self.peers:
            self._send_append(peer, now)

    # ---- client & driver -----------------------------------------------
    def submit(self, command: Any, now: int) -> bool:
        """Propose a command. Only the leader accepts client writes."""
        if self.role != LEADER:
            return False
        self._append_local(command, now)
        self._broadcast_append(now)
        return True

    def tick(self, now: int) -> None:
        if self.role == LEADER:
            if now >= self.heartbeat_deadline:
                self._broadcast_append(now)
                self.heartbeat_deadline = now + self.heartbeat_interval
                # nudge replication of any entries followers are missing
                for peer in self.peers:
                    if self.next_index.get(peer, 0) <= self.last_log_index:
                        self._send_append(peer, now)
        else:
            if now >= self.election_deadline:
                self._become_candidate(now)

    def on_revive(self, now: int) -> None:
        """Called after a crash: restart as a follower with persisted state."""
        self.role = FOLLOWER
        self.leader_id = None
        self.votes = set()
        self.next_index = {}
        self.match_index = {}
        self.election_deadline = self._new_election_deadline(now)
        self.commit_index = 0
        self.last_applied = 0
        # Persisted log (including no-op entries) is preserved verbatim;
        # dropping entries here would corrupt log indexes on recovery.

    def status(self) -> Dict[str, Any]:
        return {
            "id": self.id, "role": self.role, "term": self.current_term,
            "leader": self.leader_id, "log": self.last_log_index,
            "commit": self.commit_index, "applied": self.last_applied,
            "votes": len(self.votes),
        }
