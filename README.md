# quorum

> A from-scratch **Raft consensus engine** in pure Python, with a replicated
> key-value store and deterministic fault-injection tests. No external
> dependencies, no `sqlite`, no networking libraries — just the algorithm.

`quorum` implements the Raft consensus algorithm (Ongaro & Ousterhout, 2014)
as a tick-driven state machine. Multiple replicas agree on an ordered log even
when nodes crash, messages are lost, or the network splits into partitions.
A key-value state machine is built on top of the replicated log to show the
whole thing actually works.

This is the kind of project used to teach distributed systems in MIT 6.824 /
CMU 15-440. Everything here — leader election, log replication, commit rules,
safety, persistence, and the test harness — is written by hand.

---

## Why this project is hard

Most "Raft implementations" you find online are either wrappers around a
library or toy demos that ignore the safety rules. This one tackles the parts
that make consensus genuinely difficult:

- **Split-brain safety**: a leader in a minority partition must not commit.
- **Log matching**: conflicting entries from stale leaders must be truncated.
- **Leader completeness**: a new leader must contain every committed entry.
- **Commit rule**: only entries from the current term may be committed by
  counting replicas (Raft §5.4.2), which is why a fresh leader first appends a
  no-op entry.
- **Determinism under faults**: with a fixed seed, crashes / drops / partitions
  produce byte-for-byte identical runs, so bugs are reproducible.

---

## Quick start

```bash
# run the scripted demo (election -> writes -> crash -> re-election -> partition)
python -m quorum.cli demo

# smaller cluster, different random seed
python -m quorum.cli demo --size 3 --seed 42

# run the test suite
python -m unittest discover -s tests
```

No `pip install` needed — only the Python standard library.

---

## Usage as a library

```python
from quorum import Cluster, KVStore

# 5 replicas, network latency 1-3 ticks, deterministic seed 7
cluster = Cluster(size=5, latency=(1, 3), seed=7)
cluster.advance_until(lambda c: c.has_single_leader(), 1000)

kv = KVStore(cluster)
kv.put("name", "quorum")      # replicated + committed on a majority
print(kv.get("name"))         # 'quorum'

# inject a fault: crash the leader
old = cluster.leader()
cluster.crash(old)
cluster.advance_until(lambda c: c.leader() is not None and c.leader() != old, 1000)
print("re-elected leader:", cluster.leader())
```

---

## Architecture

```
                    ┌──────────────────────────────────────┐
                    │              Cluster                  │
                    │  advance_until() / tick() / write()   │
                    └──────────────┬───────────────────────┘
                                   │ drives
        ┌──────────────────────────┼──────────────────────────┐
        │                          │                          │
   ┌────▼────┐               ┌─────▼─────┐             ┌──────▼─────┐
   │ RaftNode│  <-- RPC -->  │SimNetwork │  <--RPC-->  │  RaftNode  │
   │  × 5    │               │ crash     │             │   × N      │
   └────┬────┘               │ partition │             └──────┬─────┘
        │                    │ drop/delay                     │
        │                    └───────────┘                    │
   ┌────▼─────┐                                          ┌─────▼─────┐
   │ Log +    │                                          │StateMachine│
   │ commitIdx│                                          │    (KV)    │
   └──────────┘                                          └────────────┘
```

| Module | Responsibility |
|--------|----------------|
| `protocol.py` | `LogEntry`, RPC dataclasses, persistent state, KV state machine |
| `network.py` | Deterministic message scheduling with latency, drops, partitions and crashes |
| `raft.py` | The Raft node: elections, log replication, commit/apply, persistence |
| `cluster.py` | Tick driver, fault injection, `advance_until`, client `write` |
| `kvstore.py` | Client-facing linearly-consistent KV API |
| `cli.py` | Terminal visualiser for the full fault scenario |

### How a write flows

1. Client calls `kv.put(k, v)` → `Cluster.write()`.
2. Leader appends `("set", k, v)` to its log (term = current term).
3. Leader sends `AppendEntries` to all followers with `prev_log_index`.
4. Followers verify the previous entry matches; on success append and reply.
5. Once a **majority** has the entry and it is from the leader's current term,
   the leader advances `commit_index` and applies it to its state machine.
6. `commit_index` propagates via subsequent heartbeats; followers apply too.

### Key Raft mechanisms implemented

- **RequestVote / AppendEntries** RPCs with term-based leader authority.
- **Randomized election timeouts** to avoid split votes.
- **Heartbeats** (empty `AppendEntries`) to suppress follower elections.
- **Log backtracking on conflict** using `conflict_term` / `conflict_index` hints.
- **No-op entry on election** so prior-term entries can be safely committed.
- **Persistent term / vote / log** with checkpoint/restore on crash+revive.
- **Linearizable writes** — only the current leader accepts client commands.

---

## Fault-injection test suite

28 tests, all deterministic. Highlights:

| Test | What it proves |
|------|----------------|
| `test_single_leader_elected` | Safety: at most one leader per term |
| `test_determinism_same_seed` | Same seed ⇒ identical execution |
| `test_write_committed_on_all` | Replication + commit + apply |
| `test_logs_converge_across_nodes` | All replicas end with identical logs |
| `test_reelection_after_leader_crash` | Liveness after leader failure |
| `test_leader_completeness` | New leader never loses committed entries |
| `test_crashed_leader_catches_up_after_revive` | Log repair for a stale replica |
| `test_majority_side_elects_leader` | Liveness in the majority partition |
| `test_minority_leader_cannot_commit` | **Split-brain safety** |
| `test_heal_converges` | Partition healing + state convergence |
| `test_message_loss_eventually_elects` | Liveness under 20% packet loss |
| `test_restart_preserves_log` | Persistence across restart |

```bash
$ python -m unittest discover -s tests
............................
Ran 28 tests in 0.01s

OK
```

---

## Resume / interview talking points

**One-line resume bullet (Chinese):**
> 从零实现 Raft 共识算法与分布式 KV 存储：确定性故障注入测试覆盖 Leader 选举、日志复制、脑裂防护与崩溃恢复，28 项测试全部通过。

**What an interviewer can dig into:**
- Why does a new leader append a no-op entry? (commit rule for prior-term entries)
- How do you prevent a stale leader from committing after a partition heals? (term comparison + majority quorum)
- How does conflict backtracking work and why is it faster than decrementing one index at a time?
- How do you make a distributed system test deterministic? (logical ticks + seeded PRNG + simulated network)

I can answer all of these from the code.

---

## Project structure

```
quorum/
├── quorum/
│   ├── __init__.py
│   ├── protocol.py      # data structures + state machine
│   ├── network.py       # deterministic simulated network & faults
│   ├── raft.py          # Raft node (the algorithm)
│   ├── cluster.py       # cluster driver & fault injection
│   ├── kvstore.py       # client-facing KV
│   └── cli.py           # terminal visualiser
├── tests/
│   └── test_quorum.py   # 28 fault-injection tests
└── README.md
```

## License

MIT
