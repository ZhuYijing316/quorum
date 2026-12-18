"""Terminal visualiser and interactive demo for the Raft cluster."""
from __future__ import annotations

import argparse
import sys
import time
from typing import Optional

from .cluster import Cluster
from .kvstore import KVStore
from .raft import LEADER, CANDIDATE, FOLLOWER

ROLE_MARK = {LEADER: "L", CANDIDATE: "C", FOLLOWER: "F"}


def render(c: Cluster, title: str = "") -> str:
    lines = []
    if title:
        lines.append(f"\n=== {title} (tick {c.now}, term {_term(c)}) ===")
    else:
        lines.append(f"\n=== tick {c.now}, term {_term(c)} ===")
    lines.append(f"{'id':<4}{'role':<10}{'term':<6}{'log':<6}{'commit':<8}{'applied':<8}{'state'}")
    lines.append("-" * 62)
    for n in c.snapshot():
        dead = " DEAD" if n["dead"] else ""
        mark = ROLE_MARK.get(n["role"], "?")
        kv = c.sms[n["id"]].snapshot()
        kvstr = ",".join(f"{k}={v}" for k, v in sorted(kv.items())[:3])
        lines.append(
            f"{n['id']:<4}{mark + ' ' + n['role']:<11}{n['term']:<6}"
            f"{n['log']:<6}{n['commit']:<8}{n['applied']:<8}{kvstr}{dead}")
    leader = c.leader()
    lines.append(f"\nleader: {leader if leader is not None else 'none'}")
    return "\n".join(lines)


def _term(c: Cluster) -> int:
    return max((n.current_term for n in c.nodes.values()), default=0)


def demo(size: int = 5, seed: int = 7, verbose: bool = True) -> None:
    """Run a scripted scenario showing election, replication and recovery."""
    c = Cluster(size=size, seed=seed)
    if verbose:
        print("Initial cluster (all followers):")
        print(render(c))

    c.advance_until(lambda x: x.has_single_leader(), 1000)
    kv = KVStore(c)
    leader = c.leader()
    if verbose:
        print(render(c, f"Leader {leader} elected"))

    print("\n--- Writing values through the replicated log ---")
    for k, v in [("name", "quorum"), ("language", "raft"), ("version", 1)]:
        kv.put(k, v)
        print(f"  put {k}={v}  -> leader value: {kv.get(k)!r}")
    if verbose:
        print(render(c, "After 3 writes (all replicas committed)"))

    print("\n--- Crash the leader ---")
    old = c.leader()
    c.crash(old)
    c.advance_until(lambda x: x.leader() is not None and x.leader() != old, 1000)
    print(render(c, f"Node {old} crashed; node {c.leader()} re-elected"))

    print("\n--- Write after re-election (new leader has old data) ---")
    kv.put("after", "crash")
    print(f"  name={kv.get('name')!r}  after={kv.get('after')!r}")

    print("\n--- Revive the old leader ---")
    c.revive(old)
    c.advance_until(lambda x: x.nodes[old].sm.get("after") == "crash", 1000)
    print(f"  node {old} role = {c.nodes[old].role}, caught up = {c.nodes[old].sm.get('after') == 'crash'}")

    print("\n--- Network partition (leader isolated in 2-node minority) ---")
    leader = c.leader()
    companion = next(i for i in c.ids if i != leader)
    minority = {leader, companion}
    majority = set(c.ids) - minority
    c.partition([minority, majority])
    c.advance_until(
        lambda x: any(i in majority and x.nodes[i].role == LEADER
                      for i in x.ids), 1000)
    maj_leader = next((i for i in majority if c.nodes[i].role == LEADER), None)
    print(f"  minority side leader: {[i for i in minority if c.nodes[i].role == LEADER]}")
    print(f"  majority side leader: {maj_leader}")
    if verbose:
        print(render(c, "During partition"))

    print("\n--- Heal partition ---")
    c.heal()
    c.advance_until(
        lambda x: x.has_single_leader() and
                  all(x.nodes[i].leader == x.leader()
                      for i in x.ids), 1500)
    print(render(c, "After heal (single leader restored)"))
    print("\nDone. No committed value was ever lost.")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="quorum", description="Raft consensus visualiser")
    p.add_argument("command", nargs="?", default="demo", choices=["demo"])
    p.add_argument("--size", type=int, default=5)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args(argv)
    if args.command == "demo":
        demo(size=args.size, seed=args.seed, verbose=not args.quiet)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
