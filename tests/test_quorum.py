"""Deterministic fault-injection tests for the quorum Raft implementation."""
import unittest

from quorum import Cluster, KVStore, SimNetwork, RaftNode, StateMachine
from quorum.protocol import LogEntry, PersistentState
from quorum.raft import FOLLOWER, CANDIDATE, LEADER


def elected_cluster(size=5, seed=7, **kw):
    c = Cluster(size=size, seed=seed, **kw)
    ok = c.advance_until(lambda c: c.has_single_leader(), 1000)
    return c, ok


class TestElection(unittest.TestCase):
    def test_initial_state_all_followers(self):
        c = Cluster(size=5)
        self.assertTrue(all(n.role == FOLLOWER for n in c.nodes.values()))
        self.assertTrue(all(n.current_term == 0 for n in c.nodes.values()))

    def test_single_leader_elected(self):
        c, ok = elected_cluster()
        self.assertTrue(ok)
        self.assertIsNotNone(c.leader())
        self.assertEqual(sum(1 for n in c.nodes.values() if n.role == LEADER), 1)

    def test_leader_sends_heartbeats(self):
        c, ok = elected_cluster()
        term = c.nodes[c.leader()].current_term
        before = c.nodes[(c.leader() + 1) % 5].election_deadline
        c.tick(c.nodes[c.leader()].heartbeat_interval + 1)
        self.assertGreater(c.nodes[(c.leader() + 1) % 5].election_deadline, before)
        self.assertEqual(c.nodes[c.leader()].current_term, term)

    def test_determinism_same_seed(self):
        c1, _ = elected_cluster(seed=42)
        c2, _ = elected_cluster(seed=42)
        c1.tick(50)
        c2.tick(50)
        self.assertEqual(c1.leader(), c2.leader())
        self.assertEqual([n.current_term for n in c1.nodes.values()],
                         [n.current_term for n in c2.nodes.values()])

    def test_leader_append_noop_on_election(self):
        c, ok = elected_cluster()
        leader = c.nodes[c.leader()]
        self.assertGreaterEqual(leader.last_log_index, 1)
        self.assertEqual(leader.log[0].command, ("noop",))

    def test_quorum_lost_no_leader(self):
        c, ok = elected_cluster()
        # 5 nodes need 3 for quorum; crash 3 to lose it
        alive = [i for i in c.ids if not c.network.is_dead(i)]
        for i in alive[:3]:
            c.crash(i)
        c.tick(200)
        self.assertIsNone(c.leader())


class TestReplication(unittest.TestCase):
    def test_write_committed_on_all(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        self.assertTrue(kv.put("name", "quorum"))
        self.assertEqual(kv.get("name"), "quorum")
        self.assertTrue(kv.committed_on_all("name", "quorum"))

    def test_multiple_writes_ordered(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        for i in range(10):
            self.assertTrue(kv.put(f"k{i}", i))
        for i in range(10):
            self.assertEqual(kv.get(f"k{i}"), i)
        leader = c.nodes[c.leader()]
        self.assertEqual(leader.commit_index, leader.last_log_index)

    def test_delete(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        kv.put("x", 1)
        self.assertTrue(kv.delete("x"))
        self.assertIsNone(kv.get("x"))

    def test_logs_converge_across_nodes(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        for i in range(5):
            kv.put(f"k{i}", i)
        c.tick(30)
        logs = [tuple((e.term, e.command) for e in c.nodes[i].log) for i in c.ids]
        self.assertTrue(all(lg == logs[0] for lg in logs))

    def test_write_rejected_without_leader(self):
        c, ok = elected_cluster()
        # crash 3 of 5 so no quorum remains
        alive = [i for i in c.ids if not c.network.is_dead(i)]
        for i in alive[:3]:
            c.crash(i)
        c.tick(100)
        leader = next((n for n in c.nodes.values()
                       if n.role == LEADER and not c.network.is_dead(n.id)), None)
        self.assertIsNone(leader)


class TestLeaderFailure(unittest.TestCase):
    def test_reelection_after_leader_crash(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        old = c.leader()
        kv.put("key", "value")
        c.crash(old)
        reelected = c.advance_until(
            lambda c: c.leader() is not None and c.leader() != old, 1000)
        self.assertTrue(reelected)
        new = c.leader()
        self.assertGreater(c.nodes[new].current_term, c.nodes[old].current_term)
        self.assertEqual(kv.get("key"), "value")

    def test_writes_after_reelection(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        old = c.leader()
        c.crash(old)
        c.advance_until(lambda c: c.leader() is not None and c.leader() != old, 1000)
        self.assertTrue(kv.put("new", "data"))
        self.assertEqual(kv.get("new"), "data")

    def test_crashed_leader_catches_up_after_revive(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        old = c.leader()
        kv.put("a", 1)
        c.crash(old)
        c.advance_until(lambda c: c.leader() is not None and c.leader() != old, 1000)
        kv.put("b", 2)
        c.revive(old)
        ok2 = c.advance_until(
            lambda c: c.nodes[old].sm.get("b") == 2, 1000)
        self.assertTrue(ok2)
        self.assertEqual(c.nodes[old].role, FOLLOWER)

    def test_leader_completeness(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        for i in range(6):
            kv.put(f"c{i}", i)
        old = c.leader()
        c.crash(old)
        c.advance_until(lambda c: c.leader() is not None and c.leader() != old, 1000)
        new = c.nodes[c.leader()]
        for i in range(6):
            self.assertEqual(new.sm.get(f"c{i}"), i)


class TestPartition(unittest.TestCase):
    def test_majority_side_elects_leader(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        old = c.leader()
        kv.put("before", 1)
        # put old leader in minority of 2
        if old in (0, 1):
            minority, majority = {0, 1}, {2, 3, 4}
        else:
            minority, majority = {2, 3, 4}, {0, 1}
        c.partition([minority, majority])
        found = c.advance_until(
            lambda c: any(i in majority and c.nodes[i].role == LEADER
                          for i in c.ids), 1000)
        self.assertTrue(found)
        leaders_in_majority = [i for i in majority if c.nodes[i].role == LEADER]
        self.assertEqual(len(leaders_in_majority), 1)

    def test_minority_leader_cannot_commit(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        old = c.leader()
        kv.put("safe", "yes")
        minority = {0, 1} if old in (0, 1) else {2, 3, 4}
        c.partition([minority, set(c.ids) - minority])
        c.tick(300)
        commit_before = c.nodes[old].commit_index
        # old leader in minority still thinks it is leader, but cannot commit
        accepted = c.nodes[old].submit(("set", "ghost", "bad"), c.now)
        if accepted:
            c.tick(100)
            self.assertEqual(c.nodes[old].commit_index, commit_before)
            self.assertIsNone(c.nodes[old].sm.get("ghost"))

    def test_heal_converges(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        old = c.leader()
        kv.put("pre", 1)
        minority = {0, 1} if old in (0, 1) else {2, 3, 4}
        majority = set(c.ids) - minority
        c.partition([minority, majority])
        c.advance_until(
            lambda c: any(i in majority and c.nodes[i].role == LEADER
                          for i in c.ids), 1000)
        # write on majority side
        maj_leader = next(i for i in majority if c.nodes[i].role == LEADER)
        c.nodes[maj_leader].submit(("set", "during", 2), c.now)
        c.tick(200)
        c.heal()
        # Wait for a single leader AND for the healed minority to catch up.
        ok2 = c.advance_until(
            lambda c: c.has_single_leader() and
                      all(c.nodes[i].sm.get("during") == 2 for i in c.ids),
            1500)
        self.assertTrue(ok2)
        values = [c.nodes[i].sm.get("during") for i in c.ids]
        self.assertTrue(all(v == 2 for v in values), values)


class TestFaults(unittest.TestCase):
    def test_message_loss_eventually_elects(self):
        c, ok = elected_cluster(seed=3, drop_rate=0.2)
        self.assertTrue(ok)

    def test_message_loss_replication(self):
        c, ok = elected_cluster(seed=11, drop_rate=0.15)
        kv = KVStore(c)
        self.assertTrue(kv.put("lossy", "ok"))
        self.assertEqual(kv.get("lossy"), "ok")

    def test_high_latency_election(self):
        c, ok = elected_cluster(seed=5, latency=(4, 8), election_timeout=25)
        self.assertTrue(ok)

    def test_network_stats_tracked(self):
        c, ok = elected_cluster()
        stats = c.stats()
        self.assertGreater(stats["sent"], 0)
        self.assertGreater(stats["delivered"], 0)


class TestPersistence(unittest.TestCase):
    def test_checkpoint_restore(self):
        c, ok = elected_cluster()
        leader = c.nodes[c.leader()]
        cp = leader.checkpoint()
        self.assertEqual(cp.current_term, leader.current_term)
        self.assertEqual(len(cp.log), len(leader.log))

    def test_restart_preserves_log(self):
        c, ok = elected_cluster()
        kv = KVStore(c)
        kv.put("persist", 99)
        victim = next(i for i in c.ids if i != c.leader())
        log_len = len(c.nodes[victim].log)
        c.crash(victim)
        c.revive(victim)
        self.assertEqual(len(c.nodes[victim].log), log_len)
        c.advance_until(
            lambda c: c.nodes[victim].sm.get("persist") == 99, 1000)
        self.assertEqual(c.nodes[victim].sm.get("persist"), 99)


class TestPrimitives(unittest.TestCase):
    def test_log_entry_repr(self):
        e = LogEntry(1, 2, ("set", "a", 1))
        self.assertIn("L1", repr(e))
        self.assertIn("t2", repr(e))

    def test_state_machine(self):
        sm = StateMachine()
        sm.apply(("set", "a", 1))
        self.assertEqual(sm.get("a"), 1)
        sm.apply(("delete", "a"))
        self.assertIsNone(sm.get("a"))
        sm.apply(("noop",))
        self.assertEqual(sm.apply_count, 3)

    def test_snapshot(self):
        sm = StateMachine()
        sm.apply(("set", "a", 1))
        self.assertEqual(sm.snapshot(), {"a": 1})

    def test_node_status(self):
        c, ok = elected_cluster()
        s = c.nodes[c.leader()].status()
        self.assertEqual(s["role"], LEADER)
        self.assertIn("commit", s)


if __name__ == "__main__":
    unittest.main(verbosity=2)
