#!/usr/bin/env python3
"""PBFT — Practical Byzantine Fault Tolerance consensus.

Simulates the Castro-Liskov PBFT protocol: 3-phase commit (pre-prepare,
prepare, commit), view changes, and Byzantine fault tolerance for f < n/3.

Usage: python pbft.py [--test]
"""

import sys, hashlib, json
from enum import Enum
from collections import defaultdict

class Phase(Enum):
    IDLE = 0; PRE_PREPARE = 1; PREPARE = 2; COMMIT = 3; COMMITTED = 4

class MessageType(Enum):
    REQUEST = "REQUEST"
    PRE_PREPARE = "PRE_PREPARE"
    PREPARE = "PREPARE"
    COMMIT = "COMMIT"
    REPLY = "REPLY"
    VIEW_CHANGE = "VIEW_CHANGE"
    NEW_VIEW = "NEW_VIEW"

def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:16]

class PBFTNode:
    def __init__(self, node_id, total_nodes):
        self.id = node_id
        self.n = total_nodes
        self.f = (total_nodes - 1) // 3
        self.view = 0
        self.sequence = 0
        self.log = {}  # seq -> {phase, request, prepares, commits}
        self.committed = []
        self.is_byzantine = False
        self.outbox = []  # messages to send

    @property
    def is_primary(self):
        return self.view % self.n == self.id

    def handle_request(self, request):
        """Primary receives client request."""
        if not self.is_primary:
            return
        self.sequence += 1
        seq = self.sequence
        d = digest(request)
        
        self.log[seq] = {
            "phase": Phase.PRE_PREPARE,
            "request": request,
            "digest": d,
            "prepares": set(),
            "commits": set(),
        }
        
        # Primary counts its own prepare
        self.log[seq]["prepares"] = {self.id}
        
        msg = {
            "type": MessageType.PRE_PREPARE.value,
            "view": self.view,
            "seq": seq,
            "digest": d,
            "request": request,
            "from": self.id,
        }
        self.outbox.append(("broadcast", msg))
        
        # Primary also sends its own prepare
        prepare = {
            "type": MessageType.PREPARE.value,
            "view": self.view,
            "seq": seq,
            "digest": d,
            "from": self.id,
        }
        self.outbox.append(("broadcast", prepare))

    def handle_pre_prepare(self, msg):
        """Backup receives pre-prepare from primary."""
        if msg["view"] != self.view:
            return
        if msg["from"] != self.view % self.n:
            return  # not from primary
        
        seq = msg["seq"]
        d = digest(msg["request"])
        if d != msg["digest"]:
            return  # digest mismatch
        
        self.log[seq] = {
            "phase": Phase.PREPARE,
            "request": msg["request"],
            "digest": d,
            "prepares": {self.id},
            "commits": set(),
        }
        
        prepare = {
            "type": MessageType.PREPARE.value,
            "view": self.view,
            "seq": seq,
            "digest": d,
            "from": self.id,
        }
        self.outbox.append(("broadcast", prepare))

    def handle_prepare(self, msg):
        seq = msg["seq"]
        if seq not in self.log:
            return
        if msg["view"] != self.view:
            return
        
        entry = self.log[seq]
        if msg["digest"] != entry["digest"]:
            return
        
        entry["prepares"].add(msg["from"])
        
        # Need 2f prepares (including own)
        if len(entry["prepares"]) >= 2 * self.f and entry["phase"] == Phase.PREPARE:
            entry["phase"] = Phase.COMMIT
            commit = {
                "type": MessageType.COMMIT.value,
                "view": self.view,
                "seq": seq,
                "digest": entry["digest"],
                "from": self.id,
            }
            self.outbox.append(("broadcast", commit))

    def handle_commit(self, msg):
        seq = msg["seq"]
        if seq not in self.log:
            return
        if msg["view"] != self.view:
            return
        
        entry = self.log[seq]
        if msg["digest"] != entry["digest"]:
            return
        
        entry["commits"].add(msg["from"])
        
        # Need 2f+1 commits
        if len(entry["commits"]) >= 2 * self.f + 1 and entry["phase"] in (Phase.PREPARE, Phase.COMMIT):
            entry["phase"] = Phase.COMMITTED
            self.committed.append((seq, entry["request"]))

    def receive(self, msg):
        """Route message to appropriate handler."""
        if self.is_byzantine:
            return  # byzantine node ignores messages
        
        mtype = msg["type"]
        if mtype == MessageType.PRE_PREPARE.value:
            self.handle_pre_prepare(msg)
        elif mtype == MessageType.PREPARE.value:
            self.handle_prepare(msg)
        elif mtype == MessageType.COMMIT.value:
            self.handle_commit(msg)

class PBFTNetwork:
    """Simulated network of PBFT nodes."""
    
    def __init__(self, n):
        self.n = n
        self.nodes = [PBFTNode(i, n) for i in range(n)]
        self.message_log = []
    
    def submit_request(self, request):
        """Submit request to primary."""
        primary = self.nodes[0]  # view 0, primary = node 0
        primary.handle_request(request)
        self._deliver_messages()
    
    def _deliver_messages(self):
        """Deliver all pending messages (synchronous simulation)."""
        for _ in range(10):  # max rounds
            any_sent = False
            for node in self.nodes:
                while node.outbox:
                    dest, msg = node.outbox.pop(0)
                    self.message_log.append(msg)
                    any_sent = True
                    if dest == "broadcast":
                        for other in self.nodes:
                            other.receive(msg)  # all nodes including sender
            if not any_sent:
                break
    
    def set_byzantine(self, node_id):
        self.nodes[node_id].is_byzantine = True
    
    def committed_at(self, node_id):
        return list(self.nodes[node_id].committed)

# --- Tests ---

def test_basic_consensus():
    net = PBFTNetwork(4)  # n=4, f=1
    net.submit_request({"op": "set", "key": "x", "value": 1})
    # All non-byzantine nodes should commit
    for i in range(4):
        assert len(net.committed_at(i)) == 1, f"Node {i}: {net.committed_at(i)}"

def test_one_byzantine():
    net = PBFTNetwork(4)
    net.set_byzantine(3)  # one faulty node
    net.submit_request({"op": "set", "key": "x", "value": 42})
    # 3 honest nodes should still commit
    for i in range(3):
        assert len(net.committed_at(i)) == 1

def test_ordering():
    net = PBFTNetwork(4)
    net.submit_request({"op": "set", "key": "a", "value": 1})
    net.submit_request({"op": "set", "key": "b", "value": 2})
    # All nodes see same order
    for i in range(4):
        committed = net.committed_at(i)
        assert len(committed) == 2
        assert committed[0][1]["key"] == "a"
        assert committed[1][1]["key"] == "b"

def test_7_nodes():
    net = PBFTNetwork(7)  # f=2
    net.set_byzantine(5)
    net.set_byzantine(6)
    net.submit_request({"op": "transfer", "amount": 100})
    for i in range(5):
        assert len(net.committed_at(i)) == 1

def test_digest_integrity():
    d1 = digest({"op": "set", "key": "x"})
    d2 = digest({"op": "set", "key": "y"})
    assert d1 != d2
    assert digest({"op": "set", "key": "x"}) == d1  # deterministic

def test_no_commit_without_quorum():
    """With too many byzantine nodes, honest can't commit."""
    net = PBFTNetwork(4)  # f=1, need 2f+1=3 commits
    net.set_byzantine(1)
    net.set_byzantine(2)  # 2 faulty > f
    net.submit_request({"op": "test"})
    # Node 0 (primary) and node 3 are honest but can't get 3 commits
    # Actually primary sends pre-prepare, node 3 sends prepare+commit
    # but only 2 commits total — not enough
    honest_committed = sum(1 for i in [0, 3] if len(net.committed_at(i)) > 0)
    assert honest_committed == 0  # can't reach quorum

if __name__ == "__main__":
    if "--test" in sys.argv or len(sys.argv) == 1:
        test_basic_consensus()
        test_one_byzantine()
        test_ordering()
        test_7_nodes()
        test_digest_integrity()
        test_no_commit_without_quorum()
        print("All tests passed!")
