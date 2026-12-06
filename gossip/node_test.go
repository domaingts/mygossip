package gossip

import (
	"testing"
	"time"
)

// newTestNode creates a node bound to an ephemeral port with shortened intervals for fast tests.
func newTestNode(t *testing.T, id string) *Node {
	t.Helper()

	n, err := NewNode(id, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewNode(%s) failed: %v", id, err)
	}

	// Tune timers before Start() to speed up convergence without data races.
	n.interval = 50 * time.Millisecond
	n.probeInterval = 100 * time.Millisecond
	n.ackTimeout = 50 * time.Millisecond
	n.suspectTimeout = 300 * time.Millisecond
	n.antiEntropyInterval = 500 * time.Millisecond
	n.tombstoneSyncTTL = 300 * time.Millisecond
	n.tombstoneReapTTL = 800 * time.Millisecond
	n.memberQueue = NewBroadcastQueue[Member](3, n.antiEntropyInterval)
	n.kvQueue = NewBroadcastQueue[KVEntry](3, n.antiEntropyInterval)

	n.Start()
	t.Cleanup(n.Stop)
	return n
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func getMember(n *Node, id string) (Member, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	m, ok := n.members[id]
	if !ok {
		return Member{}, false
	}
	return *m, true
}

func kvMapLen(n *Node) int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.kv)
}

// TestClusterDiscovery verifies transitive cluster discovery via chained joins (n4 -> n3 -> n2 -> n1).
func TestClusterDiscovery(t *testing.T) {
	n1 := newTestNode(t, "node-1")
	n2 := newTestNode(t, "node-2")
	n3 := newTestNode(t, "node-3")
	n4 := newTestNode(t, "node-4")

	for _, pair := range [][2]*Node{{n2, n1}, {n3, n2}, {n4, n3}} {
		if err := pair[0].Join(pair[1].Addr()); err != nil {
			t.Fatalf("%s failed to join %s: %v", pair[0].selfID, pair[1].selfID, err)
		}
	}

	nodes := []*Node{n1, n2, n3, n4}
	waitUntil(t, 3*time.Second, "all 4 nodes discover every member as Alive", func() bool {
		for _, n := range nodes {
			members := n.Members()
			if len(members) != 4 {
				return false
			}
			for _, m := range members {
				if m.State != StateAlive {
					return false
				}
			}
		}
		return true
	})
}

// TestFailureDetection verifies that stopping a node causes surviving peers to mark it Dead.
func TestFailureDetection(t *testing.T) {
	n1 := newTestNode(t, "node-1")
	n2 := newTestNode(t, "node-2")
	n3 := newTestNode(t, "node-3")

	if err := n2.Join(n1.Addr()); err != nil {
		t.Fatal(err)
	}
	if err := n3.Join(n2.Addr()); err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 3*time.Second, "initial 3-node convergence", func() bool {
		return len(n1.Members()) == 3 && len(n2.Members()) == 3 && len(n3.Members()) == 3
	})

	// Simulate abrupt node-3 crash.
	n3.Stop()

	waitUntil(t, 5*time.Second, "surviving nodes converge on node-3 as Dead", func() bool {
		m1, ok1 := getMember(n1, "node-3")
		m2, ok2 := getMember(n2, "node-3")
		return ok1 && ok2 && m1.State == StateDead && m2.State == StateDead
	})
}

// TestSelfRefutation verifies that a falsely suspected node bumps its incarnation and stays Alive.
func TestSelfRefutation(t *testing.T) {
	n1 := newTestNode(t, "node-1")
	n2 := newTestNode(t, "node-2")

	if err := n2.Join(n1.Addr()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 2*time.Second, "initial 2-node convergence", func() bool {
		return len(n1.Members()) == 2 && len(n2.Members()) == 2
	})

	// Inject a false Suspect rumor about node-2 directly to node-2.
	_ = n1.send(n2.Addr(), Message{
		Type:   MsgGossip,
		FromID: n1.selfID,
		Members: []Member{{
			ID:          n2.selfID,
			Addr:        n2.Addr(),
			State:       StateSuspect,
			Incarnation: 1,
		}},
	})

	waitUntil(t, 3*time.Second, "node-2 refutes suspicion and node-1 observes the higher incarnation", func() bool {
		self, okSelf := getMember(n2, "node-2")
		peer, okPeer := getMember(n1, "node-2")
		return okSelf && okPeer &&
			self.State == StateAlive && self.Incarnation >= 2 &&
			peer.State == StateAlive && peer.Incarnation == self.Incarnation
	})
}

// TestKVReplicationAndTombstoneGC verifies KV Set, update, tombstone Delete, and two-phase GC without resurrection.
func TestKVReplicationAndTombstoneGC(t *testing.T) {
	n1 := newTestNode(t, "node-1")
	n2 := newTestNode(t, "node-2")
	n3 := newTestNode(t, "node-3")

	if err := n2.Join(n1.Addr()); err != nil {
		t.Fatal(err)
	}
	if err := n3.Join(n2.Addr()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Second, "initial 3-node convergence", func() bool {
		return len(n1.Members()) == 3 && len(n2.Members()) == 3 && len(n3.Members()) == 3
	})

	nodes := []*Node{n1, n2, n3}

	// Step A: Write on node-1.
	n1.Set("env", "prod")
	waitUntil(t, 3*time.Second, "all nodes observe env=prod", func() bool {
		for _, n := range nodes {
			if v, ok := n.Get("env"); !ok || v != "prod" {
				return false
			}
		}
		return true
	})

	// Step B: Overwrite on node-2.
	n2.Set("env", "staging")
	waitUntil(t, 3*time.Second, "all nodes observe env=staging", func() bool {
		for _, n := range nodes {
			if v, ok := n.Get("env"); !ok || v != "staging" {
				return false
			}
		}
		return true
	})

	// Step C: Delete on node-3 (tombstone propagation).
	n3.Delete("env")
	waitUntil(t, 3*time.Second, "all nodes logically delete env", func() bool {
		for _, n := range nodes {
			if _, ok := n.Get("env"); ok {
				return false
			}
		}
		return true
	})

	// Step D: Wait for expired tombstones to be physically reaped from the underlying map.
	waitUntil(t, 4*time.Second, "expired tombstones are reaped on all nodes", func() bool {
		for _, n := range nodes {
			if kvMapLen(n) != 0 {
				return false
			}
		}
		return true
	})

	// Wait past another anti-entropy cycle to ensure tombstones do not ping-pong back.
	time.Sleep(700 * time.Millisecond)
	for _, n := range nodes {
		if got := kvMapLen(n); got != 0 {
			t.Fatalf("tombstone resurrected on %s: kv map len=%d", n.selfID, got)
		}
	}
}

// TestKVConflictTieBreaker verifies deterministic LWW conflict resolution independent of delivery order.
func TestKVConflictTieBreaker(t *testing.T) {
	n1 := newTestNode(t, "node-1")
	n2 := newTestNode(t, "node-2")

	eA := KVEntry{Key: "color", Value: "red", Version: 10, NodeID: "node-a"}
	eB := KVEntry{Key: "color", Value: "blue", Version: 10, NodeID: "node-b"}

	// Apply in opposite orders on n1 and n2.
	n1.mergeKV([]KVEntry{eA}, "node-a")
	n1.mergeKV([]KVEntry{eB}, "node-b")

	n2.mergeKV([]KVEntry{eB}, "node-b")
	n2.mergeKV([]KVEntry{eA}, "node-a")

	v1, ok1 := n1.Get("color")
	v2, ok2 := n2.Get("color")
	if !ok1 || !ok2 || v1 != "blue" || v2 != "blue" {
		t.Fatalf("divergent LWW merge result: n1=(%q,%v), n2=(%q,%v), want blue on both", v1, ok1, v2, ok2)
	}
}
