package gossip

import (
	"encoding/json/v2"
	"log"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Node struct {
	selfID   string
	selfAddr string
	conn     *net.UDPConn
	tcpLn    net.Listener

	mu      sync.RWMutex
	members map[string]*Member
	kv      map[string]KVEntry
	lamport uint64

	fanout              int
	interval            time.Duration
	probeInterval       time.Duration
	ackTimeout          time.Duration
	indirectChecks      int
	suspectTimeout      time.Duration
	antiEntropyInterval time.Duration
	tombstoneSyncTTL    time.Duration
	tombstoneReapTTL    time.Duration

	seqNo         atomic.Uint64
	ackMu         sync.Mutex
	ackChans      map[uint64]chan struct{}
	suspectTimers map[string]*time.Timer

	memberQueue *BoardcastQueue[Member]
	kvQueue     *BoardcastQueue[KVEntry]

	stopOnce sync.Once
	stopCh   chan struct{}
}

func NewNode(id, addr string) (*Node, error) {
	tcpLn, err := net.Listen("tcp", addr)
	if err != nil {
		_ = tcpLn.Close()
		return nil, err
	}
	actualAddr := tcpLn.Addr().String()

	udpAddr, err := net.ResolveUDPAddr("udp", actualAddr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	self := &Member{
		ID:          id,
		Addr:        actualAddr,
		State:       StateAlive,
		Incarnation: 1,
	}

	antiEntropy := 30 * time.Second

	return &Node{
		selfID:              id,
		selfAddr:            actualAddr,
		conn:                conn,
		tcpLn:               tcpLn,
		members:             map[string]*Member{id: self},
		kv:                  make(map[string]KVEntry),
		fanout:              2,
		interval:            2 * time.Second,
		probeInterval:       4 * time.Second,
		ackTimeout:          1 * time.Second,
		indirectChecks:      2,
		suspectTimeout:      5 * time.Second,
		antiEntropyInterval: 30 * time.Second,
		tombstoneSyncTTL:    2 * time.Minute,
		tombstoneReapTTL:    5 * time.Minute,
		ackChans:            make(map[uint64]chan struct{}),
		suspectTimers:       make(map[string]*time.Timer),
		memberQueue:         NewBroadcastQueue[Member](3, antiEntropy),
		kvQueue:             NewBroadcastQueue[KVEntry](3, antiEntropy),
		stopCh:              make(chan struct{}),
	}, nil
}

func (n *Node) Addr() string {
	return n.selfAddr
}

func (n *Node) Start() {
	go n.listenLoop()
	go n.tcpAcceptLoop()
	go n.gossipLoop()
	go n.probeLoop()
	go n.antiEntropyLoop()
	go n.readLoop()
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
		_ = n.conn.Close()
		_ = n.tcpLn.Close()

		n.mu.Lock()
		for id, t := range n.suspectTimers {
			t.Stop()
			delete(n.suspectTimers, id)
		}
		n.mu.Unlock()
	})
}

func (n *Node) send(addr string, msg Message) error {
	raddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return err
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = n.conn.WriteToUDP(data, raddr)
	return err
}

func (n *Node) merge(incoming []Member, fromID string) {
	var selfRefute *Member
	var changed []Member

	n.mu.Lock()
	for _, m := range incoming {
		if m.ID == n.selfID {
			self := n.members[n.selfID]
			if m.State != StateAlive && m.Incarnation >= self.Incarnation {
				self.Incarnation = m.Incarnation + 1
				self.State = StateAlive
				cp := *self
				selfRefute = &cp
				log.Printf("[%s] self alive -> inc=%d", n.selfID, self.Incarnation)
			}
			continue
		}

		local, exists := n.members[m.ID]
		if !exists {
			copyM := m
			n.members[m.ID] = &copyM
			if copyM.State == StateSuspect {
				n.startSuspectTimerLocked(copyM.ID, copyM.Incarnation)
			}
			changed = append(changed, copyM)
			log.Printf("[%s] found new node: %s (%s) state=%s", n.selfID, m.ID, m.Addr, m.State)
			continue
		}

		if m.Incarnation > local.Incarnation ||
			(m.Incarnation == local.Incarnation && m.State > local.State) {
			local.Addr = m.Addr
			local.State = m.State
			local.Incarnation = m.Incarnation

			n.clearSuspectTimerLocked(local.ID)
			if local.State == StateSuspect {
				n.startSuspectTimerLocked(local.ID, local.Incarnation)
			}
			changed = append(changed, *local)
			log.Printf("[%s] update the node %s: state=%s inc=%d", n.selfID, m.ID, m.State, m.Incarnation)
		}
	}
	n.mu.Unlock()

	if selfRefute != nil {
		n.memberQueue.Enqueue(selfRefute.ID, *selfRefute, "")
	}
	for _, c := range changed {
		n.memberQueue.Enqueue(c.ID, c, fromID)
	}
}

func (n *Node) listenLoop() {
	buf := make([]byte, 65535)
	for {
		num, _, err := n.conn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-n.stopCh:
				return
			default:
				continue
			}
		}

		var msg Message
		if err := json.Unmarshal(buf[:num], &msg, json.RejectUnknownMembers(true)); err != nil {
			continue
		}

		if len(msg.Members) > 0 {
			n.merge(msg.Members, msg.FromID)
		}
		if len(msg.KVs) > 0 {
			n.mergeKV(msg.KVs, msg.FromID)
		}

		switch msg.Type {
		case MsgGossip:
			n.merge(msg.Members, msg.FromID)
		case MsgPing:
			members, kvs := n.popPiggyback(400, 400, msg.FromID)
			_ = n.send(msg.FromAddr, Message{
				Type:    MsgAck,
				SeqNo:   msg.SeqNo,
				FromID:  n.selfID,
				Members: members,
				KVs:     kvs,
			})
		case MsgAck:
			n.notifyAck(msg.SeqNo)
		case MsgPingReq:
			go n.handlePingReq(msg)
		}
	}
}

func (n *Node) gossipLoop() {
	ticker := time.NewTicker(n.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.gossipOnce()
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) popPiggyback(memberBudget, kvBudget int, targetID string) ([]Member, []KVEntry) {
	cnt := n.memberCount()
	return n.memberQueue.PopBatch(cnt, memberBudget, targetID),
		n.kvQueue.PopBatch(cnt, kvBudget, targetID)
}

func (n *Node) gossipOnce() {
	n.mu.RLock()
	peers := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		if m.ID != n.selfID && m.State != StateDead {
			peers = append(peers, *m)
		}
	}
	n.mu.RUnlock()

	if len(peers) == 0 {
		return
	}

	rand.Shuffle(len(peers), func(i, j int) {
		peers[i], peers[j] = peers[j], peers[i]
	})
	limit := min(n.fanout, len(peers))

	for _, peer := range peers[:limit] {
		members, kvs := n.popPiggyback(600, 600, peer.ID)
		if len(members) == 0 && len(kvs) == 0 {
			continue
		}
		_ = n.send(peer.Addr, Message{
			Type:    MsgGossip,
			FromID:  n.selfID,
			Members: members,
			KVs:     kvs,
		})
	}
}

func (n *Node) Join(seedAddr string) error {
	return n.pushPull(seedAddr)
}

func (n *Node) Members() []Member {
	n.mu.RLock()
	defer n.mu.RUnlock()
	res := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		res = append(res, *m)
	}
	return res
}

func (n *Node) registerAck(seq uint64) chan struct{} {
	ch := make(chan struct{}, 1)
	n.ackMu.Lock()
	n.ackChans[seq] = ch
	n.ackMu.Unlock()
	return ch
}

func (n *Node) unregisterAck(seq uint64) {
	n.ackMu.Lock()
	delete(n.ackChans, seq)
	n.ackMu.Unlock()
}

func (n *Node) notifyAck(seq uint64) {
	n.ackMu.Lock()
	ch, ok := n.ackChans[seq]
	n.ackMu.Unlock()
	if ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (n *Node) probeLoop() {
	ticker := time.NewTicker(n.probeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.probeOnce()
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) probeOnce() {
	n.mu.RLock()
	candiates := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		if m.ID != n.selfID && m.State != StateDead {
			candiates = append(candiates, *m)
		}
	}
	n.mu.RUnlock()

	if len(candiates) == 0 {
		return
	}

	rand.Shuffle(len(candiates), func(i, j int) {
		candiates[i], candiates[j] = candiates[j], candiates[i]
	})
	target := candiates[0]
	proxies := candiates[1:]

	seq := n.seqNo.Add(1)
	ackCh := n.registerAck(seq)
	defer n.unregisterAck(seq)

	members, kvs := n.popPiggyback(400, 400, target.ID)
	_ = n.send(target.Addr, Message{
		Type:     MsgPing,
		SeqNo:    seq,
		FromID:   n.selfID,
		FromAddr: n.selfAddr,
		Members:  members,
		KVs:      kvs,
	})

	select {
	case <-ackCh:
		return
	case <-n.stopCh:
		return
	case <-time.After(n.ackTimeout):
	}

	if len(proxies) > 0 {
		k := min(n.indirectChecks, len(proxies))
		for _, proxy := range proxies[:k] {
			_ = n.send(proxy.Addr, Message{
				Type:       MsgPingReq,
				SeqNo:      seq,
				FromID:     n.selfID,
				FromAddr:   n.selfAddr,
				TargetID:   target.ID,
				TargetAddr: target.Addr,
			})
		}

		select {
		case <-ackCh:
			return
		case <-n.stopCh:
			return
		case <-time.After(n.ackTimeout):
		}
	}

	n.markSuspect(target)
}

func (n *Node) handlePingReq(msg Message) {
	proxySeq := n.seqNo.Add(1)
	ackCh := n.registerAck(proxySeq)
	defer n.unregisterAck(proxySeq)

	_ = n.send(msg.TargetAddr, Message{
		Type:     MsgPing,
		SeqNo:    proxySeq,
		FromID:   n.selfID,
		FromAddr: n.selfAddr,
	})

	select {
	case <-ackCh:
		_ = n.send(msg.FromAddr, Message{
			Type:   MsgAck,
			SeqNo:  msg.SeqNo,
			FromID: n.selfID,
		})
	case <-n.stopCh:
	case <-time.After(n.ackTimeout):
	}
}

func (n *Node) markSuspect(target Member) {
	var updated Member
	var changed bool

	n.mu.Lock()
	local, ok := n.members[target.ID]
	if ok && local.State == StateAlive && local.Incarnation == target.Incarnation {
		local.State = StateSuspect
		n.startSuspectTimerLocked(local.ID, local.Incarnation)
		updated = *local
		changed = true
		log.Printf("[%s] probe failed, mark it as suspect: %s (inc=%d)", n.selfID, local.ID, local.Incarnation)
	}
	n.mu.Unlock()

	if changed {
		n.memberQueue.Enqueue(updated.ID, updated, "")
	}
}

func (n *Node) startSuspectTimerLocked(id string, inc uint64) {
	var timer *time.Timer
	timer = time.AfterFunc(n.suspectTimeout, func() {
		var dead Member
		var changed bool
		n.mu.Lock()

		if n.suspectTimers[id] == timer {
			delete(n.suspectTimers, id)
			if m, ok := n.members[id]; ok && m.State == StateSuspect && m.Incarnation == inc {
				m.State = StateDead
				dead = *m
				changed = true
				log.Printf("[%s] Suspect timeout, change it to Dead: %s (inc=%d)", n.selfID, id, inc)
			}
		}
		n.mu.Unlock()

		if changed {
			n.memberQueue.Enqueue(dead.ID, dead, "")
		}

	})
	n.suspectTimers[id] = timer
}

func (n *Node) clearSuspectTimerLocked(id string) {
	if t, ok := n.suspectTimers[id]; ok {
		t.Stop()
		delete(n.suspectTimers, id)
	}
}

func (n *Node) readLoop() {
	interval := max(n.tombstoneReapTTL/5, time.Second)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.readExpired()
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) readExpired() {
	now := time.Now()
	n.mu.Lock()
	defer n.mu.Unlock()

	for k, e := range n.kv {
		if e.Deleted && now.Sub(e.updatedAt) > n.tombstoneReapTTL {
			delete(n.kv, k)
		}
	}
}
