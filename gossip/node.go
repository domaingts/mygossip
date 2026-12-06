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
		return nil, err
	}
	actualAddr := tcpLn.Addr().String()

	udpAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	conn, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		return nil, err
	}

	self := &Member{
		ID:          id,
		Addr:        actualAddr,
		State:       StateAlive,
		Incarnation: 1,
	}

	return &Node{
		selfID:              id,
		selfAddr:            addr,
		conn:                conn,
		members:             map[string]*Member{id: self},
		kv:                  make(map[string]KVEntry),
		fanout:              2,
		interval:            2 * time.Second,
		probeInterval:       4 * time.Second,
		ackTimeout:          1 * time.Second,
		indirectChecks:      2,
		suspectTimeout:      5 * time.Second,
		antiEntropyInterval: 30 * time.Second,
		ackChans:            make(map[uint64]chan struct{}),
		suspectTimers:       make(map[string]*time.Timer),
		memberQueue:         NewBroadcastQueue[Member](3),
		kvQueue:             NewBroadcastQueue[KVEntry](3),
		stopCh:              make(chan struct{}),
	}, nil
}

func (n *Node) Start() {
	go n.listenLoop()
	go n.gossipLoop()
	go n.probeLoop()
}

func (n *Node) Stop() {
	close(n.stopCh)
	_ = n.conn.Close()

	n.mu.Lock()
	for id, t := range n.suspectTimers {
		t.Stop()
		delete(n.suspectTimers, id)
	}
	n.mu.Unlock()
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

func (n *Node) merge(incoming []Member) {
	n.mu.Lock()
	defer n.mu.Unlock()

	for _, m := range incoming {
		if m.ID == n.selfID {
			self := n.members[n.selfID]
			if m.State != StateAlive && m.Incarnation >= self.Incarnation {
				self.Incarnation = m.Incarnation + 1
				self.State = StateAlive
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
			log.Printf("[%s] update the node %s: state=%s inc=%d", n.selfID, m.ID, m.State, m.Incarnation)
		}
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

		switch msg.Type {
		case MsgGossip:
			n.merge(msg.Members)
		case MsgPing:
			_ = n.send(msg.FromAddr, Message{
				Type:   MsgAck,
				SeqNo:  msg.SeqNo,
				FromID: n.selfID,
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

func (n *Node) gossipOnce() {
	n.mu.RLock()
	snapshot := make([]Member, 0, len(n.members))
	peers := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		snapshot = append(snapshot, *m)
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
	msg := Message{
		Type:    MsgGossip,
		FromID:  n.selfID,
		Members: snapshot,
	}
	for _, peer := range peers[:limit] {
		_ = n.send(peer.Addr, msg)
	}
}

func (n *Node) Join(seedAddr string) error {
	n.mu.RLock()
	self := *n.members[n.selfID]
	n.mu.RUnlock()

	return n.send(seedAddr, Message{
		Type:    MsgGossip,
		FromID:  n.selfID,
		Members: []Member{self},
	})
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

	_ = n.send(target.Addr, Message{
		Type:     MsgPing,
		SeqNo:    seq,
		FromID:   n.selfID,
		FromAddr: n.selfAddr,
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
	n.mu.Lock()
	defer n.mu.Unlock()

	local, ok := n.members[target.ID]
	if !ok || local.State != StateAlive || local.Incarnation != target.Incarnation {
		return
	}

	local.State = StateSuspect
	log.Printf("[%s] probe failed, mark it as suspect: %s (inc=%d)", n.selfID, local.ID, local.Incarnation)
	n.startSuspectTimerLocked(local.ID, local.Incarnation)
}

func (n *Node) startSuspectTimerLocked(id string, inc uint64) {
	var timer *time.Timer
	timer = time.AfterFunc(n.suspectTimeout, func() {
		n.mu.Lock()
		defer n.mu.Unlock()

		if n.suspectTimers[id] != timer {
			return
		}
		delete(n.suspectTimers, id)

		if m, ok := n.members[id]; ok && m.State == StateSuspect && m.Incarnation == inc {
			m.State = StateDead
			log.Printf("[%s] Suspect timeout, change it to Dead: %s (inc=%d)", n.selfID, id, inc)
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
