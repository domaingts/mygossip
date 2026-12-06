package gossip

import (
	"encoding/json/v2"
	"log"
	"math/rand"
	"net"
	"sync"
	"time"
)

type Node struct {
	selfID string
	conn   *net.UDPConn

	mu      sync.RWMutex
	members map[string]*Member

	fanout   int
	interval time.Duration
	stopCh   chan struct{}
}

func NewNode(id, addr string) (*Node, error) {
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
		Addr:        conn.LocalAddr().String(),
		State:       StateAlive,
		Incarnation: 1,
	}

	return &Node{
		selfID:   id,
		conn:     conn,
		members:  map[string]*Member{id: self},
		fanout:   2,
		interval: 1 * time.Second,
		stopCh:   make(chan struct{}),
	}, nil
}

func (n *Node) Start() {
	go n.listenLoop()
	go n.gossipLoop()
}

func (n *Node) Stop() {
	close(n.stopCh)
	_ = n.conn.Close()
}

func (n *Node) send(addr string, msg Message) error {
	raddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return err
	}
	data, err := json.Marshal(msg, json.RejectUnknownMembers(true))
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
			log.Printf("[%s] found new node: %s (%s) state=%s", n.selfID, m.ID, m.Addr, m.State)
			continue
		}

		if m.Incarnation > local.Incarnation ||
			(m.Incarnation == local.Incarnation && m.State > local.State) {
			local.Addr = m.Addr
			local.State = m.State
			local.Incarnation = m.Incarnation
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
		if msg.Type == MsgGossip {
			n.merge(msg.Members)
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
