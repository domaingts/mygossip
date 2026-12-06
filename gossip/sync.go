package gossip

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math/rand"
	"net"
	"time"
)

type SyncPayload struct {
	Members []Member  `json:"members"`
	KVs     []KVEntry `json:"kvs"`
}

func (n *Node) tcpAcceptLoop() {
	for {
		conn, err := n.tcpLn.Accept()
		if err != nil {
			select {
			case <-n.stopCh:
				return
			default:
				continue
			}
		}
		go n.handleSyncConn(conn)
	}
}

func (n *Node) handleSyncConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	var remote SyncPayload
	if err := json.UnmarshalDecode(jsontext.NewDecoder(conn), &remote); err != nil {
		return
	}
	n.merge(remote.Members, "")
	n.mergeKV(remote.KVs, "")

	_ = json.MarshalEncode(jsontext.NewEncoder(conn), n.fullSnapshot())
}

func (n *Node) pushPull(addr string) error {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	if err := json.MarshalEncode(jsontext.NewEncoder(conn), n.fullSnapshot()); err != nil {
		return err
	}
	var remote SyncPayload
	if err := json.UnmarshalDecode(jsontext.NewDecoder(conn), &remote); err != nil {
		return err
	}
	n.merge(remote.Members, "")
	n.mergeKV(remote.KVs, "")
	return nil
}

func (n *Node) antiEntropyLoop() {
	ticker := time.NewTimer(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if peer, ok := n.pickRandomAlivePeer(); ok {
				_ = n.pushPull(peer.Addr)
			}
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) fullSnapshot() SyncPayload {
	now := time.Now()
	n.mu.RLock()
	defer n.mu.RUnlock()

	members := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		members = append(members, *m)
	}
	kvs := make([]KVEntry, 0, len(n.kv))
	for _, e := range n.kv {
		if e.Deleted && now.Sub(e.updatedAt) > n.tombstoneSyncTTL {
			continue
		}
		kvs = append(kvs, e)
	}
	return SyncPayload{Members: members, KVs: kvs}
}

func (n *Node) memberCount() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return len(n.members)
}

func (n *Node) pickRandomAlivePeer() (Member, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	peers := make([]Member, 0, len(n.members))
	for _, m := range n.members {
		if m.ID != n.selfID && m.State == StateAlive {
			peers = append(peers, *m)
		}
	}
	if len(peers) == 0 {
		return Member{}, false
	}
	return peers[rand.Intn(len(peers))], true
}
