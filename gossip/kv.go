package gossip

import "time"

type KVEntry struct {
	Key       string    `json:"key"`
	Value     string    `json:"value"`
	Version   uint64    `json:"version"`
	NodeID    string    `json:"node_id"`
	Deleted   bool      `json:"deleted"`
	updatedAt time.Time `json:"-"`
}

func (n *Node) Set(key, value string) {
	n.mu.Lock()
	n.lamport++
	entry := KVEntry{
		Key:     key,
		Value:   value,
		Version: n.lamport,
		NodeID:  n.selfID,
	}
	n.kv[key] = entry
	n.mu.Unlock()

	n.kvQueue.Enqueue(key, entry, "")
}

func (n *Node) Delete(key string) {
	n.mu.Lock()
	n.lamport++
	entry := KVEntry{
		Key:     key,
		Version: n.lamport,
		NodeID:  n.selfID,
		Deleted: true,
	}
	n.kv[key] = entry
	n.mu.Unlock()

	n.kvQueue.Enqueue(key, entry, "")
}

func (n *Node) Get(key string) (string, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	e, ok := n.kv[key]
	if !ok || e.Deleted {
		return "", false
	}
	return e.Value, true
}

func (n *Node) AllKV() map[string]string {
	n.mu.RLock()
	defer n.mu.RUnlock()

	res := make(map[string]string, len(n.kv))
	for k, e := range n.kv {
		if !e.Deleted {
			res[k] = e.Value
		}
	}
	return res
}

func (n *Node) mergeKV(incoming []KVEntry, fromID string) {
	var updated []KVEntry

	n.mu.Lock()
	for _, in := range incoming {
		if in.Version > n.lamport {
			n.lamport = in.Version
		}
		cur, exists := n.kv[in.Key]
		if !exists || in.Version > cur.Version ||
			(in.Version == cur.Version && in.NodeID > cur.NodeID) {
			n.kv[in.Key] = in
			updated = append(updated, in)
		}
	}
	n.mu.Unlock()

	for _, e := range updated {
		n.kvQueue.Enqueue(e.Key, e, fromID)
	}
}
