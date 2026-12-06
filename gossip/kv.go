package gossip

type KVEntry struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Version uint64 `json:"version"`
	NodeID  string `json:"node_id"`
	Deleted bool   `json:"deleted"`
}

