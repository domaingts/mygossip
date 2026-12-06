package gossip

type SyncPayload struct {
	Members []Member  `json:"members"`
	KVs     []KVEntry `json:"kvs"`
}

func (n *Node) tcpAcceptLoop() {
	for {
		
	}
}