package gossip

type State int

const (
	StateAlive State = iota
	StateSuspect
	StateDead
)

func (s State) String() string {
	switch s {
	case StateAlive:
		return "Alive"
	case StateSuspect:
		return "Suspect"
	case StateDead:
		return "Dead"
	default:
		return "Unknown"
	}
}

type Member struct {
	ID          string `json:"id"`
	Addr        string `json:"addr"`
	State       State  `json:"state"`
	Incarnation uint64 `json:"incarnation"`
}

type MsgType int

const (
	MsgGossip MsgType = iota
	MsgPing
	MsgAck
	MsgPingReq
)

type Message struct {
	Type       MsgType   `json:"type"`
	SeqNo      uint64    `json:"seq_no,omitempty"`
	FromID     string    `json:"from_id"`
	FromAddr   string    `json:"from_addr,omitempty"`
	TargetID   string    `json:"target_id,omitempty"`
	TargetAddr string    `json:"target_addr,omitempty"`
	Members    []Member  `json:"members,omitempty"`
	KVs        []KVEntry `json:"kvs,omitempty"`
}
