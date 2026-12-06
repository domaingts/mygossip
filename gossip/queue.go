package gossip

import (
	"encoding/json/v2"
	"math"
	"sort"
	"sync"
)

type broadcaseItem[T any] struct {
	key        string
	payload    T
	transimits int
}

type BoardcastQueue[T any] struct {
	mu             sync.Mutex
	items          map[string]*broadcaseItem[T]
	retransmitMult int
}

func NewBroadcastQueue[T any](mult int) *BoardcastQueue[T] {
	return &BoardcastQueue[T]{
		items:          make(map[string]*broadcaseItem[T]),
		retransmitMult: mult,
	}
}

func (q *BoardcastQueue[T]) Enqueue(key string, payload T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items[key] = &broadcaseItem[T]{key: key, payload: payload}
}

func (q *BoardcastQueue[T]) PopBatch(numNodes, maxBytes int) []T {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return nil
	}

	maxTransmits := q.retransmitMult * int(math.Ceil(math.Log2(float64(max(numNodes, 1)+1))))

	list := make([]*broadcaseItem[T], 0, len(q.items))
	for _, it := range q.items {
		list = append(list, it)
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].transimits < list[j].transimits
	})

	var batch []T
	used := 0
	for _, it := range list {
		raw, err := json.Marshal(it.payload)
		if err != nil {
			continue
		}
		if used+len(raw)+2 > maxBytes && len(batch) > 0 {
			break
		}
		batch = append(batch, it.payload)
		used += len(raw) + 2

		it.transimits++
		if it.transimits >= maxTransmits {
			delete(q.items, it.key)
		}
	}
	return batch
}
