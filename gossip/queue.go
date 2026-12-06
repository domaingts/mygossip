package gossip

import (
	"encoding/json/v2"
	"math"
	"sort"
	"sync"
	"time"
)

type broadcaseItem[T any] struct {
	key        string
	payload    T
	fromID     string
	createdAt  time.Time
	transimits int
}

type BoardcastQueue[T any] struct {
	mu             sync.Mutex
	items          map[string]*broadcaseItem[T]
	retransmitMult int
	maxAge         time.Duration
}

func NewBroadcastQueue[T any](mult int, maxAge time.Duration) *BoardcastQueue[T] {
	return &BoardcastQueue[T]{
		items:          make(map[string]*broadcaseItem[T]),
		retransmitMult: mult,
		maxAge:         maxAge,
	}
}

func (q *BoardcastQueue[T]) Enqueue(key string, payload T, fromID string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items[key] = &broadcaseItem[T]{key: key, payload: payload, fromID: fromID, createdAt: time.Now()}
}

func (q *BoardcastQueue[T]) PopBatch(numNodes, maxBytes int, targetID string) []T {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) == 0 {
		return nil
	}

	now := time.Now()
	maxTransmits := q.retransmitMult * int(math.Ceil(math.Log2(float64(max(numNodes, 1)+1))))

	list := make([]*broadcaseItem[T], 0, len(q.items))
	for k, it := range q.items {
		if q.maxAge > 0 && now.Sub(it.createdAt) > q.maxAge {
			delete(q.items, k)
			continue
		}
		if targetID != "" && it.fromID == targetID {
			continue
		}
		list = append(list, it)
	}
	if len(list) == 0 {
		return nil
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
