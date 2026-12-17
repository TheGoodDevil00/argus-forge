package httpadapter

import (
	"sync"
)

type replayCacheEntry struct {
	key           string
	requestHash   string
	responseJSON  string
	expiresAtNano int64
	occupied      bool
}

type replayShard struct {
	mu    sync.RWMutex
	slots []replayCacheEntry
	head  int
	index map[string]int
}

// ReplayCache is a bounded, 64-shard ring-evicted cache for COMPLETED idempotency responses.
type ReplayCache struct {
	shards [64]replayShard
}

// NewReplayCache creates a bounded sharded replay cache holding up to maxEntries entries total.
func NewReplayCache(maxEntries int) *ReplayCache {
	if maxEntries < 64 {
		maxEntries = 64
	}
	perShard := (maxEntries + 63) / 64
	rc := &ReplayCache{}
	for i := range rc.shards {
		rc.shards[i] = replayShard{
			slots: make([]replayCacheEntry, perShard),
			index: make(map[string]int, perShard),
		}
	}
	return rc
}

func fnv32aKey(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	var h uint32 = offset32
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

func (c *ReplayCache) shardFor(key string) *replayShard {
	return &c.shards[fnv32aKey(key)&63]
}

// Lookup checks whether key has an unexpired COMPLETED response.
// Returns (responseJSON, true, false) on replay hit, ("", false, true) on payload conflict,
// or ("", false, false) on miss or expiry.
func (c *ReplayCache) Lookup(key, reqHash string, nowNano int64) (string, bool, bool) {
	if c == nil || key == "" {
		return "", false, false
	}
	s := c.shardFor(key)
	s.mu.RLock()
	pos, ok := s.index[key]
	if !ok {
		s.mu.RUnlock()
		return "", false, false
	}
	e := s.slots[pos]
	s.mu.RUnlock()

	if nowNano >= e.expiresAtNano {
		return "", false, false
	}
	if e.requestHash != reqHash {
		return "", false, true
	}
	return e.responseJSON, true, false
}

// Put stores or updates a COMPLETED idempotency entry (must only be called after Postgres commit).
func (c *ReplayCache) Put(key, reqHash, responseJSON string, expiresAtNano int64) {
	if c == nil || key == "" || responseJSON == "" {
		return
	}
	s := c.shardFor(key)
	s.mu.Lock()
	if pos, ok := s.index[key]; ok {
		s.slots[pos] = replayCacheEntry{
			key:           key,
			requestHash:   reqHash,
			responseJSON:  responseJSON,
			expiresAtNano: expiresAtNano,
			occupied:      true,
		}
		s.mu.Unlock()
		return
	}
	pos := s.head
	s.head = (s.head + 1) % len(s.slots)
	if s.slots[pos].occupied {
		delete(s.index, s.slots[pos].key)
	}
	s.slots[pos] = replayCacheEntry{
		key:           key,
		requestHash:   reqHash,
		responseJSON:  responseJSON,
		expiresAtNano: expiresAtNano,
		occupied:      true,
	}
	s.index[key] = pos
	s.mu.Unlock()
}

// Clear removes all cached entries (must be called on /admin/reset).
func (c *ReplayCache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		clear(s.index)
		clear(s.slots)
		s.head = 0
		s.mu.Unlock()
	}
}
