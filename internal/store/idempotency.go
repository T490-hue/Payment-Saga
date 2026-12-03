// Package store holds the idempotency cache.
//
// Postgres (sagas.idempotency_key UNIQUE) is the source of truth. Redis is an
// optional read-through cache for *terminal* results only. Terminal results
// never change, so a cached copy can never be stale. Non-terminal sagas are
// always read from Postgres.
//
// Set IDEMPOTENCY_CACHE=postgres to disable Redis entirely.
package store

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/T490-hue/Payment-Saga/internal/saga"
)

// Entry is what is cached per idempotency key.
type Entry struct {
	RequestHash string        `json:"request_hash"`
	Transfer    saga.Transfer `json:"transfer"`
}

// Cache is a best-effort Redis cache. Any Redis error is treated as a miss.
type Cache struct {
	rdb *redis.Client
}

func NewCache(rdb *redis.Client) *Cache {
	if os.Getenv("IDEMPOTENCY_CACHE") == "postgres" {
		return &Cache{}
	}
	return &Cache{rdb: rdb}
}

func (c *Cache) Get(ctx context.Context, key string) (Entry, bool) {
	if c.rdb == nil {
		return Entry{}, false
	}
	val, err := c.rdb.Get(ctx, "idem:"+key).Result()
	if err != nil {
		return Entry{}, false
	}
	var e Entry
	if json.Unmarshal([]byte(val), &e) != nil {
		return Entry{}, false
	}
	return e, true
}

// Put stores the entry only if the saga has reached a terminal status.
func (c *Cache) Put(ctx context.Context, key string, e Entry) {
	if c.rdb == nil || !saga.IsTerminal(e.Transfer.Status) {
		return
	}
	b, err := json.Marshal(e)
	if err != nil {
		return
	}
	c.rdb.Set(ctx, "idem:"+key, b, 24*time.Hour)
}
