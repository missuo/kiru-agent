package main

import (
	"sync"
	"sync/atomic"
)

// TrafficCounter accumulates per-user byte counts on the data path. Ported
// from sukad/common/counter/traffic.go — keyed by the user id (as string)
// so it survives user-list churn and maps cleanly onto the panel report.
type TrafficCounter struct {
	counters sync.Map // key string -> *trafficStorage
}

type trafficStorage struct {
	up   atomic.Int64
	down atomic.Int64
}

func NewTrafficCounter() *TrafficCounter { return &TrafficCounter{} }

func (c *TrafficCounter) get(key string) *trafficStorage {
	if v, ok := c.counters.Load(key); ok {
		return v.(*trafficStorage)
	}
	ns := &trafficStorage{}
	if v, loaded := c.counters.LoadOrStore(key, ns); loaded {
		return v.(*trafficStorage)
	}
	return ns
}

// Tx records bytes sent client→target (upload).
func (c *TrafficCounter) Tx(key string, n int) { c.get(key).up.Add(int64(n)) }

// Rx records bytes received target→client (download).
func (c *TrafficCounter) Rx(key string, n int) { c.get(key).down.Add(int64(n)) }

func (c *TrafficCounter) Delete(key string) { c.counters.Delete(key) }

// UserTraffic is one user's reportable delta.
type UserTraffic struct {
	UserID   int   `json:"user_id"`
	Upload   int64 `json:"upload"`
	Download int64 `json:"download"`
}

// Drain reads every non-zero counter, resets it to zero, and returns the
// deltas above minBytes. Mirrors sukad's getUserTrafficSlice: read-then-zero
// so the panel accumulates increments. keyToID maps the counter key back to
// the panel user id; entries with no mapping are dropped (user removed).
func (c *TrafficCounter) Drain(minBytes int64, keyToID func(string) (int, bool)) []UserTraffic {
	out := make([]UserTraffic, 0)
	c.counters.Range(func(k, v any) bool {
		key := k.(string)
		t := v.(*trafficStorage)
		up := t.up.Load()
		down := t.down.Load()
		if up+down <= minBytes {
			return true
		}
		id, ok := keyToID(key)
		if !ok {
			c.counters.Delete(key)
			return true
		}
		t.up.Store(0)
		t.down.Store(0)
		out = append(out, UserTraffic{UserID: id, Upload: up, Download: down})
		return true
	})
	return out
}
