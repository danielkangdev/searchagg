// Package coalesce merges identical in-flight requests and keeps a bounded
// cache of the newest complete results.
//
// Differences from golang.org/x/sync/singleflight that the tests check:
//   - ForgetIf removes a key only if it still points at the given call
//     (generation check), so a late waiter of an old call cannot evict a newer
//     leader.
//   - At most MaxFlightsPerKey calls per key run at once; a detached call
//     still counts until it finishes, so stalls cannot chain new leaders.
package coalesce

import (
	"container/list"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Call is one in-flight request whose result is shared by all joiners.
// The value must be treated as read-only by every joiner.
type Call[V any] struct {
	done chan struct{}
	val  V
	err  error
}

func (c *Call[V]) Done() <-chan struct{} { return c.done }
func (c *Call[V]) Val() (V, error)       { return c.val, c.err }

var ErrTooManyFlights = errors.New("coalesce: per-key flight limit reached")

type Group[V any] struct {
	MaxFlightsPerKey int

	mu      sync.Mutex
	current map[string]*Call[V]
	flights map[string]int
	Leaders atomic.Int64
}

func NewGroup[V any](maxPerKey int) *Group[V] {
	return &Group[V]{MaxFlightsPerKey: maxPerKey, current: map[string]*Call[V]{}, flights: map[string]int{}}
}

// Join returns the current call for key, starting fn as a new leader if there
// is none, or ErrTooManyFlights when MaxFlightsPerKey calls are running.
func (g *Group[V]) Join(key string, fn func() (V, error)) (*Call[V], bool, error) {
	g.mu.Lock()
	if c, ok := g.current[key]; ok {
		g.mu.Unlock()
		return c, false, nil
	}
	if g.MaxFlightsPerKey > 0 && g.flights[key] >= g.MaxFlightsPerKey {
		g.mu.Unlock()
		return nil, false, ErrTooManyFlights
	}
	c := &Call[V]{done: make(chan struct{})}
	g.current[key] = c
	g.flights[key]++
	g.Leaders.Add(1)
	g.mu.Unlock()

	go func() {
		c.val, c.err = fn()
		g.mu.Lock()
		if g.current[key] == c {
			delete(g.current, key)
		}
		if g.flights[key]--; g.flights[key] == 0 {
			delete(g.flights, key)
		}
		g.mu.Unlock()
		close(c.done)
	}()
	return c, true, nil
}

// ForgetIf detaches c only if it is still the current call for key.
func (g *Group[V]) ForgetIf(key string, c *Call[V]) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.current[key] == c {
		delete(g.current, key)
		return true
	}
	return false
}

// ForgetUnsafe reproduces singleflight.Forget(key) for comparison tests.
func (g *Group[V]) ForgetUnsafe(key string) {
	g.mu.Lock()
	delete(g.current, key)
	g.mu.Unlock()
}

// Entry is what the cache needs from a value.
type Entry interface {
	Snapshot() int64 // larger = newer (e.g. fan-out start, unix nanos)
	Bytes() int      // approximate memory footprint
}

// Cache is an LRU bounded by total bytes, with a TTL, where a value only
// replaces another if its snapshot is newer.
type Cache[V Entry] struct {
	MaxBytes int
	TTL      time.Duration
	Now      func() time.Time

	mu    sync.Mutex
	ll    *list.List
	items map[string]*list.Element
	bytes int
}

type cacheItem[V Entry] struct {
	key    string
	val    V
	stored time.Time
}

func NewCache[V Entry](maxBytes int, ttl time.Duration) *Cache[V] {
	return &Cache[V]{MaxBytes: maxBytes, TTL: ttl, Now: time.Now, ll: list.New(), items: map[string]*list.Element{}}
}

// Put stores v unless a newer snapshot is cached. Returns whether it stored.
func (c *Cache[V]) Put(key string, v V) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		it := el.Value.(*cacheItem[V])
		if it.val.Snapshot() >= v.Snapshot() {
			return false
		}
		c.bytes += v.Bytes() - it.val.Bytes()
		it.val, it.stored = v, c.Now()
		c.ll.MoveToFront(el)
	} else {
		if v.Bytes() > c.MaxBytes {
			return false
		}
		c.items[key] = c.ll.PushFront(&cacheItem[V]{key, v, c.Now()})
		c.bytes += v.Bytes()
	}
	for c.bytes > c.MaxBytes {
		c.removeElement(c.ll.Back())
	}
	return true
}

// Get returns a value younger than TTL.
func (c *Cache[V]) Get(key string) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var zero V
	el, ok := c.items[key]
	if !ok {
		return zero, false
	}
	it := el.Value.(*cacheItem[V])
	if c.Now().Sub(it.stored) > c.TTL {
		c.removeElement(el)
		return zero, false
	}
	c.ll.MoveToFront(el)
	return it.val, true
}

func (c *Cache[V]) Bytes() int { c.mu.Lock(); defer c.mu.Unlock(); return c.bytes }
func (c *Cache[V]) Len() int   { c.mu.Lock(); defer c.mu.Unlock(); return c.ll.Len() }

func (c *Cache[V]) removeElement(el *list.Element) {
	it := el.Value.(*cacheItem[V])
	c.ll.Remove(el)
	delete(c.items, it.key)
	c.bytes -= it.val.Bytes()
}

// RPCLimiter caps shard RPCs in flight; a full fan-out is charged per RPC.
type RPCLimiter struct {
	cap  int64
	used atomic.Int64
}

func NewRPCLimiter(capacity int64) *RPCLimiter { return &RPCLimiter{cap: capacity} }

func (l *RPCLimiter) TryAcquire(n int64) bool {
	for {
		u := l.used.Load()
		if u+n > l.cap {
			return false
		}
		if l.used.CompareAndSwap(u, u+n) {
			return true
		}
	}
}

func (l *RPCLimiter) Release(n int64) { l.used.Add(-n) }
func (l *RPCLimiter) InUse() int64    { return l.used.Load() }
