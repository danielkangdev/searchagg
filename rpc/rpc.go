// Package rpc is the aggregator's HTTP client for one shard replica.
//
// Protocol: GET /s?qh=<query hash>&rid=<request id>&k=<k>[&q=<query>]
// (a real shard searches q; a simulated one scores by the hash)
// The absolute deadline travels in the X-Deadline header (unix nanos); the
// server derives its own context from it, so the deadline holds even if a
// cancellation is not delivered. Cancelling the client context closes the
// HTTP/1.1 connection, which cancels the server's request context.
// The server reports its in-flight count in X-Inflight (load signal) and, in
// the queueing model, how long the request waited for a worker in
// X-Queue-Delay (nanoseconds; on a 503, its estimate of a full queue's wait).
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"strconv"
	"sync/atomic"
	"time"

	"searchagg/shard"
)

type Request struct {
	QH  uint64
	RID uint64
	K   int
	Q   string // query text, for a real index (package search); empty in the simulation
}

var (
	ErrOverloaded = errors.New("rpc: replica overloaded")
	ErrServer     = errors.New("rpc: replica error")
)

func NewTransport() *http.Transport {
	return &http.Transport{
		MaxIdleConns:        4096,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     30 * time.Second,
		DisableCompression:  true,
	}
}

type Replica struct {
	Base   string // http://host:port
	Client *http.Client
	load   atomic.Int64 // last X-Inflight seen
}

// Load is the replica's last reported in-flight count.
func (r *Replica) Load() int64 { return r.load.Load() }

// Meta is what a reply says about the replica besides its answer.
type Meta struct {
	QueueDelay    time.Duration // time the request waited for a worker
	HasQueueDelay bool          // false without a queue, or if no reply came
}

func (r *Replica) Call(ctx context.Context, req Request) (shard.Response, error) {
	out, _, err := r.CallMeta(ctx, req)
	return out, err
}

// CallMeta is Call that also returns the replica's load report.
func (r *Replica) CallMeta(ctx context.Context, req Request) (shard.Response, Meta, error) {
	var out shard.Response
	var meta Meta
	url := r.Base + "/s?qh=" + strconv.FormatUint(req.QH, 10) + "&rid=" + strconv.FormatUint(req.RID, 10) + "&k=" + strconv.Itoa(req.K)
	if req.Q != "" {
		url += "&q=" + neturl.QueryEscape(req.Q)
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return out, meta, err
	}
	if dl, ok := ctx.Deadline(); ok {
		hr.Header.Set("X-Deadline", strconv.FormatInt(dl.UnixNano(), 10))
	}
	resp, err := r.Client.Do(hr)
	if err != nil {
		return out, meta, err
	}
	defer resp.Body.Close()
	if v, err := strconv.ParseInt(resp.Header.Get("X-Inflight"), 10, 64); err == nil {
		r.load.Store(v)
	}
	if v, err := strconv.ParseInt(resp.Header.Get("X-Queue-Delay"), 10, 64); err == nil {
		meta.QueueDelay, meta.HasQueueDelay = time.Duration(v), true
	}
	if resp.StatusCode != http.StatusOK {
		// Drain the short error body so the connection can be reused.
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusServiceUnavailable:
		return out, meta, ErrOverloaded
	default:
		return out, meta, fmt.Errorf("%w: status %d", ErrServer, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, meta, err
	}
	return out, meta, nil
}
