// Package rpc is the aggregator's HTTP client for one shard replica.
//
// Protocol: GET /s?qh=<query hash>&rid=<request id>&k=<k>
// The absolute deadline travels in the X-Deadline header (unix nanos); the
// server derives its own context from it, so the deadline holds even if a
// cancellation is not delivered. Cancelling the client context closes the
// HTTP/1.1 connection, which cancels the server's request context.
// The server reports its in-flight count in X-Inflight (load signal).
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"searchagg/shard"
)

type Request struct {
	QH  uint64
	RID uint64
	K   int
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

func (r *Replica) Call(ctx context.Context, req Request) (shard.Response, error) {
	var out shard.Response
	url := r.Base + "/s?qh=" + strconv.FormatUint(req.QH, 10) + "&rid=" + strconv.FormatUint(req.RID, 10) + "&k=" + strconv.Itoa(req.K)
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return out, err
	}
	if dl, ok := ctx.Deadline(); ok {
		hr.Header.Set("X-Deadline", strconv.FormatInt(dl.UnixNano(), 10))
	}
	resp, err := r.Client.Do(hr)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if v, err := strconv.ParseInt(resp.Header.Get("X-Inflight"), 10, 64); err == nil {
		r.load.Store(v)
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusServiceUnavailable:
		return out, ErrOverloaded
	default:
		return out, fmt.Errorf("%w: status %d", ErrServer, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, err
	}
	return out, nil
}
