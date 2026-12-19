package shard

import (
	"context"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

// Regression: a zero Start made now.Sub(Start) saturate, so every replica
// looked permanently "reloading".
func TestReloadScheduleDutyCycle(t *testing.T) {
	f := &Faults{Start: time.Now(), ReloadPeriod: 30 * time.Second, ReloadDur: 1500 * time.Millisecond}
	s := &Server{Faults: f}
	in := 0
	for i := 0; i < 3000; i++ {
		if s.reloading(f.Start.Add(time.Duration(i) * 10 * time.Millisecond)) {
			in++
		}
	}
	if got := float64(in) / 3000; got < 0.045 || got > 0.055 {
		t.Fatalf("duty cycle %.3f, want 0.05", got)
	}
	if (&Server{Faults: &Faults{ReloadPeriod: time.Second, ReloadDur: time.Second}}).reloading(time.Now()) {
		t.Fatal("zero Start must not mean always reloading")
	}
}

func TestTopKMatchesSort(t *testing.T) {
	ix := &Index{}
	for d := uint64(1); d <= 500; d++ {
		ix.Docs = append(ix.Docs, d)
	}
	got := ix.TopK(42, 10)
	for i := 1; i < len(got); i++ {
		if got[i].Score > got[i-1].Score {
			t.Fatal("not descending")
		}
	}
	for _, d := range ix.Docs {
		if s := Score(42, d); s > got[9].Score {
			found := false
			for _, h := range got {
				found = found || h.ID == d
			}
			if !found {
				t.Fatalf("doc %d (score %f) missing from top-10", d, s)
			}
		}
	}
}

// serve sends n concurrent requests to s and returns their status codes and
// the time until the last one finished.
func serve(s *Server, n int, deadline time.Duration) ([]int, time.Duration) {
	codes := make([]int, n)
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest("GET", "/s?qh=1&k=1&rid="+strconv.Itoa(i), nil)
			r.Header.Set("X-Deadline", strconv.FormatInt(t0.Add(deadline).UnixNano(), 10))
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			codes[i] = w.Code
		}()
	}
	wg.Wait()
	return codes, time.Since(t0)
}

func count(codes []int, want int) (n int) {
	for _, c := range codes {
		if c == want {
			n++
		}
	}
	return n
}

func queueServer(workers int) *Server {
	return &Server{Index: &Index{Docs: []uint64{1}}, Median: 20 * time.Millisecond, Workers: workers, CheckCancel: true, Stats: &Stats{}}
}

func TestQueueMakesLatencyDependOnLoad(t *testing.T) {
	// 40 requests of 20 ms: in parallel (about 20 ms) without a queue, 20
	// rounds of 2 (at least 400 ms) with one. The bounds leave a factor of
	// ten for a slow or loaded test machine.
	if codes, took := serve(queueServer(0), 40, 5*time.Second); count(codes, 200) != 40 || took > 200*time.Millisecond {
		t.Fatalf("original model: %v in %v", codes, took)
	}
	s := queueServer(2)
	if codes, took := serve(s, 40, 5*time.Second); count(codes, 200) != 40 || took < 400*time.Millisecond {
		t.Fatalf("queueing model: %v in %v, want at least 400ms", codes, took)
	}
	if held := time.Duration(s.Stats.WorkerNanos.Load()); held < 800*time.Millisecond {
		t.Fatalf("workers held for %v, want at least 40 x 20ms", held)
	}
}

func TestQueueIsBounded(t *testing.T) {
	s := queueServer(1)
	s.Median = 300 * time.Millisecond // all ten arrive long before the first leaves
	s.MaxConcurrency = 3              // one served, two waiting
	if codes, _ := serve(s, 10, 5*time.Second); count(codes, 200) != 3 || count(codes, 503) != 7 {
		t.Fatalf("got %v, want 3 x 200 and 7 x 503", codes)
	}
}

// A 503 reports the wait of the full queue it refused, estimated from the
// requests ahead and the measured time a request holds a worker; before any
// request has been served there is no estimate and no header.
func TestRejectionReportsFullQueueWait(t *testing.T) {
	s := queueServer(1)
	s.Median = 50 * time.Millisecond
	s.MaxConcurrency = 1
	busy := func() {
		if !s.acquireWorker(context.Background()) {
			t.Fatal("no worker")
		}
		s.inflight.Add(1)
	}
	free := func() { s.inflight.Add(-1); <-s.slots }
	reject := func() string {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest("GET", "/s?qh=1&k=1&rid=9", nil))
		if w.Code != 503 {
			t.Fatalf("status %d, want 503", w.Code)
		}
		return w.Header().Get("X-Queue-Delay")
	}
	busy()
	if h := reject(); h != "" {
		t.Fatalf("X-Queue-Delay %q before any request was served", h)
	}
	free()
	if codes, _ := serve(s, 1, time.Second); codes[0] != 200 { // one served: about 50 ms held
		t.Fatal(codes)
	}
	busy()
	defer free()
	s.MaxConcurrency = 1
	h := reject()
	ns, err := strconv.ParseInt(h, 10, 64)
	if err != nil || time.Duration(ns) < 40*time.Millisecond {
		t.Fatalf("X-Queue-Delay %q, want about one service time", h)
	}
}

// A request whose deadline passes in the queue must not use a worker.
func TestExpiredRequestsLeaveTheQueue(t *testing.T) {
	s := queueServer(1)
	if !s.acquireWorker(context.Background()) { // keep the only worker busy
		t.Fatal("no worker")
	}
	codes, _ := serve(s, 4, 30*time.Millisecond)
	if count(codes, 504) != 4 || s.Stats.ExpiredInQueue.Load() != 4 || s.Stats.WorkerNanos.Load() != 0 {
		t.Fatalf("got %v, %d expired, worker time %d", codes, s.Stats.ExpiredInQueue.Load(), s.Stats.WorkerNanos.Load())
	}
	<-s.slots
	if codes, _ := serve(s, 1, time.Second); codes[0] != 200 {
		t.Fatal("worker leaked")
	}
}
