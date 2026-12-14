package shard

import (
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
