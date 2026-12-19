package main

import (
	"math"
	"testing"
	"time"
)

func TestParsePhases(t *testing.T) {
	ps, err := parsePhases("15s@110,20s@330")
	if err != nil || len(ps) != 2 || ps[1] != (phase{15 * time.Second, 35 * time.Second, 330}) {
		t.Fatalf("got %v %v", ps, err)
	}
	for _, bad := range []string{"", "15s", "x@3", "5s@0", "5s@-1"} {
		if _, err := parsePhases(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestTraceFollowsPhases(t *testing.T) {
	ps, _ := parsePhases("20s@100,20s@300")
	p := params{Seed: 1, Shards: 64, Phases: ps, Uniform: true}
	n := map[bool]int{}
	seen := map[string]bool{}
	for _, a := range trace(p) {
		n[a.At >= 20*time.Second]++
		seen[a.Query] = true
	}
	if math.Abs(float64(n[false])-2000) > 200 || math.Abs(float64(n[true])-6000) > 350 {
		t.Fatalf("arrivals per phase: %v", n)
	}
	if len(seen) < 7900 {
		t.Fatalf("only %d distinct queries in a uniform trace", len(seen))
	}
}

func TestPhaseStatsGoodputAndSettling(t *testing.T) {
	ps := []phase{{0, 10 * time.Second, 10}, {10 * time.Second, 20 * time.Second, 10}}
	var outs []outcome
	for i := 0; i < 200; i++ {
		at := time.Duration(i) * 100 * time.Millisecond
		st := "complete"
		lat := 50 * time.Millisecond
		if at >= 10*time.Second && at < 14*time.Second {
			st = "error" // the second phase needs 4 s to settle
		}
		if at >= 14*time.Second && at < 15*time.Second && i%2 == 0 {
			lat = 2 * time.Second // answered, but after the deadline: not goodput
		}
		outs = append(outs, outcome{At: at, Status: st, Latency: lat})
	}
	r := phaseStats(ps, outs, nil, time.Second)
	if r[1]["settle_s"] != 5 {
		t.Fatalf("settle_s = %v, want 5 (late answers do not count)", r[1]["settle_s"])
	}
	if r[0]["goodput_qps"] != 10 || r[1]["goodput_qps"] != 5.5 || r[1]["offered_qps"] != 10 {
		t.Fatalf("goodput: %v", r)
	}
	for i := range outs {
		outs[i].Latency = 50 * time.Millisecond
	}
	r = phaseStats(ps, outs, nil, time.Second)
	if r[0]["goodput_qps"] != 10 || r[1]["goodput_qps"] != 6 || r[1]["offered_qps"] != 10 {
		t.Fatalf("goodput: %v", r)
	}
	if r[1]["settle_s"] != 4 {
		t.Fatalf("settle_s = %v, want 4", r[1]["settle_s"])
	}
}
