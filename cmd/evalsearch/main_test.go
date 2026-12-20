package main

import (
	"os"
	"path/filepath"
	"testing"

	"searchagg/search"
)

func TestKnownItem(t *testing.T) {
	shards := search.BuildShards([]search.Doc{
		{ID: 1, Title: "John F. Kennedy", Text: "JFK was a president of a large country for a few years"},
		{ID: 2, Title: "Airport", Text: "JFK JFK is an airport"},
		{ID: 3, Title: "Moon", Text: "orbits the earth"},
	}, 2)
	mrr, first, found := measure(shards, []item{{"JFK", "Airport"}, {"JFK", "John F. Kennedy"}, {"zzz", "Moon"}}, 10)
	if mrr != 0.5 || first != 1.0/3 || found != 2.0/3 {
		t.Fatalf("mrr %v first %v found %v", mrr, first, found)
	}
}

func TestReadItems(t *testing.T) {
	p := filepath.Join(t.TempDir(), "r.tsv")
	os.WriteFile(p, []byte("JFK\tJohn F. Kennedy\nmoon!\tMoon\nLuna\tMoon\nSol\tSun\n"), 0o644)
	tune, err1 := readItems(p, "tune")
	test, err2 := readItems(p, "test")
	if err1 != nil || err2 != nil || len(tune)+len(test) != 3 { // "moon!" has its target's terms
		t.Fatalf("%v %v %v %v", tune, err1, test, err2)
	}
}
