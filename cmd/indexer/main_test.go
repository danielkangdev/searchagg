package main

import (
	"os"
	"path/filepath"
	"testing"

	"searchagg/search"
)

func TestIndexFilesLoad(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "a.jsonl")
	os.WriteFile(in, []byte(`{"id":1,"title":"Moon","text":"The Moon orbits the Earth."}
{"id":2,"title":"Sun","text":"The Sun is a star."}
{"id":3,"title":"Earth","text":"Earth orbits the Sun."}
`), 0o644)
	if err := run(in, dir, 2); err != nil {
		t.Fatal(err)
	}
	n := 0
	for s := 0; s < 2; s++ {
		f, err := os.Open(ShardFile(dir, s))
		if err != nil {
			t.Fatal(err)
		}
		ix, err := search.Load(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if ix.Stats.N != 3 {
			t.Fatalf("shard %d: N = %d, want the whole collection, 3", s, ix.Stats.N)
		}
		n += len(ix.Docs)
	}
	if n != 3 {
		t.Fatalf("%d documents in the shards, want 3", n)
	}
}
