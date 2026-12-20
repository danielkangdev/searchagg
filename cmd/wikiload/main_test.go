package main

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"searchagg/wiki"
)

func TestRunWritesJSONLines(t *testing.T) {
	out := filepath.Join(t.TempDir(), "a.jsonl")
	n, err := run("../../wiki/testdata/fixture.xml", out, 10, 0)
	if err != nil || n != 10 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	f, _ := os.Open(out)
	defer f.Close()
	sc := bufio.NewScanner(f)
	lines := 0
	for sc.Scan() {
		var a wiki.Article
		if err := json.Unmarshal(sc.Bytes(), &a); err != nil || a.Title == "" || a.Text == "" {
			t.Fatalf("line %d: %v %+v", lines, err, a)
		}
		lines++
	}
	if lines != 10 {
		t.Fatalf("%d lines", lines)
	}
}
