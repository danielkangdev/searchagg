package main

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"searchagg/wiki"
)

func TestRunWritesJSONLines(t *testing.T) {
	out := filepath.Join(t.TempDir(), "a.jsonl")
	n, err := run("../../wiki/testdata/fixture.xml", out, "", "", 10, 0)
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

func TestRunWritesQueries(t *testing.T) {
	dir := t.TempDir()
	if _, err := run("../../wiki/testdata/fixture.xml", filepath.Join(dir, "a.jsonl"), filepath.Join(dir, "q.tsv"), filepath.Join(dir, "r.tsv"), 0, 0); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "q.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for _, want := range []string{"\tMoon\n", "\tSoccer\n", "\tInverted index\n"} {
		if !strings.Contains(s, want) {
			t.Errorf("no %q in queries", want)
		}
	}
}
