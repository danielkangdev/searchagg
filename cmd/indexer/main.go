// Command indexer builds one index file per shard from JSON lines (as
// written by wikiload): {"id":..,"title":..,"text":..}. Every shard carries
// the statistics of the whole collection (see package search).
//
//	indexer -in data/articles.jsonl -shards 4 -out data
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"searchagg/search"
)

func readDocs(path string) ([]search.Doc, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var docs []search.Doc
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var d search.Doc
		if err := json.Unmarshal(sc.Bytes(), &d); err != nil {
			return nil, fmt.Errorf("line %d: %w", len(docs)+1, err)
		}
		docs = append(docs, d)
	}
	return docs, sc.Err()
}

// ShardFile is the index file of shard s.
func ShardFile(dir string, s int) string { return filepath.Join(dir, fmt.Sprintf("shard-%d.idx", s)) }

func run(in, out string, shards int) error {
	t0 := time.Now()
	docs, err := readDocs(in)
	if err != nil {
		return err
	}
	ixs := search.BuildShards(docs, shards)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	for s, ix := range ixs {
		f, err := os.Create(ShardFile(out, s))
		if err != nil {
			return err
		}
		w := bufio.NewWriter(f)
		if err := ix.Save(w); err != nil {
			f.Close()
			return err
		}
		if err := w.Flush(); err != nil {
			f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		fmt.Printf("shard %d: %d documents, %d terms\n", s, len(ix.Docs), len(ix.Postings))
	}
	fmt.Printf("indexed %d documents into %d shards in %v\n", len(docs), shards, time.Since(t0).Round(time.Millisecond))
	return nil
}

func main() {
	in := flag.String("in", "data/articles.jsonl", "articles, JSON lines")
	out := flag.String("out", "data", "directory for shard-N.idx")
	shards := flag.Int("shards", 4, "number of shards")
	flag.Parse()
	if err := run(*in, *out, *shards); err != nil {
		fmt.Fprintln(os.Stderr, "indexer:", err)
		os.Exit(1)
	}
}
