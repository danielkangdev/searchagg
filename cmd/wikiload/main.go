// Command wikiload turns a MediaWiki XML dump into JSON lines, one article
// per line: {"id":..,"title":..,"text":..}. It reads the dump as published
// (.xml.bz2) or uncompressed (.xml).
//
// With -queries it also writes the strings readers use to name articles,
// one per line as "count<TAB>text": titles of the articles written, titles
// of redirects, and the visible text of links in those articles. The load
// test draws its queries from them. They are a proxy for user queries, not
// real user traffic.
//
//	wikiload -in simplewiki-YYYYMMDD-pages-articles.xml.bz2 -out data/articles.jsonl -queries data/queries.tsv
package main

import (
	"bufio"
	"compress/bzip2"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"searchagg/wiki"
)

var errEnough = errors.New("enough articles")

func run(in, out, queriesOut string, max, minChars int) (int, error) {
	f, err := os.Open(in)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var r io.Reader = bufio.NewReaderSize(f, 1<<20)
	if strings.HasSuffix(in, ".bz2") {
		r = bzip2.NewReader(r)
	}
	o, err := os.Create(out)
	if err != nil {
		return 0, err
	}
	w := bufio.NewWriter(o)
	enc := json.NewEncoder(w)
	n := 0
	names := map[string]int{}
	err = wiki.ReadAll(r, func(a wiki.Article) error {
		if len(a.Text) < minChars {
			return nil
		}
		if err := enc.Encode(a); err != nil {
			return err
		}
		if queriesOut != "" {
			names[a.Title]++
			for _, l := range a.Links {
				names[l]++
			}
		}
		if n++; max > 0 && n >= max {
			return errEnough
		}
		return nil
	}, func(title string) error {
		if queriesOut != "" {
			names[title]++
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		err = nil
	}
	if err == nil && queriesOut != "" {
		err = writeNames(queriesOut, names)
	}
	if err2 := w.Flush(); err == nil {
		err = err2
	}
	if err2 := o.Close(); err == nil {
		err = err2
	}
	return n, err
}

// writeNames writes "count<TAB>text" lines, most frequent first.
func writeNames(path string, names map[string]int) error {
	type kv struct {
		s string
		n int
	}
	var all []kv
	for s, n := range names {
		if s = strings.Join(strings.Fields(s), " "); s != "" {
			all = append(all, kv{s, n})
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].n != all[j].n {
			return all[i].n > all[j].n
		}
		return all[i].s < all[j].s
	})
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, e := range all {
		fmt.Fprintf(w, "%d\t%s\n", e.n, e.s)
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func main() {
	in := flag.String("in", "", "dump file (.xml or .xml.bz2)")
	out := flag.String("out", "data/articles.jsonl", "output, JSON lines")
	max := flag.Int("max", 0, "stop after this many articles (0 = all)")
	minChars := flag.Int("min-chars", 200, "skip articles with less plain text (stubs)")
	queries := flag.String("queries", "", "also write titles, redirect titles and link texts here (count<TAB>text)")
	flag.Parse()
	n, err := run(*in, *out, *queries, *max, *minChars)
	if err != nil {
		fmt.Fprintln(os.Stderr, "wikiload:", err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d articles to %s\n", n, *out)
}
