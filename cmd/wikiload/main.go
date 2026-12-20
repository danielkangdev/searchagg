// Command wikiload turns a MediaWiki XML dump into JSON lines, one article
// per line: {"id":..,"title":..,"text":..}. It reads the dump as published
// (.xml.bz2) or uncompressed (.xml).
//
//	wikiload -in simplewiki-YYYYMMDD-pages-articles.xml.bz2 -out data/articles.jsonl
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
	"strings"

	"searchagg/wiki"
)

var errEnough = errors.New("enough articles")

func run(in, out string, max, minChars int) (int, error) {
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
	err = wiki.Read(r, func(a wiki.Article) error {
		if len(a.Text) < minChars {
			return nil
		}
		if err := enc.Encode(a); err != nil {
			return err
		}
		if n++; max > 0 && n >= max {
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		err = nil
	}
	if err2 := w.Flush(); err == nil {
		err = err2
	}
	if err2 := o.Close(); err == nil {
		err = err2
	}
	return n, err
}

func main() {
	in := flag.String("in", "", "dump file (.xml or .xml.bz2)")
	out := flag.String("out", "data/articles.jsonl", "output, JSON lines")
	max := flag.Int("max", 0, "stop after this many articles (0 = all)")
	minChars := flag.Int("min-chars", 200, "skip articles with less plain text (stubs)")
	flag.Parse()
	n, err := run(*in, *out, *max, *minChars)
	if err != nil {
		fmt.Fprintln(os.Stderr, "wikiload:", err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d articles to %s\n", n, *out)
}
