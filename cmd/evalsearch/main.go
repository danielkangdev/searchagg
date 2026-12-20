// Command evalsearch measures ranking quality with known-item queries: the
// titles of redirects ("JFK"), whose right answer is the article the redirect
// leads to ("John F. Kennedy"). Redirect titles are not indexed, so the engine
// has to find the article by its own title and text.
//
//	evalsearch -index-dir data/real -redirects data/redirects.tsv
//
// Redirects that have the same terms as their target's title (case or
// punctuation variants) are left out as too easy. The rest are split in two
// halves by a hash of the normalized name: -half tune is for choosing search.TitleWeight
// (-weights tries several), -half test for reporting it.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"searchagg/search"
	"searchagg/shard"
)

type item struct{ Query, Title string }

func readItems(path, half string) ([]item, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []item
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		q, title, ok := strings.Cut(sc.Text(), "\t")
		if !ok {
			return nil, fmt.Errorf("bad line %q (want name<TAB>article title)", sc.Text())
		}
		n := search.NormalizeQuery(q)
		if n == "" || n == search.NormalizeQuery(title) {
			continue
		}
		if (shard.HashString(n)%2 == 0) == (half == "tune") {
			out = append(out, item{q, title})
		}
	}
	return out, sc.Err()
}

// rank is the position of title in the merged top k, 0 if absent.
func rank(shards []*search.Index, it item, k int) int {
	var m []search.Hit
	for _, ix := range shards {
		m = append(m, ix.Search(it.Query, k)...)
	}
	sort.Slice(m, func(a, b int) bool {
		if m[a].Score != m[b].Score {
			return m[a].Score > m[b].Score
		}
		return m[a].ID < m[b].ID
	})
	for i := 0; i < len(m) && i < k; i++ {
		if m[i].Title == it.Title {
			return i + 1
		}
	}
	return 0
}

// measure returns the mean reciprocal rank, and the shares of queries whose
// article is first and in the top k.
func measure(shards []*search.Index, items []item, k int) (mrr, first, found float64) {
	ranks := make([]int, len(items))
	var wg sync.WaitGroup
	workers := max(runtime.GOMAXPROCS(0)/2, 1)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < len(items); i += workers {
				ranks[i] = rank(shards, items[i], k)
			}
		}(w)
	}
	wg.Wait()
	for _, r := range ranks {
		if r > 0 {
			mrr += 1 / float64(r)
			found++
		}
		if r == 1 {
			first++
		}
	}
	n := float64(max(len(items), 1))
	return mrr / n, first / n, found / n
}

func main() {
	dir := flag.String("index-dir", "data/real", "directory of the shard-N.idx files")
	redirects := flag.String("redirects", "data/redirects.tsv", "name<TAB>article title lines (cmd/wikiload -redirects)")
	half := flag.String("half", "test", "which half of the redirects: tune or test")
	n := flag.Int("n", 5000, "queries, drawn at random with -seed")
	seed := flag.Int64("seed", 1, "seed of the draw")
	weights := flag.String("weights", fmt.Sprintf("0,%v", search.TitleWeight), "title weights to measure")
	flag.Parse()
	fail := func(err error) {
		fmt.Fprintln(os.Stderr, "evalsearch:", err)
		os.Exit(1)
	}
	if *half != "tune" && *half != "test" {
		fail(fmt.Errorf("-half must be tune or test"))
	}
	items, err := readItems(*redirects, *half)
	if err != nil {
		fail(err)
	}
	total := len(items)
	rand.New(rand.NewSource(*seed)).Shuffle(total, func(i, j int) { items[i], items[j] = items[j], items[i] })
	items = items[:min(*n, total)]
	files, _ := filepath.Glob(filepath.Join(*dir, "shard-*.idx"))
	if len(files) == 0 {
		fail(fmt.Errorf("no shard-*.idx in %s", *dir))
	}
	var shards []*search.Index
	for _, p := range files {
		f, err := os.Open(p)
		if err != nil {
			fail(err)
		}
		ix, err := search.Load(bufio.NewReaderSize(f, 1<<20))
		f.Close()
		if err != nil {
			fail(err)
		}
		shards = append(shards, ix)
	}
	fmt.Printf("%s half: %d of %d redirects\n%7s %7s %7s %7s\n", *half, len(items), total, "weight", "MRR@10", "first", "top10")
	for _, v := range strings.Split(*weights, ",") {
		w, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			fail(err)
		}
		search.TitleWeight = w
		mrr, first, found := measure(shards, items, 10)
		fmt.Printf("%7.2f %7.3f %6.1f%% %6.1f%%\n", w, mrr, 100*first, 100*found)
	}
}
