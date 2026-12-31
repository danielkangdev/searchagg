package main

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"searchagg/agg"
)

// pageData is what the search page shows for one query.
type pageData struct {
	Q        string
	Searched bool
	Hits     []agg.Hit
	Took     time.Duration
	Covered  int
	Total    int
	Missing  []int
	Stale    bool
	Shed     bool
	Err      string
}

// Shards tells for every shard whether it answered.
func (d pageData) Shards() []bool {
	up := make([]bool, d.Total)
	for i := range up {
		up[i] = !slices.Contains(d.Missing, i)
	}
	return up
}

// MissingNames is "shard 1" or "shards 1 and 3".
func (d pageData) MissingNames() string {
	var b strings.Builder
	b.WriteString("shard")
	if len(d.Missing) > 1 {
		b.WriteString("s")
	}
	for i, s := range d.Missing {
		switch {
		case i == 0:
			b.WriteString(" ")
		case i == len(d.Missing)-1:
			b.WriteString(" and ")
		default:
			b.WriteString(", ")
		}
		b.WriteString(strconv.Itoa(s))
	}
	return b.String()
}

var pageTmpl = template.Must(template.New("page").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{if .Q}}{{.Q}} - {{end}}SearchAgg</title>
<style>
:root { color-scheme: light dark; --bg: #fff; --ink: #10241f; --soft: #55695f; --line: #d3ddd8; --up: #0f7b63; --on: #fff; --wash: #eaf5f1; --lost: #b83d06; --lost-wash: #fdf0e9; }
@media (prefers-color-scheme: dark) {
  :root { --bg: #0d1117; --ink: #edf5f2; --soft: #9db0a8; --line: #2b3833; --up: #35b894; --on: #0d1117; --wash: #13251f; --lost: #ff8a54; --lost-wash: #2b1a12; }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--ink); font: 16px/1.55 system-ui, sans-serif; }
header { background: var(--wash); border-bottom: 1px solid var(--line); }
header > div, main { max-width: 52rem; margin: 0 auto; padding: 1.25rem 1.5rem; }
header > div { display: flex; flex-wrap: wrap; gap: .75rem 1.5rem; align-items: center; }
.brand { color: inherit; font-size: 1.3rem; font-weight: 700; letter-spacing: -.01em; text-decoration: none; }
form { display: flex; flex: 1 1 20rem; }
input { flex: 1; min-width: 0; font: inherit; color: inherit; background: var(--bg); border: 2px solid var(--up); border-right: 0; border-radius: 4px 0 0 4px; padding: .5rem .8rem; }
button { font: inherit; font-weight: 600; color: var(--on); background: var(--up); border: 2px solid var(--up); border-radius: 0 4px 4px 0; padding: .5rem 1.2rem; cursor: pointer; }
:is(input, button, a):focus-visible { outline: 3px solid var(--up); outline-offset: 2px; }
.status { display: flex; flex-wrap: wrap; gap: .4rem .9rem; align-items: center; margin: 0; color: var(--soft); font-size: .92rem; }
.shards { display: inline-flex; gap: 4px; }
.shards i { width: 20px; height: 20px; border-radius: 3px; background: var(--up); }
.shards i.gone { background: none; border: 2px dashed var(--lost); }
.note { margin: 1rem 0 0; padding: .7rem 1rem; border-radius: 4px; background: var(--lost-wash); color: var(--lost); }
.hit { display: grid; grid-template-columns: 5.2rem 1fr; gap: 0 1rem; padding: 1.1rem 0; border-bottom: 1px solid var(--line); }
.hit:last-child { border-bottom: 0; }
.hit h2 { font-size: 1.15rem; line-height: 1.35; margin: 0; }
.hit p { margin: .2rem 0 0; }
.from { color: var(--soft); font-size: .85rem; line-height: 1.55rem; }
.empty h1 { font-size: 1.9rem; line-height: 1.2; letter-spacing: -.02em; margin: 2.5rem 0 .6rem; }
.empty p { max-width: 38rem; margin: 0 0 .8rem; color: var(--soft); }
.empty a { color: var(--up); font-weight: 600; margin-right: 1rem; }
@media (max-width: 34rem) { .hit { grid-template-columns: 1fr; } }
</style>
</head>
<body>
<header><div>
<a class="brand" href="/">SearchAgg</a>
<form action="/" method="get" role="search">
<input type="search" name="q" value="{{.Q}}" placeholder="Search Simple English Wikipedia" aria-label="Search" autofocus>
<button>Search</button>
</form>
</div></header>
<main>
{{if .Searched}}
{{if .Shed}}<p class="status note">Too many searches are running, so this one was turned away. Try again in a moment.</p>
{{else if .Err}}<p class="status note">{{.Err}}</p>
{{else}}
<p class="status">{{if .Total}}<span class="shards" aria-hidden="true">{{range .Shards}}<i{{if not .}} class="gone"{{end}}></i>{{end}}</span>{{end}}
<span>{{.Covered}} of {{.Total}} shards answered</span> <span>{{len .Hits}} results in {{.Took}}</span></p>
{{if .Missing}}<p class="note">Partial answer: {{.MissingNames}} did not answer, so the articles stored there are missing below.</p>{{end}}
{{if .Stale}}<p class="note">The cluster is busy. This is an older answer from the cache.</p>{{end}}
{{end}}
{{range .Hits}}
<div class="hit">
<span class="from" title="score {{printf "%.2f" .Score}}">shard {{.Shard}}</span>
<div>
<h2>{{.Title}}</h2>
<p>{{.Snippet}}</p>
</div>
</div>
{{end}}
{{else}}
<div class="empty">
<h1>Search, then switch a machine off</h1>
<p>Every search asks all shards of the index. If one does not answer, you still get the results of the others, and this page says which one is missing.</p>
<p><a href="/?q=moon">moon</a><a href="/?q=volcano">volcano</a><a href="/?q=chess">chess</a></p>
</div>
{{end}}
</main>
</body>
</html>
`))

// page serves the search page; it calls the aggregator directly, so a query
// from the page takes the same path (admission, hedging, partial results)
// as one sent to /search.
func page(a *agg.Aggregator) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		d := pageData{Q: r.URL.Query().Get("q")}
		if d.Q != "" {
			d.Searched = true
			start := time.Now()
			res, err := a.Search(r.Context(), d.Q, a.NewRID(), false)
			d.Took = time.Since(start).Round(100 * time.Microsecond)
			var ie *agg.IncompleteError
			switch {
			case errors.Is(err, agg.ErrShed):
				d.Shed = true
			case errors.As(err, &ie):
				d.Err = fmt.Sprintf("Too few shards answered (%d of %d); no results shown.", ie.Covered, ie.Total)
			case err != nil:
				d.Err = err.Error()
			default:
				d.Hits, d.Covered, d.Total, d.Missing, d.Stale = res.Hits, res.Covered, res.Total, res.Missing, res.Stale
			}
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := pageTmpl.Execute(w, d); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
}
