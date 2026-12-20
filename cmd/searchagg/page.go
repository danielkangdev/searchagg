package main

import (
	"errors"
	"fmt"
	"html/template"
	"net/http"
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

var pageTmpl = template.Must(template.New("page").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{if .Q}}{{.Q}} - {{end}}SearchAgg</title>
<style>
body { font: 16px/1.5 system-ui, sans-serif; max-width: 46rem; margin: 2rem auto; padding: 0 1rem; color: #222; }
form { display: flex; gap: .5rem; }
input[type=search] { flex: 1; font-size: 1rem; padding: .4rem .6rem; }
button { font-size: 1rem; padding: .4rem 1rem; }
.status { color: #555; font-size: .9rem; margin: 1rem 0; }
.warn { color: #9a4b00; }
.hit { margin: 1.2rem 0; }
.hit h2 { font-size: 1.1rem; margin: 0; }
.hit p { margin: .2rem 0; }
.meta { color: #777; font-size: .8rem; }
</style>
</head>
<body>
<form action="/" method="get">
<input type="search" name="q" value="{{.Q}}" placeholder="Search Simple English Wikipedia" autofocus>
<button>Search</button>
</form>
{{if .Searched}}
<p class="status">
{{if .Shed}}<span class="warn">Overloaded: this query was shed by admission control. Try again shortly.</span>
{{else if .Err}}<span class="warn">{{.Err}}</span>
{{else}}{{len .Hits}} results in {{.Took}} &middot; {{.Covered}} of {{.Total}} shards answered
{{if .Missing}}<span class="warn">&middot; partial: shards {{.Missing}} missing</span>{{end}}
{{if .Stale}}<span class="warn">&middot; cached result</span>{{end}}
{{end}}
</p>
{{range .Hits}}
<div class="hit">
<h2>{{.Title}}</h2>
<p>{{.Snippet}}</p>
<p class="meta">article {{.ID}} &middot; shard {{.Shard}} &middot; score {{printf "%.2f" .Score}}</p>
</div>
{{end}}
{{end}}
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
