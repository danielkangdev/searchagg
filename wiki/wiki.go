// Package wiki reads articles from a MediaWiki XML dump (as published at
// dumps.wikimedia.org) and turns their wikitext into plain text.
//
// The markup stripper is deliberately simple: it removes templates, tables,
// references, files, categories, tags and formatting, and keeps the visible
// text of links. It is good enough for a search index, not a renderer.
package wiki

import (
	"encoding/xml"
	"io"
	"regexp"
	"strings"
)

// Article is one main-namespace page that is not a redirect.
type Article struct {
	ID    int    `json:"id"`
	Title string `json:"title"`
	Text  string `json:"text"` // plain text
}

type page struct {
	Title    string    `xml:"title"`
	NS       int       `xml:"ns"`
	ID       int       `xml:"id"`
	Redirect *struct{} `xml:"redirect"`
	Text     string    `xml:"revision>text"`
}

// Read streams the pages of a dump and calls fn for each article: namespace
// 0, not a redirect, with some text left after stripping. It stops at the
// first error from fn.
func Read(r io.Reader, fn func(Article) error) error {
	dec := xml.NewDecoder(r)
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		se, ok := tok.(xml.StartElement)
		if !ok || se.Name.Local != "page" {
			continue
		}
		var p page
		if err := dec.DecodeElement(&p, &se); err != nil {
			return err
		}
		if p.NS != 0 || p.Redirect != nil {
			continue
		}
		text := Strip(p.Text)
		if text == "" || strings.HasPrefix(strings.ToUpper(p.Text), "#REDIRECT") {
			continue
		}
		if err := fn(Article{ID: p.ID, Title: p.Title, Text: text}); err != nil {
			return err
		}
	}
}

var (
	reComment  = regexp.MustCompile(`(?s)<!--.*?-->`)
	reRef      = regexp.MustCompile(`(?is)<ref[^>/]*/>|<ref[^>]*>.*?</ref>`)
	reTag      = regexp.MustCompile(`(?s)<[^>]+>`)
	reFileLink = regexp.MustCompile(`(?i)\[\[(file|image|category):[^\[\]]*(\[\[[^\]]*\]\][^\[\]]*)*\]\]`)
	reLink     = regexp.MustCompile(`\[\[(?:[^|\]]*\|)?([^\]]*)\]\]`)
	reExtLink  = regexp.MustCompile(`\[https?://[^\s\]]+\s?([^\]]*)\]`)
	reHeading  = regexp.MustCompile(`(?m)^=+\s*(.*?)\s*=+\s*$`)
	reFormat   = regexp.MustCompile(`'{2,}`)
	reList     = regexp.MustCompile(`(?m)^[*#:;]+\s*`)
	reSpaces   = regexp.MustCompile(`[ \t]+`)
	reBlank    = regexp.MustCompile(`\n{3,}`)
)

// Strip turns wikitext into plain text.
func Strip(s string) string {
	s = reComment.ReplaceAllString(s, "")
	s = removeNested(s, "{{", "}}") // templates and infoboxes
	s = removeNested(s, "{|", "|}") // tables
	s = reRef.ReplaceAllString(s, "")
	s = reFileLink.ReplaceAllString(s, "")
	s = reLink.ReplaceAllString(s, "$1")
	s = reExtLink.ReplaceAllString(s, "$1")
	s = reTag.ReplaceAllString(s, "")
	s = reHeading.ReplaceAllString(s, "$1.")
	s = reFormat.ReplaceAllString(s, "")
	s = reList.ReplaceAllString(s, "")
	s = strings.NewReplacer("&nbsp;", " ", "&amp;", "&", "&lt;", "<", "&gt;", ">", "&quot;", `"`).Replace(s)
	s = reSpaces.ReplaceAllString(s, " ")
	s = reBlank.ReplaceAllString(s, "\n\n")
	return strings.TrimSpace(s)
}

// removeNested deletes every open...close span, counting nesting.
func removeNested(s, open, close string) string {
	var b strings.Builder
	depth := 0
	for i := 0; i < len(s); {
		switch {
		case strings.HasPrefix(s[i:], open):
			depth++
			i += len(open)
		case depth > 0 && strings.HasPrefix(s[i:], close):
			depth--
			i += len(close)
		default:
			if depth == 0 {
				b.WriteByte(s[i])
			}
			i++
		}
	}
	return b.String()
}
