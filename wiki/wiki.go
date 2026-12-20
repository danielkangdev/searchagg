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
	// Links holds the visible text of the article's links to other
	// articles, as written: what readers type for those articles.
	Links []string `json:"-"`
}

type page struct {
	Title    string `xml:"title"`
	NS       int    `xml:"ns"`
	ID       int    `xml:"id"`
	Redirect *struct {
		Title string `xml:"title,attr"`
	} `xml:"redirect"`
	Text string `xml:"revision>text"`
}

// Read streams the pages of a dump and calls fn for each article: namespace
// 0, not a redirect, with some text left after stripping. It stops at the
// first error from fn.
func Read(r io.Reader, fn func(Article) error) error { return ReadAll(r, fn, nil) }

// ReadAll is Read that also calls redirect, if not nil, with the title of
// each main-namespace redirect page (another name for an article) and the
// title it leads to ("" if the dump does not say).
func ReadAll(r io.Reader, fn func(Article) error, redirect func(title, target string) error) error {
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
		if p.NS != 0 {
			continue
		}
		if p.Redirect != nil || strings.HasPrefix(strings.ToUpper(strings.TrimSpace(p.Text)), "#REDIRECT") {
			if redirect != nil {
				target := ""
				if p.Redirect != nil {
					target = p.Redirect.Title
				}
				if err := redirect(p.Title, target); err != nil {
					return err
				}
			}
			continue
		}
		text := Strip(p.Text)
		if text == "" {
			continue
		}
		if err := fn(Article{ID: p.ID, Title: p.Title, Text: text, Links: LinkTexts(p.Text)}); err != nil {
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

var reLinkParts = regexp.MustCompile(`\[\[([^|\]]*)(?:\|([^\]]*))?\]\]`)

// LinkTexts returns the visible text of the links to other articles in
// wikitext: [[Target|text]] gives "text", [[Target]] gives "Target". Links
// to files, categories and other namespaces or wikis are left out.
func LinkTexts(s string) []string {
	s = reComment.ReplaceAllString(s, "")
	s = reFileLink.ReplaceAllString(s, "")
	var out []string
	for _, m := range reLinkParts.FindAllStringSubmatch(s, -1) {
		target, text := m[1], m[2]
		if strings.Contains(target, ":") {
			continue
		}
		if text == "" {
			text, _, _ = strings.Cut(target, "#")
		}
		text = strings.TrimSpace(reFormat.ReplaceAllString(text, ""))
		if text != "" {
			out = append(out, text)
		}
	}
	return out
}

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

// removeNested deletes every open...close span, counting nesting. An open
// without its close is dropped alone, so that one typo in the markup does not
// delete the rest of the article.
func removeNested(s, open, close string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if !strings.HasPrefix(s[i:], open) {
			b.WriteByte(s[i])
			i++
			continue
		}
		if n := spanLen(s[i:], open, close); n > 0 {
			i += n
		} else {
			i += len(open)
		}
	}
	return b.String()
}

// spanLen is the length of the balanced span s starts with, 0 if it never ends.
func spanLen(s, open, close string) int {
	depth := 0
	for i := 0; i < len(s); {
		switch {
		case strings.HasPrefix(s[i:], open):
			depth++
			i += len(open)
		case strings.HasPrefix(s[i:], close):
			depth--
			i += len(close)
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return 0
}
