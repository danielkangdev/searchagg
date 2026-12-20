package wiki

import (
	"os"
	"strings"
	"testing"
)

func TestReadFixture(t *testing.T) {
	f, err := os.Open("testdata/fixture.xml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var got []Article
	if err := Read(f, func(a Article) error { got = append(got, a); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 36 {
		t.Fatalf("got %d articles, want 36 (redirect and talk page skipped)", len(got))
	}
	for _, a := range got {
		if a.Title == "Soccer" || strings.HasPrefix(a.Title, "Talk:") {
			t.Fatalf("%q should be skipped", a.Title)
		}
	}
	first := got[0]
	if first.ID != 1 || first.Title != "Distributed computing" {
		t.Fatalf("first article %d %q", first.ID, first.Title)
	}
	for _, bad := range []string{"'''", "[[", "{{", "cite web"} {
		if strings.Contains(first.Text, bad) {
			t.Fatalf("markup %q left in %q", bad, first.Text)
		}
	}
	if !strings.Contains(first.Text, "talk over a network") {
		t.Fatalf("link text lost: %q", first.Text)
	}
}

func TestStrip(t *testing.T) {
	cases := map[string]string{
		"'''Bold''' and ''italic''":                        "Bold and italic",
		"See [[Earth]] and [[Moon|the Moon]].":             "See Earth and the Moon.",
		"A{{Infobox|a={{nested|x}}|b=2}}B":                 "AB",
		"Fact.<ref name=a>Source</ref> More.<ref name=b/>": "Fact. More.",
		"[[File:X.jpg|thumb|A [[cat]] here]]Text":          "Text",
		"[[Category:Planets]]Text":                         "Text",
		"== History ==\nOld.":                              "History.\nOld.",
		"* one\n* two":                                     "one\ntwo",
		"[https://example.org Example site]":               "Example site",
		"{|\n| a || b\n|}\nAfter":                          "After",
		"A {{broken|x and the rest":                        "A broken|x and the rest",
		"x <!-- hidden --> y &amp; z":                      "x y & z",
	}
	for in, want := range cases {
		if got := Strip(in); got != want {
			t.Errorf("Strip(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLinkTexts(t *testing.T) {
	got := LinkTexts("See [[Moon]], [[Earth#Orbit|our ''planet'']], [[File:x.jpg|thumb|[[Sun]] glare]], " +
		"[[Category:Space]], [[wikt:moon|moon]] and [[Tides|]] <!-- [[Hidden]] -->")
	want := []string{"Moon", "our planet", "Tides"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestReadAllRedirects(t *testing.T) {
	f, err := os.Open("testdata/fixture.xml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var redirects []string
	links := 0
	err = ReadAll(f, func(a Article) error { links += len(a.Links); return nil },
		func(title, target string) error { redirects = append(redirects, title+">"+target); return nil })
	if err != nil || len(redirects) != 1 || redirects[0] != "Soccer>Football" || links == 0 {
		t.Fatalf("err %v, redirects %q, %d links", err, redirects, links)
	}
}
