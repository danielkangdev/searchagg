#!/usr/bin/env python3
"""README figures as SVG, in a light and a dark version. Standard library only.

    python3 scripts/figures.py            # write docs/img/{results,query}-{light,dark}.svg
    python3 scripts/figures.py --check    # fail if a committed figure is out of date

The results figure reads results/real/**/*.json, so no measured value in it is typed by hand.
Phases marked invalid in those files are left out.
"""
import json
import statistics
import sys
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REAL, OUT = ROOT / "results" / "real", ROOT / "docs" / "img"
WIDTH = 820  # GitHub shows a README about this wide, so text keeps its size
FONT = "-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif"
THEMES = {
    "light": {"bg": "#ffffff", "ink": "#191919", "soft": "#5b6470", "line": "#d5d9de", "track": "#eef1f4",
              "main": "#257de0", "pale": "#9dc8f7", "box": "#f6f8fa", "store": "#e8f2fd", "guard": "#fdf3d8",
              "guard_line": "#c99a1d", "stop": "#fbeae9", "stop_line": "#b3403a"},
    "dark": {"bg": "#0d1117", "ink": "#f0f3f6", "soft": "#a3abb5", "line": "#3d444d", "track": "#1c232c",
             "main": "#4a9bf5", "pale": "#2b5788", "box": "#161b22", "store": "#13263c", "guard": "#2f270f",
             "guard_line": "#c99a1d", "stop": "#35191a", "stop_line": "#e0736c"},
}


class Svg:
    def __init__(self, height, theme, title):
        self.c, self.h, self.title = THEMES[theme], height, title
        self.parts = [f'<rect width="{WIDTH}" height="{height}" fill="{self.c["bg"]}"/>']

    def text(self, x, y, s, size=13, color="ink", weight=400, anchor="start"):
        self.parts.append(f'<text x="{x}" y="{y}" fill="{self.c[color]}" font-size="{size}" '
                          f'font-weight="{weight}" text-anchor="{anchor}">{escape(s)}</text>')

    def rect(self, x, y, w, h, fill, stroke=None, r=8):
        line = f' stroke="{self.c[stroke]}" stroke-width="1.3"' if stroke else ""
        self.parts.append(f'<rect x="{x}" y="{y}" width="{w:.1f}" height="{h}" rx="{r}" fill="{self.c[fill]}"{line}/>')

    def box(self, x, y, w, h, title, *lines, fill="box", stroke="line"):
        self.rect(x, y, w, h, fill, stroke)
        top = y + h / 2 - 8.5 * len(lines) + 5
        self.text(x + w / 2, top, title, 14, weight=600, anchor="middle")
        for i, line in enumerate(lines, 1):
            self.text(x + w / 2, top + 17 * i + 1, line, 12.5, "soft", anchor="middle")

    def arrow(self, *points, dashed=False):
        d = "M" + "L".join(f"{x} {y}" for x, y in points)
        dash = ' stroke-dasharray="4 4"' if dashed else ""
        self.parts.append(f'<path d="{d}" fill="none" stroke="{self.c["soft"]}" stroke-width="1.6"{dash} '
                          'marker-end="url(#a)"/>')

    def render(self):
        head = ('<defs><marker id="a" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" '
                f'orient="auto"><path d="M0 0L8 4L0 8z" fill="{self.c["soft"]}"/></marker></defs>')
        return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {self.h}" width="{WIDTH}" '
                f'height="{self.h}" role="img" font-family="{FONT}"><title>{escape(self.title)}</title>'
                + head + "".join(self.parts) + "</svg>\n")


def phases(name):
    return json.loads((REAL / name).read_text(encoding="utf-8"))["per_phase"]


def results_data():
    """Every number in the results figure."""
    full, half = "laptop-12cpu", "laptop-12cpu-4for-shards"

    ramps = [f"{full}/capacity-admit-seed11.json"]
    ramps += [f"{full}/capacity-repeat-{i}/capacity-admit-seed11.json" for i in (1, 2, 3)]
    at = {}
    for ramp in ramps:
        for p in phases(ramp):
            if p["valid"]:
                at.setdefault(p["offered_qps"], []).append(p["complete_in_deadline_frac"])
    capacity = [(q, min(at[q])) for q in (1200, 1500, 1800)]

    killed = []
    for rate, folder in ((840, full), (1260, f"{full}/kill-at-1260")):
        runs = [phases(f"{folder}/kill-seed{s}.json") for s in (1, 2, 3)]
        for i, state in ((0, "two copies"), (1, "one left")):
            assert all(r[i]["valid"] and r[i]["offered_qps"] == rate for r in runs)
            killed.append((rate, state, min(r[i]["complete_in_deadline_frac"] for r in runs)))

    overload = []
    for admit in ("false", "true"):
        for path in sorted((REAL / half / "cap-800").glob(f"overload-admit-{admit}-seed*.json")):
            p = phases(path)[1]
            if p["valid"]:
                overload.append((admit == "true", path.stem[-1], p["complete_in_deadline_frac"]))

    pairs = []
    for folder, seeds in ((half, (1, 2, 3)), (f"{half}/cap-800", (1, 2))):
        for s in seeds:
            pairs.append([phases(f"{folder}/hedge-{h}-seed{s}.json")[1]["P99"] for h in ("false", "true")])
    assert all(on > off for off, on in pairs), "the figure says hedging was worse in every pair"
    hedging = [statistics.median(p[i] for p in pairs) for i in (0, 1)]
    return {"capacity": capacity, "killed": killed, "overload": overload, "hedging": hedging, "pairs": len(pairs)}


def results(theme):
    d = results_data()
    g = Svg(376, theme, "Measured results: load, a killed copy, overload and hedging")

    def panel(x, y, title, note, rows, label_w, bar_w):
        """rows: (name, share of the full bar, value label, highlighted)"""
        g.text(x, y, title, 15, weight=600)
        g.text(x, y + 19, note, 12.5, "soft")
        for i, (name, share, value, strong) in enumerate(rows):
            top = y + 34 + i * 27
            g.text(x + label_w - 8, top + 14, name, 13, "ink" if strong else "soft", 600 if strong else 400, "end")
            g.rect(x + label_w, top, bar_w, 19, "track", r=4)
            g.rect(x + label_w, top, max(3, bar_w * share), 19, "main" if strong else "pale", r=4)
            g.text(x + label_w + bar_w + 8, top + 14, value, 13, weight=600)

    pct = "{:.1%}".format
    panel(16, 30, "Complete answers as load grows", "Higher is better. Lowest of the valid ramps, of four",
          [(f"{q:,}/s", v, pct(v), i == 0) for i, (q, v) in enumerate(d["capacity"])], 128, 180)
    panel(428, 30, "Complete answers after a copy is killed", "Higher is better. Lowest of three runs",
          [(f"{q:,}/s, {s}", v, pct(v), s == "one left") for q, s, v in d["killed"]], 140, 168)
    panel(16, 226, "Complete answers in an overload", "Higher is better. 1,600/s, half the CPUs, valid runs",
          [(f"{'Protected' if on else 'Unprotected'}, run {seed}", v, pct(v), on) for on, seed, v in d["overload"]],
          128, 180)
    off, on = d["hedging"]
    panel(428, 226, "Hedging made slow answers slower", f"Lower is better. p99, median of {d['pairs']} pairs of runs",
          [("Hedging off", off / max(off, on), f"{off:.0f} ms", False),
           ("Hedging on", on / max(off, on), f"{on:.0f} ms", True)], 140, 168)
    return g.render()


def query(theme):
    g = Svg(330, theme, "A query: shared if identical, admitted or refused, sent to every shard, merged into one answer")
    y, h = 20, 80
    mid = y + h / 2
    g.box(16, y, 100, h, "Query")
    g.box(146, y, 140, h, "Share", "identical queries", "are searched once")
    g.box(316, y, 140, h, "Room?", "limit on searches", "in progress", fill="guard", stroke="guard_line")
    g.box(486, y, 160, h, "Ask every shard", "another copy if one", "is slow or dead")
    g.box(676, y, 128, h, "Merge", "the best ten", "of all shards")
    for a, b in ((116, 146), (286, 316), (456, 486), (646, 676)):
        g.arrow((a + 1, mid), (b - 2, mid))
    g.text(471, mid - 9, "yes", 12.5, "soft", anchor="middle")

    low, lh = 164, 146
    g.arrow((346, y + h + 1), (346, 128), (151, 128), (151, low - 2))
    g.text(158, 146, "no", 12.5, "soft")
    g.box(16, low, 270, 80, "Overloaded", "an older answer from the cache,", "or refused at once", fill="stop", stroke="stop_line")

    g.rect(316, low, 330, lh, "box", "line")
    for s in range(4):
        x = 328 + s * 78
        g.text(x + 36, low + 23, f"Shard {s}", 13, weight=600, anchor="middle")
        for copy in range(2):
            down = (s, copy) == (1, 0)
            g.rect(x, low + 34 + copy * 34, 72, 27, "stop" if down else "store", "stop_line" if down else "main", r=5)
            g.text(x + 36, low + 52 + copy * 34, "down" if down else f"copy {copy + 1}", 12.5, anchor="middle")
    g.text(481, low + 126, "a dead copy is skipped, then tried again", 12.5, "soft", anchor="middle")
    g.arrow((566, y + h + 1), (566, low - 2))
    g.arrow((416, low - 1), (416, y + h + 2), dashed=True)
    g.text(424, 137, "waiting times", 12.5, "soft")

    g.box(676, low, 128, lh, "Answer", "complete, or", "partial with the", "missing shard", "named", fill="store", stroke="main")
    g.arrow((740, y + h + 1), (740, low - 2))
    return g.render()


FIGURES = {"results": results, "query": query}


def main():
    check, stale = "--check" in sys.argv[1:], []
    for name, draw in FIGURES.items():
        for theme in THEMES:
            path, svg = OUT / f"{name}-{theme}.svg", draw(theme)
            if not check:
                path.write_text(svg, encoding="utf-8", newline="\n")
            elif not path.exists() or path.read_text(encoding="utf-8") != svg:
                stale.append(path.name)
    if stale:
        sys.exit(f"out of date: {', '.join(stale)}; run python3 scripts/figures.py")


if __name__ == "__main__":
    main()
