#!/usr/bin/env python3
"""README figures as SVG, in a light and a dark version. Standard library only.

    python3 scripts/figures.py            # write docs/img/{killed,overload,load,query}-{light,dark}.svg
    python3 scripts/figures.py --check    # fail if a committed figure is out of date

Everything measured is read from results/real/**/*.json, so no value is typed by hand.
Phases marked invalid in those files are left out. "query" is the only drawing without
measurements: it explains the path of one query.
"""
import json
import statistics
import sys
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REAL, OUT = ROOT / "results" / "real", ROOT / "docs" / "img"
FULL, HALF = "laptop-12cpu", "laptop-12cpu-4for-shards"
WIDTH = 820  # GitHub shows a README about this wide, so text keeps its size
FONT = "-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif"
THEMES = {
    "light": {"bg": "#ffffff", "ink": "#10241f", "soft": "#55695f", "line": "#d3ddd8", "up": "#0f7b63",
              "mid": "#6dbfa9", "pale": "#d5ebe4", "old": "#f2bd4e", "lost": "#d1490c", "none": "#eceff0", "on": "#ffffff"},
    "dark": {"bg": "#0d1117", "ink": "#edf5f2", "soft": "#9db0a8", "line": "#34433d", "up": "#35b894",
             "mid": "#217a63", "pale": "#143a30", "old": "#dba43a", "lost": "#ff7a3d", "none": "#262d33", "on": "#0d1117"},
}


def num(v):
    return f"{v:.1f}".removesuffix(".0")


class Svg:
    def __init__(self, height, theme, title):
        self.c, self.h, self.title = THEMES[theme], height, title
        self.parts = [f'<rect width="{WIDTH}" height="{height}" fill="{self.c["bg"]}"/>']

    def text(self, x, y, s, size=13, color="ink", weight=400, anchor="start"):
        self.parts.append(f'<text x="{num(x)}" y="{num(y)}" fill="{self.c[color]}" font-size="{size}" '
                          f'font-weight="{weight}" text-anchor="{anchor}">{escape(s)}</text>')

    def rect(self, x, y, w, h, fill, r=2):
        self.parts.append(f'<rect x="{num(x)}" y="{num(y)}" width="{num(w)}" height="{num(h)}" rx="{r}" '
                          f'fill="{self.c[fill]}"/>')

    def dead(self, x, y, w, h):
        """A copy that is down: an empty dashed cell with a cross."""
        m, cx, cy = min(w, h) * 0.2, x + w / 2, y + h / 2
        self.parts.append(f'<rect x="{num(x + 1)}" y="{num(y + 1)}" width="{num(w - 2)}" height="{num(h - 2)}" rx="2" '
                          f'fill="none" stroke="{self.c["lost"]}" stroke-width="2" stroke-dasharray="4 3"/>')
        self.line((cx - m, cy - m), (cx + m, cy + m), color="lost", width=2.6)
        self.line((cx - m, cy + m), (cx + m, cy - m), color="lost", width=2.6)

    def line(self, *points, color="soft", width=1.6, dashed=False, arrow=False):
        d = "M" + "L".join(f"{num(x)} {num(y)}" for x, y in points)
        dash = ' stroke-dasharray="4 4"' if dashed else ""
        head = f' marker-end="url(#{color})"' if arrow else ""
        self.parts.append(f'<path d="{d}" fill="none" stroke="{self.c[color]}" stroke-width="{width}"{dash}{head}/>')

    def dot(self, x, y, r, fill, opacity=1.0):
        self.parts.append(f'<circle cx="{num(x)}" cy="{num(y)}" r="{r}" fill="{self.c[fill]}" fill-opacity="{opacity}"/>')

    def render(self):
        heads = "".join(f'<marker id="{k}" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" '
                        f'orient="auto"><path d="M0 0L8 4L0 8z" fill="{self.c[k]}"/></marker>' for k in ("soft", "lost", "up"))
        return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {self.h}" width="{WIDTH}" '
                f'height="{self.h}" role="img" font-family="{FONT}"><title>{escape(self.title)}</title>'
                f'<defs>{heads}</defs>' + "".join(self.parts) + "</svg>\n")


# ---- data --------------------------------------------------------------------------------
def phases(name):
    return json.loads((REAL / name).read_text(encoding="utf-8"))["per_phase"]


def killed_data(folder, rate):
    """Three runs: both copies of shard 1 up, one killed, both killed. The lowest share of the runs counts."""
    runs = [phases(f"{folder}/kill-seed{s}.json") for s in (1, 2, 3)]
    assert all(p["valid"] and p["offered_qps"] == rate for r in runs for p in r)
    return runs, [min(r[i]["complete_in_deadline_frac"] for r in runs) for i in (0, 1)]


def capacity_data():
    """{queries per second: [share of complete answers, one per valid ramp]}"""
    at = {}
    for ramp in [f"{FULL}/capacity-admit-seed11.json",
                 *(f"{FULL}/capacity-repeat-{i}/capacity-admit-seed11.json" for i in (1, 2, 3))]:
        for p in phases(ramp):
            if p["valid"]:
                at.setdefault(p["offered_qps"], []).append(p["complete_in_deadline_frac"])
    return dict(sorted(at.items()))


def overload_data():
    """(protected, run, shares by outcome) for every valid overload run."""
    rows = []
    for admit in ("false", "true"):
        for path in sorted((REAL / HALF / "cap-800").glob(f"overload-admit-{admit}-seed*.json")):
            p = phases(path)[1]
            if p["valid"]:
                o = p["outcomes"]
                in_time = p["complete_in_deadline_frac"]
                shares = [in_time, o.get("partial", 0) / p["sent"], o.get("stale", 0) / p["sent"]]
                rows.append((admit == "true", path.stem[-1], [*shares, 1 - sum(shares)]))
    return rows


def hedging_data():
    """(p99 without hedging, p99 with it) for every pair of runs."""
    pairs = []
    for folder, seeds in ((HALF, (1, 2, 3)), (f"{HALF}/cap-800", (1, 2))):
        for s in seeds:
            pairs.append([phases(f"{folder}/hedge-{h}-seed{s}.json")[1]["P99"] for h in ("false", "true")])
    assert all(on > off for off, on in pairs), "the figure says hedging was worse in every pair"
    return pairs


# ---- figures -------------------------------------------------------------------------------
def killed(theme):
    """The cluster as a grid: a column per shard, a row per copy."""
    runs, (both_up, one_left) = killed_data(FULL, 840)
    last = [r[2] for r in runs]
    assert all(p["outcomes"]["complete"] + p["outcomes"]["partial"] == p["sent"] for p in last), "not every query answered"
    kept = statistics.mean(p["partial_topk_kept"] for p in last)
    g = Svg(352, theme, "Kill one copy of a shard and the answers stay complete. Kill both and every query still gets an answer.")
    g.text(16, 42, "Kill one copy and the answers stay complete.", 28, weight=700)
    g.text(16, 76, "Kill both and it tells you what is missing.", 28, weight=700)
    stages = [("Every copy is up", f"{both_up:.1%}", "complete answers", 0),
              ("One copy of shard 1 killed", f"{one_left:.1%}", "complete answers", 1),
              ("Both copies killed", f"{kept:.0%}", "of the best ten results kept", 2)]
    cell, gap = 50, 5
    for i, (title, value, note, down) in enumerate(stages):
        x, y = 16 + i * 276, 128
        g.text(x, y - 12, title, 14, weight=600)
        for shard in range(4):
            for copy in range(2):
                at = (x + shard * (cell + gap), y + copy * (cell + gap), cell, cell)
                if shard == 1 and copy < down:
                    g.dead(*at)
                else:
                    g.rect(*at, "up")
            g.text(x + shard * (cell + gap) + cell / 2, y + 2 * (cell + gap) + 13, f"shard {shard}", 12, "soft", anchor="middle")
        g.text(x, y + 166, value, 26, weight=700, color="lost" if down == 2 else "ink")
        g.text(x, y + 186, note, 13, "soft")
    g.text(16, 342, "Measured at 840 queries per second, three runs. In the last state every query still got an answer.", 13, "soft")
    return g.render()


def cells(shares, total=100):
    """Whole cells per share, rounded so that they add up to ``total``."""
    raw = [s * total for s in shares]
    out = [int(r) for r in raw]
    for i in sorted(range(len(raw)), key=lambda i: out[i] - raw[i])[:total - sum(out)]:
        out[i] += 1
    return out


def overload(theme):
    """Of every hundred queries in an overload, what came back."""
    rows = overload_data()
    g = Svg(300, theme, "What a hundred queries got in an overload, without and with protection")
    kinds = [("up", "complete, in time"), ("mid", "partial"), ("old", "an older answer"), ("none", "nothing, or too late")]
    x = 16
    for color, name in kinds:
        g.rect(x, 18, 14, 14, color)
        g.text(x + 20, 30, name, 13)
        x += 48 + len(name) * 7
    size, step = 14.4, 17
    for i, (protected, run, shares) in enumerate(rows):
        x, y = 16 + i * 206, 98
        g.text(x, y - 34, f"{'Protected' if protected else 'Unprotected'}, run {run}", 14, weight=600)
        g.text(x, y - 14, f"{shares[0]:.1%} complete", 13, "soft")
        colors = [k[0] for k, n in zip(kinds, cells(shares)) for _ in range(n)]
        for n, color in enumerate(colors):
            g.rect(x + n % 10 * step, y + n // 10 * step, size, size, color)
    g.text(16, 292, "Each square is one query in a hundred. 1,600 queries per second, twice what half the CPUs can serve.", 13, "soft")
    return g.render()


def load(theme):
    at, pairs = capacity_data(), hedging_data()
    g = Svg(316, theme, "Complete answers as the load grows, and slow answers with and without hedging")
    assert min(at[1200]) >= 0.99, "the title says 1,200 per second"
    g.text(16, 28, "1,200 queries per second", 17, weight=700)
    g.text(16, 48, "with at least 99% complete answers in all four ramps", 13, "soft")
    left, right, top, bottom, low = 62, 424, 74, 258, 0.90
    def y(v): return bottom - (bottom - top) * (v - low) / (1 - low)
    for v in (0.90, 0.95, 1.0):
        g.line((left, y(v)), (right, y(v)), color="line", width=1)
        g.text(left - 10, y(v) + 4, f"{v:.0%}", 12.5, "soft", anchor="end")
    rates = [r for r in at if r >= 800]
    for i, rate in enumerate(rates):
        x = left + 26 + i * (right - left - 52) / (len(rates) - 1)
        if rate == 1200:
            g.rect(x - 24, top - 8, 48, bottom - top + 16, "pale", 3)
            g.line((x - 24, y(1.0)), (x + 24, y(1.0)), color="line", width=1)
            g.line((x - 24, y(0.95)), (x + 24, y(0.95)), color="line", width=1)
            g.line((x - 24, y(0.90)), (x + 24, y(0.90)), color="line", width=1)
        for v in at[rate]:
            g.dot(x, y(v), 6, "up", 0.6)
        g.text(x, bottom + 27, f"{rate:,}", 13, "ink" if rate == 1200 else "soft", 700 if rate == 1200 else 400, "middle")
    g.text((left + right) / 2, bottom + 47, "queries per second, one dot per ramp", 12.5, "soft", anchor="middle")

    px, a, b = 490, 600, 740
    g.text(px, 28, "Hedging made slow answers slower", 17, weight=700)
    g.text(px, 48, f"p99, the slowest 1 in 100, in all {len(pairs)} pairs of runs", 13, "soft")
    def h(ms): return bottom - (bottom - top) * ms / 80
    for ms in (0, 20, 40, 60, 80):
        g.line((a - 30, h(ms)), (b + 30, h(ms)), color="line", width=1)
        g.text(a - 40, h(ms) + 4, f"{ms} ms", 12.5, "soft", anchor="end")
    for off, on in pairs:
        g.line((a, h(off)), (b, h(on)), color="lost", width=2)
        g.dot(a, h(off), 4.5, "lost")
        g.dot(b, h(on), 4.5, "lost")
    g.text(a, bottom + 27, "off", 13, weight=600, anchor="middle")
    g.text(b, bottom + 27, "on", 13, weight=600, anchor="middle")
    return g.render()


def query(theme):
    g = Svg(356, theme, "The path of a query: shared if identical, let in or turned away, sent to one copy of every shard, merged")
    mid = 142

    def step(x, title, *lines):
        g.text(x, mid - 8 * len(lines) - 2, title, 15, weight=700)
        for i, line in enumerate(lines, 1):
            g.text(x, mid - 8 * len(lines) - 2 + 18 * i, line, 13, "soft")

    g.rect(16, mid - 19, 100, 38, "up", 19)
    g.text(66, mid + 5, "black hole", 14, "on", 600, "middle")
    g.line((120, mid), (142, mid), arrow=True)
    step(152, "Share", "identical queries", "are searched once")
    g.line((266, mid), (290, mid), arrow=True)
    step(300, "Room?", "a limit on searches", "in progress")
    gx = 520
    for s in range(4):
        y = 44 + s * 52
        g.line((424, mid), (446, mid), (468, y + 20), (gx - 5, y + 20), color="soft", arrow=True)
        g.text(gx, y - 4, f"shard {s}", 12, "soft")
        for copy in range(2):
            at = (gx + copy * 60, y, 56, 36)
            if (s, copy) == (1, 0):
                g.dead(*at)
            else:
                asked = copy == (1 if s in (1, 2) else 0)
                g.rect(*at, "up" if asked else "pale")
        g.line((gx + 122, y + 20), (672, y + 20), (690, mid), (704, mid), color="soft", arrow=s == 0)
    g.text(gx, 262, "one copy of each shard is asked,", 13, "soft")
    g.text(gx, 280, "another if it is slow or dead", 13, "soft")
    g.text(712, mid - 62, "Merge", 15, weight=700)
    for i in range(10):
        g.rect(712, mid - 50 + i * 11, (92, 84, 88, 70, 78, 82, 64, 74, 58, 68)[i], 6, "up")
    g.text(712, mid + 80, "the best ten", 13, "soft")
    g.text(712, mid + 98, "of all shards", 13, "soft")

    g.line((320, mid + 32), (320, 262), color="lost", arrow=True)
    g.text(330, 220, "no", 13, "lost", 600)
    g.text(152, 284, "Turned away early", 15, "lost", 700)
    g.text(152, 303, "with an older answer from", 13, "soft")
    g.text(152, 321, "the cache if there is one", 13, "soft")
    g.line((gx + 57, 292), (gx + 57, 334), (400, 334), (400, mid + 34), dashed=True, arrow=True)
    g.text(gx + 66, 338, "how long queries wait sets the limit", 13, "soft")
    return g.render()


FIGURES = {"killed": killed, "overload": overload, "load": load, "query": query}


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
