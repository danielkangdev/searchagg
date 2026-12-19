"""Per-phase table of overload runs: median and range across seeds.

Usage: python3 sim/overload_table.py DIR TAG

A run is INVALID if any phase breaks the host-health limit fixed before
measuring (machine CPU max over 70%, or scheduling lag p99 over 10 ms), or if
the machine CPU could not be read. Invalid runs are listed and left out of
every median and range. settle_s = -1 means the phase never settled; it is
treated as longer than any phase, and printed as "never".

Besides the error rate it prints the share of queries that got no answer
(errors plus shed queries), per run and per phase: shed queries are not
errors, but they got no answer either.
"""
import glob, json, math, statistics, sys

CPU_MAX, LAG_P99 = 0.70, 10.0

def invalid(e):
    if e.get('machine_cpu_ok') is False:
        return True
    return any(ph.get('machine_cpu_max', 0) > CPU_MAX or ph.get('lag_p99', 0) > LAG_P99
               for ph in e['phases'])

def fmt(v, c):
    if c == 'settle_s':
        v = sorted(math.inf if x < 0 else x for x in v)
        s = lambda x: 'never' if math.isinf(x) else f"{x:.0f}"
        return f"{s(statistics.median_low(v))} [{s(v[0])}..{s(v[-1])}]"
    return f"{statistics.median(v):.0f} [{min(v):.0f}..{max(v):.0f}]"

def main(d, tag):
    runs = {}
    for f in sorted(glob.glob(f"{d}/{tag}-seed*.json")):
        for e in json.load(open(f))['experiments']:
            runs.setdefault(e['experiment'], []).append(e)
    for name, all_es in runs.items():
        bad = sorted(e['seed'] for e in all_es if invalid(e))
        es = [e for e in all_es if not invalid(e)]
        print(f"{name}: seeds {[e['seed'] for e in es]}" + (f"; INVALID, left out: seeds {bad}" if bad else ""))
        if not es:
            continue
        for i, ph in enumerate(es[0]['phases']):
            secs = ph['to_s'] - ph['from_s']
            parts = []
            for c in ['goodput_qps', 'n_shed', 'ok_p50', 'ok_p99', 'settle_s']:
                if c == 'settle_s' and i == 0:
                    continue
                v = [e['phases'][i].get(c, 0) for e in es]
                if c == 'n_shed':
                    v, c = [x / secs for x in v], 'shed_qps'
                parts.append(f"{c} {fmt(v, c)}")
            lost = [100 * (e['phases'][i].get('n_error', 0) + e['phases'][i].get('n_shed', 0)) / max(e['phases'][i]['n'], 1) for e in es]
            parts.append(f"no_answer% {statistics.median(lost):.1f} [{min(lost):.1f}..{max(lost):.1f}]")
            print(f"  {ph['from_s']:.0f}-{ph['to_s']:.0f}s @{ph['target_qps']:.0f}: " + " | ".join(parts))
        err = [100 * e['rate']['error'] for e in es]
        lost = [100 * (e['rate']['error'] + e['rate'].get('shed', 0)) for e in es]
        print(f"  error% {statistics.median(err):.2f} [{min(err):.2f}..{max(err):.2f}]"
              f" | no answer% (error + shed) {statistics.median(lost):.2f} [{min(lost):.2f}..{max(lost):.2f}]")

if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2])
