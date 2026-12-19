"""Per-phase table of overload runs: median and range across seeds.

Usage: python3 sim/overload_table.py DIR TAG
A run is marked INVALID if any phase breaks the host-health limit fixed
before measuring: machine CPU max over 70% or scheduling lag p99 over 10 ms.
"""
import glob, json, statistics, sys

CPU_MAX, LAG_P99 = 0.70, 10.0

def main(d, tag):
    runs = {}
    for f in sorted(glob.glob(f"{d}/{tag}-seed*.json")):
        r = json.load(open(f))
        for e in r['experiments']:
            runs.setdefault(e['experiment'], []).append((e['seed'], e))
    cols = ['goodput_qps', 'n_shed', 'ok_p50', 'ok_p99', 'settle_s']
    for name, es in runs.items():
        bad = [s for s, e in es for ph in e['phases']
               if ph.get('machine_cpu_max', 0) > CPU_MAX or ph.get('lag_p99', 0) > LAG_P99]
        print(f"{name}: seeds {[s for s, _ in es]}" + (f"  INVALID seeds {sorted(set(bad))}" if bad else ""))
        for i in range(len(es[0][1]['phases'])):
            parts = []
            for c in cols:
                v = [e['phases'][i].get(c, 0 if c == 'n_shed' else float('nan')) for _, e in es]
                if c == 'n_shed':
                    secs = es[0][1]['phases'][i]['to_s'] - es[0][1]['phases'][i]['from_s']
                    v, c = [x / secs for x in v], 'shed_qps'
                parts.append(f"{c} {statistics.median(v):.0f} [{min(v):.0f}..{max(v):.0f}]")
            ph = es[0][1]['phases'][i]
            print(f"  {ph['from_s']:.0f}-{ph['to_s']:.0f}s @{ph['target_qps']:.0f}: " + " | ".join(parts))
        err = [100 * e['rate']['error'] for _, e in es]
        print(f"  error% {statistics.median(err):.2f} [{min(err):.2f}..{max(err):.2f}]")

if __name__ == '__main__':
    main(sys.argv[1], sys.argv[2])
