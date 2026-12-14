"""Summarize bench JSON files: ranges (min-max) across seeds."""
import json, glob, sys, collections

def load(tag, d):
    return [json.load(open(f)) for f in sorted(glob.glob(f"{d}/{tag}-seed*.json"))]

def get(runs, exp):
    return [x for r in runs for x in r['experiments'] if x['experiment'] == exp]

def rng(vals, f='{:.1f}'):
    return f"{f.format(min(vals))}–{f.format(max(vals))}" if vals else "-"

def row(R):
    return {
        'err%': rng([100*r['rate']['error'] for r in R], '{:.2f}'),
        'partial%': rng([100*r['rate']['partial'] for r in R], '{:.2f}'),
        'stale%': rng([100*r['rate']['stale'] for r in R], '{:.2f}'),
        'p50': rng([r['latency_ms']['p50'] for r in R], '{:.0f}'),
        'p99_all': rng([r['latency_ms']['p99'] for r in R], '{:.0f}'),
        'p95_noout': rng([r['latency_ms_no_outage']['p95'] for r in R], '{:.0f}'),
        'p99_noout': rng([r['latency_ms_no_outage']['p99'] for r in R], '{:.0f}'),
        'rpc_q': rng([r['rpc']['per_query'] for r in R]),
        'extra%': rng([100*r['rpc']['extra_over_primary'] for r in R], '{:.2f}'),
        'fanout_w_extra%': rng([100*r['rpc']['fanouts_with_extra'] for r in R], '{:.0f}'),
        'burst_rps': rng([r['rpc']['rate_burst_mean'] for r in R], '{:.0f}'),
        'hot_fo_per_req': rng([r['hot_key'].get('fanouts_per_request', 0) for r in R], '{:.2f}'),
        'hot_err': [int(r['hot_key'].get('status_error', 0)) for r in R],
        'partial_R10': rng([r['quality']['partial_recall10'] for r in R if r['quality']['partial_n']], '{:.3f}'),
        'answered_loss%': rng([100*r['quality']['answered_recall_loss'] for r in R], '{:.3f}'),
        'stale_age_p50': rng([r['stale']['age_ms_p50'] for r in R if r['stale']['n']], '{:.0f}'),
        'wasted_s': rng([r['server']['wasted_s'] for r in R]),
        'cpu_max%': rng([100*r['cpu']['max_1s'] for r in R], '{:.0f}'),
        'breaker': [int(r['rpc']['suppressed_breaker']) for r in R],
        'sat/lim': [int(r['rpc']['suppressed_sat'] + r['rpc']['suppressed_limiter']) for r in R],
        'shared_fail': [int(r['coalesce'].get('shared_failure', 0)) for r in R],
        'retry': [int(r['coalesce'].get('retry', 0)) for r in R],
    }

if __name__ == '__main__':
    d, tag = sys.argv[1], sys.argv[2]
    runs = load(tag, d)
    exps = [e['experiment'] for e in runs[0]['experiments']]
    print(tag, 'seeds', len(runs), 'outage events', [len(r['outages'] or []) for r in runs])
    for e in exps:
        print(f"{e:18s}", row(get(runs, e)))
    if len(sys.argv) > 3:
        for r in runs:
            for k, v in sorted(r['transitions'].items()):
                print(' ', r['params']['Seed'], k, dict(sorted(v.items())))
