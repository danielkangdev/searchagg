"""Simulations behind the design review. Synthetic inputs only: they test
whether claims are internally possible, not what any real system measured."""
import random
import statistics as st
import math

random.seed(7)
SHARDS, PRIMARY_PER_SHARD = 64, 200  # per aggregation instance, per second


def budget_sim(per_shard, ratio=0.05, burst=10.0, seconds=600, reload_shards=16,
               absolute_rate=None, primary_per_shard=PRIMARY_PER_SHARD):
    """Hedge demand: 5% of requests normally; during a correlated reload window
    (t in [300, 340)) `reload_shards` shards have 1 of 3 replicas slow, so ~1/3
    of their requests want a hedge. Returns (long-run ratio, max 1s ratio)."""
    n_buckets = SHARDS if per_shard else 1
    cap = burst
    tokens = [cap] * n_buckets
    total_p = total_h = 0
    worst = 0.0
    for t in range(seconds):
        sec_p = sec_h = 0
        reloading = 300 <= t < 340
        for s in range(SHARDS):
            b = s if per_shard else 0
            want_p = 1 / 3 if (reloading and s < reload_shards) else 0.05
            for _ in range(primary_per_shard):
                sec_p += 1
                if absolute_rate is None:
                    tokens[b] = min(cap, tokens[b] + ratio)
                if random.random() < want_p and tokens[b] >= 1:
                    tokens[b] -= 1
                    sec_h += 1
            if absolute_rate is not None:  # fixed tokens/s per shard
                tokens[b] = min(cap, tokens[b] + absolute_rate)
        total_p += sec_p
        total_h += sec_h
        worst = max(worst, sec_h / sec_p)
    return total_h / total_p, worst


def ndcg_sim(k_missing, trials=20000, n_docs=200, k=10):
    """Reference = full-shard top-10 (binary gain: in reference top-10).
    Docs are hashed uniformly to shards; k_missing random shards are lost."""
    ndcgs, recalls = [], []
    idcg = sum(1 / math.log2(i + 2) for i in range(k))
    for _ in range(trials):
        shard_of = [random.randrange(SHARDS) for _ in range(n_docs)]
        lost = set(random.sample(range(SHARDS), k_missing))
        partial = [d for d in range(n_docs) if shard_of[d] not in lost][:k]
        dcg = sum(1 / math.log2(i + 2) for i, d in enumerate(partial) if d < k)
        ndcgs.append(dcg / idcg)
        recalls.append(sum(1 for d in partial if d < k) / k)
    return 1 - st.mean(ndcgs), 1 - st.mean(recalls)


if __name__ == "__main__":
    print("== hedge budget ==")
    for label, kw in [
        ("per-shard proportional", dict(per_shard=True)),
        ("instance proportional", dict(per_shard=False, burst=10)),
        ("per-shard absolute 10/s, peak traffic 200/s", dict(per_shard=True, absolute_rate=10.0)),
        ("per-shard absolute 10/s, off-peak 80/s", dict(per_shard=True, absolute_rate=10.0, primary_per_shard=80)),
    ]:
        lr, worst = budget_sim(**kw)
        print(f"{label:45s} long-run {lr:6.2%}  worst 1s window {worst:6.2%}")

    print("== partial results vs full-shard reference top-10 ==")
    for km in (1, 3, 6):
        dn, dr = ndcg_sim(km)
        print(f"missing {km} shards: docs lost {km/SHARDS:5.1%}  NDCG@10 loss {dn:5.2%}  Recall@10 loss {dr:5.2%}")
