"""Checks the fallback policy logic with a pretend clock. No Cassandra needed.
Run inside the client container:
  docker compose run --rm client python scripts/test_policy.py
"""
from fallback_policy import FallbackPolicy


def send(policy, t, cluster_ok_for_quorum):
    """Pretend to send one request. QUORUM fails when the cluster cannot serve it."""
    level, is_probe = policy.choose(t)
    ok = True if level == "ONE" else cluster_ok_for_quorum
    policy.report(t, ok, is_probe, level)
    return level, is_probe


def main():
    p = FallbackPolicy()
    t = 0.0

    # 1. Healthy cluster: 100 requests, all should use QUORUM and the mode stays STRONG.
    levels = set()
    for _ in range(100):
        level, _ = send(p, t, True)
        levels.add(level)
        t += 0.1
    assert levels == {"QUORUM"} and p.mode == "STRONG"
    print("OK 1: healthy -> only QUORUM, mode STRONG")

    # 2. Two nodes go down: QUORUM now fails. The policy must switch to ONE quickly.
    switched_after = None
    for i in range(1, 200):
        send(p, t, False)
        t += 0.1
        if p.mode == "DEGRADED":
            switched_after = i
            break
    assert switched_after is not None
    print(f"OK 2: switched to DEGRADED after {switched_after} requests (t={t:.1f}s)")

    # 3. Still down for 12 s: almost all requests use ONE, and only a few probes go to QUORUM.
    counts = {"ONE": 0, "QUORUM": 0}
    end = t + 12
    while t < end:
        level, _ = send(p, t, False)
        counts[level] += 1
        t += 0.1
    assert p.mode == "DEGRADED" and counts["QUORUM"] <= 3 and counts["ONE"] > 100
    print(f"OK 3: still DEGRADED, requests at ONE={counts['ONE']}, probes at QUORUM={counts['QUORUM']}")

    # 4. Nodes come back: after 3 good probes in a row (about 15 s) it returns to STRONG.
    recovered_after = None
    start = t
    while t < start + 40:
        send(p, t, True)
        t += 0.1
        if p.mode == "STRONG":
            recovered_after = t - start
            break
    assert recovered_after is not None
    print(f"OK 4: back to STRONG after {recovered_after:.1f}s of recovery")

    # 5. One failed probe resets the count of good probes.
    p2 = FallbackPolicy()
    p2.mode = "DEGRADED"
    p2.good_probes = 2
    p2.report(100.0, False, True, "QUORUM")
    assert p2.good_probes == 0
    print("OK 5: a failed probe resets the good-probe count")

    print("All checks passed.")


if __name__ == "__main__":
    main()
