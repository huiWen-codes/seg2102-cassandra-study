# Measures the time taken by FallbackPolicy for each request

import time
from fallback_policy import FallbackPolicy

# Measure the average processing time per request
def measure(window_s, rate=1500, n=200000):
    p = FallbackPolicy(window_s=window_s) # create a policy with the selected window size
    now = 0.0
    # fill the monitoring window before timing starts
    for _ in range(rate * int(window_s) + 100):
        level, probe = p.choose(now)
        p.report(now, True, probe, level)
        now += 1.0 / rate
    start = time.perf_counter() # start timing
    # measure policy overhead
    for _ in range(n):
        level, probe = p.choose(now)
        p.report(now, True, probe, level)
        now += 1.0 / rate
    return (time.perf_counter() - start) / n * 1e6 # return average time per request in microseconds

# test different window sizes
for w in (5, 10):
    print(f"window {w:>2} s: {measure(w):7.1f} microseconds per request")