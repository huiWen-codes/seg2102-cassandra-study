# Fallback policy for Cassandra consistency levels
# QUORUM is used during normal operation
# If too many requests fail, it is temporarily switched to ONE and periodically tests QUORUM to determine when the cluster has recovered

from collections import deque
import threading

# switches between the consistency levels of QUORUM and ONE based on recent request failures
class FallbackPolicy:
    def __init__(self, window_s=5, error_threshold=0.2, probe_every_s=5, probes_needed=3, min_samples=20):
        # configuration settings for switching and recovery
        self.window_s = window_s
        self.error_threshold = error_threshold
        self.probe_every_s = probe_every_s
        self.probes_needed = probes_needed
        self.min_samples = min_samples
        # starts in STRONG mode, which is QUORUM
        self.mode = "STRONG"
        # stores recent request results
        self.recent = deque()
        # tracks probe activity while degraded
        self.last_probe = 0.0
        self.good_probes = 0
        # prevents multiple threads from changing the policy at the same time
        self.lock = threading.Lock()

    # select the consistency level for the next request
    def choose(self, now):
        with self.lock:
            # use QUORUM while the system is healthy
            if self.mode == "STRONG":
                return "QUORUM", False
            # periodically test whether QUORUM has recovered
            if now - self.last_probe >= self.probe_every_s:
                self.last_probe = now
                return "QUORUM", True
            # continue using ONE while degraded
            return "ONE", False
        
    # update the policy based on the request result
    def report(self, now, ok, is_probe, level):
        with self.lock:
            # monitor QUORUM requests in STRONG mode
            if self.mode == "STRONG":
                if level != "QUORUM":
                    return
                # record the request result
                self.recent.append((now, ok))
                # remove the results outside the monitoring window
                while self.recent and now - self.recent[0][0] > self.window_s:
                    self.recent.popleft()
                # evaluate the error rate once enough samples exist
                if len(self.recent) >= self.min_samples:
                    errors = sum(1 for _, good in self.recent if not good)
                    # switch to DEGRADED mode if too many requests fail
                    if errors / len(self.recent) >= self.error_threshold:
                        self._switch(now, "DEGRADED")
            # while degraded, only probe results are used for recovery
            elif is_probe:
                if ok:
                    # count successful recovery probes
                    self.good_probes += 1
                    # return to STRONG mode after enough successful probes
                    if self.good_probes >= self.probes_needed:
                        self._switch(now, "STRONG")
                else:
                    # a failed probe resets the recovery count
                    self.good_probes = 0

    # change mode and reset tracking information
    def _switch(self,now,new_mode):
        self.mode = new_mode
        # clear old request history
        self.recent.clear()
        # reset probe counters
        self.good_probes = 0
        # record when the mode change occured
        self.last_probe = now