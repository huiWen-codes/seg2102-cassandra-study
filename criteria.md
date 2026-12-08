Pre-set Selection Criteria 
The following criteria were established on 8 December 2026 at 8.28 PM, before collecting any experimental data.

Main condition: Read-sensitive applications that must remain available during a single-node failure. 
Secondary condition: Two-node failure.

Criteria: 
C1 Availability: success rate >= 99% across the scenario. 
C2 Latency: worst-phase p95 latency <= 2 x the healthy ONE p95 latency. 
C3 Consistency: >= 90% of successful operations served at QUORUM or stronger. 
Selection rule: among the options that satisfy C1, C2, and C3, the option with the highest throughput is preferred. 
Options evaluated:
- ONE
- QUORUM
- ALL
- Adaptive Quorum Fallback

Main scenario: all_up and one_down phases. 
Secondary scenario: two_down phase. 
These thresholds were specified prior to observing any experimental results and represent predefined service-level targets for this study.
