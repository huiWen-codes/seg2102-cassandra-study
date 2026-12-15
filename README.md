# Failure-Aware Consistency Strategy for Apache Cassandra Under Node Failure
SEG2102 Final Assessment, Group members: Chow Hui Wen, Randy Soon Ee Wei, Yim Zi Hoe

This project examines how the consistency levels ONE, QUORUM and ALL, as well as a fallback policy (Adaptive Quorum Fallback, AQF) behave under node failures across a 3-node Apache Cassandra cluster. Assessment metrics include success rate, latency, throughput, stale reads and the percentage of requests handled at QUORUM or stronger. The best option is chosen based on the criteria fixed before the real experiments (criteria.md).

## Experiments
- E1: compare the speed and availability of ONE, QUORUM and ALL with all nodes up and when one node is down.
- E2: checks for stale reads at ONE and QUORUM with all nodes up and when one node is down.
- E3: staged node-failure timeline including all nodes up, one node down, two nodes down and recovery across ONE, QUORUM, ALL and AQF
- E4: assess the sensitivity of AQF using a 10-second window instead of the standard 5-second window

## Requirements
- Windows with Docker Desktop (about 8GB RAM available to Docker)
- PowerShell

## Environment
The experiments were run on the setup below.
- Docker: 29.9.3, build 5457199
- Docker Compose: v5.7.1
- Apache Cassandra: 4.1.12
- Client Container: Python 3.11.18, cassandra-driver 3.30.1
- Hardware: Intel Core Ultra 5 125H (14 cores, 18 logical processors), 16GB LPDDR5 RAM
- OS: Windows 26H2
- Run conditions (E1 to E4): plugged in (AC power), sleep disabled, only PowerShell and Docker Desktop open
- Cassandra server timeouts: read_request_timeout 5000 ms, write_request_timeout 2000 ms

## Repository contents
- `docker-compose.yml`: start the 3-node Cassandra cluster (cass1, cass2, cass3) together with the client container
- `client/Dockerfile`: create the Python client image with the required libraries (cassandra-driver, docker, matplotlib)
- `scripts/schema.cql`: create the keyspace with replication factor 3 and define the database tables
- `scripts/bench.py`: runs E1, which is a speed and availability test for a selected consistency level and preloads the test data
- `scripts/stale_check.py`: runs E2, which is a stale-read check under different consistency levels
- `scripts/fallback_policy.py`: the Adaptive Quorum Fallback (AQF) policy
- `scripts/test_policy.py`: verify the AQF with a simulated clock without requiring Cassandra
- `scripts/faults.py`: stops and starts the Cassandra nodes to simulate failures and recovery during E3 and E4
- `scripts/exp_timeline.py`: run the staged node-failure timeline experiment for E3 and E4
- `scripts/analyze.py`: generate the summary tables, a decision table and figures from the raw CSV files containing experiment data
- `scripts/policy_overhead.py`: diagnostic added after E3 and E4 to evaluate the AQF policy's execution cost per request
- `criteria.md`: the selection criteria (C1, C2, C3) defined before the real experiments were conducted
- `results/`: stores raw CSV files (unedited), backups (folder), summary CSV files, a decision table and figures
- `results/diag_policy_overhead.txt`: contains the output for the 2 AQF policy-overhead diagnostic runs
- `screenshots/`: PowerShell screenshots taken during the runs as proof of code execution, plus 2 screenshots of Task Manager (Performance tab). E1 and E2 had incomplete screenshots because they were run before the lecturer's announcement asking to provide screenshots as evidence (E1 and E2 have full sequence and timeline of execution in `notes.txt`)
- `notes.txt`: notes kept during the experiment runs, in laptop time (UTC+8). Recorded information includes the machine and conditions, the environment versions, setup, E1 to E4, `analyze.py` and policy overhead check steps with their execution times, screenshot names related to each step, problems and unusual events, deviations from plan, brief observations, the commit hashes related to steps and the files saved.

## Setup
Docker Desktop must be opened and running before you start. After step 1, open PowerShell in the project's root folder (where docker-compose.yml is located) and run the remaining commands there.
- **Step 1**: on the repository page on GitHub, click the green **Code** button then **Download ZIP**. Then, extract the ZIP to a folder. Keep the folder structure and filenames exactly as they are.
- **Step 2**: Open PowerShell from the folder (where docker-compose.yml is located). Start the 3-node Cassandra cluster:
  ```powershell
  docker compose up -d
  ```
  If `cass1` exits with code 100, run `docker compose down -v` and then repeat this step. `down -v` deletes all Cassandra data, so it is strictly for the setup only, do not use it after the real experiments E1-E4 start.
- **Step 3**: run the following command, and wait for 3 lines starting with UN:
  ```powershell
  docker exec cass1 nodetool status
  ```
- **Step 4**: load the keyspace and table schema into `cass1`
  ```powershell
  docker cp scripts/schema.cql cass1:/tmp/schema.cql
  docker exec cass1 cqlsh -f /tmp/schema.cql
  ```
- **Step 5**: build the client image and preload 10000 keys into the cluster:
  ```powershell
  docker compose build client
  docker compose run --rm client python scripts/bench.py --load --keys 10000
  ```

## Quick check
Verify that the policy logic and client benchmark work before starting the actual experiments
- **Step 1**: run a test for the AQF policy
  ```powershell
  docker compose run --rm client python scripts/test_policy.py
  ```
- **Step 2**: run a 10-second smoke test
  ```powershell
  docker compose run --rm client python scripts/bench.py --cl QUORUM --threads 8 --duration 10 --warmup 2 --label smoke
  ```
- **Step 3**: delete the smoke-test output files in the results folder. Run this only before the real runs, because it deletes any results already in these files 
  ```powershell
  Remove-Item results\bench_results.csv, results\stale_results.csv
  ```

## Running the experiments
Run conditions are listed under Environment.

Settings: E1, E3, E4 use 50%  reads and writes over 10000 keys with 8 client threads; E2 uses 8 reader/writer pairs, each working on its own row. The replication factor is 3 everywhere. The client's request timeout in E3 and E4 is 5 seconds.
Run labels used in the CSV outputs:
- `discard`: warm-up run, the records stay in the raw files but are excluded from analysis
- `healthy`: all three nodes up
- `one_down`: `cass3` stopped
- `trial`: test run  of E3, the records stay in the raw files but are excluded from analysis
- `e3`: main timeline
- `e4_w10`: AQF with a 10-second window

A warm-up run labelled `discard` was done before the measurements (see `notes.txt`). Options were run in interleaved order (ONE, QUORUM, ALL) for all 5 rounds in E1 and E2.

### E1: Speed and availability with all nodes up
```powershell
1..5 | ForEach-Object {
  foreach ($cl in "ONE","QUORUM","ALL") {
    docker compose run --rm client python scripts/bench.py --cl $cl --threads 8 `
      --duration 30 --warmup 5 --label healthy
  }
}
```

### E2: Stale reads with all nodes up
A writer sends its write through `cass1`. Right after each write, a reader asks `cass2` for the same row and counts reads that return an older version than the one just written as stale reads. ALL was not tested in E2 because it requires every replica to take part in each write and read, so a stale read cannot occur.
```powershell
1..5 | ForEach-Object {
  foreach ($cl in "ONE","QUORUM") {
    docker compose run --rm client python scripts/stale_check.py --cl $cl --duration 30 --label healthy
  }
}
```

### E1 and E2 with one node down (cass3 stopped)
Stop `cass3`.
```powershell
docker stop cass3
docker exec cass1 nodetool status
```
Wait until `nodetool status` shows a line with DN.
```powershell
1..5 | ForEach-Object {
  foreach ($cl in "ONE","QUORUM") {
    docker compose run --rm client python scripts/bench.py --cl $cl --threads 8 `
      --duration 30 --warmup 5 --contacts cass1,cass2 --label one_down
  }
}
docker compose run --rm client python scripts/bench.py --cl ALL --threads 8 `
  --duration 15 --warmup 2 --contacts cass1,cass2 --label one_down
1..5 | ForEach-Object {
  foreach ($cl in "ONE","QUORUM") {
    docker compose run --rm client python scripts/stale_check.py --cl $cl --duration 30 `
      --writer cass1 --reader cass2 --label one_down
  }
}
```
The consistency level ALL needs all three replicas, so with a node down it fails every request. So, it was only run once for 15 s.

Start the `cass3` node again and wait for three lines of UN.
```powershell
docker start cass3
docker exec cass1 nodetool status
```

### E3: Staged node-failure timeline
In E3 and E4, the script `exp_timeline.py` stops and starts the Cassandra containers itself. For this, `docker-compose.yml` mounts the Docker socket into the client container, letting the client container control Docker, which is acceptable on a personal laptop and not on a shared machine.

Every run lasts 5 minutes and undergoes 4 phases. For the first 60 seconds, all three nodes are up (`all_up`). Then, `cass3` is stopped for 60 seconds (`one_down`). For the next 60 seconds, `cass2` is stopped as well (`two_down`). Finally, both nodes are started again and observed for 120 seconds (`recovery`).

A trial run with shorter phases was conducted first:
```powershell
docker compose run --rm client python scripts/exp_timeline.py `
  --policies adaptive --repeats 1 --phase-seconds 30 --recovery-seconds 90 --label trial
```
Main run (4 options: ONE, QUORUM, ALL, AQF; each with 3 repeats, interleaved):
```powershell
docker compose up -d
docker compose run --rm client  python scripts/exp_timeline.py --repeats 3 --label e3
```

### E4: AQF with a 10-second window 
```powershell
docker compose run --rm client python scripts/exp_timeline.py `
  --policies adaptive --p-window 10 --repeats 3 --label e4_w10
```

### Analysis
`analyze.py ` reads the raw CSV files, then generates the summary tables (`summary_E1.csv` to `summary_E4.csv`), the decision table (`decision_table.csv`) and four figures (`figures/fig_E1_bars.png`, `figures/fig_E3_p95.png`, `figures/fig_E3_strong.png`, `figures/fig_E3_success.png`) in the `results/` folder.

The raw files are `bench_results.csv`, `stale_results.csv`, `timeline_phases.csv`, `timeline_windows.csv` and `timeline_events.csv`. These files were never edited, and reflects the actual data from the runs E1 to E4. The timestamps in the CSV files are in UTC, while the laptop runs on UTC+8, so add 8 hours when comparing with the time in `notes.txt`.
```powershell
docker exec cass1 nodetool status
docker compose run --rm client python scripts/analyze.py
```

### Policy overhead check
After seeing the E3 results, `scripts/policy_overhead.py` was run twice to test how long the policy takes per request. The reason this was done is that AQF was slower than fixed QUORUM when all nodes are up and when one node was down. The script does not use Cassandra and does not change any result file. The output is in `results/diag_policy_overhead.txt`.
```powershell
docker compose run --rm client python scripts/policy_overhead.py
```

## Selection criteria
The criteria used to pick the best option were written in `criteria.md`, which was committed before performing any actual runs (8 December 2026; Commit hash: 46063fd) and was not edited afterwards. The threshold used in `analyze.py` matches it.

## Where to find results
- Summary tables: `results/summary_E1.csv`, `results/summary_E2.csv`, `results/summary_E3.csv`, `results/summary_E4.csv`
- Decision table from applying the criteria to each option: `results/decision_table.csv`
- The 4 figures: `results/figures/`
- Raw data: the other CSV files found in `results/`. All figures and statistics in the conference paper come from these files.
- Brief conclusion: when one node is down, fixed QUORUM is the recommended option based on the criteria. When two nodes are down, no option met the criteria.

## Reused components
Apache Cassandra 4.1, the DataStax Python driver, the Docker images and Python packages listed in `client/Dockerfile` and `docker-compose.yml` are used as published.

## AI assistance
Claude (Anthropic) was used as an interactive coding assistant when building the scripts, and was used to check the scripts, diagnose runtime errors in PowerShell and draft this README. All experiments were run manually.

## Known issues and limitations
- Everything was run on a single laptop with no real network delay. So, only compare options to each other and do not compare the published exact numbers.
- There are only three nodes and short runs with few repeats only.
- Nodes were stopped cleanly using `docker stop`, not by simulating an abrupt crash.
- Scalability with more nodes was not tested.
- The first cluster start failed once (`cass1` exited with code 100) and was fixed with `docker compose down -v` before a second start.
