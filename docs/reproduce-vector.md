# Reproduce the next run: the vector lane, small size

!!! note "Status"
    This page is for the next run of MMDBBench, which is still a design ([The next design](next-design.md#36-vector-lane)). The rules of the vector lane are pre-registered in [`experiments/vector_lane/PREREG-vector-lane.md`](https://github.com/humemai/mmdbbench/blob/main/experiments/vector_lane/PREREG-vector-lane.md), and the harness is built and tested, but no timed pass has run and no result exists. Nothing here is a measurement.

The harness lives in `experiments/vector_lane/`. It reads the published files exactly, builds one index per engine with the engine's documented defaults, searches at the engine's own smallest breadth that reaches recall@10 of 0.95 against the published ground truth, and writes one row per repetition. A second command runs the permuted two-slot parallel pass of [#195](https://github.com/humemai/mmdbbench/issues/195) and gives a verdict per cell: does a cell give the same figure beside another cell as it does alone?

## Data

The data are the files of [Reproduce the next run's data](reproduce-next.md): the Cohere Wikipedia 768-dimension prefix of 1,000,000 rows with its 5,000 queries and `wikipedia-1M`, and the Caselaw 1,536-dimension prefix of 1,000,000 rows with the published queries and `caselaw_gt_1M`. Set `MMDB_DATA` to the directory that holds them and check them first.

```bash
export MMDB_DATA=$PWD/mmdb-data
bash datasets/fetch-small.sh wiki-cohere-768 caselaw-1536
cd experiments
export PYTHONPATH=$PWD
uv run --no-project --with numpy python -m vector_lane check-data --data-root "$MMDB_DATA"
```

The two base prefixes are not header-patched: the header says 35,000,000 or 7,414,023 rows and the file holds 1,000,000. The harness takes the row count from the file size and stops if it is not 1,000,000. `check-data` prints both numbers and compares every file size with the manifest. SIFT1M (`sift1m/sift-128-euclidean.hdf5`) and the ann-benchmarks Deep file (`deep-image-96/deep-image-96-angular.hdf5`) stay as comparison datasets and are read from the HDF5 files of ann-benchmarks as shipped; Deep has 9,990,000 base vectors, so it belongs to the large size and the small pass leaves it out.

## Engines

| Arm | Engine | Metric of the Wikipedia cell | Metric of the Caselaw cell | Search breadth |
|---|---|---|---|---|
| `arcadedb_native` | ArcadeDB embedded, native build, JVector | `DOT_PRODUCT` | `EUCLIDEAN` | `efSearch` of `vectorNeighbors` |
| `arcadedb_jvm` | ArcadeDB embedded, JVM build, JVector | `DOT_PRODUCT` | `EUCLIDEAN` | `efSearch` of `vectorNeighbors` |
| `duckdb_vss` | DuckDB 2.0.1 with `vss`, HNSW | `ip` | `l2sq` | `hnsw_ef_search` |
| `sqlite_vec` | SQLite with `sqlite-vec`, exact scan | `cannot express` (no inner product) | L2 | none, recall is read as measured on a fixed random subset of 200 queries (20 warm-up) |
| `sqlite_vec1` | SQLite 3.54.1 with its own `vec1` extension (built from the pinned release, run in `apsw` 3.54.1.0), flat index, exact scan | `cannot express` (no dot product) | L2 | none, recall is read as measured on a fixed random subset of 200 queries (20 warm-up) |
| `pgvector` | PostgreSQL 18, pgvector 0.8.7, HNSW, container pinned by digest | `vector_ip_ops` | `vector_l2_ops` | `hnsw.ef_search` |
| `qdrant` | Qdrant 1.20.2, HNSW | `Dot` | `Euclid` | `hnsw_ef` |
| `redis` | Redis 8.12.0, HNSW | `IP` | `L2` | `ef_runtime` |
| `mongodb` | MongoDB 9.0.8 with mongot 1.79.1 | `dotProduct` | `euclidean` | `numCandidates` |
| `arangodb` | ArangoDB 3.12.14, vector index | `innerProduct` | `l2` | `nProbe` |
| `ladybugdb` | LadybugDB 0.23.1, `vector` extension, `mu` 60 and `ml` 120 | `cannot express` (the extension's `dotproduct` is not a similarity) | `l2` | `efs` |
| `tiervec` | extension point only | | | |

Every index uses the engine's defaults, except the degree of LadybugDB (`mu` 60, `ml` 120, written on its row; [registration, section 11](https://github.com/humemai/mmdbbench/blob/main/experiments/vector_lane/PREREG-vector-lane.md)). The only parameter beyond the dimensions and the metric is resource fitting, the same rule for all engines (memory settings from the cell's memory cap, threads from the cpus of the slot). The one tuning knob family is the search breadth, taken from one fixed ladder. `vec1` runs flat only: its approximate (IVF) mode has no documented defaults to take, so it is not registered ([registration, section 15](https://github.com/humemai/mmdbbench/blob/main/experiments/vector_lane/PREREG-vector-lane.md)). tiervec has no installable release in this harness: `Tiervec` in `vector_lane/engines.py` is the extension point, and adding it needs no change elsewhere.

## Smoke: 10,000 vectors, seconds

The smoke runs every arm on the first 10,000 base rows and the first 100 queries, with exact answers by brute force (the rows say `bruteforce-smoke`, and no result comes from it). It needs Docker for `pgvector`.

A `pgvector` cell starts one container with the label `vector_lane=1` and the pid of the cell. The cell removes it when it ends, also when the driver stops it with SIGTERM, and every cell and every phase sweeps the labelled containers whose cell process is gone (`experiments/vector_lane/containers.py`). A container without the label is never touched. After a killed run, `docker ps -a --filter label=vector_lane=1` lists what is left.

```bash
cd experiments
export PYTHONPATH=$PWD
uv run --no-project --with numpy --with pyarrow --with duckdb==2.0.1 --with sqlite-vec --with h5py \
  python -m vector_lane smoke --data-root "$MMDB_DATA" --workdir "${BENCH_WORKDIR:-/tmp}/vector_lane" --out-dir /tmp/vector_lane-smoke --arms duckdb_vss sqlite_vec
uv run --no-project --with numpy --with apsw==3.54.1.0 --with h5py \
  python -m vector_lane smoke --data-root "$MMDB_DATA" --workdir "${BENCH_WORKDIR:-/tmp}/vector_lane" --out-dir /tmp/vector_lane-smoke --arms sqlite_vec1
uv run --no-project --with numpy --with 'psycopg[binary]' --with pgvector \
  python -m vector_lane smoke --data-root "$MMDB_DATA" --workdir "${BENCH_WORKDIR:-/tmp}/vector_lane" --out-dir /tmp/vector_lane-smoke --arms pgvector --mem-gib 6
uv run --no-project --with numpy --with arcadedb \
  python -m vector_lane smoke --data-root "$MMDB_DATA" --workdir "${BENCH_WORKDIR:-/tmp}/vector_lane" --out-dir /tmp/vector_lane-smoke --arms arcadedb_native --heap 4g
uv run --no-project --with numpy --with arcadedb-jvm \
  python -m vector_lane smoke --data-root "$MMDB_DATA" --workdir "${BENCH_WORKDIR:-/tmp}/vector_lane" --out-dir /tmp/vector_lane-smoke --arms arcadedb_jvm --heap 4g
```

## The study

There is one study: the whole-host parallel pass (section 12 of `experiments/vector_lane/PREREG-vector-lane.md`, decided 2026-12-08). There are no solo or anchor runs. `plan` writes the schedule from a fixed seed (the 28 cells and the A/A control). The study is one shared queue (`experiments/shared_queue.py`): every cell runs until it has 5 valid runs (a cell that fails on its own 3 times is reported broken), N equal pinned workers share one memory budget, and the order is a seeded shuffle chosen by a neighbour-balance score. The cells are started through `uv run` with the dependencies of their arm. Pass the version of the ArcadeDB wheels with `--arcadedb`.

```bash
cd experiments
export PYTHONPATH=$PWD
uv run --no-project --with numpy python -m vector_lane plan --out /data/vector_lane/schedule.json
# the workers (number and cpus), the budget and the margin have no default; the values below only show the form.
# `--phase calibrate` runs only the calibration block; `--phase queue` runs it first for the cells that have no learned peak, then the timed queue
uv run --no-project --with numpy python -m vector_lane run-plan --schedule /data/vector_lane/schedule.json --out-dir /data/vector_lane/run --data-root "$MMDB_DATA" --phase queue --dry-run --workers 0,1/2,3/4,5/6,7/8,9/10,11 --budget-gb 56 --margin-mb 512
uv run --no-project --with numpy python -m vector_lane run-plan --schedule /data/vector_lane/schedule.json --out-dir /data/vector_lane/run --data-root "$MMDB_DATA" --phase queue --workers 0,1/2,3/4,5/6,7/8,9/10,11 --budget-gb 56 --margin-mb 512 --arcadedb 26.12.1
uv run --no-project --with numpy python -m vector_lane verdict --out-dir /data/vector_lane/run
```

`--dry-run` builds the queue, writes `queue.json` and prints the first 10 starts with their cores and memory, then stops: no engine runs.

The first run of a cell in the queue finds its operating point (the smallest breadth on the ladder that reaches 0.95) and stores it in `oppoints.json` (`--calibrate-if-missing`); every other run of that cell, and of the A/A copy, runs at that breadth, so the runs do the same work. Memory: peaks are learned, not declared. A calibration block runs each cell that has no entry in `run/peaks.json` (or `--peaks FILE`) once at the lane cap (`--mem-gib`, 24 GiB), never as data (`rows_CALIBRATION.jsonl`), and writes its peak: the cgroup `memory.peak` of the run plus, for a served engine, the container's own peak (`container_peak_mib`). In the timed queue the need of a cell is 1.2 times its peak, never above the cap; a run starts when its need plus the margin fits the free part of the budget, each run has a cgroup limit of its need, and a served engine's container gets `docker run --memory` equal to it. The driver refuses to start only when one need is above the whole budget. A run still going after 7,200 s is stopped (`did not finish`). `rows.jsonl` holds one row per run and `queue.jsonl` one line per run: its worker and cpus, the cells that ran beside it and for how long, the share of the run in which all workers were busy (recorded, never a validity rule), the package temperature at the start, the highest and the end, the throttle time in ms, and the memory peak. The columns of the rows follow [Result rows](results-schema.md).

The folder `experiments/vector_lane/study/` holds `run_ab.sh`, which runs one phase per `OUT` (`plan`, `build`, `smoke`, `queue`, `dryrun`, `verdict`) with the same commands, for a host whose job runner starts a study as `bash ./run_ab.sh` with `OUT` set.

Build once, measure on a copy ([#326](https://github.com/humemai/mmdbbench/issues/326)): load and index build need no quiet host, so they can run as their own claim and the timed claims only measure. Set `VECLANE_STORES` (a folder of built stores) in the study's environment, run `OUT=build` as a `bulk` claim, and queue the timed claims with `after` set to that build claim (the Tower queue's `after` is how a claim declares the store it needs; a `bulk` claim does not hold the solo lane). The build writes `<VECLANE_STORES>/<arm>/<dataset>/{db,store.json}`; each timed claim copies it to a fresh path, checks the copy against the SHA-256 in `store.json`, and its row records the build time apart from the timed figures. The same by hand for one cell:

```
uv run --no-project --with numpy --with sqlite-vec --with h5py python -m vector_lane build --one --arm sqlite_vec --dataset sift1m --store-root stores --data-root DATA --workdir work
uv run --no-project --with numpy --with sqlite-vec --with h5py python -m vector_lane cell --arm sqlite_vec --dataset sift1m --store-root stores --data-root DATA --workdir work --calibrate --oppoints op.json --out rows.jsonl
```

An engine with no copy (pgvector, until a volume snapshot is built) keeps building inside its own claim, and the build phase says so. Rules: section 10 of `PREREG-vector-lane.md`. The other lane kits (key-value, document, time series, text search) already load once into a store and copy it per run; what this pattern adds, and they take over, is the two SHA-256 of the store, the build time on the row and the `after` ordering.

## Reading the result

A cell has its mixed-load figure: the geometric mean of the median latency, the throughput and the load time over its first 5 valid runs, with the spread of the run index. There is no solo figure and no PASS or FAIL per cell. The A/A control (`duckdb_vss/sift1m` against its copy in the same queue) is PASS when the 90 percent interval of the ratio lies inside its bound `max(3 percent, exp(3.2 s) - 1)`, FAIL when the 95 percent interval lies wholly outside it, NOT-DECIDABLE when the bound is above 10 percent, and UNDECIDED otherwise. A cell that does not reach recall 0.95 or fails has no speed to show. The rules and the constants are in the pre-registration, and the tests in `experiments/test_vector_lane_*.py` hold the code to them.
