# Result rows

One published measurement is one row. A row says what ran, on what, and how it went. The fields below are the ones every row carries; lanes add their own metrics.

| field | meaning |
|---|---|
| `backend` | the engine and arm that ran, for example an in-process arm or a server arm |
| `lane` | the lane (tables, graphs, vectors, time series, cross-model, lifecycle) |
| `scale` / `tier` | the corpus size |
| `workload` | the task within the lane |
| `rep` | the repetition number |
| `engine_version` | the exact engine version; container runs also record the image digest |
| `durability_class` | the durability class the run used, where the engine offers more than one |
| `mem_cap` | the memory cap the run had |
| `heap` | the heap setting the cell asked for (`ARCADEDB_HEAP`, for example `4g`) |
| `jvm_input_args` / `jvm_java_version` | on an embedded ArcadeDB run on the JVM build: the command-line arguments the running JVM received (`ManagementFactory.getRuntimeMXBean().getInputArguments()`, space-joined: the `-D` settings, `-X` flags, `--add-modules` and `--add-opens` options) and its `java.version`. Read from the JVM after the cell ran, not restated from what the harness meant to pass. Empty for every arm that runs no JVM in its own process, including the native build, whose counterpart is `native_isolate_args` (the arguments its isolate was created with) |
| `io_*_mib` | the bytes the cell's containers read from and wrote to disk, per phase and in total, from the container's `io.stat`. Rows written on the benchmark machine before the fix for [issue #555 of the archived humemai/arcadedb-embedded-python](https://github.com/humemai/arcadedb-embedded-python/issues/555) counted a stacked block device (an NVMe disk and the device-mapper device on top of it) twice, so those figures are about twice their value. The fixed harness counts the device once and stamps `io_stat_dedup: 1` into the row; the frozen table halves the io figures of the earlier rows, which lack the stamp, and lists each corrected row with its raw values in `generated/io_stat_correction.json` |
| `error` / `oom_killed` | what went wrong, if anything; a failure is a result |
| metric fields | latencies (median and percentiles), throughput, peak memory and the like, per lane |
| `*_censored` / `*_budget_s` | whether a query hit its time budget, and the budget |

Rows are never edited. A correction adds a row; the history keeps both. The one correction made after the fact is the io figures above, which is applied in the frozen copy the tables are built from, never in the recorded rows.

## Table lane rows

The table lanes of the next run (`table_olap`, `table_oltp`; `experiments/table_lanes`) write the fields above and these. One row is one run, and rows are never edited.

| field | meaning |
|---|---|
| `lane`, `scale`, `workload` | `table_olap` or `table_oltp`; the dataset and scale (`tpch_small`); the query (`q01` to `q22`) or the write cell (`point_read`, `insert`, `update`, `delete`, `read_modify_write`, `rf1`, `rf2`) |
| `outcome` | `answered`, `rewrite`, `cannot express`, `error`, `wrong`, `over cap` or `not run`; for a cell that did not run, `error` holds the engine's error and `tried` the forms that were tried |
| `form` | `suite` (the text of the suite), or the rewrite rules applied, joined by `+` |
| `mode` | `solo`, `parallel`, `anchor`, `drift` or `static` (a cell with no timed run) |
| `role`, `slot`, `round`, `neighbour`, `neighbour_class`, `cell_class` | parallel runs: data or filler, the slot (`A` or `B`), the round of the Latin square, the cell beside it and the classes of both |
| `valid`, `invalid_reason` | whether the run is read; the reason it is not (no row, foreign CPU, foreign container, settings differ; the old "neighbour present less than 90 percent" rule ended on 2026-12-12 for the shared queue, #378) |
| `modality`, `mixed_pass` | rows of a mixed parallel pass (`experiments/mixed_pass.py`): the lane the run belongs to, and the id of the mixed pass (its lanes and run names; resume and `mixed_pass.py analyze` read only the rows of their own pass, and the per-lane pass reads the rows that have none); the `cell` of each entry of `overlaps` is then `<lane>\|<cell id>`, so a run names its neighbours of other modalities too. The row sits in its own lane's `rows.jsonl` |
| `metrics`, `median_ms`, `p95_ms`, `ops_per_s`, `total_s`, `cold_ms` | the decision metrics of the run and the other figures it prints |
| `answer_ok`, `answer_digest`, `answer_note`, `reference` | the answer check against the kit's file (`kit`) or the DuckDB result (`duckdb`, smoke scales), taken from the timed run's own rows |
| `settings`, `settings_ok` | the settings read back from the running engine and whether they equal the registered ones |
| `wall_s`, `cpu_s`, `maxrss_mib`, `io_blocks`, `server_*` | covariates: time, CPU seconds, peak memory and bytes moved of the client process and of a server container |
| `cgroup_peak_mib`, `container_peak_mib` (table lanes: `server_mem_peak_mib`) | peak memory of the run's cgroup scope (client, children, all threads) and of its server container: the calibration block of the parallel pass learns a cell's peak as their sum (`experiments/memory_peak.py`, both drivers) |
| `foreign_cores_mean`, `temp_start_c`, `temp_max_c`, `throttle_ms`, `foreign_containers` | covariates of the host during the run |
