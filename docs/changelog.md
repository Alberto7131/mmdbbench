# Changelog

Changes to the protocol, newest first. Engine versions are not listed here; they are on every result row.

## Next run (design only)

Mixed parallel pass, 2026-12-13 ([#588](https://github.com/humemai/mmdbbench/issues/588)): one shared queue can span the cells of several lanes (one permutation over all cells, the modality as one more balance term of the neighbour score, one memory budget, an A/A copy in every modality). Rows and analysis stay per lane; only within-modality comparisons are published. The per-lane `par` phase is unchanged.

Cross-model durability, 2026-12-08 ([#335](https://github.com/humemai/mmdbbench/issues/335)): CM06 to CM09 run in the `bounded` class and CM06 runs once more at `strict` as the lane's check cell; the sentence of design 3.10 that said `strict` for all four is corrected to match 3.0. The reason is in [Decisions](decisions.md).
Vector lane registration, 2026-12-08 ([#331](https://github.com/humemai/mmdbbench/issues/331)): Qdrant, Redis, MongoDB, ArangoDB and LadybugDB join the schedule of the vector lane (28 small cells), LadybugDB runs at `mu` 60 and `ml` 120 written on its rows, and its inner-product cell is `cannot express`. No row of these arms exists yet.

Build and measure apart, 2026-12-07 ([#326](https://github.com/humemai/mmdbbench/issues/326)): in the vector lane the load and the index build can run as their own `bulk` claim (`OUT=build`), and the timed claims copy the built store, check it against two recorded SHA-256 (the logical state and the stored bytes) and measure; the row records the build time apart from the timed figures. Engines with no store copy (pgvector, served) stay one claim. Registered in section 10 of `PREREG-vector-lane.md`; the other lane kits take the same pattern later.

OpenAlex on Hugging Face, 2026-12-05 ([#337](https://github.com/humemai/mmdbbench/issues/337)): both sizes of the document dataset (small 1,000,000 works, large 4,197,423 works, release 2026-10-14) are published, CC0, as the public dataset [humemai/mmdbbench-openalex](https://huggingface.co/datasets/humemai/mmdbbench-openalex) with the id lists and a `SHA256SUMS` file; the upload was verified file by file against the checksums.

Data decisions, 2026-12-05: the TPC-C data comes from our own seeded generator, written from the specification (ours, not TPC-certified, not BenchBase), with the twelve consistency conditions as the integrity check and a published seed and per-file SHA-256; the TPC-C driver is ours in `experiments/table_lanes`. Graph OLTP runs LDBC SNB Interactive v1 with its published substitution parameters and update streams (IC1 to IC14, IS1 to IS7, INS1 to INS8, no deletes); BI and LSQB are unchanged. The reasons are in [Decisions](decisions.md).

Kits, key-value and lifecycle ([#354](https://github.com/humemai/mmdbbench/issues/354)): the two kits register `bounded` as the class of every timed write cell and `strict` as the check cell (workload A for key-value, the `kill` workload for lifecycle), set and read back per engine; ArcadeDB (server, `arcadedb`, `arcadedb-jvm`) and HumemDB are real engines of the key-value kit; INV2 is judged per class.

Publishing rule ([#239](https://github.com/humemai/mmdbbench/issues/239)): a table is published at a size when at least two engines have a valid row there. The 2026-11 exporter published only the sizes where an ArcadeDB arm also had a row; that gate is gone. On the published 2026-11 payload nothing changes: every size of every table that passes through the gate has an ArcadeDB row and at least two engines.

Pre-registration draft ([#118](https://github.com/humemai/mmdbbench/issues/118)): the repetition rule C5 says n = 5, solo and in parallel, for the small sizes, as the next design and the two registered studies already do; the draft still said n = 3.

Pre-registration draft, rule T9 ([#273](https://github.com/humemai/mmdbbench/issues/273)): repetition 1 stays in the cell and a cell where it is more than twice the median of the later repetitions is marked, computed by `experiments/first_rep_check.py`.

The design of the next run is [The next design](next-design.md). It changes the data model, so it will not compare with earlier runs, and the results page will say so under the run's name. Nothing in the 26.12 run changes: its table stays as measured.

The data of its small size is downloaded and hashed: [Reproduce the next run's data](reproduce-next.md) lists every file with its URL, size, SHA-256 and licence, and `datasets/manifest.json` holds the same facts for programs. The small-size vector files are verified (the Wikipedia host's MD5 matches for the three whole files, the Caselaw host publishes none, the two base prefixes are kept as served), and TPC-H is generated with the official 3.0.1 tools, whose output at SF1 equals that of the 2.17.3 kit.

The harness of its vector lane at the small size is built and pre-registered (`experiments/vector_lane/`, [Reproduce the next run's vector lane](reproduce-vector.md)): the published files exactly, recall by score against the published ground truth, the operating-point rule, and the permuted two-slot parallel pass with a verdict per cell. No timed pass has run.

Wording pass, 2026-12-03 ([#118](https://github.com/humemai/mmdbbench/issues/118)): the design documents list engines in alphabetical order, and name what each engine cannot run per engine instead of as one engine's gaps. No result, number or rule changed. A second pass ([#293](https://github.com/humemai/mmdbbench/issues/293)) does the same for the README, the docs index, related work, the citation file and the reading guide: multi-model and single-model databases are peers, with no baseline framing.

Lanes, 2026-12-04 ([#306](https://github.com/humemai/mmdbbench/issues/306)): the next run has eleven lanes (twelve after the entry below, which splits the graph lane). The agent memory lane is dropped, with LongMemEval and its 16 queries, and the table lanes run TPC-H and TPC-C only, without OpenAlex flattened to tables. The reasons are in [Decisions](decisions.md). The cross-model, lifecycle and document lanes are unchanged.

Ids and graph lanes, 2026-12-04 ([#308](https://github.com/humemai/mmdbbench/issues/308)): the document query ids are contiguous per lane (OLTP D01 to D07, OLAP D08 to D13; old D08 to D11 are now D04 to D07, old D04 to D07 are now D08 to D11). The graph lane is split into graph OLTP and graph OLAP, so the next run has twelve lanes, not eleven. The reasons are in [Decisions](decisions.md).

Durability class, 2026-12-04 ([#353](https://github.com/humemai/mmdbbench/issues/353)): every write cell runs in one class, `bounded` (no sync at commit, a flush interval of 1 s or less where the engine has one, the engine's real loss window disclosed), with one small `strict` check cell per write lane. The class is comparable, not identical. Engines with no relaxed setting are flagged `stricter than the class`. Nothing of the next run was timed.

Durability class in the kits of the text search, time series and vector lanes, 2026-12-04 ([#354](https://github.com/humemai/mmdbbench/issues/354)): the three kits register `bounded` for every timed write with the settings of section 6.6 of the design, read back onto each row with the loss window and the flag, and `strict` as the solo check cell; the registrations say so. Nothing of the next run was timed.

Durability class in the table and document lane kits, 2026-12-04 ([#354](https://github.com/humemai/mmdbbench/issues/354)): the kits of `table_lanes` and `document_lanes` run every write cell at `bounded` (SQLite `synchronous=NORMAL`, PostgreSQL `synchronous_commit=off`, ArcadeDB `txWalFlush=0`), read the setting back onto the row with its loss window and flag, and run `read_modify_write` and D02 once at `strict` as the check cell, solo and outside the parallel pass. DuckDB has no relaxed setting and carries the flag `stricter`.

Load, 2026-12-04 ([#327](https://github.com/humemai/mmdbbench/issues/327)): the initial load of every lane uses the engine's bulk-load path only, named on the row; the transactional load cells and the two ingest modes are gone. Reasoning in [Decisions](decisions.md).

## 2026-11 (the instrument of run 26.12)

The benchmark was renamed from DBBench to MMDBBench on 2026-11-07 and refocused on multi-model databases. The protocol version is unchanged.

The protocol version of the 26.12 run, which the results page shows as measured. The method is described on the [Methodology](methodology.md) page.

Method changes made while it was in development, before any result was published with them:

- Served ArcadeDB leaves the initial heap (`-Xms`) unset, like embedded ArcadeDB. Neo4j and Elasticsearch keep a pinned initial heap, as their vendors recommend.
- Neo4j's heap and page cache come from its own `neo4j-admin server memory-recommendation` for each memory cap. Elasticsearch's heap is the smaller of the tier heap, 50% of the cap and 26 GiB.
- Container io figures count a stacked block device once. Earlier rows summed every device line of the cgroup `io.stat`, which counted the benchmark machine's NVMe disk and the device-mapper device on top of it twice. The harness now stamps `io_stat_dedup: 1` into each row, and the frozen table halves the io figures of rows without the stamp (see [Result rows](results-schema.md)).
- Each cell is run three times and no more. The plan to add a fourth and a fifth repetition after the third was dropped on 2026-11-14: three repetitions are enough for the claims the page makes, and the machine time goes to reruns of changed cells instead.
- Milvus runs as 3.0.3 on the vendor's Docker Compose standalone (three containers sharing the cell's memory cap), ingests by bulk import, waits for every segment to be flushed and the index to be finished before timed searches, and records the storage mode, the output fields and the filter. Storage V3 is a sensitivity setting.
- The tables that print peak memory and an ingest rate also print peak memory per million records (documents, vertices and edges, vectors, or points, the same count as the ingest rate), for the small size only. A small-size figure includes a fixed cost, so it overstates the cost of one record, most at the smallest sizes; the reliable comparison is the slope between two sizes. Each table says so in two sentences under it.

## 2026-10

A development release, superseded by 2026-11 before any comparison was published from it.
