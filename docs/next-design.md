# The next MMDBBench: design

!!! note "Status"
    Design document for the next run of MMDBBench ([#118](https://github.com/humemai/mmdbbench/issues/118), page and run names in [#254](https://github.com/humemai/mmdbbench/issues/254), fairness in [#239](https://github.com/humemai/mmdbbench/issues/239)), written on 2026-12-02. It contains no code and promises no dates. Nothing in it has been timed: the figures about datasets are sizes and counts read from their sources, the document statements of four engines and the text-search statements of eleven engine configurations were run for correctness only ([section 6.3](#63-document-lanes-matrix), [section 6.4](#64-text-search-matrix)), and every statement we could not check is marked *to verify before the run* and collected in [section 8.3](#83-to-verify-before-the-run). The dataset files of the small size are downloaded and hashed, and [Reproduce the next run's data](reproduce-next.md) lists each with its source, size, SHA-256 and licence. It does not change the 26.12 run, the `2026-11` instrument, or the results page. The rules of the [pre-registration draft](preregistration-draft.md) stay the detail layer; where the two disagree, this page is the design and the draft is edited before the rules freeze.

## In short

The next MMDBBench groups its lanes by the shape of the data and the kind of workload, not by engine: table OLTP, table OLAP, document OLTP, document OLAP, graph OLTP, graph OLAP, vector, text search, time series, key-value, cross-model and lifecycle, each its own section and never ranked against another. Every lane has a small and a large size built from pinned public datasets with checksums and seeded subsets. Queries are whole standard suites where a suite with a specification and an answer set exists, and a written selection rule where none does. Joins are in, nothing is removed after results are seen, and an engine that cannot run a query gets a cell that says so, with what was tried. Every cell runs in one permuted parallel pass, topped up to 5 valid repetitions, with an A/A copy per permutation as the verdict. Every cell that writes runs in one durability class, `bounded` (no sync at commit: the engine or the operating system flushes in the background, so a crash of the machine can lose the commits since the last flush, and the page shows each engine's real loss window), set explicitly for each engine, with one small `strict` check cell per write lane that shows what waiting for the disk costs. The class is comparable, not identical, and no page says the engines are equal in durability. The initial load of every lane uses the engine's documented bulk-load path ([3.0](#30-what-every-lane-shares)). Runs are named `YY.MM`. The large sizes wait for the new benchmark host of February 2027.

## 1. What changes and what stays

|  | 26.12 (as measured) | next run |
|---|---|---|
| Name on the page | run `26.12`, the `2026-11` instrument | a run named after its month, `YY.MM` (or `YY.MM.N` for a second run in a month); no design versions |
| Data model | documents and graphs from our own generators, SQL analytics on TPC-H-shaped documents | lanes by the shape of the data and the workload: table OLTP and OLAP, document OLTP and OLAP, graph OLTP and OLAP, vector, text search, time series, key-value, cross-model, lifecycle |
| Queries | 46 timed operations, of which 19 are ours | whole standard suites; a selection rule only for cross-model queries ([query selection](query-selection.md)) |
| Joins | the three extra document analytics were chosen to need no join | TPC-H's 22 queries run; a join an engine cannot express is a cell that says so |
| Exclusions | LSQB Q6 and Q9 left out at the full SF1 network | the list is fixed before the run; a query nobody finishes stays as a censored column |
| Datasets | synthetic generators plus SIFT and DEEP vectors | pinned public datasets, small and large from the start, seeded subsets with published checksums |
| Repetitions | solo, n=3 | one permuted parallel pass at every size, topped up to 5 valid repetitions per cell, no solo pass; every cell that writes in one class, `bounded`, plus one `strict` check cell per write lane, and every initial load by the engine's bulk-load path ([3.0](#30-what-every-lane-shares)) |
| Host | one benchmark host | one new host from February 2027; the large size runs one cell at a time and alone |

What stays:

- The 26.12 run stays exactly as measured. Its table is not rewritten, recomputed, or mixed with the new rows. A run adds rows and never overwrites old ones (#254).
- A different host starts a new table. Rows of the old host stay as history with the old host named and are not compared with the new ones.
- Engines are compared inside a lane and only in the lanes they are built for. In-process and served engines are ranked apart, as in the [deployment classes](preregistration-draft.md#deployment-classes) of the draft.
- Every answer is checked before it is timed, every row carries its engine version and settings, and the raw rows are open.

The next run is not comparable with earlier runs, because the data model changed. The page says so in one sentence under the run's name and starts a new table.

## 2. Lanes by data shape and workload

A lane is a shape of data and a kind of workload, not an engine. Two reasons, decided on #118 on 2026-12-02: no engine is forced into a shape it was not built for, and a lane that mixes shapes could be tuned towards a multi-model engine such as ArcadeDB without anyone noticing, which is what #239 rules out. The cost is more lanes and the same data in two shapes.

There are twelve lanes, each its own section of the page, and they are never ranked against each other: table OLTP, table OLAP, document OLTP, document OLAP, graph OLTP, graph OLAP, vector, text search, time series, key-value, cross-model, and lifecycle. OLTP lanes measure point lookups, inserts, updates and small transactions, with concurrent clients, as latency and throughput. OLAP lanes measure scans, aggregates and joins, as time to answer. The two kinds answer different questions, so no table, score or chart combines them. A table lane and a document lane are not shown side by side on one page either.

| Lane | Workload and what is measured | Data (small / large) | Queries from |
|---|---|---|---|
| Table OLTP | point lookups, inserts, updates, small transactions, concurrent clients; latency and throughput | TPC-H tables SF1 / SF10 and TPC-C | TPC-C and the TPC-H refresh functions |
| Table OLAP | scans, aggregates and joins of one to three tables; time to answer | TPC-H SF1 / SF10 | TPC-H Q1 to Q22 whole |
| Document OLTP | read by key, insert, partial update of a nested value, upsert, delete; latency and throughput | OpenAlex works, seeded subset, about 1M / the largest count that fits in 64 GB with indexes | D01 to D07 |
| Document OLAP | filtered scans, range, nested and array filters, group and aggregate; time to answer | the same OpenAlex subset | D08 to D13 |
| Graph OLTP | point reads, short multi-hop reads, inserts, concurrent clients; latency and throughput | LDBC SNB at SF1 / SF10 | LDBC SNB Interactive v1 (IC, IS, INS), whole ([3.5](#35-graph-lanes)) |
| Graph OLAP | multi-hop and pattern queries over the whole graph; time to answer | LDBC SNB BI and LSQB at SF1 / SF10 | LDBC SNB BI and LSQB, whole ([3.5](#35-graph-lanes)) |
| Vector | nearest-neighbour search, with and without filters | Caselaw single-vector set (1,536 dimensions) and Cohere Wikipedia (768), 1M, 3M and the published large size | logical vector queries and the shared manifest of [tiervec#338](https://github.com/humemai/tiervec/issues/338) |
| Text search | BM25 retrieval, Boolean classes and hybrid; relevance and latency | BEIR NQ (small, scored) and HotpotQA (large, scored); Cohere Wikipedia text (2023-11 English release, first 1,000,000 passages), unscored | BEIR queries; classes from search benchmarks and framework code ([3.7](#37-text-search-lane)) |
| Time series | ingest and queries over host metrics; time to answer | TSBS `devops`, 100 hosts / a larger `--scale` bounded by memory | the 15 TSBS `devops` query types, whole ([3.8](#38-time-series-lane)) |
| Key-value | point get, update, insert, scan and read-modify-write; latency and throughput | YCSB records, 1,000,000 / a larger count bounded by memory | YCSB workloads A to F, whole ([3.9](#39-key-value-lane)) |
| Cross-model | vector search, graph hop and record read or write in one operation, with and without a transaction | the Caselaw vectors with the CourtListener citation map (decided 2026-12-07); the first 1M / 3M cases | CM01 to CM09 and one trial, from the cross-model classes of the memory frameworks ([3.10](#310-cross-model-lane)) |
| Lifecycle | growth with updates and deletes, maintenance, clean restart, `kill -9` recovery and lost writes | Caselaw vectors with their attributes, 1M / 3M | ten steps of a designed mix, class `bounded` and a `strict` check cell ([3.11](#311-lifecycle-lane)) |

The 26.12 rows already split this way. The `l1tpc` cells carry an `oltp` and an `olap` workload at the sizes `tpch1` and `tpch10`, and the page has separate documents tables (`docs_oltp`, `docs_olap`) and graph tables (`l2`, `l2olap`). The table lanes keep that split and the same two sizes, so a 26.12 row and a new row of the same lane are laid out the same way, even though the runs do not compare. The graph lanes follow the same split: graph OLTP is the Interactive (transactional) table, `l2`, and graph OLAP is the BI with LSQB (analytical) table, `l2olap`. The twelve lanes replace the eleven of the first version of this design, which had one graph lane.

The table lanes run TPC-H and TPC-C and the document lanes run OpenAlex works, so the two shapes do not share a dataset, and each is shown only in its own sections. SQL engines run tables natively and documents as JSON columns. Document engines run documents natively and the TPC tables as collections, with `$lookup` or an embedded copy, and the cell names the form. ArcadeDB runs both with its table-like and document types.

**Added since the first version: full text, time series and key-value.** All three were candidates on #118 and were parked, and all three now run, each as its own lane:

- Full text ([3.7](#37-text-search-lane)). The analyzer problem is handled by stating one aligned analyzer and running a second, vendor-idiom configuration beside it, and the thin usage evidence (the only query-log study we found is from 1998) is said on the page.
- Time series ([3.8](#38-time-series-lane)) returns with TSBS exactly as published. The 26.12 rows stay as measured.
- Key-value ([3.9](#39-key-value-lane)) runs YCSB exactly as published. Its operations also run as point operations in the OLTP lanes, but YCSB's flat records and its workload mixes are measured as the suite defines them, and its usage evidence is the strongest of any lane.

**Parked: sparse vectors.** Learned sparse retrieval is a note of the text lane ([3.7](#37-text-search-lane)), not a lane. The 26.12 sparse rows stay as measured.

## 3. The lanes

### 3.0 What every lane shares

**Sizes are bounded by memory, not set to equal bytes across lanes.** Small is a size every engine handles easily, and large is the largest count whose data and indexes fit in 64 GB for every engine. TPC-H SF1 and SF10 and LDBC SF1 and SF10 are about 1 GB and 10 GB. The document lane is bigger in bytes, because OpenAlex works are fat: 1M works is about 6 to 12 GB and 4M works about 24 to 48 GB. The datasets are used as they are, with no field dropped. The vector lane takes the sizes of the published files and not a memory bound: 10,000,000 vectors at 768 dimensions are 30.72 GB of fp32 (10,000,000 x 768 x 4 bytes), and the whole Caselaw single-vector set, 7,414,023 vectors at 1,536 dimensions, is 45.55 GB (7,414,023 x 1,536 x 4 bytes). It is no longer the 58 GB exception, but the 1,536-dimension set with an index may still not fit in 64 GB for every engine; a cell where an engine does not fit says so (the index overhead per engine is not measured). The sizes freeze after one measurement of real record sizes and of the index overhead per engine. The newer lanes follow the same bound: the text lane takes the sizes of its published corpora, TSBS and YCSB take a larger `--scale` or record count fixed after a memory measurement, and the cross-model and lifecycle sizes freeze after their own measurements.

**Evidence.** How often a query occurs in real workloads is known well for some models and not at all for others. Each lane's query table says which kind of evidence stands behind each row, and a row is never presented as a measured share unless its evidence is `measured`.

| Evidence | Meaning | Where it exists |
|---|---|---|
| `measured` | a measured production mix | relational analytics (Redset, Snowflake), key-value (four production traces), social-graph read and write shares (TAO), the recency and breadth of time series reads (Gorilla, Monarch) |
| `code` | derived from code | what memory frameworks and their stores issue; framework defaults for vector search |
| `survey` | survey or mention counts | graph user surveys, code-search and question-tag counts |
| `designed` | a designed mix | TPC-C, YCSB, LDBC SNB, LSQB, TSBS, VectorDBBench, BEIR |

A rank is only defensible inside one kind of evidence, so we rank per lane by the best evidence available and show the others as corroboration. The sources are in [Choosing representative queries](query-selection.md).

**Determinism, for every dataset.**

1. Every source file has its URL, retrieval date, byte size and a SHA-256 that we compute at download. Where the host publishes a hash, we record it beside ours and fail on a mismatch. Cloud storage ETags are not content hashes and are not used as such.
2. Every generator has its name, exact version, full command line and seed. Output files are hashed, plus an order-independent row hash per table, so thread count cannot matter.
3. Every subset is drawn by a stated function of a stable id, not by file order: rank by `SHA-256(seed + id)` and take the lowest K, so nested sizes are prefixes. The id list is published with its checksum, because a seed alone can give a different result in another library version.
4. Every answer set comes from a named tool with a fixed tie-break, is checksummed, and is published before any timed run.
5. A source that can change under us is allowed only as a frozen derived file that we may legally re-host.
6. Every dataset has a version, recorded like an engine version ([5](#5-runs)): the manifest of a run names, for each dataset, its release or revision id, so that the next run can use the next version and say so.

Non-commercial data is credited and downloaded from the source, never re-hosted (decided 2026-11-30). The datasets below were chosen so that most of them do not need that exception.

**Published files exactly, our own derivation only where none exists.** Where a benchmark publishes a standard file (data, queries, parameters, answers), we use it exactly as published. We derive our own data only where no such file exists, and every deviation is named in this table and on the page.

| Dataset | What we do to it | Why, and the check |
|---|---|---|
| OpenAlex works (document lanes) | a seeded subset by `SHA-256(seed + id)` rank; records kept as published | new data: no published benchmark file exists to compare with. The id list and file hashes are published |
| TPC-H | the official TPC-H tools 3.0.1: `dbgen` 3.0.1, unmodified (built from a copy of the kit with `gcc -std=gnu89 -fcommon`; no source patch, and the output keeps its trailing `\ | ` delimiter). Checked: row counts, the 22 reference answers, the reference data lines and the reference update-set lines ([3.1](#31-table-oltp)) | TPC's own generator code as published. At SF1 its output is byte for byte equal to the 2.17.3 output of the `gregrahn/tpch-kit` we used before (SHA-256 of all eight tables), so data generated with either kit is the same |
| Caselaw vectors, 1,536 dimensions | the published single-vector set, exactly: the first 1,000,000 base rows with `caselaw_gt_1M` for small, the whole 7,414,023 with `caselaw_gt` for large, the published queries. The 3,000,000 prefix is our own derivation, labelled, with its answers recomputed | published files and published ground truth exactly where they exist (decided on #118, 2026-12-02). No published 3M file exists. The attributes of the source (date, court) are used as they are |
| Cohere Wikipedia vectors, 768 dimensions | the published Big-ANN prefixes, exactly: the first 1,000,000 rows with `wikipedia-1M` and the first 10,000,000 rows with `wikipedia-10M`, and the 5,000 published queries. The 3,000,000 prefix is our own derivation, labelled, with its answers recomputed. Recall is judged by score with a tolerance of about 1e-4, not by id | no 1M or 10M base file is published: the sizes are prefixes of the 35,000,000-row base file. The published answers swap near-tied neighbours between sizes (13 of 5,000 queries differ between the 1M and 10M files, all by score differences of at most 9.5e-6), so an id match would cost recall that no engine can earn. Licence and row order are *to verify before the run* |
| Seeded permutation of the rows (optional extra arm) | the same sizes drawn through one seeded permutation, stored with its checksum, reported apart and labelled | not the headline: it is a dataset that nobody else has measured, and it breaks the prefix property that the published files rely on. It only checks for row-order effects |
| Null handling in the equality rule | absent and `null` are equal in every compared answer ([3.3](#33-document-oltp)) | a rule of comparison, not a change to the data: engines differ in what they store and return, and CrateDB returns explicit nulls |
| Filter attributes at 768 dimensions | synthetic attributes, labelled synthetic | the Cohere files carry no attributes. Caselaw's real attributes are never replaced |
| SIFT1M and the ann-benchmarks `deep-image-96-angular` file (9,990,000 base vectors; it is not Big-ANN's Deep 10M) | exactly as published: all queries (10,000), the rows as shipped with no L2 normalisation in our code (engines are given the angular, that is cosine, metric), and the published ground truth at the published sizes, 1,000,000 and 9,990,000. A smaller subset has no published answers and would be labelled as our derivation | for comparison with ann-benchmarks; no deviation |
| BEIR NQ and HotpotQA (text lane) | the published zips, unmodified: the corpus, every test query and the qrels, no subset | published files exactly; the md5 of the BEIR README is recorded beside our SHA-256 ([3.7](#37-text-search-lane)) |
| Cohere Wikipedia text (text lane) | the first 1,000,000 passages of the English configuration of `CohereLabs/wikipedia-2023-11-embed-multilingual-v3` (text and title, nothing else added) | unscored; not aligned with the vector lane's rows, because the text of the 22-12 rows is not downloadable ([3.7](#37-text-search-lane)) |
| Text query lists (Boolean classes) | derived by one seeded program under an engine-independent tokenizer, by a rule fixed before any engine runs | no published list exists. Labelled as ours |
| Caselaw and CourtListener graph (cross-model lane) | the first 1,000,000 and 3,000,000 cases of the vector lane's order, with the citation edges that have both ends inside ([3.10](#310-cross-model-lane)) | a seeded random subset has almost no edges, and a prefix keeps the vectors, the order and the published answers of the vector lane. The files are used as published |
| TSBS | the official generator at a pinned commit with its full command line and a stated seed, and the standard `devops` queries | no deviation. The query text we write for engines without a TSBS target is published |
| YCSB | release 0.17.0, workloads A to F with their mixes and distributions, the default field count and size | no deviation |
| Lifecycle data | the Caselaw prefixes of the shared manifest with their real attributes; the churn schedule is seeded and published | the 10 : 2 : 1 mix is `designed` and says so |

**One durability class for every write: `bounded`.** Engines handle `fsync` and the write-ahead log in different ways: one syncs at every commit before it answers, another acknowledges a write that is still in a buffer and syncs it every 100 ms. An engine left at its default would be timed under whatever promise its vendor chose. Forcing every engine to sync at every commit is not neutral either: it turns single-row OLTP into a benchmark of the disk (on one laptop, SQLite 3.53.1 in WAL mode with 200-byte rows committed 99 rows a second at `synchronous=FULL`, about 16,000 at `NORMAL` and about 111,000 with sync off, one row per commit; at 1,000 rows per commit about 84,000, 324,000 and 686,000; a one-off measurement by the maintainer, not a benchmark row). So every cell that measures a write runs in one registered class, `bounded`, chosen to be comparable across engines and to compromise little, and an engine that cannot express it is flagged, not left out.

- **`bounded`.** No sync on the commit path: the engine or the operating system flushes in the background, and the flush interval is configured to 1 s or less wherever the engine has one. An acknowledged commit survives the end of a client program that is separate from the engine. When the machine or the operating system dies (and, for some engines, when the database process dies) it may lose the commits since the last background flush, and only those. Never corruption, and never a lost commit after a clean shutdown. The window is not the same for every engine, so each engine's real window is disclosed as a time, a size, a transaction count, or `OS writeback, no time bound` ([6.6](#66-durability-settings)), with a yes or no for whether it is within 1 s. That column is a disclosure, not a gate: an engine whose window is not a time (SQLite, ArcadeDB, Memgraph, QuestDB) is in the class and says so.
- **`strict`.** An acknowledged commit is on stable storage (`fsync` or the engine's equivalent) before it is acknowledged. It runs only in the check cells below and in the engines that have no other setting.

**Comparable, not identical.** The class cannot make the engines equal. Each engine's setting is the closest documented one, chosen per engine, written in [6.6](#66-durability-settings), read back from the running engine onto the row, and shown on the page. No page, table or text of the benchmark may say that the engines are equal in durability or that two engines were compared at the same durability.

An engine with no relaxed setting (DuckDB, LadybugDB, Neo4j, Chroma and Qdrant, per the [durability audit](durability-audit.md)) syncs at every commit and has nothing to turn off. It stays as it is, runs its normal cells, and is flagged `stricter` (shown on the page as `stricter than the class`) on every row of every write cell, beside the others and never compared as an equal; its row says what it does. An engine whose class cannot be reached is flagged `class unreachable`, shown on the page and never left out; LanceDB is that case, on one count and no documented setting, and the statement is to be confirmed with its maintainers before a page makes it.

**The `strict` check cell.** For each write lane family there is one small cell that runs the same workload a second time at `strict`, so that a page can show what waiting for the disk costs. It is the lane's smallest write operation at the small size (for example `read_modify_write` in table OLTP, D02 in document OLTP, INS1 in graph OLTP, YCSB workload A in key-value, the insert of the vector lane, the write operation of the text search lane, the ingest of the time series lane, and the `kill` workload of the lifecycle lane), named `engine/lane/scale/workload@strict` beside its `@bounded` twin ([Names](naming.md)). It runs inside the permuted parallel pass like every other cell, topped up to 5 valid repetitions, so its ratio to the `@bounded` twin compares two cells measured under the same load. The page prints the two medians and their ratio per engine, in a table of its own, never in a ranking. An engine that is `stricter` has only the one cell. The count of `fsync` and `fdatasync` calls against commits checks both classes in a short untimed pass of the same operations, so that the tracer is not under the timed pass: at `strict` an engine with fewer calls than commits must show on its row that it acknowledges after a shared sync (group commit), or it is not strict; at `bounded` the calls must be well under one per commit, or the setting did not take. The cells that write are table OLTP, document OLTP, graph OLTP, the update, insert and read-modify-write workloads of key-value, the ingest of time series, the insert and delete cells of the vector lane, the write operations of the text search lane and of the cross-model lane (CM06 to CM09), and the lifecycle lane. The read-only lanes (table OLAP, document OLAP, graph OLAP, the text search queries and vector search) commit nothing and need no class. What a process kill can and cannot show is in [3.11](#311-lifecycle-lane).

**What the page shows about durability.** Beside every table with a write cell the page carries two tables, both generated from the rows, never typed:

| Table | Columns |
|---|---|
| Durability as configured (required) | engine, the setting as read back, the loss window, window within 1 s (yes, no or not verified), the `stricter than the class` or `class unreachable` flag |
| What strict costs | engine, median at `bounded`, median at `strict`, ratio, for the check cells; an engine with the flag has one median |

The first table is the disclosure that makes the comparison honest, and a table of write cells without it is not published. Its engines are those of the cells above it. Wording is the same for every engine: it states the setting and the window and does not rank them.

**One load path for the initial load.** The initial load of every lane uses one path, the engine's documented bulk-load path (for example `COPY` in PostgreSQL, the import tool of Neo4j, `mongoimport` of MongoDB), timed on its own and named on the row. It runs once, in the setting its path uses, read back onto the row; where that path takes no durability class, the row says so. The transactional write path is measured by the insert queries of the OLTP lanes (D02 and D03 inserts, TPC-H RF1, INS1 to INS8), which are cells of their own, not by a second load. Index build time is counted in the load, as the rule on index parity says. Every read-only lane runs on the state this one load produces; the cell names the path.

**Before a result is published.** For every engine in the benchmark, not only ArcadeDB, a gap (`cannot`, `partial`), a failed statement or an unfavourable figure is shared with that engine's maintainers before the page shows it: the exact statement, the error, the engine version and the harness, sent through their own issue tracker, discussion forum or contact. They may correct a statement or confirm it. Their answer is noted on the page, and a statement that the maintainers show to be a wrong spelling is fixed before publication. All engines get the same tuning rules and the same treatment, which is the fairness rule of [#239](https://github.com/humemai/mmdbbench/issues/239).

**Outcomes.** Each (engine, query) pair ends in one of: answered, rewrite (a different form that returns the same answer, named in the cell), cannot express (the engine's documented language has no form; the cell shows what was tried and links the documentation of the pinned version), error, wrong, over cap, not run. Cells for an engine that lacks a feature are `n/e` with what was tried, never a missing row. Coverage is printed per lane and per deployment class and never summed across lanes. In the document study below, "works", "partial" and "cannot" map to answered, rewrite and cannot express.

**What "cannot run" means** differs by lane only in the reason: no join form in the language or no multi-statement transaction (table OLAP and OLTP), no way to update inside a nested value or to index a nested path (document OLTP and OLAP), a query that nobody finishes within the cap (graph OLAP, shown as `>cap`), a recall target that is not reached (vector, printed with the best recall), and no store-level call for an operation (memory). The lane sections say which applies. In the newer lanes the same ideas read: a text operation with no form in the language, a time-series or key-value query with no form, the form `cannot` of a cross-model cell, and `does not apply` in the lifecycle lane, and `class unreachable` in any lane that writes.

### 3.1 Table OLTP

**Data.** TPC-H, shared with [3.2](#32-table-olap), and TPC-C for the transactions.

|  | TPC-H 3.0.1 |
|---|---|
| Source | the specification from the TPC; the data is generated with TPC's official `dbgen` 3.0.1. The kit is downloaded by hand from tpc.org after a registration form and its zip is recorded by SHA-256 (`97ccb34cd122d78c2e06e2419e50957f934256868b37c02d0b88aefd9d13a84a`); the data itself is never downloaded |
| Licence | the TPC EULA (v2.2, clause 4c) allows research use if results are "clearly identified as not being comparable to TPC Benchmark Results"; every TPC-H table says so. The generated data is not re-hosted: we publish checksums and the command |
| Small / large | SF1 (8,661,245 rows across the eight tables, from Table 3 of the specification) / SF10 (about 86.6 million rows, about 10 GB, *to verify before the run*) |
| Seed and checksums | `dbgen` 3.0.1 from the kit zip with the SHA-256 above, with its command line (it has no seed option; its seeds are fixed in the source); SHA-256 of the output files and order-independent row hashes per table |
| Tables | the eight TPC-H tables |

We use TPC's `dbgen` source and not a reimplementation. The kit is the official TPC-H tools 3.0.1 from tpc.org, and `dbgen` is built unmodified from a copy of it: no source patch is needed, and the output keeps the original trailing `|` delimiter. The output was checked at SF1: 8,661,245 rows, equal to the specification for every one of the eight tables; 22 of 22 query answers equal the kit's reference answers (run in DuckDB); 2,973 of 2,973 reference data lines appear byte for byte in the output; and the update sets from `dbgen -U 150` match the reference update lines (26,741 of 26,741 lines of the kit's `u1`, `u75` and `u150` chunks). The 3.0.1 output equals the 2.17.3 output of the `gregrahn/tpch-kit` we first used: the SHA-256 of all eight SF1 tables is the same ([8.3](#83-to-verify-before-the-run)). A faster reimplementation exists but we could not check its claim of byte-identical output, and the documentation of another generator reportedly notes small differences from the specification (*to verify before the run*).

|  | TPC-C 5.11.0 |
|---|---|
| Source | our own seeded generator, written from the TPC-C specification (Clause 4.2 schema and cardinalities per warehouse). It is labelled as ours: not TPC-certified, not BenchBase |
| Licence | the specification only; no TPC tool is used and nothing is downloaded. Every TPC-C table says its results are not comparable to TPC Benchmark Results, and the generated data is not re-hosted: we publish the generator, the seed and the checksums |
| Small / large | 10 warehouses / 100 warehouses (proposed in the [draft](preregistration-draft.md#relational-transactions-tpc-c-5110)) |
| Seed and checksums | a seed published in the manifest, and the SHA-256 of every output file listed per file in the manifest; the load constant C_LOAD is recorded in the manifest |
| Integrity | the twelve consistency conditions of Clause 3.3.2, checked on the generated data and again after every cell |

BenchBase is not used for the data. Its loader stamps four columns with `System.currentTimeMillis()` and its loader threads share a static `RandomGenerator(0)`, so it cannot give a published checksum without a patch, and a patched copy is no longer unmodified. The TPC-C transaction driver (the parameter streams, the mix and the run constant C_RUN) is ours too and lives in `experiments/table_lanes`.

**Queries.** Transactions follow TPC-C as in the [draft](preregistration-draft.md#relational-transactions-tpc-c-5110) (New-Order, Payment, Order-Status, Delivery, Stock-Level), plus the TPC-H refresh functions RF1 (insert) and RF2 (delete). The 26.12 `oltp` cells run six operations on the TPC-H tables (new-order, payment, insert, read, update, delete), and the same operation classes continue.

| # | Logical query | Source | Evidence |
|---|---|---|---|
| 1 | point read by primary key | TATP, BenchBase and sysbench mixes; no production share | designed |
| 2 | insert, single row and batch | Redset: `INSERT` 19.5%, `COPY` 7.4% | measured |
| 3 | single-row update by key | TPC-C Payment (at least 43% of its mix), TATP `UpdateLocation` 14% | designed |
| 4 | delete by key or predicate | Redset: `DELETE` 6.6% | measured |
| 5 | multi-statement read-modify-write transaction | TPC-C (all five types); TAO write transactions are 0.0162% of its trace | designed (existence), measured (rare by share) |

Evidence: `measured` for rows 2 and 4; `designed` for rows 1, 3 and 5. No production mix per statement type exists for OLTP.

**Clients.** An OLTP lane reports latency and throughput at fixed client counts, registered before the run. The draft's rule 4 (one serial client per cell) is changed accordingly before the rules freeze. Decided on 2026-12-08: the table, document and graph OLTP lanes run every cell at 1, 4 and 16 clients (the key-value lane keeps 1, 8 and 32, decided on 2026-12-07), and in-process engines run their clients as processes ([8.2](#82-open-questions)). Served and in-process engines stay in separate deployment classes.

**Who runs what.** SQL engines run the SQL text of the suite; document and multi-model engines run their own form, named in the cell (roster and forms in [section 6](#6-engines-and-how-each-is-queried)). **Answers.** TPC-C has no answer set, so after every cell the twelve consistency conditions of its Clause 3.3.2 are checked, and a cell that fails one is `wrong`. **Cannot run.** An engine without multi-statement transactions gets `cannot express` for the transaction row, with the documentation of the pinned version.

### 3.2 Table OLAP

**Data.** The same TPC-H tables as [3.1](#31-table-oltp), at the same small and large sizes.

**Queries.** TPC-H runs whole: Q1 to Q22, with the validation parameters at SF1 and `qgen` bindings under a published seed. The 2026 documents analytics avoided joins because ArcadeDB's SQL has no ad hoc join; here they are in. The ranked classes say which TPC-H queries a reader should look at first (few joins first; Q2, Q9 and Q21 are the expensive tail).

| # | Logical query | Source | Evidence |
|---|---|---|---|
| 1 | filtered scan, aggregate with `GROUP BY` and `ORDER BY`, over one table or one or two joins | Snowflake: `GROUP BY` 55%, `ORDER BY` 54%, join 46% (34% of joins have one or two); Redset: 0.48 hash joins per query | measured |
| 2 | top-N: `ORDER BY ... LIMIT`, range scan | Snowflake: `ORDER BY` 54%, `LIMIT` 25% | measured |
| 3 | aggregate over a range: `SUM`, `COUNT`, `DISTINCT` | sysbench `sum_ranges` and `distinct_ranges` | designed |
| 4 | common table expression and window function | Snowflake: CTE 25%, window 11% | measured |
| 5 | outer join and text-key join | Snowflake: outer joins 37% of joins, text join keys 46% | measured |
| 6 | exact repeat of an earlier statement | Redset: in half of the clusters 80% of queries are exact repeats | measured |
| 7 | join-heavy tail (TPC-H Q5 and Q9 style, 3 to 8 joins) | Redset: under 0.1% of queries run over an hour yet use about 25% of resources | measured (cost), weak for count |

Evidence: `measured` for rows 1, 2 and 4 to 7; `designed` for row 3. A repeated-parameter case for TPC-H Q1 and Q6 is a proposal for row 6, not a decision.

**Who runs what.** As in [3.1](#31-table-oltp). **Answers.** At SF1 with validation parameters, the TPC answer set under the specification's precision rule (counts exact, ratios within 1%). At SF10 and for the other bindings, the agreed result of two independent implementations, PostgreSQL and DuckDB. **Cannot run.** An engine whose language has no ad hoc join gets `cannot express` for the join queries, or `rewrite` where one of its forms returns the same answer (ArcadeDB's forms are in [6.2](#62-join-forms-where-sql-has-no-ad-hoc-join)). A time to answer over the cap is `>cap`.

### 3.3 Document OLTP

**Dataset: OpenAlex works.** A seeded subset of the OpenAlex works snapshot, in JSON Lines, the real nested records. Source `s3://openalex/data/jsonl/works/` (anonymous access), release `2026-10-14`. CC0 1.0, so we publish the derived subset: both sizes (small 1,000,000 works, large 4,197,423 works, small inside large) are the public Hugging Face dataset [`humemai/mmdbbench-openalex`](https://huggingface.co/datasets/humemai/mmdbbench-openalex), with the id lists and a `SHA256SUMS` file. The release holds 464,765,485 works in 1,898 files, 675.3 GB gzipped. OpenAlex is run by a non-profit and publishes a manifest with record counts, but no content hashes.

| Item | Rule |
|---|---|
| Sample | one streaming pass over the snapshot that keeps the works with the lowest `SHA-256(seed + id)` ranks, so the sample is uniform over works and the sizes are nested prefixes. The source files are not kept. |
| Small / large | about 1M works / the largest count whose data and indexes fit in 64 GB for every engine, measured on the new host (decided on 2026-12-08; about 4M works, or 3M if records average about 12 KB, is the estimate, which is about 24 to 48 GB of raw JSON if a work averages 6 to 12 KB). A record with no `type` loads as published (null). The counts are fixed after one measurement of record size and of index overhead per engine on the real subset, before any engine sees the data. |
| Checksums | SHA-256 of `manifest.json` and of every subset file, plus the published id list with its checksum |
| Records | kept as published: no field is dropped, and explicit `null` values are loaded as they are, not stripped. |
| Keys | the work `id` as a string, in every engine |

What a first look at a 4 MB slice of one daily partition shows (5,367 works; the slice is not a uniform sample, so these are a sketch, not the statistics of the subset): 51 top-level keys, nesting up to depth 6, an average of 6,285 bytes of JSON per work, and fields that are empty in many records (`abstract_inverted_index` in 88%, `counts_by_year` in 94%). Arrays include `authorships` (1.6 elements on average), `concepts` (3.5), `topics` (3.0) and `keywords` (4.2). The whole snapshot averages 1,453 gzipped bytes per record against 745 in the slice, which suggests about 12 KB of JSON per record; that is an estimate and is the reason sizes freeze only after a measurement on the real subset. We found no database benchmark built on OpenAlex (not searched exhaustively), so its pedigree is its licence, size and shape, not prior use.

**Queries.** D01 to D13 come from a study of the document operations that memory frameworks, the LangGraph store API, and YCSB issue, plus operations that define the document model. They are written as logical queries over OpenAlex fields, and split by workload: D01 to D07 are OLTP, D08 to D13 are OLAP. Field names are the ones the snapshot uses; the exact names inside array elements are *to verify before the run*. Parameters (`K`, `U`, `T`, `Y`, and so on) are drawn by script from the loaded subset under a published seed, `K` bindings per query. Each engine builds the indexes its own vendor documents for these predicates and publishes them; an engine that cannot index a predicate runs a scan and the cell says so.

**Bindings meet a floor.** A binding is drawn only from values that match enough works, so no answer is empty or a handful of works. A read binding matches at least 20 works: the draw takes a `(type, year)` pair for D08, an `(oa_status, year)` pair for D10, a topic for D11 and a DOI registrant for D13 from the values that have at least 20 works. A D07 predicate matches 10 to 30 works: the draw takes a `(type, year)` pair, takes the `cited_by_count` cut whose match count lies in that range, and skips a pair that has no such cut. A work counts once for a topic it lists twice. The counts are those of the loaded size, and the sizes are nested prefixes of one pool, so a binding drawn on the small size matches at least as many works on the large size; the large size draws its own bindings, and D07 is chosen per size. No value below the floor is drawn as a fallback: when no value reaches it, the draw stops. `prepare` counts the works that every drawn binding matches, over the loaded files and apart from the draw, writes the counts into `params.json`, and stops when one is below its floor or outside the D07 range. The size step of the sampling kit lists the same value spaces (values per query with at least 20 works) for both sizes, so the floor is checked against the pool before any engine loads it.

| Query | Id | Logical definition over OpenAlex fields | Answer compared as | Evidence |
|---|---|---|---|---|
| read by key | D01 | the whole work with `id` K | one document, or empty | code, designed |
| insert one | D02 | insert one new work, taken from outside the loaded subset in the permutation (a proposal) | state: read back by D01 equals the input | code, designed |
| insert batch | D03 | insert 1,000 new works in one call or one transaction, as the engine's bulk form allows | state: count of the 1,000 ids and a checksum of their ids | code |
| partial update, nested and top-level | D04 | for key K set `open_access.oa_status` and `cited_by_count`, leaving siblings unchanged; second parameter set: set `authorships[i].is_corresponding` for one element | state: the whole document read back | code (top-level), designed (nested) |
| array append and increment | D05 | for key K append one element to `keywords` and add 1 to `cited_by_count` in one update | state: the whole document read back | survey |
| upsert by key | D06 | for a key that exists in half the cases, set `cited_by_count` and `type`, creating the work if absent | state: the whole document; listed fields set, others kept | code |
| delete by filter | D07 | delete the works matching a predicate on `publication_year`, `type` and `cited_by_count` chosen per size to match 10 to 30 works; second parameter set: delete by key | matched count, then state: none of the matched works remain, others unchanged | code |

Evidence: `code` for D01 to D03, D06, D07 and the top-level part of D04; `survey` for D05; `designed` for the nested part of D04. No published production mix exists for documents.

Capability cells, reported as works or cannot with the statement and not timed: replace the whole document, a multi-statement transaction with rollback, and time to live. Transactions and time to live stay capability rows (decided on #118): time to live needs a long wait and a deadline, and neither is a per-query latency.

**Clients.** As in [3.1](#31-table-oltp): latency and throughput at registered client counts, in separate deployment classes.

**Who runs what.** Document engines run the native form. PostgreSQL, DuckDB and SQLite run documents as JSON columns and stay as baselines (decided on #118): an agent store really is built on PostgreSQL `jsonb`, and the lane then shows the cost of a document layer over a table engine. ArcadeDB uses its document type. Roster in [6.3](#63-document-lanes-matrix).

**How answers are compared** (applied by the harness before any timing):

- **Keys** are strings in every engine, compared as strings.
- **Objects** are compared as unordered key sets, since engines disagree on field order. **Arrays** are compared in order. Results of a filter without `ORDER BY` are compared after sorting by key; every list query here has a total order.
- **Numbers**: integers compare exactly, an integer and a float with the same value are equal, and `avg` is compared with a relative tolerance of 1e-9. Integers above 2^53 must not occur (*to verify before the run*).
- **Absent equals null everywhere in a compared answer** (projections, whole-document reads, aggregates over a field). The data is loaded as published, so explicit `null` values exist, and engines differ in what they store and return: MongoDB and SurrealDB omit a missing field, ArcadeDB and PostgreSQL return `null`, and CrateDB, whose columns are fixed by the table definition, returns an explicit `null` for every field a document does not have. The harness therefore maps an absent field and a `null` to the same value in every compared answer. This is a rule of comparison, not a change to the data, and it is why the rule exists. A missing or `null` field never matches an equality or range predicate. Group keys and distinct columns must never be optional, so `type` must be present and not `null` in every work (*to verify before the run*).
- **Empty arrays**: a work with an empty array is never matched by an array membership query, and `UNWIND` is not used in a timed query, because ArcadeDB emits a null row for an empty array.
- **Writes**: the answer is the state, not the acknowledgement. After a write the harness reads the touched documents back by key and compares each whole document and the matched count (not the modified count).
- **Text** is UTF-8, compared byte for byte.

**Cannot run.** The cell says `cannot express` and shows the documentation of the pinned version, or `rewrite` and the form (for example a nested update done by rewriting a sub-object). The cells for DynamoDB and Cosmos DB come from their documentation, not from runs ([6.3](#63-document-lanes-matrix)).

### 3.4 Document OLAP

**Data.** The same OpenAlex subset, rules and equality rules as [3.3](#33-document-oltp), at the same small and large sizes.

**Queries.** Time to answer for filtered scans, nested and array filters, and aggregates. Parameters, indexes and answer comparison are as in 3.3.

| Query | Id | Logical definition over OpenAlex fields | Answer compared as | Evidence |
|---|---|---|---|---|
| equality filter, ranked | D08 | works with `type` T and `publication_year` Y, ordered by `cited_by_count` descending then id, first 20 | ordered list of ids | code |
| numeric range | D09 | works with `cited_by_count` from LO (included) to HI (excluded), ordered by id, first 100 | ordered list of ids | code |
| nested filter, nested projection | D10 | works with `open_access.oa_status` S and `publication_year` at least Y, ordered by id, first 100; return `id`, `oa_status` and `cited_by_count` | ordered list of three-field objects | designed |
| array membership | D11 | works whose `topics` (or `concepts`; one is fixed at freeze) contain the identifier T, ordered by id, first 100 | ordered list of ids | designed |
| group and aggregate | D12 | per `type`: count, `sum(cited_by_count)`, `avg(cited_by_count)`, ordered by `type` | ordered rows; count and sum exact, average within 1e-9 relative | survey, designed |
| prefix or regex filter | D13 | works whose DOI (inside `ids`) starts with a given prefix, anchored, ordered by id, first 100 | ordered list of ids | survey |

Evidence: `code` for D08 and D09 (equality and range filters on top-level fields, issued by 2 of 5 frameworks); `survey` for D12 and D13 (code-search counts, the only support for a prefix filter); `designed` for D10 and D11 (designed, nested data and arrays define the document model). **This is the lane with the weakest usage evidence of the whole design**: no analytics workload on documents is published, and no row here is a measured share.

Three capabilities are reported as works or cannot with the statement and not timed: distinct values of a nested field, a join-like lookup (`$lookup`, link dereference, `FETCH`, `JOIN`), and built-in text search (text search belongs to the text lane if it returns).

**Who runs what.** As in 3.3. **Cannot run.** As in 3.3; a query that an engine runs only as a full scan is answered and says `scan` in the cell.

### 3.5 Graph lanes

The graph work is two lanes that share one set of data files: graph OLTP runs LDBC SNB Interactive v1, and graph OLAP runs SNB BI and LSQB. They have their own tables on the page and are never ranked against each other, as for tables and documents.

**Datasets**

|  | LDBC SNB (Interactive v1, BI) | LSQB |
|---|---|---|
| Source | the pre-generated SF1 and SF10 data sets of Interactive v1 with its published update streams and published substitution parameters, and the pre-generated data sets and parameters of the BI benchmark. Interactive v2 is not used: its substitution parameters are not published pre-generated (they need `paramgen` from the v2 driver), and its own README says audited runs are currently possible only with Interactive v1.x. No parameter generator is built. The large files are on the LDBC mirror; the update streams, factor tables and BI parameters are on `repository.surf.nl` (the old SURF addresses are dead) | the `ldbc/lsqb` download scripts, relational (merged foreign keys) and graph (projected foreign keys) forms |
| Licence | the data carry the named "LDBC Data set license" (2022/03/15); code Apache-2.0, specification CC BY 4.0. The data licence does not license the words "LDBC benchmark" for results. We download from the source and never re-host. | data: the same LDBC Data set licence; code Apache-2.0 |
| Small / large | SF1 / SF10 | SF1 / SF10 |
| Checksums | the MD5 lists of the BI SF1 initial snapshot, parameters and factor tables are recorded beside our SHA-256 (2,286 files match, 0 differ); the SURF record of the Interactive v1 SF1 tarball gives its MD5, and the SHA-256 of the tarball equals that of the data the 2026 runs used | our SHA-256; `expected-output.csv` holds the counts per query |

The LDBC Fair Use Policy applies to every figure of both graph lanes. Results not audited by an LDBC-approved auditor are not LDBC Benchmark Results; derived work gives CC BY 4.0 attribution to LDBC, says briefly how it differs from the standard, and carries the sentence "This is not an LDBC Benchmark" or "These are not LDBC Benchmark Results". The page of each graph lane carries that sentence next to its tables, and we do not call any figure an "LDBC benchmark" result.

The SF1 sizes, as counted: the Interactive v1 SF1 set has 3,181,724 vertices and 17,256,038 edges (merged foreign keys included); the LSQB SF1 set has 3,955,790 nodes, with 10,621,686 edge rows in the 14 tables of the merged form and 22,196,676 in the 25 tables of the projected form (the files, counted by `check_snb_counts.py`). The scale-factor name does not identify one dataset: two generator generations give different "SF10" data, so we pin by file name and checksum, not by the name. The SF10 sizes, as counted by `experiments/tools/check_snb_counts.py` (job `snb` of Verify Datasets, which repeats the count every week): the Interactive v1 SF10 set has 29,987,835 vertices and 176,623,433 edges (merged foreign keys included, counted the same way as at SF1); the LSQB SF10 set has 35,496,603 nodes, with 112,203,473 edge rows in 10 tables in the merged form and 217,044,821 in 25 tables in the projected form. The merged form at SF1 has 14 edge tables and 10,621,686 rows, so the SF1 and SF10 files are not two sizes of one layout, which is one more reason to pin by file name. The DuckDB load of LSQB counts other numbers because it inserts every `knows` edge twice (and at SF1 does not load the four one-row to three-row tables that the schema folds into node columns): 10,847,972 rows in 10 tables at SF1 and 114,584,323 at SF10, each equal to the files' rows plus the `knows` rows (minus those four tables at SF1). The relational form of the same files feeds the table lane's join work, since a hop is a join on the knows table.

Changes from 2026: the graph lane is split into graph OLTP and graph OLAP, as the 26.12 tables `l2` and `l2olap` already were; the synthetic graph generator stops being a headline dataset, and its rows stay as history under run 26.12; the lanes stop projecting to persons and `KNOWS` only; LSQB Q6 and Q9 run at both sizes and show `>cap` where nobody finishes; the generator version and file hashes are pinned.

**Queries.** Whole suites. Graph OLTP runs LDBC SNB Interactive v1 (IC1 to IC14, IS1 to IS7, INS1 to INS8). Graph OLAP runs SNB BI (BI1 to BI20 in 28 variants) and LSQB Q1 to Q9. The classes below say which ids matter most for readers and which lane runs each.

| # | Lane | Logical query | Suite ids | Source | Evidence |
|---|---|---|---|---|---|
| 1 | OLTP | neighbour lookup: one node and its neighbours (1 hop) | IS1, IS3 | survey: neighbourhood queries in 57.3% of 89 users; TAO trace is 99.7% reads | survey (existence), measured (read share) |
| 2 | OLTP | shortest path between two nodes | IC13, IC14 | survey: 48.3% | survey |
| 3 | OLTP | variable-length reachability | none; IC1 is the nearest | survey: 30.3%; 24% of Wikidata queries use property paths | survey |
| 4 | OLAP | subgraph pattern match (star, chain, triangle) | LSQB Q1 to Q9 | survey: 37.1%; most Wikidata queries are stars | survey, designed |
| 5 | OLTP | 2 to 3 hop expansion with a property filter | IC1 | FinBench follows up to three hops; Graphiti up to depth 3 | designed |
| 6 | OLAP (BI), OLTP (IC3 to IC9) | aggregation over neighbours | BI, IC3 to IC9 | designed suites | designed |
| 7 | OLTP | insert node and edge, batch | INS1 to INS8 | TAO writes are 0.211% of requests; Interactive v1 pairs one complex read with about 2.74 updates at SF1 (inference from Table 6.1 of the specification, see [query selection](query-selection.md#graph)) | measured (TAO share), designed |
| 8 | OLTP | delete node or edge | none; Interactive v1 has no deletes | none | designed |

Evidence: `survey` for the ranking of rows 1 to 4; `measured` only for the read and write shares of one social graph (TAO); `designed` for rows 5 to 8 and for the shapes of every suite. No log of real Cypher or Gremlin queries exists. Row 3 has no dedicated suite query and none is written: decided on 2026-12-08, the class stays covered by the suite's IC1, with datasets and suites as published ([8.2](#82-open-questions)). Row 8 has none either, and graph OLTP times no delete.

**Who runs what.** Graph and multi-model engines run Cypher or their native graph language; SQL engines run the suite's SQL reference where one exists. Graph OLTP reports latency and throughput at registered client counts, as in [3.1](#31-table-oltp), and its INS operations run in the `bounded` class ([3.0](#30-what-every-lane-shares)). Graph OLAP is read-only, reports time to answer and needs no classes. **Answers.** LSQB: the published expected counts. At SF1 they are Q1 221,636,419; Q2 1,085,627; Q3 753,570; Q4 14,836,038; Q5 13,824,510; Q6 1,668,134,320; Q7 26,190,133; Q8 6,907,213; Q9 1,596,153,418, for queries Q1 to Q9 in SQL and Cypher. No published reference results are used for Interactive v1 at any size or for BI at SF1 (the only published BI output is a validation file from Umbra at SF10), so for those the expected answers are produced by us and cross-checked across engines: we cross-check the Cypher and PostgreSQL references at SF1 and SF10 before any timed run and publish the agreed file; BI at SF10 is also compared with the published validation file. **Cannot run.** A query that no engine finishes within the cap stays as a censored column (`>cap`) and is not removed.

### 3.6 Vector lane

**Datasets.** The two datasets are the ones [tiervec#321](https://github.com/humemai/tiervec/issues/321) gates on, so a tiervec figure and an engine figure here are read against the same vectors, queries and exact answers. One manifest holds the published file URLs, sizes and checksums, the published ground truth files and, for the 3 million size only, our own answers ([tiervec#338](https://github.com/humemai/tiervec/issues/338)).

|  | Caselaw single-vector set, 1,536 dimensions | Cohere Wikipedia 22-12, 768 dimensions |
|---|---|---|
| Source | US court cases (COLD Cases), embedded with OpenAI `text-embedding-3-small`; the single-vector base file is 45,551,757,320 bytes. The multi-vector file (58,608,998,536 bytes, 9,533,846 chunk vectors in 8,262,175 documents) is not used: its published answers are Chamfer distances per document, not per vector | passages of English Wikipedia embedded with Cohere `multilingual-22-12`, inner product; the base file has 35,000,000 rows (107,520,000,008 bytes) and the published 1M and 10M sizes are its first rows |
| Licence | source text CC0 1.0; embeddings and auxiliary files CDLA-Permissive-2.0 | text CC BY-SA from Wikipedia; the licence of the embeddings is not confirmed: the Hugging Face card answered HTTP 401 on 2026-12-02, and apache-2.0 is reported second hand (*to verify before the run*) |
| Rows | 7,414,023 base vectors and 89,812 query vectors; k=100 answers by squared L2 for the first 100,000 rows, the first 1,000,000 rows and all rows | 5,000 query vectors; k=100 answers by negated inner product for the first 1M and 10M rows (and 100K and 35M) |
| Weak points | one domain; the set keeps the single-chunk documents only, so sibling chunks of one document are not expected in it (as its description says; not checked by us); the description says 1,532 dimensions while the file headers say 1,536; unit length is verified on the 1,000,000 base rows of the small size and on all 89,812 queries (every norm within 1.5e-7 of 1), and not beyond that prefix | the base vectors are not unit length (norms 12.3 to 17.5 on the 1,000,000 rows of the small size, queries 0.74 to 0.95), so the metric is inner product and a cosine or L2 run is a different problem; no attribute columns; the row order against the Hugging Face dataset is unknown |

The rules (decided on #118, revised on 2026-12-02 after the published files were read): the sha256 of every source file is recorded at download (the Caselaw host publishes no checksum; the Wikipedia host sends an MD5, which is recorded too); published files and their published ground truth are used exactly, never replaced by a subset of ours: for 768 dimensions the first 1,000,000 and 10,000,000 rows of the 35,000,000-row base file with the 5,000 published queries and `wikipedia-1M` and `wikipedia-10M`, and for 1,536 dimensions the single-vector set with `caselaw_gt_1M`, `caselaw_gt` and the published queries (how many of the 89,812 queries a cell runs is decided with the query count, [8.2](#82-open-questions)). The 3 million size has no published file: it is the first 3,000,000 rows of the same base file, with exact answers recomputed by brute force with a named tool, a fixed tie-break (lowest id) and a checksum, and it is labelled as our derivation wherever it appears. Recomputing is cheap (an extrapolation from one laptop measurement, not run); comparability with other published results is why the headline rows use the published files. A seeded random permutation of the rows is an optional extra arm, labelled, reported apart and never the headline. One manifest and a script that downloads, checks every hash and fails on any difference ship with the benchmark. The small size is the published 1 million rows, and the large size is the published 10 million at 768 dimensions and the whole single-vector set at 1,536 dimensions; the two large sizes differ in count, because the published data offers no equal one. The classic SIFT (128 dimensions) and DEEP (96) rows stay, for comparison with ann-benchmarks. The small-size files were fetched and hashed on 2026-12-02: the MD5 that the Wikipedia host sends equals ours for the three whole files, the Caselaw host sends none, and the two base prefixes are kept exactly as served, with the header of the whole file, not patched ([Reproduce the next run's data](reproduce-next.md)).

| Size | 768 dimensions (fp32) | 1,536 dimensions (fp32) |
|---|---|---|
| small | 1,000,000 vectors, 3.07 GB, published | 1,000,000 vectors, 6.14 GB, published |
| medium (tiervec gate) | 3,000,000 vectors, 9.22 GB, our derivation | 3,000,000 vectors, 18.43 GB, our derivation |
| large | 10,000,000 vectors, 30.72 GB, published | 7,414,023 vectors, 45.55 GB, published (the whole set) |

The 1,536-dimension large set is 45.55 GB of fp32 before any index, so with an index it may not sit in memory on a 61 GB or 64 GB host for every engine. That is reported as it comes, and it is not a design aim any more: the sizes are the published ones.

**Filters.** For Caselaw, Big-ANN publishes filtered answers (`caselaw_gt_filtered`, with `_1M` and `_100K`), the query filters and per-vector metadata for the same sizes as the unfiltered answers (only the file sizes are read so far, not the content). We use them exactly at the small and large sizes. For the 3 million size and for every synthetic attribute we compute filtered exact answers ourselves, per size and per filter, with the same brute-force tool, and publish the filter list with its checksum. Three kinds of attribute:

- **Real, correlated (Caselaw).** Each vector takes its document's `date_filed`, `court_jurisdiction`, `court_type` and `court_full_name`. These filters correlate with the embedding, which is the hard and realistic case. At the published sizes we use Big-ANN's filters and answers as they are; for the 3 million size we reuse its public filter rules (equality on the court fields, a date range with a window that is wider for older dates (20 years before 1900, 10 years to 1950, 4 years after), one predicate in about a third of queries and two in the rest, three selectivity bands) under our seed, and add the zero-match case: an empty result is a correct answer.
- **Controlled selectivity, synthetic, labelled (both sets).** `share_key` is a seeded hash of the row id (SHA-256 of the seed and the id, read as a number in [0, 1)), uniform and uncorrelated with content and with the row order, so allowed shares of 0.5, 0.1, 0.01 and 0.001 (the shares tiervec#321 gates on) are a range on it and nested prefixes keep the shares up to sampling noise.
- **Tenant.** Caselaw's `court_full_name`, a real skewed grouping, for 1,536 dimensions. For 768 dimensions a seeded Zipf assignment to a stated number of tenants, labelled synthetic. Filtered search at 768 dimensions uses synthetic attributes because we could not read the Cohere card at the source and cannot prove its row order against the distributed file.

**Queries.** All run at k=10, the median of the memory frameworks (frameworks default to anywhere from 1 to 100). The recall target is 0.95 for every engine, and each engine searches at its own smallest breadth that reaches it, from fixed numbers and never from one engine's results (#239).

| # | Logical query | Source | Evidence |
|---|---|---|---|
| 1 | top-10, unfiltered, at recall 0.95 | the base query of ann-benchmarks, Big-ANN and VectorDBBench | code, designed |
| 2 | top-10 within one tenant | all five frameworks of the memory count scope every search | code |
| 3 | top-10 with a scalar filter at stated shares | filter operators in framework APIs; no selectivity distribution found | code |
| 4 | hybrid: vector top-k plus BM25 top-k, fused | mem0, Graphiti, Letta | code |
| 5 | insert a batch while queries run | every framework's add path; Big-ANN streaming | code |
| 6 | delete, then search again | four of five frameworks delete | code |
| 7 | fetch by id after search | cross-model class in 3 of 5 frameworks | code |
| 8 | the same cells at 768 and at 1,536 dimensions | VectorDBBench cases at 768 and 1,536 | designed |

Evidence: `code` for rows 1 to 7; `designed` for row 8. No production study of filter share, selectivity, k or write rates exists. Row 4 needs text, which the vector files do not carry, so it runs in the text lane (T08, [3.7](#37-text-search-lane)) and in the cross-model lane as CM05, and not here.

**Who runs what.** Dense-vector engines and multi-model engines run their native search; the filter form is the engine's own. **Cannot run.** A recall below the target is `not reached`, printed with the best recall reached, and is not shown as a fast time.

### 3.7 Text search lane

Text search is a lane of its own. The reasons it was parked (the analyzer changes the answer, thin usage evidence) are handled by stating the analyzer, running a second vendor-idiom configuration beside it, and saying plainly how thin the evidence is.

**Datasets.** Two scored sizes from BEIR, used exactly as published, and one unscored corpus.

|  | BEIR NQ (small, scored) | BEIR HotpotQA (large, scored) | Cohere Wikipedia text (unscored) |
|---|---|---|---|
| Source | the published BEIR zip: `corpus.jsonl`, `queries.jsonl`, `qrels/test.tsv` | the published BEIR zip, same layout | the first 1,000,000 passages of the English configuration of `CohereLabs/wikipedia-2023-11-embed-multilingual-v3` (shards `en/0000` to `en/0009`, 100,000 rows each, text and title only), the one Cohere Wikipedia text still downloadable; not the rows of the vector lane ([3.6](#36-vector-lane)) |
| Passages | 2,681,468 | 5,233,329 | 1,000,000 (the small size; no larger prefix is used until a lane needs it) |
| Test queries | 3,452, with qrels (1.2 relevant passages per query on average) | 7,405, with qrels (2.0 per query) | none |
| Text | Wikipedia passages that answer Google queries (78.88 words per passage, 9.16 per query) | Wikipedia abstracts (46.30 words per passage, 17.61 per query) | Wikipedia paragraphs of at least 100 characters |
| Licence | CC BY-SA 3.0, as the BEIR paper reports it | CC BY-SA 4.0, as the BEIR paper reports it | Wikipedia text under CC BY-SA; the dataset card names no licence of its own (we use the text only, never the embeddings) |
| Checksum | md5 `d4d3d2e48787a744b6f6e691ff534307` from the BEIR README, recorded beside our SHA-256 | md5 `f412724f78b0d91183a0e86805e16114`, same rule | SHA-256 of each source shard (the Hugging Face LFS oid, checked), and of the `corpus.jsonl` we write from them (`8f5c4905139c599bdd3f60c491f9cede90aa5d852dc9902f6758f0bdae33bd38`) |
| Used for | nDCG@10, recall@100, latency, hybrid | nDCG@10, recall@100, latency | latency, throughput, index size, build time, Boolean classes |

The scored corpora are never cut: a subset removes relevant passages and shifts the term statistics, so a score on it would not compare with any published number. The licences are the BEIR authors' report, not the original owners' text, so each is *to verify before the run*. The data is downloaded from the source and checked against the md5, not re-hosted.

Queries and qrels of BEIR do not map onto the Cohere text. The BEIR corpora are separate Wikipedia snapshots with their own passage ids and boundaries, and the Cohere passages come from a later dump split by another tool, so there is no id correspondence and no shared passage text. A fuzzy match would produce a new qrels file of our own, which breaks the rule of using published files exactly. That is why the Cohere text is unscored. It stays in the lane because it carries the vector lane's published prefixes, so a latency or index-size figure and a vector figure are read against the same rows. The text of the Cohere 22-12 rows, which the vector lane's published vectors were made from, answers HTTP 401 anonymously and 404 when logged in (checked 2026-12-08), and no mirror holds the rows in order. The text lane therefore reads the first 1,000,000 passages of the 2023-11 English release of the same publisher (a later Wikipedia dump, split into paragraphs of at least 100 characters, which the first 1,000,000 rows satisfy), and its rows are not aligned with the vector lane's vectors: a latency or index-size figure of the text lane is not read against a vector figure on the same rows. Decided 2026-12-08 for issue #476; the text classes T01 and T03 to T07 use the text only.

MS MARCO is excluded: its terms are non-commercial research use only, and an open benchmark that others rerun commercially cannot depend on them. TREC collections that BEIR marks as not public are out.

**Published numbers to anchor on.** The Pyserini BM25 baselines for BEIR, flat (one field) and multifield (title and contents), nDCG@10 and recall@100. They are context for a tokenizer or scoring difference, never a threshold: Anserini runs k1 0.9 and b 0.4 with its own analyzer, which includes English stemming and stop words (*to verify before the run*), and an engine at the aligned configuration below is not expected to land on them.

|  | BM25 flat | BM25 multifield |
|---|---|---|
| NQ | 0.305 / 0.751 | 0.329 / 0.760 |
| HotpotQA | 0.633 / 0.796 | 0.603 / 0.740 |

All figures are *to verify at the source* before they are printed. Where an engine allows k1 and b to be set, an anchor run at 0.9 and 0.4 with the aligned analyzer shows how far the analyzer alone moves the figure. It is a check, not a third configuration.

**Two configurations per engine.** Both are published, and the second never replaces the first.

| Configuration | Analyzer | BM25 parameters |
|---|---|---|
| Aligned | lowercase, Unicode word tokens, no stop words, no stemming | k1 1.2 and b 0.75 where the engine allows them (the Lucene and Elasticsearch default) |
| Vendor idiom | what the vendor's guide gives (English stemming and stop words where that is the documented path) | the engine's default |

Engines without BM25 run the Boolean and latency classes and appear in the nDCG table labelled `not BM25`, never in a comparison of equal settings. PostgreSQL core is shown this way: its `ts_rank` and `ts_rank_cd` do not use global statistics, so its row is `partial`. A BM25 extension on a separate image is a later arm of the same engine, labelled as an extension and not as PostgreSQL. MongoDB `$text` is the other engine that is not BM25; MongoDB Search (the `mongot` process) is.

A query string is parsed differently by every engine (default OR in Lucene-style parsers, AND in `tsquery`). The harness therefore sends each engine a structured query, a list of terms and an operator built by one program, and stores the exact statement of every cell.

**Queries.** The scored class is the BEIR query itself, run as a natural-language OR query. The other classes use query lists derived from corpus statistics (terms by document-frequency decile, phrases, prefixes) by one seeded program with an engine-independent tokenizer (a regex, lowercase), under a rule fixed before any engine runs, so no engine's index chooses a query.

| Query class | Id | Where it runs | Source | Evidence |
|---|---|---|---|---|
| single term, top-10, by document-frequency decile | T01 | Cohere text | search-benchmark-game and Lucene nightly term queries; the 1998 AltaVista log: 25.8% of queries have one term | measured (shape only, web search), designed |
| multi-term OR, BM25 top-10 (the BEIR queries) | T02 | NQ and HotpotQA, scored | BEIR itself; Lucene `OrHighHigh` and `OrHighMed`; BM25 top-k in 3 of the 5 memory frameworks | code, designed |
| multi-term AND | T03 | Cohere text | search-benchmark-game `intersection`; Lucene `AndHighHigh` | designed |
| phrase | T04 | Cohere text | search-benchmark-game `phrase`; Lucene `Phrase`, `SloppyPhrase` | designed |
| top-10 with the exact total hit count | T05 | Cohere text | search-benchmark-game `TOP 10 + COUNT`; Lucene `CountTerm` | designed |
| filtered text query: a term and a structured filter (synthetic share attribute, the vector lane's `share_key`, labelled synthetic) | T06 | Cohere text | Lucene `FilteredTerm`; filtered BM25 in the mem0 and Letta code | code, designed |
| prefix of 3 letters | T07 | Cohere text | Lucene `Prefix3`; typeahead use | designed, weak |
| hybrid: BM25 top-60 and vector top-60, fused by reciprocal rank fusion with k=60, scored with the NQ qrels | T08 | NQ, with the published BGE-base-en-v1.5 vectors | mem0, Graphiti and Letta (3 of 5); the Elasticsearch RRF default of 60 | code |
| insert, then time until searchable | T09 | design only until a harness exists | the near-real-time refresh chart of Lucene nightly | designed, design only |

Capabilities are reported as works or cannot with the statement and are not timed: BM25 parameter control, analyzer choice, and an engine's own fusion feature.

Evidence: no production share per query type exists for full text, so the ranking is "classes that several independent sources show", not a percentage. The only query-log study we found is from 1998 and is web search. The suites and nightly benchmarks are kept by engine authors, so they show what the builders treat as core, not what users run. The agent-code evidence (`code`) is call sites at pinned commits.

**Fusion.** One rule for every engine: reciprocal rank fusion, computed in the client by one program, so the lane measures retrieval and not an engine's fusion feature. This also avoids a licence difference: the Elasticsearch RRF retriever was refused on the pinned image with the default licence. Hybrid on NQ uses the published BGE-base-en-v1.5 vectors of the BEIR corpora (the Pyserini prebuilt index `beir-v1.0.0-nq.bge-base-en-v1.5`; its dimension of 768 is *to verify before the run*). No paid API is used: the large-tier hybrid waits for published vectors, and the hybrid on the Cohere text needs a query text for each of the 5,000 published query vectors, which we have not checked exists.

**Metrics.** Relevance: nDCG@10 and recall@100 for T02 and T08, computed from one TREC run file per engine (top 100 per query) by `pytrec_eval`, the Python interface to the official `trec_eval` that the BEIR paper used, and cross-checked on one engine with `trec_eval` through Pyserini. Speed: p50, p95 and p99 per class after a stated warm-up, one client for latency and N clients for throughput, with the hit count and result size recorded beside each timing so that a class that returns 3 rows is not compared with one that returns 10,000. Index size and build time per engine. Nothing combines relevance and speed into one score.

**How answers are compared.** There is no reference engine. The expected result of every Boolean class is computed by our own program from the corpus with the same engine-independent tokenizer, and a Lucene-family engine is not the oracle, because most of the engines in this lane share that library and agree with each other.

| Item | Rule |
|---|---|
| Set of matching documents for AND, OR and phrase (aligned configuration) | must be equal to the expected set |
| Total hit count | must be equal and exact; an engine that caps or estimates its count is listed (Elasticsearch caps the count at 10,000 unless told otherwise, so the harness sets it) |
| Prefix match set | must be equal where the engines agree on prefix semantics on analyzed terms |
| Scores | may differ (formula variants, the `(k1+1)` factor, IDF floors, norm quantization, shard-local statistics) |
| Order of the top-10 | may differ; judged by the metrics, never by identity |
| Latency, throughput, index size, build time | measured per engine |

Outcomes follow the shared rule ([3.0](#30-what-every-lane-shares)). A set that differs is a tokenizer or semantics difference reported with its statement, not hidden.

**Sparse vectors.** Learned sparse retrieval is parked as a note of this lane. The 26.12 sparse rows stay as measured. The sparse track of the draft has the size of MS MARCO passage (8,841,823 passages and 6,980 dev queries), which this lane excludes for its terms, so whether that data can run here is *to verify before the run*.

**Who runs what.** The roster is in [6.1](#61-roster-per-lane) and the matrix of the operations in [6.4](#64-text-search-matrix). **Cannot run.** An operation without a form in the engine's documented language is `cannot express` with what was tried (for example phrase and prefix in the DuckDB `match_bm25` function), and an engine whose index is static is `cannot` for T09.

### 3.8 Time series lane

The lane returns with the Time Series Benchmark Suite (TSBS), exactly as published: its generator, its `devops` use case and its query types, unmodified.

**Data.** The TSBS data generator (MIT licence) at a pinned commit, with its full command line and a stated seed (seed 0 means the current time, so a seed is always given). The repository has no tags or releases, so a commit is the pin. The `devops` use case is generated with `--seed=123`. Output files are hashed. The period and the interval are set on the command line (`--timestamp-start`, `--timestamp-end`, `--log-interval=10s`), so they are stated and not left to defaults. Sizes come from the generator's `--scale` parameter, the number of hosts, and for the small size from the period.

The small size is one day at 100 hosts and a 10-second interval. A three-day run of the same command (100 hosts, 10-second interval) gave 10.0 GB and 23,328,000 points, 2,592,000 of them `cpu` points; one day is a third of it, 7,776,000 points (864,000 of them `cpu` points) and about 3.3 GB. The large size changes the scale parameter.

|  | Small | Large |
|---|---|---|
| `--scale` | 100 hosts, one day at a 10-second interval | 1,000 hosts, three days at a 10-second interval: 233,280,000 points, 100.4 GB of line protocol (decided 2026-12-07, pinned as `tsbs-devops-s1000`); whether it fits every engine in 64 GB is measured before the run |
| Rule | the 26.12 lane also used 100 hosts, so the data shape is the same; the 26.12 period is not carried over | bounded by memory like every large size ([3.0](#30-what-every-lane-shares)): data and indexes fit in 64 GB for every engine |

**Queries.** All 15 `devops` query types, with TSBS's own random hosts and time windows from the stated seed: `single-groupby-1-1-1`, `single-groupby-1-1-12`, `single-groupby-1-8-1`, `single-groupby-5-1-1`, `single-groupby-5-1-12`, `single-groupby-5-8-1`, `cpu-max-all-1`, `cpu-max-all-8`, `double-groupby-1`, `double-groupby-5`, `double-groupby-all`, `high-cpu-all`, `high-cpu-1`, `lastpoint` and `groupby-orderby-limit`. The load (ingest) is timed as TSBS times it. The `iot` use case is not run. Two classes that TSBS lacks, a downsample and a read while ingest runs, are not added, because the lane runs the suite unmodified.

| # | Logical query | TSBS ids | Source | Evidence |
|---|---|---|---|---|
| 1 | last value per host | `lastpoint` | Gorilla: at least 85% of queries read the last 26 hours | measured (recency), designed (the query) |
| 2 | one series over a recent window, raw or lightly aggregated | `single-groupby-*` | Monarch: the median query reads one series | measured (shape), designed |
| 3 | bucketed maximum or average of one metric over a few hosts | `single-groupby-*`, `cpu-max-all-1`, `cpu-max-all-8` | TSBS only; the downsampling requirement of TSM-Bench | designed |
| 4 | aggregate over all hosts, grouped by host and time | `double-groupby-1`, `double-groupby-5`, `double-groupby-all` | Monarch: the 99.9th percentile query reads 12,500 series | measured (breadth), designed |
| 5 | threshold filter | `high-cpu-1`, `high-cpu-all` | TSBS only | designed |
| 6 | top-N buckets in a window | `groupby-orderby-limit` | TSBS only | designed, design only |

Evidence: `measured` for the recency and the breadth of reads (Gorilla, Monarch), `designed` for the mix, which is TSBS's own. No published share per query type exists for time series, so the lane does not claim one, and the evidence is weaker than for tables. Gorilla also finds reads a couple of orders of magnitude rarer than writes.

**Answers.** TSBS ships none. Its `-print-responses` option exists so that results can be compared across databases. The reference result is the agreed output of two independent implementations on the generated queries, PostgreSQL and DuckDB, published before any timed run, under the tolerance of the graph lanes (counts exact, sums and averages to eight significant digits). TSBS generates query text only for its own targets (`akumuli`, `cassandra`, `clickhouse`, `cratedb`, `influx`, `mongo`, `questdb`, `siridb`, `timescaledb`, `timestream` and `victoriametrics`). Plain PostgreSQL and DuckDB are not among them, so those two reference texts are written by us, from the nearest generated text (TimescaleDB's), and published.

The generator cannot produce three query types for CrateDB: `cpu-max-all-1`, `cpu-max-all-8` and `high-cpu-all` (the generator exits with an error). For that engine they are `cannot`, and the cell says so.

**Who runs what.** The roster is in [6.1](#61-roster-per-lane). Engines with a time-series type run it (ArcadeDB's native type, TimescaleDB, QuestDB, MongoDB's time-series collection, Redis TimeSeries), and the other engines run a plain table or collection with an index on host and time, so the table shows what the type buys over the engine it extends. The cell names the form. **Cannot run.** A query with no form in an engine's language is `cannot express`; a query over the cap is `>cap`.

### 3.9 Key-value lane

The lane runs the Yahoo! Cloud Serving Benchmark (YCSB) exactly as published: the core workloads A to F at release 0.17.0, with their mixes and distributions unchanged.

| Workload | Mix | Distribution |
|---|---|---|
| A | read 0.5, update 0.5 | zipfian |
| B | read 0.95, update 0.05 | zipfian |
| C | read 1 | zipfian |
| D | read 0.95, insert 0.05 | latest |
| E | scan 0.95, insert 0.05, scans of up to 100 records, uniform length | zipfian |
| F | read 0.5, read-modify-write 0.5 | zipfian |

**Data.** 1,000,000 records at the CoreWorkload defaults: 10 fields of 100 bytes each, constant length, keys `user<hash>` with `insertorder=hashed`. YCSB 0.17.0 (2019) is the latest release. The loader generates the records at run time, so there are no data files. The draft proposes 10,000,000 records for the large size (about 10 GB of field data at 1,000 bytes per record, before keys and indexes), fixed after a measurement of memory per engine ([8.2](#82-open-questions)). The workload files set `recordcount` and `operationcount` to 1,000, which YCSB treats as parameters; each workload runs 1,000,000 operations (`operationcount`; this page's proposal, since the stock files say 1,000), loaded once, in the order A, B, C, F, D, E, so that the inserts of D and E come last (the order of the YCSB wiki; *to verify before the run*).

**Seed.** YCSB 0.17.0 has no seed property: its generators (Zipfian, the operation chooser, the field values) use `ThreadLocalRandom`, so two runs do not repeat byte for byte. The keys are deterministic (a hash of the record number); the values and the request stream are not. A reproducible run therefore records the request trace and the generated values, and every engine replays that one trace.

**Answers.** YCSB's `dataintegrity=true`: every returned field is checked against the generator's template before the time counts. It needs constant field length, which the defaults give.

**Clients.** Latency and throughput at registered client counts, in separate deployment classes. A served engine pays a round trip on every point operation that an in-process engine does not, so the in-process and served tables are never merged.

**Evidence.** This is the strongest evidence of any lane. Four production traces agree on the shape of the load (`measured`): Get is 78% of ZippyDB operations, with Put 13%, Delete 6% and Iterator 3%, and about 1% of keys take about half of the Gets; memcached at Facebook runs GET to SET at about 30 to 1; key popularity in the Twitter caches is close to Zipfian, and over 35% of the clusters are write-heavy; TAO is 99.7% reads. YCSB's mixes are themselves designed (`designed`), and the page says it. The ZippyDB study finds that YCSB has no key locality and "delivers only 17% of the cache hits" of the real traces, so a YCSB figure is not a prediction of a production cache. A production-shaped mix is not run, because it has no specification and no answer set. YCSB has no delete, so delete stays in the OLTP lanes.

| # | Logical query | YCSB | Source | Evidence |
|---|---|---|---|---|
| 1 | point get, skewed keys | B, C | the four traces | measured, designed |
| 2 | put or update | A, B | ZippyDB Put 13%; over 35% of the Twitter clusters write-heavy | measured, designed |
| 3 | insert | D, E | the four traces | measured, designed |
| 4 | short range scan | E | ZippyDB Iterator 3%; more than 60% of UDB iterators read one key | measured, designed |
| 5 | read-modify-write | F | the UP2X workload of the same study is 92.53% Merge | measured, designed |

**Who runs what.** The roster is in [6.1](#61-roster-per-lane). Key-value and multi-model engines run the native form; SQL, document and graph engines run a table or collection keyed by id with the fields as columns or as one document, and the cell names the form. **Cannot run.** An engine with no ordered range read gets `cannot express` for workload E, with what was tried.

### 3.10 Cross-model lane

The lane asks what it costs, and what can be said at all, to answer a query that spans vector, graph and record models, with and without a transaction, in one engine against a composed stack. It runs the seven cross-model classes read from memory frameworks on one shared corpus of about a million vectors and a real graph, where the vector index, the hop fan-out and the transaction size matter.

One table per engine and operation shows three things: the form (`one`, `txn`, `glue` or `cannot`), whether the answer is right, and what it costs.

**Dataset.** The Caselaw single-vector set with the CourtListener citation map, decided on 2026-12-07 (open point 18 of [8.3](#83-to-verify-before-the-run)). All of it is public, the join is rebuilt by a script every week (`experiments/tools/build_caselaw_join.py`, job `join` of Verify Datasets), and no partner credential is needed. Semantic Scholar Open Data is dropped from the lane: its file URLs answer HTTP 401 without a partner key, and its sample files are no longer in the manifest.

|  | Caselaw with the CourtListener citation map |
|---|---|
| Records | the metadata of the single-vector set (`caselaw_base_metadata.jsonl`: case id, `date_filed`, the court fields), source text CC0 |
| Relations | the CourtListener citation map of 2026-09-30, opinion cites opinion (public domain mark), mapped to cases through the opinion ids of COLD Cases (CC0) |
| Vectors | the Caselaw vectors, 1,536 dimensions ([3.6](#36-vector-lane)); CDLA-Permissive-2.0 |
| Join | 7,405,493 of 7,414,023 cases (99.9%) have an opinion id; the citation map has 78,404,647 edges, of which 22,214,919 are unique case-to-case edges inside the set |
| Weak points | one domain (US case law); the graph is sparse in the first prefixes (table below); the citation map is opinion-level and a case may have several opinions, so an edge is kept once per pair of cases; the vectors embed the case text and carry no title |

The nodes are the cases in the order of the vector lane, so the sizes are nested prefixes: small is the first 1,000,000 cases (6.14 GB of fp32 vectors, the published files) and large the first 3,000,000 (18.43 GB, our derivation as in the vector lane, byte range `0-18432000007` of the base file). The whole 7,414,023 cases (45.55 GB) are not used here. An edge is a citation with both ends inside the prefix, a self loop or a repeated pair kept once. The rule is the prefix; the numeric criterion of the draft (open point 13) is answered by this choice, since no subset is searched for. The edge files and their SHA-256 are in `datasets/manifest.json` (entry `caselaw-courtlistener-join`):

| Prefix | Case-to-case edges | Nodes with an edge | Nodes with an outgoing edge | Median out-degree (nodes with one) |
|---|---:|---:|---:|---:|
| first 1,000,000 | 406,285 | 36.2% | 25.8% | 1 |
| first 3,000,000 | 3,644,433 | 54.1% | 44.8% | 2 |
| first 7,414,023 | 22,214,919 | 64.5% | 57.5% | 4 |

The graph is thin at the small size, and every cross-model result says so: a hop from a case with no outgoing edge returns an empty set (a correct answer), and the tables print the share of queries whose hop returned at least one neighbour. All engines read the same edges, so the comparison between them is not affected, but the cost of a hop at fan-out is read from the 3,000,000 size. In the operations below a paper is a case, the venue is the court, the field is the court's jurisdiction, the year is the year of `date_filed`, the citation count is the in-degree in the edge file, and a paper cites another when the edge goes from the citing case to the cited case.

OpenAlex is not used here: it has no published vectors, and computing them is a new embedding job. Everything is used as published, with no field dropped. Source hashes are computed by us at download, and the data is downloaded from the source and not re-hosted, with the citations the README asks for.

**Queries.** The seven cross-model classes come from the code of five memory frameworks at pinned commits, counted by a published script ([the draft](preregistration-draft.md#the-count)): a pair of models is a class when at least two of the five frameworks issue both in one call.

| Class (models in one call) | Frameworks issuing it (of five) |
|---|---|
| record and write: read before write | 3 |
| text and vector: fused search | 3 |
| vector and write: search before write | 3 |
| record and vector: vector search joined to record reads | 3 |
| graph and vector: graph expansion from vector seeds | 2 |
| graph and write: a graph write with vectors in one transaction | 2 |
| record and text: text search joined to record reads | 2 |

Nine timed operations and one untimed trial:

| Logical operation on the corpus | Id | Class (frameworks issuing it, of five) | Evidence | Timed |
|---|---|---|---|---|
| vector top-10 for a query paper, then fetch title, year, venue and citation count of the hits | CM01 | record and vector (3) | code | yes |
| vector top-10 restricted by a record attribute (year range, field), exact candidate set | CM02 | the vector search that all five scope, with a filter (5 of 5) | code | yes |
| vector top-10, then the papers each hit cites (1 hop), with attributes | CM03 | graph and vector (2: Graphiti, Cognee) | code | yes |
| vector top-10, then 2 hops, keep year at least Y, return the 10 most cited | CM04 | graph and vector, with a record filter and an order | code (pattern), designed (filter and order) | yes |
| BM25 on title and abstract fused with the vector by reciprocal rank fusion, in the client | CM05 | text and vector (3) | code | parked until the text lane runs |
| read a paper and its references, then update one counter and one validity field, in one transaction | CM06 | record and write, read before write (3) | code | yes |
| vector top-10, one hop, `views = views + 1` on each touched paper, in one transaction | CM07 | vector and write, and graph and vector, combined; the combination is ours | designed | yes |
| insert a paper with its vector and its edges in one transaction | CM08 | graph and write (2) | code | yes |
| delete a paper, its vector and its edges in one transaction, then check that CM01 and CM03 never return it | CM09 | delete (4 of 5 issue it), made cross-model; the visibility check is ours | code (delete), designed (check) | yes, plus the check |
| atomicity trial: inject a failure between the record write and the vector write, 40 trials, count torn state | CM10 | the 26.12 `atomicity` workload | designed | untimed, a count |

The reads and writes are 5 and 4 with CM05 included; the mix is a design choice and says so. With and without a transaction: CM03 and CM04 run as plain reads and CM07 adds the update inside a transaction, so the cost of atomicity is CM07 minus CM03 on the same engine. An engine that cannot put the vector step inside a transaction prints the form `update only`. The list is the list: no operation is chosen or dropped after results are seen.

Evidence: `code` for the pattern of every operation except CM07 and the check of CM09, which are `designed`. No framework issues CM07 as one call.

**Answers.** The part that may differ is the approximate vector order. Everything computed from an id set must be equal. The answer is checked before it is timed, and a wrong answer is `wrong`, not a fast time.

| Part | Must be equal | May differ | Check |
|---|---|---|---|
| vector step | every returned id exists, satisfies the CM02 filter and appears once | order, and which borderline ids come back | recall@10 of at least 0.95 against the exact top-10 (brute force, a named tool, a fixed tie-break, checksummed), at the engine's own smallest breadth; below the target the cell is `not reached` with its best recall |
| candidate set of a filter (CM02) | the set of ids that satisfy the predicate | none | digest of the sorted id set |
| hop (CM03, CM04) | the neighbour set computed by the harness from the ids that engine returned as seeds | the seeds | the harness holds the adjacency and recomputes the expected set for the returned seeds; a second variant runs the hop from fixed exact seeds so hop timing compares across engines |
| record fetch, filter, aggregate, order | exact values and aggregates over the returned seeds | float rounding within 1e-6 relative; absent equals null as in [3.3](#33-document-oltp) | digest of the rows after canonical sorting, ties by id |
| transactions (CM06 to CM09) | the post-state: every touched record changed once, nothing else changed | none | state digest of the touched ids before and after; after a rolled-back trial, zero difference; CM10 must count 0 torn for a claim of atomicity |
| delete visibility (CM09) | after commit no read model returns the id | the lag of an index that applies a committed write later (the MongoDB vector index does) | poll until the id is gone or a deadline; the lag is printed, not failed |

**Engines and the form of each cell.** The form is a printed property of the cell: `one` (one statement or one pipeline), `txn` (several statements in one engine transaction), `glue` (several statements or calls with no shared snapshot, which the client joins) or `cannot`. The matrix of the plan is in [6.5](#65-cross-model-matrix). A hop is one join on an edge table for every SQL engine, so PostgreSQL and DuckDB run CM03 and CM04 as plain SQL on an edge table, and AGE and DuckPGQ are separate arms of the same engine, listed as arms. Each engine loads the corpus in its best form (document, row or node), the form is written down, and nobody gets a layout built by one engine's author. ArcadeDB's form (edges with `MATCH`, `TRAVERSE` or openCypher, or a stored link) is part of its cell, because it has no ad hoc `JOIN` ([6.2](#62-join-forms-where-sql-has-no-ad-hoc-join)).

**Composed stacks** are counted, in their own deployment class, because a composed stack is several processes by definition and its round trips are the point of the lane. The two compositions of 26.12 are the roster: Qdrant with Neo4j and SQLite, and SQLite with Lance and LadybugDB. Their glue code is written once, published, and shown to one maintainer of each product before the run; a cell with glue prints its glue share (the time in the client between calls). In 26.12 the atomicity trial tore state in 40 of 40 trials on both stacks, and on MongoDB the vector search cannot run inside a multi-document transaction (the error text was measured on the pinned version), which is why the form is printed.

**Metrics.** Per operation and engine: p50, p95 and p99 of end-to-end latency after warm-up, recall@10 (or the best recall if `not reached`), the form, the glue share for `S` cells, and for CM06 to CM09 the counts of committed, rolled back and error. For CM10: the torn count and the torn state. CM06 to CM09 run in the `bounded` class that [3.0](#30-what-every-lane-shares) defines for every write cell, and CM06 runs once more at `strict` as the lane's check cell (decided 2026-12-08, [decisions](decisions.md)); an engine that cannot sync is shown with its loss window and flagged, never ranked against one that can. One stream, no concurrent clients, in the first run.

**Parked.** CM05 until the text lane runs; the text and record class (2 of 5 frameworks); isolation anomalies across models (a study of its own); concurrent clients; 1,536 dimensions here (they live in the vector lane).

### 3.11 Lifecycle lane

The lane shows what a long-lived store costs and what survives a failure. A long-lived store is changed all the time: records are added, rewritten (A-Mem updates as delete plus add), deleted and expired (the LangGraph store has a sweep). Five things are measured: growth, maintenance, clean restart, recovery after `kill -9`, and durability.

**Dataset.** No new data. The Caselaw vectors of the shared manifest ([3.6](#36-vector-lane)) with their real attributes (`date_filed`, `court_full_name`, `court_jurisdiction`, `court_type` and the case id), as nested prefixes: small 1,000,000 vectors (6.14 GB at 1,536 dimensions, fp32) and large 3,000,000 (18.43 GB; the 3 million prefix is our derivation, as in the vector lane). Ten million would be 61 GB, over the memory bound, and is parked. The same bytes serve the vector lane and tiervec. Whether OpenAI's terms and the CDLA licence allow the vectors to be used this way is *to verify before the run*, as it is for the vector lane.

There is no graph in these data, so the lane runs on record, vector and secondary index. An engine without a vector model runs the non-vector phases (growth of the records, maintenance, restart, kill and recovery) and shows `does not apply` for the vector parts.

**Growth in ten steps.** Step s inserts the next 10 percent of N in manifest order, so every engine receives the same sequence, then applies the churn of that step, then measures.

| Part of a step | What | Source | Evidence |
|---|---|---|---|
| insert | the next 10 percent of N, in batches of 100 (the batch size is part of the registration) | insert or upsert in every memory framework | code |
| update | 2 percent of live rows (attributes and vector), from a seeded schedule; a native update where the engine has one, otherwise delete then add (as A-Mem does), and the cell names the form | update in 5 of 7 frameworks | code (kind), designed (the 2 percent) |
| delete | 1 percent of live rows by id, from a seeded schedule | delete in 6 of 7 | code (kind), designed (the 1 percent) |
| expire | at steps 3, 6 and 9: delete by `date_filed` cutoff, about 1 percent of live rows | TTL in one framework | survey, minor |
| maintain | after steps 5 and 10: the engine's documented compaction or vacuum command; `cannot` where none exists | none | ours |

The ratio 10 : 2 : 1 is a designed mix (evidence `designed`). No source gives a real one, and the page says so. A sensitivity pilot at 10 : 5 : 5 on two engines at the small size is reported as a sensitivity, not as a row. A seeded sample of 1,000 single-row operations per kind per step is timed, and the rest are applied untimed in the same order, so the state is identical for every engine. After the churn a fixed probe set is timed (point get by id, filtered vector top-10 at recall 0.95 from 100 held-out queries, a count by court), so ageing shows as drift against step 1, and recall is checked against exact answers recomputed per step from the live set.

**What is measured.**

| Measurement | How |
|---|---|
| load rate per step | rows per second of the step's inserts |
| size | bytes on disk (data, index, log) after the step has settled, reported per live row |
| space after maintenance | size before and after the maintenance command, and its time |
| vector recall drift | recall@10 of the fixed query set after deletes and updates; a deleted id that returns is `wrong` |
| clean restart (steps 5 and 10) | stop time; reopen time to the first answer from a verified cold page cache and from a warm one, as two columns; the answer equals the one before |
| memory after restart | anonymous and file-backed memory after the first answer and at idle, against the value before the stop; JVM engines record heap used after a forced collection |
| recovery after `kill -9` | time from the kill to the first answer, whether a manual step was needed, the count of lost acknowledged writes, torn count, and the invariants below |

Per-step series are reported, not one average: a step-10 figure and the ratio of step 10 to step 1, with intervals. Every engine uses one bind-mounted data directory on the same disk, never tmpfs or overlay, and the size and memory are read after the engine settles. A lifecycle cell is disk-bound and memory-bound, so its parallel verdict will often be UNDECIDED or FAIL, and it is printed as it comes.

**Durability class.** The growth cells run in the `bounded` class that [3.0](#30-what-every-lane-shares) defines for every write cell, with the per-engine settings of [6.6](#66-durability-settings): the real setting is read back onto the row, `stricter` and `class unreachable` are flagged, and the class is checked by counting `fsync` calls against commits. The `kill` workload runs at both classes: at `strict` it is the check cell of this lane, and at `bounded` the engine may lose the commits of its window at a kill, which is disclosed on the row. This lane is where the class matters most, because it also kills the engine.

**What a process kill can and cannot show.** A `kill -9` leaves the operating system's page cache intact, so data that reached `write()` survives even where no sync was made. It shows in-process buffering (a WAL buffer not yet written, group commit, the 100 ms journal and WAL intervals, a Redis with snapshots only), atomicity and recovery. It does not show the difference that an `fsync` makes: a test that kills the process cannot tell a synced commit from an unsynced one, so it cannot verify strict. It does show which engines lose acknowledged commits at the death of the database process alone: PostgreSQL with `synchronous_commit=off` loses its window at a `kill -9` (one test, [6.6](#66-durability-settings)), while SQLite with `synchronous=NORMAL` and Redis with `appendfsync everysec` lost none. The page says so beside every kill result and never writes "durable", only "no loss in N kills" or the count lost. Power loss is parked: the benchmark host has no physical access for a power cut, and the software substitutes (a FUSE file system that drops unsynced writes, a virtual machine with its disk cut) add a layer to every I/O of the engines being timed, so they could only be a later correctness pass, not a timed one.

**Kill and continue.** The fault is `SIGKILL` of the engine process (`docker kill --signal KILL` of the container for a served engine, the worker process that holds the engine for an embedded one), at seeded points inside five windows of the churn: a batch insert, an update, a delete batch, the maintenance command, and a vector index build or checkpoint. The oracle is an acknowledgement log. The client appends the operation number to a side file with an unbuffered `write()` only after the engine returned success, and the harness holds the model: the exact set of live ids and their versions at every operation number, which it derives from the seeded schedule. After each restart the invariants are checked and the run continues with the unacknowledged operations reissued. One life of the first three growth steps is killed at 10 seeded points; the plan is 5 runs at the small size (50 kills) and one run of 10 kills at the large size per engine. The counts are sized by the host's time, not by statistics.

| Invariant | Id | Rule |
|---|---|---|
| the engine opens with no manual step; a rebuild it does by itself is allowed and timed | INV1 | `needs manual step` is a failure |
| every acknowledged operation is present | INV2 | at `strict` the lost count must be 0 for a pass; at `bounded` the lost operations must be the last ones before the kill, no more than the engine's disclosed window can hold, and the count is printed (an operation lost from before the window is a failure) |
| what is present is a prefix of the issued order (single writer): no gap | INV3 | a gap is a failure |
| no transaction is partly present: a record, its vector and its other parts are present together or not at all, and a two-row sum that must stay constant | INV4 | a failure |
| an id deleted and acknowledged does not come back, in a scan or a vector search | INV5 | a failure |
| the vector index agrees with the records: a search returns only live ids, and recall against the exact top-10 of the present set stays within a tolerance fixed beforehand | INV6 | a stale index that serves wrong results is a failure; one the engine rebuilds is timed |
| the engine's native integrity check where it has one, otherwise a full scan that counts rows and index entries | INV7 | `no check` where there is none |
| operations present but never acknowledged are counted and allowed | INV8 | none |

The lane is black-box across engines, with an external kill only, so no engine, including those we maintain, can gain from named internal fault points. HumemDB and tiervec enter only under the rules for engines we maintain, and their own crash tests are not part of the results.

**Evidence.** The counts in the table come from a reading of seven frameworks: the five of the cross-model count, counted by script, plus A-Mem and the LangGraph store counted by hand. `code` for the kinds of operation (frameworks insert, update and delete), `designed` for every ratio, and the maintenance, restart and kill measurements are ours. Parked: power loss, replication and failover, backup and restore, engine upgrades across versions, native TTL (one framework), the 10M size, and the graph, time-series and sparse situations of 26.12.

## 4. The shared core of eight classes

The same eight logical classes recur across the lanes, which is why one N can be defended for every model. This is a map for the reader, not a table on the page: the first four classes are OLTP in the table, document and graph lanes, the other four are OLAP, and the lanes stay separate sections. The first four exist in every lane, and they are also the operations where an in-process engine ranks ahead of a served one by the round trip alone, so those tables are split by deployment class.

| Class | Table (OLTP, then OLAP) | Document (OLTP, then OLAP) | Graph (OLTP, then OLAP) | Vector |
|---|---|---|---|---|
| get one record by key | primary-key read | D01 | IS1 point read | fetch by id |
| insert one or a batch | `INSERT`, `COPY` | D02, D03 | INS1 to INS8 | insert batch |
| update one record by key | `UPDATE` by key | D04, D05 | property update | update a vector |
| delete by key | `DELETE` | D07 | none (Interactive v1 has no deletes) | delete, then search |
| filtered scan, then aggregate | TPC-H Q1, Q6 | D12 | LSQB aggregates | filtered top-k |
| top-k by score or order | `ORDER BY ... LIMIT` | D08 | top-k friends | vector top-k |
| range scan by key or time | range, `BETWEEN` | D09 | n/a | n/a |
| neighbour or join expansion | join of one to three tables | join-like lookup (capability) | 1 to 3 hops | fetch by id after search |

The newer lanes map onto the same classes. In YCSB, read, update, insert and scan are the get, update, insert and range-scan classes. In TSBS, `lastpoint` is the last value (top-k by time), the `single-groupby` and `cpu-max-all` queries are range scans with an aggregate, and `double-groupby` is a filtered scan then aggregate. Text search is top-k by score. The cross-model lane combines vector top-k with fetch by id and neighbour expansion, and the lifecycle lane repeats insert, update and delete over time.

## 5. Runs

**Names.** A run is a dated measurement named `YY.MM`, or `YY.MM.N` for a second run in the same month (the 26.12.1 numbers are run 26.12). Each figure carries its run name, engine version and host. A run says in one sentence what changed since the previous run and whether the two compare; the next run says "not comparable with earlier runs: the data model changed" and starts a new table. Reproduce steps and the changelog name the run.

**Dataset versions are recorded like engine versions.** If a dataset is versioned, the run notes the version, so that a later run can adopt the next version, just as every database version is noted. The manifest of every run records, for each dataset, its release or revision id, its source URL, its bytes, its SHA-256 and its licence, next to the engine versions. The ids are:

- OpenAlex: the release (`2026-10-14` for the first run), the CourtListener citation map (`2026-09-30`) and the COLD Cases revision of the manifest.
- TPC-H: the SHA-256 of the official kit zip and the `dbgen` version (3.0.1).
- LDBC and LSQB: the data set and the commits of the generator, the parameters and the queries.
- Vector files (Caselaw, Cohere Wikipedia, SIFT1M, the ann-benchmarks Deep file): the file hashes of the published files.
- BEIR: the version and the md5 of each file.
- TSBS and YCSB: the tool versions (the TSBS commit and its seed, and the YCSB release).

A later run may adopt a newer version of a dataset. The run then says in one sentence that the affected lanes do not compare with earlier runs unless the engines are rerun on the new version: the rule above that a run says whether it compares, applied to data. The old figures keep their old version and never move.

Our seeded subset of a CC0 dataset (OpenAlex) is archived with its checksum, as the permutation file (the ranked id list) and the manifest, so that a run can be reproduced after the source release is gone. The archive is ours to publish because the data is CC0; data under a non-commercial licence is not archived and stays a download from the source.

**Dataset and engine versions of a run.** One table per run, in the manifest and on the page:

| Item | Name | Version or revision id | Source URL | Bytes | SHA-256 | Licence | Compares with the earlier run |
|---|---|---|---|---|---|---|---|
| Engine | one row per engine and deployment class | release and build | project page | n/a | image or artifact digest | engine licence | yes or no, with the reason |
| Dataset | one row per dataset and size | release, revision or commit (as listed above) | where we downloaded it | file size | hash of the file we used | licence of the source | yes or no, with the reason |
| Generator | one row per generator | version, commit, command line, seed | repository | n/a | hash of the output | licence of the tool | yes or no, with the reason |

**Rules before the run.** Each run has its own pre-registration, fixed before any row exists: queries, parameters, answer sets, settings per engine, caps, and the bound below. Datasets and their manifest stay fixed for as long as runs stay comparable. Numbers never move: an old figure is not recomputed under new rules. The registration is a tagged release with a Zenodo DOI, as in the draft.

**One pass: permuted and parallel.** There is no solo pass (decided on 2026-12-08). Every cell runs in one whole-host parallel pass, in a permuted order, on equal pinned workers that cover the performance cores (on a host with one kind of core, every core), and is topped up until it has 5 valid repetitions (shared queue with `NEEDED=5` and top-up blocks, [#473](https://github.com/humemai/mmdbbench/pull/473)). Each permutation also runs an A/A copy of the same cell, and the A/A pair is the verdict: it shows how much two runs of one cell differ beside their neighbours, so the page prints a figure with that bound and never claims it was taken alone ([#475](https://github.com/humemai/mmdbbench/pull/475)). A pass may span several modalities as one queue (`experiments/mixed_pass.py`, [#588](https://github.com/humemai/mmdbbench/issues/588), [reproduce-next.md](reproduce-next.md)); every figure is still compared only within its modality. The efficiency cores of a hybrid host never run cells of the pass; they take untimed work or comparisons that run wholly on them ([decision of 2026-12-12](decisions.md)). A figure from this pass is labelled as measured beside other cells, and a cell that fails on its own 3 times is reported broken. The `strict` check cells are one small cell per lane family and run in the same pass ([3.0](#30-what-every-lane-shares)). The earlier two-slot Latin-square method of [#195](https://github.com/humemai/mmdbbench/issues/195) is dropped with the solo pass it was compared against.

**Large sizes** use the same method as the small ones, with caps fixed per size and equal for every engine, and canary cells at the start, the middle and the end of the pass as drift control. Decided on 2026-12-08: the large sizes use a permuted parallel pass topped up to 5 valid repetitions per cell; the worker count is set by the memory of the large cells on the new host (fewer workers, never solo), measured before the first large pass ([8.2](#82-open-questions)).

## 6. Engines and how each is queried

### 6.1 Roster per lane

The engines the repository already runs come first, each list in alphabetical order. The list is read from the rows of the 26.12 run; a new engine joins a lane only if its documentation claims the model.

| Lane | Engines already in the repository | Candidates later |
|---|---|---|
| Table OLTP and OLAP | ArangoDB, ArcadeDB (embedded and server), CrateDB, DuckDB, MongoDB, PostgreSQL (plain and tuned), SQLite, SurrealDB (embedded and server); HumemDB (0.2.0, the SQL of SQLite on its file, the same statements as the SQLite class) | none chosen yet |
| Document OLTP and OLAP | ArangoDB, ArcadeDB, CrateDB, MongoDB, SurrealDB; DuckDB, PostgreSQL and SQLite as JSON baselines | Couchbase, Elasticsearch (or OpenSearch); DynamoDB and Cosmos DB listed as `cannot` from their documentation |
| Graph OLTP and OLAP | ArangoDB, ArcadeDB (embedded and server), DuckDB with DuckPGQ, LadybugDB, Memgraph, MongoDB, Neo4j, PostgreSQL with AGE, SurrealDB, HumemDB | none chosen yet |
| Vector | ArangoDB, ArcadeDB (embedded and server), DuckDB (VSS), LadybugDB, MongoDB, pgvector, Qdrant, Redis, SQLite (sqlite-vec, and its own `vec1`, flat) | Milvus; tiervec reads the same manifest and runs as an arm (decided on 2026-12-08) from its first installable release, under the rules for engines we maintain |
| Text search | ArangoDB (ArangoSearch), ArcadeDB (embedded and server), CrateDB, DuckDB (`fts`), Elasticsearch, MongoDB (Search through `mongot`, and `$text` as a not-BM25 arm), Neo4j (fulltext index), PostgreSQL (`tsvector`, shown as `partial`), SQLite (FTS5), SurrealDB | HumemDB runs as an arm (decided on 2026-12-08, FTS5 through its search procedure, fixed BM25 parameters) from its published release 0.2.0, under the rules for engines we maintain; PostgreSQL with a BM25 extension on its own image, labelled; OpenSearch; Meilisearch and Typesense for the Boolean and latency classes only (not BM25); Qdrant, Milvus, LanceDB and Chroma for the hybrid class only if their text path is BM25 |
| Time series | with a time-series type: ArcadeDB (native type, embedded and server), MongoDB (time-series collection), QuestDB, Redis (TimeSeries), TimescaleDB; on plain tables: ArangoDB, CrateDB, DuckDB, PostgreSQL, SQLite, SurrealDB (embedded and server); ArcadeDB's document form too | none chosen yet |
| Key-value | Redis; as keyed tables or collections: ArangoDB, ArcadeDB, CrateDB, DuckDB, MongoDB, PostgreSQL, SQLite, SurrealDB | dedicated key-value stores, chosen when the roster freezes |
| Cross-model | ArangoDB, ArcadeDB, DuckDB (VSS and DuckPGQ), LadybugDB, Memgraph, MongoDB (with `mongot`), Neo4j, PostgreSQL with pgvector (and AGE), SurrealDB, and the composed stacks (Qdrant with Neo4j and SQLite; SQLite, Lance and LadybugDB) | HumemDB |
| Lifecycle | ArangoDB, ArcadeDB, Chroma, CrateDB, DuckDB, LadybugDB, LanceDB, Memgraph, MongoDB, Neo4j, PostgreSQL, Qdrant, Redis, SQLite (and sqlite-vec), SurrealDB | HumemDB and tiervec, under the rules for engines we maintain |

HumemDB 0.2.0 has a class in the table lanes and the graph lanes (the SQL of SQLite on its file, so the cells are the SQLite class's statements; its Cypher form is not a graph cell yet) and in text search and key-value. HumemDB (the embedded SQLite and DuckDB database with SQL and Cypher) joins once its first installable release exists, under the same rules as every other engine (#118, 2026-11-30). It has run as an arm of the key-value lane since release 0.2.0 and joins the text search lane on 2026-12-08 (#332). Engines we maintain follow the [rules of the draft](preregistration-draft.md#engines-we-maintain). Versions follow the repository's pins (for example MongoDB 9.0.8, SurrealDB v3.2.6, CrateDB 6.4.7 and ArangoDB 3.12.14), not the current documentation, and a documentation link moves to the pinned version when the roster freezes.

### 6.2 Join forms where SQL has no ad hoc join

ArcadeDB is the one engine of the roster whose SQL has no ad hoc `JOIN`. Table-style queries on it, from a 180-statement probe we ran on the `26.12.1-SNAPSHOT` build (commit `5f31f6ceff`, correctness only, nothing timed). ArcadeDB SQL has no ad hoc `JOIN`: its grammar accepts one source per `FROM`, and `INNER JOIN`, `LEFT JOIN`, a comma-separated `FROM` and `EXISTS (...)` are syntax errors on this build. There is also no `HAVING`.

| Logical query | ArcadeDB form today |
|---|---|
| point lookup, filtered scan, range, `ORDER BY`, `LIMIT`, `GROUP BY`, `DISTINCT`, writes | plain SQL, with spelling differences (`SKIP` for `OFFSET`, `UPDATE ... RETURN AFTER` before `WHERE`) |
| `HAVING` | a sub-select in `FROM` and `WHERE` on its alias (a rewrite, exact) |
| join of 2 or 3 tables | four forms, each needing the relationship known at write time or a plain equality: a semi-join `IN (SELECT ...)` that returns the outer table's columns only; a correlated `LET` sub-select, a nested loop per outer row with list-wrapped results; record `LINK` properties, followed forward from the record that holds them; edges with `MATCH`, `TRAVERSE` or openCypher |
| multi-hop traversal | `TRAVERSE`, `MATCH` with a depth, openCypher variable-length patterns, on data stored as vertices and edges |
| join then aggregate | exact through link paths in `GROUP BY`, `MATCH` inside `FROM` then `GROUP BY` outside, openCypher, or a denormalised copy |
| vector top-k, with and without filter | `vectorNeighbors(...)` with filter option forms; a plain `WHERE` after the index returns fewer than k rows |

| Class of the probe | forms tried | ran without error | answer correct |
|---|---:|---:|---:|
| point lookup | 15 | 14 | 12 |
| filtered scan, range, `ORDER BY`, `LIMIT` | 12 | 12 | 11 |
| `GROUP BY`, `HAVING`, `DISTINCT` | 15 | 13 | 13 |
| join (1 to 3 tables) | 56 | 45 | 39 |
| multi-hop traversal | 20 | 17 | 16 |
| join then aggregate | 18 | 15 | 15 |
| vector top-k | 17 | 17 | 15 |
| writes | 27 | 27 | 27 |

Each join form needs the data written differently (links, edges, or a copy), so the data model becomes part of the result. The cell therefore names the form and the layout, or says `cannot express` for an ad hoc `JOIN ... ON`. The probe also found statements that run and are wrong, which is why every answer is checked: `UNWIND a, b` over two parallel lists returns the cross product, and a count sub-select without an alias returns null.

A separate PostgreSQL-style SQL language with `JOIN` exists as a prototype in a fork (`humemai/arcadedb`). It is not part of the ArcadeDB engine, it is a decision for the ArcadeDB maintainers, and it is not in the headline of this design. If it lands in a release, the join cells for ArcadeDB are repeated in a later run and the old rows stay.

### 6.3 Document lanes matrix

A study of 24 document operations on 12 engines (288 cells), one statement per cell, in each engine's own language. Check levels: **V** we ran the statement and its answer equals the expected one, **D** the syntax is in the documentation page we read, **K** from our knowledge of the documentation, not re-fetched. A K cell is a lead, not a verified statement, and every K and D cell is *to verify before the run*. Statements were run for ArcadeDB `26.12.1-SNAPSHOT` (`5f31f6ceff`), PostgreSQL 18.7, DuckDB 2.0.1 and SQLite 3.53.1 on a small example, and for MongoDB 9.0.8, SurrealDB v3.2.6, CrateDB 6.4.7 and ArangoDB 3.12.14 on the repository's pinned images, all 24 operations each, with the answer compared to an expected answer computed in Python. D01 to D12 ran as well, on 20,000 seeded documents, on these four engines and on PostgreSQL, SQLite and DuckDB (ArcadeDB was not run): every answer matched the expected one, and the only difference was CrateDB's explicit nulls (below). Nothing was timed, and 20,000 documents is a correctness size, not a benchmark size. We will publish the statements with the registration that freezes the lane.

| Engine, language | works | partial | cannot | V | D | K |
|---|---:|---:|---:|---:|---:|---:|
| ArangoDB 3.12.14, AQL | 24 | 0 | 0 | 24 | 0 | 0 |
| ArcadeDB 26.12.1-SNAPSHOT, SQL | 20 | 3 | 1 | 24 | 0 | 0 |
| Azure Cosmos DB for NoSQL | 20 | 3 | 1 | 0 | 8 | 16 |
| Couchbase Server 8.0, SQL++ | 24 | 0 | 0 | 0 | 7 | 17 |
| CrateDB 6.4.7, SQL | 21 | 1 | 2 | 24 | 0 | 0 |
| DuckDB 2.0.1, SQL and `JSON` | 21 | 1 | 2 | 21 | 0 | 3 |
| DynamoDB, PartiQL | 8 | 7 | 9 | 0 | 14 | 10 |
| Elasticsearch 8.19, REST and Query DSL | 21 | 2 | 1 | 0 | 0 | 24 |
| MongoDB 9.0.8, MQL | 23 | 1 | 0 | 24 | 0 | 0 |
| PostgreSQL 18.7, SQL and `jsonb` | 23 | 0 | 1 | 23 | 0 | 1 |
| SQLite 3.53.1, SQL and JSON functions | 22 | 1 | 1 | 10 | 0 | 14 |
| SurrealDB v3.2.6, SurrealQL | 23 | 0 | 1 | 24 | 0 | 0 |

A high "works" is not a verdict on an engine. For the four engines that were run, the versions are the repository's pins; the study had read the pages of MongoDB 8.0, SurrealDB 4.x, CrateDB 5.10 and ArangoDB 3.12, not the pinned versions. Couchbase, Elasticsearch, DynamoDB and Cosmos DB stay at the check levels D and K, from the documentation of the versions named in the table. In the four run engines, 92 of the 96 cells had the status the study claimed; the other four ran better than claimed (MongoDB text search, CrateDB replace the whole document, ArangoDB nested index and ArangoDB transaction), each with a limit named in its cell. CrateDB has 3 works cells with explicit nulls: insert many documents, replace the whole document, and upsert by key return `null` for fields the document does not have, which is equal to the expected answer under the null rule (absent equals null, [3.3](#33-document-oltp)), and the same holds for D06 on an absent key.

**Six corrections the run made to the study's statements:**

1. **MongoDB projection.** `find` with a dotted projection returns the nested shape (`meta.src.name`), not the flat one; the flat shape needs `aggregate` with `$project`.
2. **MongoDB transactions need a replica set.** On a standalone server the transaction statements fail (`This MongoDB deployment does not support retryable writes`), so the cell is `partial`: it works on a single-node replica set only.
3. **SurrealDB `ORDER BY`.** The ordered field must be in the select list; `SELECT id ... ORDER BY score` is a parse error, `SELECT id, score ... ORDER BY score` works.
4. **CrateDB and ArangoDB upsert must set every field.** The study's statements updated only `score`, so `user` was not set on an existing document. The `ON CONFLICT ... DO UPDATE SET` and the `UPSERT ... UPDATE` clauses both name every field.
5. **CrateDB indexes only in `CREATE TABLE`.** There is no `CREATE INDEX` (parse error); the index kind is chosen per column when the table is created, so the cell is `partial`.
6. **Setup that a statement needs before it runs.** SurrealDB's link field takes a record id (`UPDATE mem:1 SET ref = mem:3`), CrateDB's `ref_id` column is added with `ALTER TABLE`, CrateDB's full-text index is part of `CREATE TABLE`, ArangoDB's indexes and time to live run through `arangosh` and its transaction through the HTTP stream transaction API, and MongoDB's transaction uses a session handle, not the pseudo-code of the study. The cell names the form.

The cells that say `cannot`:

| Operation | Engine | What the documentation or the run shows |
|---|---|---|
| count, group and aggregate, distinct | DynamoDB | no aggregate function, `GROUP BY` or `DISTINCT` in the [documented `SELECT` syntax](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ql-reference.select.html); counting is an API option (to verify against the PartiQL functions page) |
| replace the whole document | DynamoDB | `INSERT` fails on an existing key and `UPDATE` edits attributes; whole-item replace is the `PutItem` API ([insert](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ql-reference.insert.html)) |
| delete by filter | DynamoDB, Cosmos DB | DynamoDB `DELETE` needs the full primary key ([delete](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ql-reference.delete.html)); Cosmos DB queries for ids and deletes each item through the SDK |
| upsert by key | DynamoDB | `INSERT` fails if the key exists, `UPDATE` raises `ConditionalCheckFailedException` if no item matches ([update](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ql-reference.update.html)) |
| secondary index on a nested field or array element | DynamoDB; DuckDB 2.0.1 | DynamoDB keys must be top-level scalars ([GSI](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html)); DuckDB failed with a binder error on `json_extract_string` and `->>` in an index (run) |
| join-like lookup, text search | DynamoDB | no join and no text search in the documented syntax |
| multi-statement transaction with rollback | CrateDB 6.4.7, Elasticsearch 8.19 | CrateDB: `ROLLBACK` is a parse error (run); Elasticsearch: no multi-statement transaction documented |
| time to live | ArcadeDB, SurrealDB v3.2.6, CrateDB 6.4.7, PostgreSQL, DuckDB, SQLite | no built-in expiry; `ALTER TYPE ... CUSTOM ttl=60` in ArcadeDB only stores an attribute; SurrealDB `EXPIRE` and `TTL` and CrateDB `ttl` and `expire_after` are parse or property errors (run) |

Where each engine breaks a timed query:

- **D04, D05 (partial update, document OLTP).** ArcadeDB cannot update `meta.src.name`-style paths with two or more dots in one statement and rewrites the sub-map; `UPDATE ... ADD`, `PUT` and `INCREMENT` are rejected on this build in favour of `SET` forms. PostgreSQL and DuckDB rewrite the whole value (`jsonb_set`, `json_set`), which changes what the write costs. MongoDB, SurrealDB, Couchbase, DynamoDB and Cosmos DB patch in place.
- **D06 (upsert, document OLTP).** ArcadeDB needs a unique index. DynamoDB PartiQL cannot. Cosmos DB and Couchbase replace the whole body.
- **D07 (delete by filter, document OLTP).** DynamoDB PartiQL and Cosmos DB have no statement.
- **D10, D11 (nested and array filter, document OLAP).** DynamoDB runs them only as full scans. SQLite and DuckDB need JSON table functions. PostgreSQL needs `?` or `@>` and a GIN index. ArcadeDB runs them as scans, because no index exists on a nested path or on an array of maps.
- **D12 (aggregate, document OLAP).** DynamoDB PartiQL cannot. ArcadeDB has no `HAVING`, which is not used here.

On this build ArcadeDB cannot run these statements: nested `SET` with more than one dot, `ADD` and `PUT` and `INCREMENT`, `FETCHPLAN` in SQL, an index on a nested path. They are not issues of this repository. Whether they are intended for the released 26.12.1 is *to verify before the run*; if they are, the nested-update cell is `rewrite` and the page says why under the table.

### 6.4 Text search matrix

A run of the text operations on a seven-document example in each engine's own language, on the repository's pinned images (embedded engines in the client images), with an aligned analyzer where the engine allows one. It checks correctness and features only: nothing was timed, and seven documents are not a benchmark size. Check levels: **V** we ran the statement, **D** the syntax or the setting is in the documentation page we read, **U** we could not confirm it. A hybrid statement and an insert-then-searchable timing for each engine were not run, and stay at the level of our knowledge of the documentation (*to verify before the run*).

| Engine (pin) | BM25 | k1 and b | What the example showed |
|---|---|---|---|
| Elasticsearch 9.5.4 | yes (Lucene) | defaults 1.2 and 0.75, set at index creation only (V, D) | every operation ran; the RRF retriever was refused on the default licence, so fusion is done outside the engine |
| ArcadeDB 26.8.1 | yes | not tested (U) | every operation ran; scores equal Elasticsearch's for the same index |
| ArangoDB 3.12.14, ArangoSearch | yes | `BM25(doc, k, b)` per query, defaults 1.2 and 0.75 (V, D) | every operation ran once the field was linked in the view (a gap in our setup, not an engine limit) |
| MongoDB Search (`mongot`, community) | yes (Lucene, without the `(k1+1)` factor) | not exposed in the index definition used (U) | every operation ran; the index is applied asynchronously |
| MongoDB 9.0.8 `$text` | no (its own `textScore`) | none | prefix returned 0 rows; one text index per collection |
| SurrealDB 3.2.6 | yes | `BM25(k1, b)` accepted, no default stated (V, D) | a term in half or more of the documents gets weight zero, so scores tie; phrase and prefix returned 0 rows in the forms tried |
| DuckDB 1.5.6 `fts` | yes (`match_bm25`) | `k := 1.2`, `b := 0.75` per query (V, D) | phrase and prefix `cannot` in `match_bm25`; the index is static and rebuilt after changes |
| SQLite 3.46.1 FTS5 | yes (`bm25()`) | hard-coded 1.2 and 0.75 (D) | the same weight-zero ties as SurrealDB |
| Neo4j 2026.10.2 community | Lucene fulltext index | the options read were the analyzer only (U) | every operation ran; scores equal `mongot`'s |
| CrateDB 6.4.7 | Lucene scoring through `MATCH` | not found (U) | the order differs from the other engines, from shard-local statistics |
| PostgreSQL 18.7 | no BM25 in core | none | `ts_rank` ties on the example; Boolean classes ran; `partial` |

On the example the sets of matching documents agreed for a single term, AND, phrase, hit count, a filter and prefix wherever the form exists, and the scores and the order did not. Elasticsearch, ArcadeDB and ArangoSearch gave identical scores for the same index, which shows that the Lucene-family engines agree among themselves and are no neutral reference for the rest. That is the split of [3.7](#37-text-search-lane): sets and counts must be equal, scores and order may differ. A PostgreSQL BM25 extension (`pg_search`, `pg_textsearch`, VectorChord-BM25) was not available in the stock image and is a later arm; the vendor performance claims for the three are unbenchmarked.

### 6.5 Cross-model matrix

The plan of the forms for [3.10](#310-cross-model-lane), one cell per engine and operation. Forms: `one` (one statement or one pipeline), `txn` (several statements in one engine transaction), `glue` (several statements or calls with no shared snapshot), `cannot` (no form in the documented language of the pinned version) and `?` (unknown, to test). After the slash: **V** from a 26.12 row or a check of ours, **D** from documentation or general knowledge and not verified for the pinned version. No cell is a published claim: every `D` and `?` is *to verify before the run*, in a study like the document matrix of [6.3](#63-document-lanes-matrix).

| Class | ArcadeDB | PostgreSQL, pgvector (and AGE) | DuckDB (VSS, DuckPGQ) | SurrealDB | MongoDB (and `mongot`) | ArangoDB | Neo4j | Memgraph | LadybugDB | Qdrant, Neo4j, SQLite | SQLite, Lance, LadybugDB |
|---|---|---|---|---|---|---|---|---|---|---|---|
| CM01 vector and record | one/V | one/D | one/D | one/D | one/D | one/D | one/D | one/D | one/D | glue/V | glue/V |
| CM02 filtered vector | one/V | one/D | one/D | one/D | one/D | one/D | ?/D | one/D | one/D | glue/V | glue/V |
| CM03 vector, one hop | txn/V | one/D (edge table join); txn/V with AGE | one/D; txn/V | txn/V (update only); one statement ?/D | one/D | one/D | one/D | txn/V | txn/V | glue/V | glue/V |
| CM04 two hops, filter, order | txn/D | one/D | one/D | ?/D | one/D | one/D | one/D | txn/D | txn/D | glue/D | glue/D |
| CM05 text and vector fused (parked) | ?/? | one/D | ?/D | ?/D | one/D | ?/D | ?/D | ?/D | ?/D | glue/D | glue/D |
| CM06 read-modify-write | txn/V | txn/V | txn/V | txn/D | txn/V (documents only) | txn/V | txn/D | txn/V | txn/V | glue/V | glue/V |
| CM07 vector, hop, update | txn/V | txn/V | txn/V | glue/V (update wrapped) | glue/V (the vector step cannot join the transaction) | glue/V (update wrapped) | txn/D | txn/V | txn/V | glue/V (torn in 40 of 40 trials) | glue/V (torn in 40 of 40 trials) |
| CM08 insert with vector and edges | txn/D | txn/D | txn/D | txn/D | txn for the record, cannot for the vector in the same transaction | txn/D | txn/D | txn/D | txn/D | glue/D | glue/D |
| CM09 delete across models | txn/D | txn/D | txn/D | txn/D | txn for records, the vector index lags | txn/D | txn/D | txn/D | txn/D | glue/D | glue/D |

Where the vector step cannot join the transaction (MongoDB, by engine rule) or where the models live in different products (both composed stacks), atomicity across the models is not available, and the 26.12 atomicity trial shows what that means in practice. For the engines that offer one transaction, the fair question is cost, not possibility. The cells for MongoDB, DuckDB (the filter recall of its vector extension and its experimental index persistence, to verify for the pinned version), SurrealDB and ArangoDB (update-only transactions in the 26.12 arms), and the composed stacks' glue are sent to their maintainers first, as in [3.0](#30-what-every-lane-shares).

### 6.6 Durability settings

The `bounded` setting of each engine, as the repository's harness sets it explicitly and reads it back onto each row ([3.0](#30-what-every-lane-shares)), and the loss window that setting leaves. The settings and the counts come from the result files of the [durability audit](durability-audit.md) (`experiments/durability_audit/results/`), each engine at its pinned version; a count is durability system calls per commit for 1,000 single-row autocommit inserts from one writer, so a `bounded` setting that took effect shows well under one. A loss window is read back from the engine where it is a setting that the audit read, and otherwise copied from the vendor page in the Source column; where neither exists the cell says `not verified`. The two tables below are generated from those files by `experiments/durability_audit/report.py --update-design`, and are never typed. They are comparable, not identical: no row says that two engines have the same durability.

<!-- BEGIN GENERATED: bounded tables -->

| Engine | `bounded` setting (timed) | Durability calls per commit, counted variant | Read-back |
|---|---|---|---|
| ArcadeDB (embedded and served) | `arcadedb.txWalFlush=0`, set explicitly at process start (`ARCADEDB_JVM_ARGS` for `arcadedb-jvm`, `ARCADEDB_NATIVE_ISOLATE_ARGS` for `arcadedb`, `JAVA_OPTS` for the server); the engine sets 1 in `production` server mode when it is not set | 0.000 (`txWalFlush_0`) | `SELECT settings FROM schema:database` (key `arcadedb.txWalFlush`), read after a reopen, plus the `fdatasync` count against commits: in the embedded engine `ALTER DATABASE arcadedb.txWalFlush N` reads back at once but takes effect only after the database is closed and reopened (ArcadeData/arcadedb#15265), so a read-back alone is not proof |
| SQLite (also under sqlite-vec) | WAL, `synchronous=NORMAL` | 0.003 (`bounded`) | `PRAGMA journal_mode; PRAGMA synchronous` |
| HumemDB | `humemdb.connect(path, durability="relaxed")`: WAL with `synchronous=NORMAL`; stated in `report.py`, not read from an audit result, until the HumemDB audit runs | not counted yet | `PRAGMA journal_mode; PRAGMA synchronous` |
| DuckDB | none: no relaxed setting | not applicable | `SELECT name, value FROM duckdb_settings()` |
| LadybugDB | none: no relaxed setting found | not applicable | `CALL current_setting(...)` |
| Neo4j | none: no relaxed setting found | not applicable | `SHOW SETTINGS` |
| PostgreSQL (all variants) | `synchronous_commit=off`, `fsync=on` | 0.001 (`bounded`) | `SELECT current_setting('synchronous_commit'), current_setting('wal_writer_delay')` |
| TimescaleDB | `synchronous_commit=off`, as PostgreSQL | 0.001 (`bounded`) | as PostgreSQL |
| MongoDB | write concern `{w: 1, j: false}`, `storage.journal.commitIntervalMs` 100 | 0.001 (`j_false`) | `db.adminCommand({getCmdLineOpts: 1})`; the write concern of the collection handle |
| SurrealDB embedded | `sync=1s` on the store path (SurrealKV, SDK 3.0.0, core 4.0.0) | not counted yet | none (the path the store opened with) |
| SurrealDB served | RocksDB path option `sync=1s` (a duration; `never` is the counted variant) | 0.000 (`sync_never`) | the server's startup log line `Sync mode: ...` |
| ArangoDB | `waitForSync=false` (collection), `rocksdb.sync-interval` at its default | 0.020 (`default`) | `GET /_api/collection/c/properties`; `GET /_admin/options` |
| Memgraph | WAL on, `--storage-wal-file-flush-every-n-tx=100000` set explicitly | 0.000 (`default`) | `SHOW CONFIG` |
| CrateDB | `translog.durability='ASYNC'`, `translog.sync_interval='1s'` | 0.002 (`async`), at the 5 s default interval | `SELECT settings['translog'] FROM information_schema.tables WHERE table_name = 't'` |
| Elasticsearch | `index.translog.durability=async`, `index.translog.sync_interval=1s` | 0.122 (`async`), at the 5 s default interval | `GET /i/_settings?include_defaults=true&flat_settings=true` |
| QuestDB | `cairo.commit.mode=nosync` (the vendor default; `async` is not counted) | 0.000 (`nosync`) | `SELECT * FROM (SHOW PARAMETERS) WHERE property_path LIKE 'cairo.commit%'` |
| Redis | `appendonly yes`, `appendfsync everysec` | 0.001 (`aof_everysec`) | `CONFIG GET appendonly appendfsync`; `INFO persistence` |
| Chroma | none: no relaxed setting exposed | not applicable | none |
| LanceDB | none: class unreachable, to be confirmed with its maintainers | not applicable | none |
| Qdrant | none: no relaxed setting found | not applicable | `GET /collections/c` |

| Engine | Loss window | Fits 1 s | At a kill of the database process | Flag | Source |
|---|---|---|---|---|---|
| ArcadeDB (embedded and served) | OS writeback, no time bound (the settings page lists no flush interval) | no | not tested; not verified | none | [ArcadeDB settings](https://docs.arcadedb.com/arcadedb/reference/settings) |
| SQLite (also under sqlite-vec) | until the next WAL checkpoint: 1,000 pages by default (`wal_autocheckpoint`), about 4 MB of WAL; no time bound at a low write rate | no | survives (documented: durable across application crashes); 0 of 88,458 acknowledged rows lost in one `kill -9` test (sqlite 3.50.4; the operating system stayed up) | none | [SQLite WAL](https://www.sqlite.org/wal.html), [pragmas](https://www.sqlite.org/pragma.html) |
| HumemDB | not verified (the page says the commits since the last sync of the log may be lost at a power cut or an operating system crash; no interval is stated and none was counted) | not verified | survives a crash of the process (documented); not tested | none | [HumemDB transactions, Durability](https://github.com/humemai/humemdb/blob/main/docs/transactions.md#durability) |
| DuckDB | none: syncs at every commit | not applicable | not applicable | stricter than the class | [durability audit](durability-audit.md) |
| LadybugDB | none: syncs at every commit | not applicable | not applicable | stricter than the class | [durability audit](durability-audit.md) |
| Neo4j | none: syncs at every commit | not applicable | not applicable | stricter than the class | [durability audit](durability-audit.md) |
| PostgreSQL (all variants) | 600 ms (3 x `wal_writer_delay` of 200 ms, read back) | yes | loses the window (documented); 2,096 of 59,573 acknowledged rows lost in one `kill -9` test (postgresql 18.7; the operating system stayed up) | none | [PostgreSQL asynchronous commit](https://www.postgresql.org/docs/current/wal-async-commit.html) |
| TimescaleDB | 600 ms (3 x `wal_writer_delay` of 200 ms, read back) | yes | as PostgreSQL (the same server) | none | as PostgreSQL |
| MongoDB | 100 ms (journal synced every `commitIntervalMs`, also at 128 kB of buffered records and at a new journal file) | yes | loses the window (documented: buffered journal records can be lost on a hard shutdown of `mongod`); not tested | none | [MongoDB journaling](https://www.mongodb.com/docs/manual/core/journaling/), [configuration options](https://www.mongodb.com/docs/manual/reference/configuration-options/) |
| SurrealDB embedded | not verified (the `sync=<duration>` option of the 3.x and 4.x pages is a background flush at that interval; it was not counted for the embedded core) | not verified | not tested; not verified | none | [SurrealDB start](https://surrealdb.com/docs/surrealdb/cli/start) |
| SurrealDB served | 1 s (documented: periodic background flush at the given interval); the duration form is not counted in the audit | yes | not tested; not verified | none | [SurrealDB start](https://surrealdb.com/docs/surrealdb/cli/start) |
| ArangoDB | 100 ms (`rocksdb.sync-interval`, read back) | yes | not tested; not verified | none | [ArangoDB server options](https://docs.arango.ai/arangodb/stable/components/arangodb-server/options/) |
| Memgraph | 100,000 transactions (`--storage-wal-file-flush-every-n-tx`, read back), no time bound | no | not tested; not verified | none | [Memgraph configuration](https://memgraph.com/docs/database-management/configuration) |
| CrateDB | 1 s (configured; the default is 5 s); the audit counted the 5 s interval, not 1 s | yes | documented only as 'a failure'; not verified | none | [CrateDB CREATE TABLE](https://docs.cratedb.com/projects/crate-reference/en/latest/sql/statements/create-table.html) |
| Elasticsearch | 1 s (configured; the default is 5 s, the minimum 100 ms); the audit counted the 5 s interval, not 1 s | yes | loses the window (documented: acknowledged writes since the last commit are discarded after a JVM crash); not tested | none | [Elasticsearch translog](https://www.elastic.co/docs/reference/elasticsearch/index-settings/translog) |
| QuestDB | OS writeback, no time bound (documented: the operating system writes the data to the disk later) | no | not tested; not verified | none | [QuestDB cairo settings](https://questdb.com/docs/configuration/cairo-engine/) |
| Redis | 1 s (documented: 'you may lose 1 second of data') | yes | 0 of 65,604 acknowledged rows lost in one `kill -9` test (redis 7.4.12; the operating system stayed up) | none | [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) |
| Chroma | none: syncs at every commit | not applicable | not applicable | stricter than the class | [durability audit](durability-audit.md) |
| LanceDB | not verified (no sync at commit was counted; no documented background flush) | not verified | not applicable | class unreachable | [durability audit](durability-audit.md) |
| Qdrant | none: about one sync per upsert | not applicable | not applicable | stricter than the class | [durability audit](durability-audit.md) |

<!-- END GENERATED: bounded tables -->

How each window is read, and where it departs from the 1 s bound:

- **Within 1 s by a configured interval.** PostgreSQL and TimescaleDB (`wal_writer_delay` at its default of 200 ms, so at most 600 ms), MongoDB (journal interval 100 ms), Redis (`everysec`), ArangoDB (`rocksdb.sync-interval` 100 ms), and SurrealDB served (`sync=1s`, documented, not yet counted). CrateDB and Elasticsearch default to a 5 s translog interval in `ASYNC` mode; the class sets `translog.sync_interval` to 1 s on both, and the audit counted the 5 s default only, so the 1 s setting is documented but not yet counted.
- **ArcadeDB's setting needs a reopen or a start (upstream issue [ArcadeData/arcadedb#15265](https://github.com/ArcadeData/arcadedb/issues/15265)).** `txWalFlush` is set at process start (a JVM argument through `ARCADEDB_JVM_ARGS` for `arcadedb-jvm`, `ARCADEDB_NATIVE_ISOLATE_ARGS` for `arcadedb`, `JAVA_OPTS` for the server). In the embedded engine `ALTER DATABASE arcadedb.txWalFlush N` reads back `N` at once but the open database does not change its syncing until it is closed and reopened (a strace-verified probe of 2026-12-04: 300 commits gave 0 to 1 `fdatasync` calls before the reopen and 304 to 305 after), so the read-back is taken after a reopen and always paired with the `fdatasync` count against commits; a read-back alone is not proof.
- **Not a time.** SQLite with `synchronous=NORMAL` syncs only at a WAL checkpoint, so the window is the commits since the last checkpoint: by default the WAL is checkpointed at 1,000 pages, about 4 MB, so the window is bounded by size, and by time only when writes are frequent (at a low write rate the last commits stay unsynced until a checkpoint or a clean close). ArcadeDB with `txWalFlush=0` and QuestDB with `cairo.commit.mode=nosync` leave the flush to the operating system, so there is no time bound. Memgraph syncs the WAL after every 100,000 transactions, so its window is a count. These four are in the class and are marked `no` in the `Fits 1 s` column; the page states the window as it is and does not convert it to a time.
- **Where a database process crash alone can lose commits.** The vendor pages say so for PostgreSQL, MongoDB and Elasticsearch, and a `kill -9` test confirmed it for PostgreSQL (`experiments/durability_audit/kill9.py`, one test per engine, results in `kill_tests/`). SQLite and Redis lost nothing in their tests. For the other engines the cell says `not verified`.
- **Not verified.** SurrealDB embedded (the `sync=1s` form of the store path on the pinned core 4.0.0 is a measured background flush, 25 `fsync`/`fdatasync` calls for 200 commits in one quick `strace` against 212 at `sync=every`; its interval is not counted), LanceDB (no sync was counted at commit and no background flush is documented), the 1 s settings of CrateDB, Elasticsearch and SurrealDB served (documented, not counted), the process-kill behaviour of every engine other than PostgreSQL, SQLite and Redis, and QuestDB's `async` mode, which would start a flush at each commit (documented, not counted; `nosync` is the vendor default and the counted variant). They are listed in [8.3](#83-to-verify-before-the-run).

An engine of another write lane that has no row yet (Milvus) gets one when the registration of that lane freezes ([8.3](#83-to-verify-before-the-run)). OpenSearch has no image pin and is not in the audit, so it has no row and this page adds no pin; its documented translog settings share the names of Elasticsearch's but were not read for the audit.

#### The `strict` setting of the check cells

The `strict` setting of each engine is used by the `strict` check cells, and by nothing else. The `bounded` settings are in the tables above, and the count of each vendor default is in the [durability audit](durability-audit.md). The read-back command and the count in the Note column come from the same audit result files; a count is durability system calls per commit for 1,000 single-row autocommit inserts from one writer.

| Engine | Strict (check cell, timed) | Note |
|---|---|---|
| ArcadeDB | `txWalFlush=1`, data-only sync at every commit | same count on the embedded engine and the server (`txWalFlush=2` is `fsync`, also strict). It is set at process start, or the database is reopened after an `ALTER DATABASE` (upstream issue [ArcadeData/arcadedb#15265](https://github.com/ArcadeData/arcadedb/issues/15265)): a read-back right after the `ALTER` is not proof. Read-back: `SELECT settings FROM schema:database (the txWalFlush entry); SELECT version()`. Audit: 1.000 per commit. |
| SQLite (also under sqlite-vec) | WAL, `synchronous=FULL` | WAL is set explicitly; sqlite-vec strict: 1.015 per commit. Read-back: `PRAGMA journal_mode; PRAGMA synchronous; SELECT sqlite_version()`. Audit: 1.003 per commit. |
| HumemDB | `durability="strict"`: WAL with `synchronous=FULL` (`fullfsync=ON` on macOS) | the page says a commit returns after its log is on the device. Read-back: `PRAGMA journal_mode; PRAGMA synchronous`. Audit: not counted yet. |
| DuckDB | fsync at commit, not configurable | strict by construction; no setting found, so this rests on the count. Read-back: `SELECT name, value FROM duckdb_settings() WHERE name ILIKE '%wal%' OR '%sync%' OR '%checkpoint%'`. Audit: 1.000 per commit. |
| LadybugDB | fsync at commit, not configurable | strict by construction; no setting found, so this rests on the count. Read-back: `CALL db_version(); CALL current_setting('checkpoint_threshold')`. Audit: 1.000 per commit. |
| Neo4j | fsync at commit, no setting found in `SHOW SETTINGS` | strict by construction; no setting found, so this rests on the count. Read-back: `SHOW SETTINGS YIELD name, value WHERE name CONTAINS 'tx_log' OR 'checkpoint' OR 'sync' OR 'flush'`. Audit: 1.000 per commit. |
| PostgreSQL (all variants) | `synchronous_commit=on` | fsync stays on. Read-back: `SELECT current_setting('synchronous_commit'), current_setting('fsync'), current_setting('wal_sync_method')`. Audit: 1.000 per commit. |
| TimescaleDB | `synchronous_commit=on` | as PostgreSQL: a hypertable adds no setting of its own; fsync stays on. Read-back: `SELECT current_setting('synchronous_commit'), current_setting('fsync'), current_setting('wal_sync_method')`. Audit: 1.000 per commit. |
| MongoDB | `w=1, j=true` | a standalone `mongod` was not run. Read-back: `db.adminCommand({getDefaultRWConcern:1}); rs.conf().writeConcernMajorityJournalDefault; the write concern of the collection handle; serverStatus().wiredTiger.log`. Audit: 1.000 per commit. |
| SurrealDB embedded | `sync=every` on the store path | the store path option (the default of core 4.0.0 is the same). Read-back: `the path the store was opened with; no SurrealQL read-back`. Audit: not counted yet on core 4.0.0 (1.000 on core 2.3.10 with `SURREAL_SYNC_DATA=true`). |
| SurrealDB served | `sync=every` | Read-back: `the server's startup log line Sync mode: ...; GET /version`. Audit: 1.018 per commit. |
| ArangoDB | `waitForSync=true` | Read-back: `GET /_api/collection/c/properties (waitForSync); GET /_admin/options`. Audit: 1.005 per commit. |
| Memgraph | flush every transaction | Read-back: `SHOW CONFIG (keys with wal, snapshot, flush, sync)`. Audit: 1.000 per commit. |
| CrateDB | translog `REQUEST` | 4 syncs per commit (two of the translog, two of its checkpoint), still strict. Read-back: `SELECT settings['translog'] FROM information_schema.tables WHERE table_name = 't'`. Audit: 4.000 per commit. |
| Elasticsearch | `index.translog.durability=request` | about 3 syncs per commit (one of the translog, two of its checkpoint), still strict. Read-back: `GET /i/_settings?include_defaults=true&flat_settings=true (keys index.translog.*)`. Audit: 3.189 per commit. |
| QuestDB | `cairo.commit.mode=sync` | about 21 `msync` per commit on a WAL table, still strict; the vendor documentation was unreachable in the audit, so this rests on the read-back and the count. Read-back: `SELECT * FROM (SHOW PARAMETERS) WHERE property_path LIKE 'cairo.commit%'`. Audit: 21.164 per commit. |
| Redis | AOF `appendfsync always` | Read-back: `CONFIG GET appendonly appendfsync save; INFO persistence`. Audit: 1.000 per commit. |
| Chroma | fsync at commit, not configurable | strict by construction (8 syncs per commit); no setting exposed, so this rests on the count. Read-back: `chromadb.__version__; PRAGMA journal_mode on chroma.sqlite3 (a second connection)`. Audit: 8.008 per commit. |
| LanceDB | cannot reach strict | `class unreachable`, unconfirmed: one count (no sync in 1,000 appends) and no documented setting; to be confirmed with its maintainers before a page states it. Read-back: `lancedb.__version__ (no durability setting is readable)`. Audit: 0.000 per commit. |
| Qdrant | WAL appended at every acknowledged upsert (`wait=true`) | strict by construction; no relaxed setting found: `wal_config` holds a capacity and a number of segments, `flush_interval_sec` is the interval at which the segments are flushed to disk (the log is what a restart replays), and neither changes the sync at the acknowledgement, so this rests on the count; the lifecycle harness sets `wal_capacity_mb=32`, `wal_segments_ahead=0` and `flush_interval_sec=5` explicitly and reads them back. Read-back: `GET /collections/c (config.wal_config, config.optimizer_config.flush_interval_sec)`. Audit: 1.081 per commit. |

Where a cell rests only on a count and no documented or readable setting, the note says so: DuckDB, LadybugDB, Neo4j and Chroma (strict by construction), Qdrant (strict by count, no setting found) and LanceDB. LanceDB stays marked `class unreachable` on that one count (no sync call in 1,000 appends and no setting found); this is unconfirmed, and it is to be confirmed with its maintainers before any page states it. CrateDB, Elasticsearch and QuestDB make several sync calls per commit (4, about 3 and about 21) and stay strict: the class says the commit is synced, not that it is synced once.

## 7. What waits for the new host of February 2027

From February 2027 the new host is the only benchmark host, so 2027 is a single-host year. No rows of this design are measured in 2026, and the date of the next run is not promised here.

- **Everything at the large size.** TPC-H SF10, OpenAlex at the large size, LDBC and LSQB SF10, and the published large vector sizes (10,000,000 at 768 dimensions and 7,414,023 at 1,536), BEIR HotpotQA and the Cohere text at 10,000,000 rows, the large TSBS and YCSB sizes, the large cross-model corpus, and the 3,000,000-vector lifecycle run. Small sizes run first.
- **The large run's method:** one cell at a time and alone, caps fixed in advance and equal for every engine, canary cells at the start, the middle and the end of the pass.
- **Memory is not the reason.** The current host has 61 GB and the new one 64 GB. The large sizes are meant to fit, with their indexes, in memory on 64 GB (our reading of "large", [8.2](#82-open-questions)), and the table says so; nothing here measures larger-than-memory behaviour, except the 1,536-dimension large vector set, which with an index may exceed memory (45.55 GB of fp32 before the index). What the new host changes is CPU, storage and time.
- **The durability class at the large size.** Every write cell runs in the one `bounded` class and every initial load uses the bulk-load path ([3.0](#30-what-every-lane-shares)); the `strict` check cells stay at the small size.
- **Old rows stay history** with the old host named and are not compared with the new rows.
- **HumemDB** joins when its first installable release exists, under the same rules as every other engine.
- **The PostgreSQL-style SQL work** for ArcadeDB is a decision for its maintainers; if it lands, its join cells join a later run.

## 8. Risks and open questions

### 8.1 Risks

| Risk | What the design does about it |
|---|---|
| Round trips decide the ranking of point operations when in-process and served engines share a table | tables are split by deployment class, with a null-operation row per engine (draft, D1 to D4) |
| OpenAlex is the home ground of document engines by the lane's own definition | SQL engines run the same documents as JSON columns and stay as baselines ([3.3](#33-document-oltp)), and the page says whose home ground the lane is |
| OpenAlex releases change, the host publishes no content hashes, and a release may be withdrawn | one release is pinned and recorded in the manifest like an engine version, our own hashes are the only integrity record, and the derived subset is CC0 and archived with its checksum ([5](#5-runs)) |
| Record size on the real subset is unknown (the slice read averages 6,285 bytes, the snapshot suggests about 12 KB) | sizes freeze after a measurement, before any engine runs |
| Evidence is thin for documents, graphs and vectors (`code`, `survey` and `designed`) | every query table carries its evidence line, and no row is shown as a measured share unless it is `measured` |
| Caselaw is one domain, Wikipedia's row order is unknown, and Cohere's licence is unconfirmed | disclosed under the table; no mixing of sets; Cohere is not used until its licence is read at the source |
| TPC and LDBC terms | TPC results are labelled not comparable to TPC Benchmark Results, and generated TPC data is not re-hosted; LDBC data is under the LDBC Data set licence, which does not license the words "LDBC benchmark" for results, so each graph lane carries "This is not an LDBC Benchmark" and the data is downloaded from the source and never re-hosted |
| A parallel verdict may be UNDECIDED for many cells | reported as such; a cell whose A/A pair differs by more than its bound is labelled |
| Engines we maintain (ArcadeDB, HumemDB) | the draft's rules: one review issue per engine before the run, tagged releases only, rows published whatever they show, a difference needs non-overlapping runs and a ratio of at least 1.3; the review issues are [ArcadeDB (#520)](https://github.com/humemai/mmdbbench/issues/520), [HumemDB (#521)](https://github.com/humemai/mmdbbench/issues/521) and [tiervec (#522)](https://github.com/humemai/mmdbbench/issues/522), which joins the vector lane under the same rules |
| The matrix cells for engines we did not run (Couchbase, Elasticsearch, DynamoDB, Cosmos DB) are from documentation | marked K or D; each is re-checked before the run |
| BM25 results depend on the analyzer, and most text engines share one library, so they agree with each other | two configurations per engine, aligned and vendor idiom; sets and counts must be equal and scores and order may differ; no engine is the reference; the expected sets come from our own program |
| PostgreSQL core has no BM25, and extension claims are vendors' own | core is shown as `partial` with `ts_rank`; an extension is a later, labelled arm |
| The BEIR licences are the BEIR authors' report, and the Pyserini baselines are partly read | both are *to verify before the run*; the baselines are context, not a threshold |
| The Cohere text may not align with the published vectors, and no BEIR qrels map onto it | it is unscored and used for latency, index size and the Boolean classes; the alignment is *to verify before the run* |
| The Caselaw join to the citation map is sparse at the small size (36.2% of the first 1,000,000 cases have an edge) | measured, and rebuilt every week by `experiments/tools/build_caselaw_join.py`; the lane says so, and a hop from a case with no edge returns an empty set, a correct answer |
| A random subset of a citation graph has almost no edges | a closure or induced subgraph chosen by a numeric criterion written before any engine runs |
| An engine left at its default would be timed under its vendor's own durability promise, and `fsync` and the log differ between engines; making every engine sync at every commit makes single-row OLTP a disk benchmark | every write cell runs in one class, `bounded`, configured explicitly per engine, the real setting and its loss window are read back and shown, `stricter` and `class unreachable` are flagged, one small `strict` check cell per write lane shows what the disk costs, and the class is checked by counting `fsync` calls against commits ([3.0](#30-what-every-lane-shares)) |
| The class is comparable and not identical: loss windows differ by engine (600 ms, 100 ms, 1 s, a checkpoint, a transaction count, OS writeback) | the table "Durability as configured" is required beside every write table, and no page says the engines are equal in durability ([3.0](#30-what-every-lane-shares)) |
| A bulk load and a load through the normal write path are different work | the initial load uses the bulk-load path only and names it; the write path is measured by the insert queries of the OLTP lanes ([3.0](#30-what-every-lane-shares)) |
| A process kill cannot verify strict, and at `bounded` some engines lose their window at a kill | the page reports lost writes against the disclosed window and writes "no loss in N kills", never "durable"; power loss is parked |
| The lifecycle mix of 10 : 2 : 1 is designed, not measured | labelled `designed`, with a sensitivity pilot at another mix |
| TSBS ships no answers and no query text for plain PostgreSQL or DuckDB | the reference is the agreed output of those two on query texts we write and publish |
| YCSB has no key locality and no delete | the page says so; delete runs in the OLTP lanes |

### 8.2 Open questions

Settled, and stated in the lane sections: full text, time series and key-value are lanes; no engine is the reference of the text lane and no paid API is used; MS MARCO is excluded; PostgreSQL core is `partial` for text and a BM25 extension is a later labelled arm; composed stacks are counted in the cross-model lane with their glue shown to their maintainers first; the lifecycle mix is a designed one with a sensitivity pilot; power loss is parked; an engine without a vector model shows `does not apply` for the vector parts; sparse vectors are parked; graph OLTP and graph OLAP are two lanes; every write cell runs in one durability class, `bounded`, with one small `strict` check cell per write lane, the class is comparable and not identical, and every initial load uses the bulk-load path. Decided on 2026-12-08: (1) queries per lane as drafted (5 for table OLTP, 7 for table OLAP, 8 for graph, 8 for vector, 13 for documents split 7 and 6, suites whole where they exist); (2) OLTP concurrency of 1, 4 and 16 clients per cell, in-process engines running their clients as processes as already decided for key-value (which keeps its own 1, 8 and 32); (3) table OLTP mixes are TPC-C and YCSB only, and Sysbench and TATP are left out, being cheap designed mixes 15 to 25 years old that add cells without a new access pattern; (4) no frameworks are added to the cross-model count now, A-Mem and the LangGraph store can come later as labelled arms, and the pin set and the threshold arithmetic stay as drafted; (5) no graph reachability query of our own, the class stays covered by the suite's IC1; (6) sizes of the newer lanes as drafted (TSBS 1,000 hosts, YCSB 10,000,000 records at the large size, lifecycle 50 kills at the small size and 10 at the large size, and the page says "no loss in N kills"); (7) the large sizes use the same method as the small ones, a permuted parallel pass topped up to 5 valid repetitions per cell, with the worker count set by the memory of the large cells on the new host (fewer workers, never solo), measured before the first large pass; (8) OpenAlex is about 1M works at the small size, the large size is the largest count whose data and indexes fit in 64 GB for every engine, measured on the new host, and a record with no `type` loads as published (null), by the absent-equals-null rule; (9) tiervec runs as an arm under the same rules as the other engines we maintain (labelled as ours, same tuning rules, the maintainers' courtesy), only from its first installable release, as with HumemDB; (10) "large" fits in memory with indexes on the 64 GB host, and a size beyond memory is a later third size; (11) TPC-DS, Wikidata, the NYC taxi table and SF30 come later, not in the next run.

The two questions below were resolved earlier.

12. **The Semantic Scholar Datasets API.** Resolved on 2026-12-07: the cross-model lane keeps the Caselaw and CourtListener join, and Semantic Scholar is dropped from it (no partner key needed).
13. **The numeric criterion for the cross-model subset.** Resolved on 2026-12-07: the subset is the prefix of the vector lane's order (1,000,000 and 3,000,000 cases), so no rule is searched for; the density is measured and printed ([3.10](#310-cross-model-lane)).

### 8.3 To verify before the run

Every item below is a statement above that we could not check. The cells and sizes it touches stay marked until it is checked.

1. Resolved on 2026-12-07: TPC-H SF10 is generated with the official dbgen 3.0.1 and pinned (`tpch-sf10-official`): 86,586,082 rows in the eight tables, 11,232,136,268 bytes, every count equal to the specification, with the refresh data of 150 update sets. The DuckDB `dbgen` entry stays as a labelled stand-in that a runner can regenerate, and is not the data of the lanes.
2. Resolved: the official `dbgen` 3.0.1 output equals the 2.17.3 output of the kit we used before. All eight SF1 tables are byte for byte equal (same SHA-256), so data generated with either kit is the same. The 3.0.1 kit needs no patch; the 2.17.3 kit needed the `PR_END` macro restored.
3. The OpenAlex `2026-10-14` release may be replaced at its source by a later release. This does not block the run: our seeded subset is archived with its checksum, as the permutation file and the manifest ([5](#5-runs)), and a run can be reproduced from it. What stays to check is that the archive is complete and its checksum matches.
4. The record size of the real OpenAlex subset, and with it the sizes (about 1M and up to about 4M works, bounded by memory).
5. The field names and shapes inside the array elements (`authorships`, `topics`, `concepts`, `keywords`, `ids`), and whether D11 uses `topics` or `concepts`.
6. That `type` is present in every work, that no integer above 2^53 occurs, and how each engine stores and returns explicit nulls, inside arrays too.
7. That no database benchmark is built on OpenAlex (our search was not exhaustive).
8. Resolved on 2026-12-07: the LDBC SNB and LSQB node and edge counts at SF1 and SF10 are counted from the pinned files by `experiments/tools/check_snb_counts.py` and repeated weekly; the SF1 counts of this section are reproduced (the 10,621,686 are the rows of the 14 merged-form tables, the 10,847,972 of the DuckDB load differ by the second insert of the `knows` edges and the four tables folded into node columns). Open: the graph kit for SNB Interactive and BI does not exist yet.
9. Cohere Wikipedia: the licence of its embeddings at the source (the card answered HTTP 401; apache-2.0 is reported second hand), the row order against the Hugging Face dataset and how the 35,000,000 rows were chosen from it, how its 5,000 queries were chosen, and whether the published answers are right beyond the first 20,202 base rows (their semantics, the negated inner product, and the prefix claim were checked on those rows only). Resolved for the small size on 2026-12-02: `wikipedia-100K` and `wikipedia-1M` are finite, sorted, have no repeated id in any row, and the stored scores of 300 queries recompute to within 1.8e-5; the answers of the 10M size and the choice of the 5,000 queries stay open. Resolved on 2026-12-02: the published 1M and 10M answer files exist, no 10M base file exists (the sizes are prefixes of the 35M file), the 5,000 published queries are used and the second 5,000 are no longer needed.
10. Caselaw: unit length beyond the small prefix (the 1,000,000 base rows and all 89,812 queries are within 1.5e-7 of 1), the order of the base rows, whether near-ties occur in the published answers, and no host checksum. Resolved on 2026-12-02: the stored scores of 300 queries recompute to within 1e-7 for `caselaw_gt_100K` and `caselaw_gt_1M`, with no repeated id in any row; the 1,532 in the description is a typo (the file headers say 1,536), and the published per-vector answers belong to the 7,414,023-vector single-vector set, not to the 9,533,846-vector file, whose published answers are Chamfer distances per document.
11. Every K and D cell that is left in the document matrix: Couchbase, Elasticsearch, DynamoDB and Cosmos DB, and the K cells left for PostgreSQL, DuckDB and SQLite, plus the SQLite transaction cell (the check was inconclusive) and the DynamoDB count cell. MongoDB, SurrealDB, CrateDB and ArangoDB were run on their pinned versions, so their cells and their pins are no longer in this list.
12. Whether the statements ArcadeDB could not run on the snapshot (document updates and nested indexes, listed under the study table) are intended for the released 26.12.1.
13. Whether the documentation of the other TPC-H generators we considered really notes differences from the specification (we read it only as a search snippet).
14. The Big-ANN filter files of the Caselaw single-vector set (filtered answers, query filters, metadata) were seen by size only and their content is not read; the rules reused at 3 million are checked against the published description but not run.
15. Text search. Resolved on 2026-12-07: the BM25 baseline of the engine class of the text lane reproduces the Pyserini flat figures for NQ and HotpotQA within 0.001 (`experiments/tools/check_bm25_anchors.py`, [the guide](reproduce-next.md)); the multifield figures are not run. Still to verify: the BEIR licences at the source (the md5 values are verified); the dimension of the published BGE-base-en-v1.5 vectors; the k1 and b control of ArcadeDB, `mongot`, Neo4j and CrateDB; the hybrid statement and the insert-then-searchable behaviour of every engine (not run); that the Cohere text rows align with the published vectors and that query texts exist for the 5,000 published query vectors; whether the data of the sparse track carries the MS MARCO terms; the vendor claims about PostgreSQL BM25 extensions.
16. Time series. The two reference texts for PostgreSQL and DuckDB; the engine memory at the large `--scale` of 1,000 hosts, which is decided and pinned; the time-series features of each engine at its pinned version.
17. Key-value. The order of the workloads on the YCSB wiki, the large record count, and the YCSB binding or our own driver for each engine.
18. Cross-model. Decided and resolved on 2026-12-07: the lane keeps the Caselaw plus CourtListener join; Semantic Scholar is dropped with its terms, content hashes and SPECTER2 questions. The join of the citation map to the Caselaw ids is built by `experiments/tools/build_caselaw_join.py`, its coverage is 99.9% of the cases and its counts equal the probe of 2026-12-04. Still to verify: every `D` and `?` cell of [6.5](#65-cross-model-matrix).
19. Lifecycle. Whether OpenAI's terms and the CDLA licence allow the Caselaw vectors in this use; which engines have a compaction or vacuum command (ArcadeDB's included); that the acknowledgement log survives the kill for every client form, embedded and served.
20. Durability and load. The `bounded` and `strict` settings and the default of each engine of the write lanes other than lifecycle that are not yet in [6.6](#66-durability-settings) (Milvus, OpenSearch); how the `fsync` count is taken for an embedded engine and for a served one; the documented bulk-load path of each engine in each lane, and whether it takes a durability class.
21. Loss windows not verified. The 1 s settings of CrateDB, Elasticsearch and SurrealDB served are documented and not yet counted; the window of SurrealDB embedded and of LanceDB; whether QuestDB's `async` commit mode is worth a counted variant over `nosync`; the process-kill behaviour of every engine except PostgreSQL, SQLite and Redis; the `getCmdLineOpts` read-back of MongoDB's journal interval; and whether a periodic `wal_checkpoint` from the harness should bound SQLite's window in time, which would be a harness setting and not the engine's, and is not done here.
