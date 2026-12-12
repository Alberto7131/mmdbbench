# Reproduce the next run: the data of the small and large sizes

!!! note "Status"
    This page is for the next run of MMDBBench, which is still a design ([The next design](next-design.md)). No result of it exists yet. The page does one job: it tells you how to get every dataset of the small size and the large sizes pinned so far, with the URL, the size, the SHA-256 and the licence of each file, so that you can check your copy against ours before any run starts. The commands to run the lanes come with the run's pre-registration. For the run that is published today, see [Run it yourself](reproduce.md).

!!! note "Durability class"
    The class of the next run is `bounded` with a small `strict` check cell ([3.0](next-design.md#30-what-every-lane-shares), [6.6](next-design.md#66-durability-settings)).

MMDBBench re-hosts no data. Every file comes from its source, and the [manifest](https://github.com/humemai/mmdbbench/blob/main/datasets/manifest.json) says where. A file that we generate (TPC-H, TPC-C, TSBS) is generated with the pinned tool or our own seeded program and the command below, and its hash is the one in the manifest. The tables on this page, `datasets/small.sha256`, `datasets/large.sha256`, `datasets/fetch-small.sh` and `datasets/fetch-large.sh` are all written by one script from the manifest, and a test fails when one of them differs from it. Two versions of the same fact cannot exist.

A workflow (`verify-datasets.yml`) checks the manifest against the sources: on a change to it, every URL, the files up to 100 MB hashed in full and the Hugging Face listing; weekly, the larger files, every file of the Hugging Face dataset, the TSBS files regenerated with the pinned commit, and the OpenAlex files measured (works, bytes per work, the bindings). TPC-H is the exception: its tool is behind a registration form, so a runner cannot regenerate it. To run a check yourself: `uv run --no-project python experiments/tools/verify_datasets.py urls`.

## What you need

- A Linux machine with `git`, `curl` and the GNU `sha256sum` (the `--ignore-missing` flag is used below).
- `zstd` to unpack the LDBC and LSQB archives, and `unzip` for the TPC-H kit. The hashes are of the archives as downloaded, so you can check a file before you unpack it.
- `gcc` and `make` for TPC-H, and [Go](https://go.dev/dl/) 1.23 and `git` for TSBS.
- Disk space for the total in the list below the tables, plus the unpacked copies. The two vector base prefixes are 3.07 GB and 6.14 GB, and the TSBS data file is 10 GB.

## Download and check

The script downloads the files that have a URL into `mmdb-data/` (set `MMDB_DATA` to put it elsewhere), skips a file that is already there, and checks the dataset against `datasets/small.sha256` when it is done. It stops at the first difference.

```bash
git clone https://github.com/humemai/mmdbbench.git
cd mmdbbench
bash datasets/fetch-small.sh -l                    # lists the dataset ids
bash datasets/fetch-small.sh wiki-cohere-768       # one dataset
bash datasets/fetch-small.sh all                   # every dataset that has a URL
```

To check a copy you got another way, from any directory that holds `mmdb-data/`:

```bash
cd mmdb-data && sha256sum -c --ignore-missing ../datasets/small.sha256
```

The large sizes are listed in the same way (`datasets/large.sha256`, `bash datasets/fetch-large.sh -l`); a dataset of the large size is marked `Size: large` in the table. The large OpenAlex size is 1,898 files and 6.2 GB, so fetch it with `bash datasets/fetch-large.sh openalex-works-large` only when you need it.

## OpenAlex works: fetch, verify, measure

The OpenAlex files are the public Hugging Face dataset [humemai/mmdbbench-openalex](https://huggingface.co/datasets/humemai/mmdbbench-openalex) (licence CC0 1.0, not private, not gated). Fetch and check the small size, with the id lists of both sizes, in one command; `openalex-works-large` is the large size:

```bash
bash datasets/fetch-small.sh openalex-works
bash datasets/fetch-large.sh openalex-works-large
```

The manifest lists every file with its size and SHA-256, and `datasets/hf-openalex.json` pins the whole dataset (the hash of its `SHA256SUMS`, the Hub's own hash of all 1,912 files, folder counts, works and JSON bytes). To measure the published files, which is what the document lanes' binding rule needs, download the dataset into a folder `DIR` that holds `small/`, `large/`, `ids/` and `SHA256SUMS` (`bash experiments/tools/fetch_openalex_published.sh DIR all` does it with 8 connections) and run:

```bash
uv run --no-project python -I experiments/tools/check_openalex_published.py stats --root DIR   # works, bytes per work, values with at least 20 works, D07a cuts
uv run --no-project python -I experiments/tools/check_openalex_published.py draw --root DIR --size small   # the harness draw: every drawn binding must match 20 works or more
```

`stats` also compares every file with `SHA256SUMS` and the works and JSON bytes with the pin. `draw` runs the harness's own `draw_params` (profile `small`, seed 20261203) on the published files and stops when a drawn binding is outside its rule. Both run weekly in the workflow `Verify Datasets`.

## BEIR: the two zips

The text lane uses the BEIR zips unmodified: `beir-nq` (small, scored) and `beir-hotpotqa` (large, scored). The corpus is never cut. The MD5 of each zip is the one of the BEIR README (`d4d3d2e48787a744b6f6e691ff534307` and `f412724f78b0d91183a0e86805e16114`); both equal the MD5 we computed on the downloaded files, so the design's values are now verified. Our SHA-256 of each zip, and the size, line count and SHA-256 of every member, are in the manifest. To check a download:

```bash
bash datasets/fetch-small.sh beir-nq          # BEIR NQ, 498,307,926 bytes
bash datasets/fetch-large.sh beir-hotpotqa    # BEIR HotpotQA, 654,025,350 bytes
uv run --no-project python -I experiments/tools/check_beir.py --nq mmdb-data/beir-nq/nq.zip --hotpotqa mmdb-data/beir-hotpotqa/hotpotqa.zip
```

`check_beir.py` compares the zip MD5 with the README, the SHA-256 with the manifest, every member (size, lines, SHA-256), the number of test queries in `qrels/test.tsv` (3,452 and 7,405, the numbers of the BEIR README), and that every judged query and passage exists in `queries.jsonl` and `corpus.jsonl`. The weekly workflow `Verify Datasets` runs it.

### BM25 against the Pyserini anchors

`experiments/tools/check_bm25_anchors.py` loads one zip into the Elasticsearch image of the text lane (one shard, BM25 with k1 0.9 and b 0.4, the built-in `english` analyzer, title and text as one field as Pyserini's flat index has them), runs the test queries and scores the top 100 as `trec_eval` does. The job `bm25` of Verify Datasets runs it by hand (`gh workflow run verify-datasets.yml -f jobs=bm25`); it is not in the weekly run. It fails only if nDCG@10 is more than 0.05 from the flat anchor, since the anchors are context and not a threshold. One run on a GitHub runner (Elasticsearch 9.5.4, the figures are read from the result files of that run):

| Dataset | Passages | nDCG@10 | Pyserini flat | recall@100 | Pyserini flat | Index (s) | Queries (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| NQ | 2,681,468 | 0.3055 | 0.3050 | 0.7515 | 0.7510 | 124 | 10 |
| HotpotQA | 5,233,329 | 0.6330 | 0.6330 | 0.7957 | 0.7960 | 181 | 29 |

The engine at the aligned setting lands within 0.001 of the published figures on both sets, so the loader, the query path and the scoring of the text lane are right; a difference in a later cell is the engine or its configuration. The multifield anchors are not run.

## LDBC SNB and LSQB at SF10

The large size of the graph lanes is `ldbc-snb-sf10` (Interactive v1 data and updates, the factor tables and the BI SF10 data) and `lsqb-sf10` (merged and projected foreign keys), each file pinned by name and checksum, not by the scale-factor name. The SURF files carry the MD5 of the record, and it equals the MD5 we computed. The substitution parameters, the BI MD5 lists and the Interactive validation parameters of `ldbc-snb-sf1` cover SF10 too. Fetch with `bash datasets/fetch-large.sh ldbc-snb-sf10` (8.0 GB) or `lsqb-sf10` (1.07 GB).

LSQB ships the expected answers of its nine queries for every scale factor. `experiments/tools/check_lsqb.py` loads an archive into DuckDB with the schema and the load script of `ldbc/lsqb` at the pinned commit, prints the rows of every table (the node and edge counts of the data set), runs q1 to q9 and compares each count with `expected-output.csv`. The weekly workflow runs it at SF1 (to show the checker agrees with the published SF1 answers) and at SF10:

```bash
uv run --no-project --with duckdb==2.0.1 python -I experiments/tools/check_lsqb.py --archive mmdb-data/lsqb-sf10/social-network-sf10-merged-fk.tar.zst --lsqb LSQB_CHECKOUT --sf 10
```

**Counts of the SNB and LSQB archives.** `experiments/tools/check_snb_counts.py` streams each archive through `zstd` and counts what is inside: the vertices, the edges (the ten edge files plus the foreign key columns that the merged form keeps in the node files) and the update-stream operations by type of the Interactive set, the rows per entity of the update archive (parquet footers), the rows per phase and entity of the BI snapshots, inserts and deletes, and the rows per table of the LSQB archives. The pinned counts are in the `counts` of each file in the manifest; at SF1 they reproduce the design's 3,181,724 vertices and 17,256,038 edges. The job `snb` of Verify Datasets downloads one archive at a time (8 GB at SF10 and 1 GB for LSQB), counts it and compares, in about 5 minutes. By hand: `uv run --no-project --with pyarrow python -I experiments/tools/check_snb_counts.py --sf 10 --dir DIR` (DIR holds the archives under the names of the manifest; `--print` prints the counts instead of comparing).

## TPC-H SF10 and TPC-C

**TPC-H SF10: the official files.** `tpch-sf10-official` is the output of the official `dbgen` 3.0.1: the eight tables of scale factor 10 with their rows, bytes and SHA-256, and the refresh data (RF1 inserts and RF2 deletes) of 150 update sets (`orders.tbl.uN`, `lineitem.tbl.uN`, `delete.N`; their counts and the hash of the sorted listing are in the entry, for SF10 and SF1). The kit is behind the tpc.org registration form with a single-use link and may not be re-hosted, so a runner or a stranger cannot fetch it: download it yourself (its SHA-256 is in `tpch-sf1`), build it as the entry says, and run `dbgen -v -f -s 10` (and `-U 150` for the update sets). The weekly workflow cannot regenerate these files, so they are checked by your copy against the pins. The row counts equal the specification (lineitem 59,986,052); region and nation equal the SF1 files byte for byte. `tpch-sf10-standin` is a second source that a runner can regenerate and every row that uses it must say so: the `tpch` extension of DuckDB 2.0.1 (`CALL dbgen(sf=10)`), each table written with `COPY ... (DELIMITER '|', HEADER false)` and a `|` appended to every line. At SF1 the same pipeline is not the official output: its row counts equal the official ones, but only the tables named in the note of the entry are byte for byte equal. Regenerate and compare:

```bash
uv run --no-project --with duckdb==2.0.1 python -I experiments/tools/check_tpch_standin.py --out DIR
```

**TPC-C data.** `tpcc-small` is the initial database of 10 warehouses, written by our own seeded generator `experiments/table_lanes/tpcc_data.py` from the specification (ours, not TPC-certified, not BenchBase; no TPC tool, nothing downloaded). Seed `20261207`, load constant C_LOAD 207, every timestamp `2026-01-01 00:00:00`. The manifest lists the rows, bytes and SHA-256 of each of the nine files. The `check` command verifies the twelve consistency conditions of Clause 3.3.2 on the files, and `check_tpcc_data.py` regenerates the data, compares it with the manifest and runs those conditions:

```bash
uv run --no-project python -I experiments/tools/check_tpcc_data.py --out DIR
uv run --no-project python -I experiments/table_lanes/tpcc_data.py generate --warehouses 10 --seed 20261207 --out DIR   # only the files
```

The run constant C_RUN belongs to the driver and must satisfy the specification's distance from C_LOAD. The large size (100 warehouses, `tpcc-large`) is generated the same way with `--warehouses 100` (about 16 minutes on one core, 7.2 GB, 49,991,310 rows); its hashes are pinned and its twelve conditions hold (`check --warehouses 100`, 3 minutes); the weekly job `tpcc` regenerates both sizes on a runner (about 1 and 9 minutes).

## Caselaw, CourtListener and COLD Cases

The cross-model lane builds its graph from files that are all public. `caselaw-aux` holds the attributes, filters and published filtered answers of the Caselaw set (Big-ANN host, no checksum of its own, ours recorded), `courtlistener` the citation map of 2026-09-30, and `cold-cases` the 32 parquet parts of `harvard-lil/cold-cases` at one pinned revision (the SHA-256 is the Hugging Face LFS object id; the weekly workflow checks their URLs and sizes and does not read the 32 GB). `caselaw-courtlistener-join` is the derived set: the edge files of the first 1,000,000 cases, the first 3,000,000 and all of them, with the share of cases that have an opinion id, the unique case-to-case edges and the density by prefix.

Semantic Scholar Open Data is not used by the lane (its file URLs need a partner key), so it is not in the manifest. The join is built by `experiments/tools/build_caselaw_join.py` (the command is in the table row of each edge file); the weekly job `join` of Verify Datasets rebuilds the three edge files from the public inputs in about 5 minutes and compares bytes and SHA-256.

The Cohere Wikipedia licence line: the embeddings card of `Cohere/wikipedia-22-12-en-embeddings` said apache-2.0 on the Internet Archive capture of 2025-09-05, which I read directly; the live card is gone (401 anonymous, 404 when logged in). The big-ann host states no licence for its copy of the vectors, so the licence of that copy stays the open question of tiervec#321. The text of the Cohere corpus is not available under its published name (see the list below).

## Prefix files

The two base files of the vector lane are very large (107 GB and 45 GB), and the small size uses the first 1,000,000 rows of each. The script fetches them with an HTTP range request (`curl -r 0-3072000007 URL` for Wikipedia, `curl -r 0-6144000007 URL` for Caselaw; the ranges are in the table). The bytes are kept exactly as the host serves them. The 8-byte header still holds the row count of the whole file, so a program that trusts the header reads past the end; use the row count in the table. Their SHA-256 is ours.

## The host checksum

The Wikipedia host sends an `MD5` for each whole file. For the three whole files of the small size (the query file and the two answer files) it equals the MD5 of our copy. The prefix cannot be checked against it, because the host's MD5 covers the whole blob. The Caselaw host publishes no checksum, so for those files the SHA-256 in the manifest is the only record; a mismatch tells you that your copy differs from ours, not which of the two is right. The check for one file:

```bash
curl -sI https://comp21storage.z5.web.core.windows.net/wiki-cohere-35M/wikipedia-100K | tr -d '\r' \
  | awk -F': ' 'tolower($1)=="content-md5"{print $2}' | base64 -d | od -An -tx1 | tr -d ' \n'; echo
md5sum mmdb-data/wiki-cohere-768/wikipedia-100K
```

## The files

Every file below is at `mmdb-data/<path>`.

<!-- datasets-table:begin (generated by experiments/tools/build_dataset_manifest.py, do not edit) -->

#### Cohere Wikipedia 22-12, 768 dimensions (vector lane)

- Size: small.
- Used for: vector lane, small size: the first 1,000,000 base rows, the 5,000 published queries and the published answers wikipedia-1M.
- How: download; the base file is a byte-range prefix of a 107 GB file.
- Licence: Embeddings: apache-2.0, read first-hand on the Internet Archive capture of 2025-09-05 of the card of Cohere/wikipedia-22-12-en-embeddings (the live card now answers 401 or 404); the big-ann host states no licence for its copy, so whether the big-ann files carry the same licence is the open question of tiervec#321; source text Wikipedia CC BY-SA 4.0 and GFDL.

| file | where | bytes | sha256 |
|---|---|---|---|
| `wiki-cohere-768/wikipedia_query.bin` | [URL](https://comp21storage.z5.web.core.windows.net/wiki-cohere-35M/wikipedia_query.bin) | 15,360,008 | `b695b4e50b09a3eecdbb678f0548eabcc5b3bcd9e9a618a0153db218ee5ceffe` |
| `wiki-cohere-768/wikipedia-100K` | [URL](https://comp21storage.z5.web.core.windows.net/wiki-cohere-35M/wikipedia-100K) | 4,000,008 | `0158500a59d955ec7caa088c126a949964020b2b60996593071861078493b357` |
| `wiki-cohere-768/wikipedia-1M` | [URL](https://comp21storage.z5.web.core.windows.net/wiki-cohere-35M/wikipedia-1M) | 4,000,008 | `ea7504ceffe18597f32ece7d4d93c2ad3e8b64e3ce656f317c1d938a261b04c1` |
| `wiki-cohere-768/wikipedia_base_prefix1M.bin` | [URL](https://comp21storage.z5.web.core.windows.net/wiki-cohere-35M/wikipedia_base.bin), bytes `0-3072000007` | 3,072,000,008 | `57b355849f913305452c8d93a6a271334eb9bd36fef622395bae9e4a8515b9c4` |

#### Caselaw single-vector set, 1,536 dimensions (vector lane)

- Size: small.
- Used for: vector lane, small size: the first 1,000,000 base rows, the 89,812 published queries and the published answers caselaw_gt_1M; lifecycle lane vectors.
- How: download; the base file is a byte-range prefix of a 45 GB file.
- Licence: Source text (COLD Cases) CC0 1.0; embeddings and auxiliary files CDLA-Permissive-2.0 per big-ann caselaw_dataset.md.

| file | where | bytes | sha256 |
|---|---|---|---|
| `caselaw-1536/caselaw_gt_100K.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_gt_100K.bin) | 71,849,608 | `28bd78533208020633226b0c9163e49a7e497fbc70c0d785103ed111a683b0d4` |
| `caselaw-1536/caselaw_gt_1M.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_gt_1M.bin) | 71,849,608 | `6a7003cb96aeacee420ab3a9e6e8e3f0286d513db0326e2a3c0c3b55a8752a85` |
| `caselaw-1536/caselaw_query_embeddings.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_query_embeddings.bin) | 551,804,936 | `ac539cfa062ddf84cd131feedfd00a966ddd406ef86a074e896bb241fdc77e13` |
| `caselaw-1536/caselaw_base_prefix1M.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_base_embeddings.bin), bytes `0-6144000007` | 6,144,000,008 | `4c6c4a758d9cde87a8c774d3122b293574b7d35048098ffd02618e02fbcc5ee7` |

#### TPC-H SF1 (table lanes)

- Size: small.
- Used for: table OLTP and table OLAP lanes.
- How: generated with the official TPC-H tools 3.0.1, which you download from tpc.org yourself (registration form); the data is never downloaded.
- Licence: TPC EULA v2.2: use allowed, results must be labelled not comparable to TPC Benchmark Results (clause 4c); do not re-host.
- The output of the official 3.0.1 dbgen at SF1 is byte for byte equal to that of dbgen 2.17.3, table by table (same SHA-256).

| file | where | bytes | sha256 |
|---|---|---|---|
| `tpch-sf1/TPC-H_Tools_v3.0.1.zip` | [tpc.org](https://www.tpc.org/tpch/) (form) | 25,241,947 | `97ccb34cd122d78c2e06e2419e50957f934256868b37c02d0b88aefd9d13a84a` |
| `tpch-sf1/region.tbl` | generated | 389 | `6022658d673924389b54dcb70fa8c3d6da1b0d7afa3c1c017bab62a019df404f` |
| `tpch-sf1/nation.tbl` | generated | 2,224 | `66f96949939fa8fdf1c4ffed1e5f6c2842fe11a14b51fdc6ed1e17460031e8c5` |
| `tpch-sf1/supplier.tbl` | generated | 1,409,184 | `9b99cf155974e6db8773970b40746bfccfa64fa078169574165f3e19e2158391` |
| `tpch-sf1/customer.tbl` | generated | 24,346,144 | `4483680548a965833877c911ed43e795f4d3543c7a3f7d1dba9ccb24ea5989d6` |
| `tpch-sf1/part.tbl` | generated | 24,135,125 | `f0e4ccdfb5f6d19428ce54f9c84b17037d20f00ac8d2b2272c8d43b18a0b4880` |
| `tpch-sf1/partsupp.tbl` | generated | 118,984,616 | `43c37f99918f06d4de6b99b05c0a28d5c46f71d66424cffcc595cb059a499254` |
| `tpch-sf1/orders.tbl` | generated | 171,952,161 | `8709061d7bbc81932356fdfc664f8d582252747c2d7e204ae6d3cde624586357` |
| `tpch-sf1/lineitem.tbl` | generated | 759,863,287 | `96d555e07a1ae8cf5196387d9edd9427f9af70c56fa5f4b18affee5555ddb184` |

Commands, run from the directory that holds `mmdb-data`:

```bash
cd mmdb-data/tpch-sf1 && unzip TPC-H_Tools_v3.0.1.zip && cd 'TPC-H V3.0.1/dbgen'
cp makefile.suite Makefile
make CC="gcc -std=gnu89 -fcommon" MACHINE=LINUX DATABASE=ORACLE WORKLOAD=TPCH
DSS_PATH=../.. ./dbgen -v -f -s 1
```

#### LDBC SNB SF1 (graph lanes)

- Size: small.
- Used for: graph lanes, small size: Interactive v1 SF1 data and updates, the factor tables, BI parameters and the BI SF1 data.
- How: download.
- Licence: LDBC Data set license (2022/03/15): no use of the words LDBC benchmark for results; see licence/ldbc-data-set-license.txt; LDBC terms; ours.

| file | where | bytes | sha256 |
|---|---|---|---|
| `ldbc-snb-sf1/social_network-sf1-CsvCompositeMergeForeign-LongDateFormatter.tar.zst` | [URL](https://datasets.ldbcouncil.org/snb-interactive-v1/social_network-sf1-CsvCompositeMergeForeign-LongDateFormatter.tar.zst) | 211,535,038 | `0b2e240061e51098bc19e9d5ee535cc16d01da522c8aab3d6dfde6350cbe5bf6` |
| `ldbc-snb-sf1/interactive-updates-sf1.tar.zst` | [URL](https://repository.surf.nl/api/records/dv8ar-apd97/files/interactive-updates-sf1.tar.zst/content) | 27,430,788 | `00ccb42205908496871d123319b537daac2cb8c447251e00ea55c7fce6dc63c6` |
| `ldbc-snb-sf1/snb-sf1-factors.tar.zst` | [URL](https://repository.surf.nl/api/records/bxcrd-mv733/files/snb-sf1-factors.tar.zst/content) | 8,964,838 | `b30ffaea12cc9a4a86a048599de2249abc547d8c770ff4e8d50996de5dd7ce55` |
| `ldbc-snb-sf1/bi-parameters-sf1-to-sf30000.zip` | [URL](https://repository.surf.nl/api/records/jvcff-0fq32/files/bi-parameters-sf1-to-sf30000.zip/content) | 576,549 | `07c28bab6085886f95efc3f6b118d5bc3d976e84a13afc3ba69be6270045648d` |
| `ldbc-snb-sf1/bi-sf1-composite-merged-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/bi-sf1-composite-merged-fk.tar.zst) | 216,780,094 | `a72938e244e6aa9d99632fcd5065e50c669ecf4d00f60bd162b266df4a7aba13` |
| `ldbc-snb-sf1/bi-sf1-composite-projected-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/bi-sf1-composite-projected-fk.tar.zst) | 317,616,424 | `79c135ed3eb76369befd9952ffc8f53c3135aedd8438d86c61877410f51b300e` |
| `ldbc-snb-sf1/bi-composite-merged-fk-md5sums.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/bi-composite-merged-fk-md5sums.tar.zst) | 924,767 | `4324b55c4052881f310b47b0c815e5967d4fdaf21581c24b575678f1e6692acf` |
| `ldbc-snb-sf1/bi-composite-projected-fk-md5sums.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/bi-composite-projected-fk-md5sums.tar.zst) | 5,078,617 | `b6770dfaf7b9d5741997ff0705feaeffe10f1ee5702b4ef8e96ee977113b8c02` |
| `ldbc-snb-sf1/output-sf10-validation-umbra.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/output-sf10-validation-umbra.tar.zst) | 333,971 | `b491c73deb27c53cb8a98a57c06f3fa7d71a298f1b7a34c5a80d076f7bc93dd6` |
| `ldbc-snb-sf1/validation_params-interactive-v1.0.0-sf0.1-to-sf10.tar.zst` | [URL](https://datasets.ldbcouncil.org/interactive-v1/validation_params-interactive-v1.0.0-sf0.1-to-sf10.tar.zst) | 204,910,419 | `1fc17c19426c2ea04e4b2119b28a8813323b8d0b4f7a6731bb7b8445dd9cf707` |

#### LSQB SF1 (graph OLAP lane, subgraph matching)

- Size: small.
- Used for: graph OLAP lane, small size: the nine LSQB queries at SF1.
- How: download; the queries and the expected output are in the git repository ldbc/lsqb.
- Licence: Apache-2.0 (code); data: LDBC Data set license (SURF record 0g90h-rvh36 lists it); Apache-2.0; ours.
- Queries and expected output: https://github.com/ldbc/lsqb at commit 3e455f6255cb.

| file | where | bytes | sha256 |
|---|---|---|---|
| `lsqb-sf1/social-network-sf1-merged-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/lsqb/social-network-sf1-merged-fk.tar.zst) | 43,893,909 | `0d56264a388720addeb30cc6d5cd15f52c22505b87cc6cbff448ae4f30c2615d` |
| `lsqb-sf1/social-network-sf1-projected-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/lsqb/social-network-sf1-projected-fk.tar.zst) | 67,249,618 | `a92b8799c9b8077c62fd70aaf8e91f3d5c53cf1b36acd30dddd3fbaea63a9404` |

#### YCSB 0.17.0 (key-value lane)

- Size: small.
- Used for: key-value lane, small size: workloads A to F at 1,000,000 records.
- How: download the release; YCSB generates its records at run time, so there are no data files and no seed.
- Licence: Apache-2.0.

| file | where | bytes | sha256 |
|---|---|---|---|
| `ycsb-1m/0.17.0.tar.gz` | [URL](https://github.com/brianfrankcooper/YCSB/archive/refs/tags/0.17.0.tar.gz) | 444,445 | `5dd1a3d4dd7ac336eadccc83b097c811e142cfe1b23fc278f247054a1892c0e0` |
| `ycsb-1m/ycsb-0.17.0.tar.gz` | [URL](https://github.com/brianfrankcooper/YCSB/releases/download/0.17.0/ycsb-0.17.0.tar.gz) | 708,154,435 | `d80d8b67c4b1da9c7d9dc0d40cdd9a651f0c0f44e580aea00fb3f86cffb6f5cc` |

#### TSBS devops, 100 hosts (time series lane)

- Size: small.
- Used for: time series lane, small size: three days at a 10 second interval, 23,328,000 points.
- How: generated with timescale/tsbs commit 8323e59c74027b108f4ad5ec5d3e498b0101a02e (the repository has no tags); built with go 1.23.4.
- Licence: MIT (TSBS code); the generated data is synthetic.
- tsbs_generate_queries failed for three of the 45 combinations of query type and format (cratedb: cpu-max-all-1, cpu-max-all-8, high-cpu-all), so 42 query files exist.

| file | where | bytes | sha256 |
|---|---|---|---|
| `tsbs-devops-s100/data/devops_influx_s100.lp` | generated | 10,008,959,124 | `f76990c7f0acc0a71d5966acbe91f9e5fa56531a3e2d474c86dcb6183ba9f6d4` |
| 42 `queries` files, one hash each in `datasets/small.sha256` | generated | 24,376,482 | see the manifest |

Commands, run from the directory that holds `mmdb-data`:

```bash
cd mmdb-data && git clone https://github.com/timescale/tsbs.git && cd tsbs && git checkout 8323e59c74027b108f4ad5ec5d3e498b0101a02e
go build ./cmd/tsbs_generate_data && go build ./cmd/tsbs_generate_queries
mkdir -p ../tsbs-devops-s100/data && ./tsbs_generate_data --use-case=devops --seed=123 --scale=100 --timestamp-start=2026-01-01T00:00:00Z --timestamp-end=2026-01-04T00:00:00Z --log-interval=10s --format=influx > ../tsbs-devops-s100/data/devops_influx_s100.lp
```

#### TSBS devops, 1,000 hosts (time series lane, large size)

- Size: large.
- Used for: time series lane, large size: three days at a 10 second interval for 1,000 hosts, 233,280,000 points (ten times the small size).
- How: generated with timescale/tsbs commit 8323e59c74027b108f4ad5ec5d3e498b0101a02e, the same build as `tsbs-devops-s100` (go 1.23.4); only `--scale` changes. The data file is 100.4 GB: it is generated as a stream, hashed and never stored, as the weekly job does (7 minutes 48 seconds on a runner); to use it, pipe it into the loader of each engine.
- Licence: MIT (TSBS code); the generated data is synthetic.
- chosen on 2026-12-07 (open point 6 of docs/next-design.md): 1,000 hosts, bounded by memory like every large size; same seed (123), period and interval as the small size, so the query shapes are those of the small size at ten times the series. The same three cratedb query types fail as at 100 hosts, so 42 query files exist.

| file | where | bytes | sha256 |
|---|---|---|---|
| `tsbs-devops-s1000/data/devops_influx_s1000.lp` | generated | 100,401,559,280 | `3c5dc119380f39172ae39f3565d2bdffb68cc771e16be1d6f7bcaadd008de392` |
| 42 `queries` files, one hash each in `datasets/large.sha256` | generated | 24,486,567 | see the manifest |

Commands, run from the directory that holds `mmdb-data`:

```bash
cd mmdb-data && git clone https://github.com/timescale/tsbs.git && cd tsbs && git checkout 8323e59c74027b108f4ad5ec5d3e498b0101a02e
go build ./cmd/tsbs_generate_data && go build ./cmd/tsbs_generate_queries
mkdir -p ../tsbs-devops-s1000/data && ./tsbs_generate_data --use-case=devops --seed=123 --scale=1000 --timestamp-start=2026-01-01T00:00:00Z --timestamp-end=2026-01-04T00:00:00Z --log-interval=10s --format=influx > ../tsbs-devops-s1000/data/devops_influx_s1000.lp
```

#### OpenAlex works, seeded subset, small size (document lanes)

- Size: small.
- Used for: document lanes, small size: 1,000,000 works (100,000 per file) and the id lists of both sizes.
- How: download from the public Hugging Face dataset humemai/mmdbbench-openalex (not private, not gated); small is the 1,000,000 works of the pool with the lowest rank, records byte for byte as OpenAlex published them, and a subset of large.
- Licence: CC0 1.0 (OpenAlex data; the Hugging Face dataset card says cc0-1.0).
- Queries and expected output: https://huggingface.co/datasets/humemai/mmdbbench-openalex (the sampling rule, seed mmdbbench-next-openalex-2026-10-14, is on its dataset card and in research/studies/openalex-small-20261204).
- Pinned revision: `6df778dc7bc7f51ac6ee7fcc367635360aa2ea56`.
- the whole Hugging Face dataset is pinned by datasets/hf-openalex.json (hash of SHA256SUMS, the Hub's own hash of all 1,912 files, folder counts, works and JSON bytes); `experiments/tools/check_openalex_published.py` measures the published files: bytes per work and the 20 matching works per binding.

| file | where | bytes | sha256 |
|---|---|---|---|
| `openalex-works/small/works_small_0000.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0000.jsonl.gz) | 96,358,332 | `8babc31f8bc73c9a911ef06cb91aaa1e337ddfa77ad17ec34923d4d943bf8d38` |
| `openalex-works/small/works_small_0001.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0001.jsonl.gz) | 71,405,568 | `e24f5d235955281a9d1576c95d430485bf90fde6375dc89ca3db963983bf2990` |
| `openalex-works/small/works_small_0002.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0002.jsonl.gz) | 79,138,863 | `ad192c18ea59df50c96d6cda592347b154b044358f1aeb8d49d7a62832ddbe91` |
| `openalex-works/small/works_small_0003.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0003.jsonl.gz) | 134,427,554 | `f073914565af6c4a0150bf9e1ff39d1c4a496a69c3c74cdccb4a8d7f27f1dec2` |
| `openalex-works/small/works_small_0004.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0004.jsonl.gz) | 151,504,466 | `7dc087a83cef3807b50b7fb620bdf9b103cdfadeec1878eaaa1d1e4cbb677932` |
| `openalex-works/small/works_small_0005.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0005.jsonl.gz) | 195,471,452 | `48e401add850597cd598ad9a3a9ac109cf9aac48bb91e00271d8c2d23e7ad995` |
| `openalex-works/small/works_small_0006.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0006.jsonl.gz) | 209,489,899 | `db8019cf91c8326cb7cdda71eb38d85f4fa29d7a3bb40634d95ac20d0ea37d45` |
| `openalex-works/small/works_small_0007.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0007.jsonl.gz) | 156,255,905 | `ce8162003135238a852b503ffc0840d3230da18e943b3cedb34531286dfe8eff` |
| `openalex-works/small/works_small_0008.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0008.jsonl.gz) | 192,058,033 | `84922cf8a8bd544b175e9d819b76da8eac13e1f2875f6ee375040db954357f4b` |
| `openalex-works/small/works_small_0009.jsonl.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/small/works_small_0009.jsonl.gz) | 221,791,266 | `99b3ac831fdc5024039987da3e499b9265db767e5f5a623d8ffba95e360f4f05` |
| `openalex-works/ids/ids_large.txt.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/ids/ids_large.txt.gz) | 15,245,873 | `33d693058edda3a228caec5b93cfabc24cadfead8732c5ab5cd0cb18bba4e678` |
| `openalex-works/ids/ids_small.txt.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/ids/ids_small.txt.gz) | 3,974,249 | `92a439ccf0d4fa0bc7f39a0250633657828d3c82b60053d48aa2b19c5cbc2ed3` |
| `openalex-works/ids/pool_ids.tsv.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/ids/pool_ids.tsv.gz) | 69,076,570 | `5e98d7a92ef0f14191d5b2ba67307ea7a81c0a9c64d1674d98eef4f43f917a38` |
| `openalex-works/ids/small_ids.tsv.gz` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/ids/small_ids.tsv.gz) | 15,930,661 | `a5c05e64f705796b2a552eaf6ff7d3e980831efb7bc30e8fa55e2e80ac37cda8` |
| `openalex-works/SHA256SUMS` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/SHA256SUMS) | 194,923 | `5fe8490f5eaa668815f1916b3520a2331afff12bd87ac7b65072a1fe6a618379` |

#### OpenAlex works, seeded subset, large size (document lanes)

- Size: large.
- Used for: document lanes, large size: 4,197,423 works in 1,898 files, one per OpenAlex snapshot part (named <updated_date>_part_<NNNN>.jsonl.gz).
- How: download from the same Hugging Face dataset; the large size is the whole pool, and small is a subset of it.
- Licence: CC0 1.0 (OpenAlex data; the Hugging Face dataset card says cc0-1.0).
- Queries and expected output: https://huggingface.co/datasets/humemai/mmdbbench-openalex.
- Pinned revision: `6df778dc7bc7f51ac6ee7fcc367635360aa2ea56`.

| file | where | bytes | sha256 |
|---|---|---|---|
| 1898 `large` files, one hash each in `datasets/large.sha256` | [URL](https://huggingface.co/datasets/humemai/mmdbbench-openalex/resolve/6df778dc7bc7f51ac6ee7fcc367635360aa2ea56/large)/ (one per file) | 6,207,486,322 | see the manifest |

#### BEIR NQ (text search lane, small, scored)

- Size: small.
- Used for: text search lane, small size: the published corpus (2,681,468 passages), the 3,452 test queries and the test qrels, no subset.
- How: download the zip from the BEIR host (TU Darmstadt) and check the md5 of the BEIR README and our SHA-256; the zip is used unmodified, the corpus is never cut.
- Licence: CC BY-SA 3.0 (as the BEIR paper reports it; the original owner is the Natural Questions dataset).
- Queries and expected output: https://github.com/beir-cellar/beir (README table of datasets, with the md5 of every zip).
- the members of the zip, their line counts and SHA-256 are pinned in the `members` of the file; `experiments/tools/check_beir.py` checks them, the test queries (3,452 and 7,405) and that every judged query and passage exists.

| file | where | bytes | sha256 |
|---|---|---|---|
| `beir-nq/nq.zip` | [URL](https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/nq.zip) | 498,307,926 | `2553bf7bfbab47b1436ca00a34bce57320e18e611fd00999a2a3a1b4714be752` |

#### BEIR HotpotQA (text search lane, large, scored)

- Size: large.
- Used for: text search lane, large size: the published corpus (5,233,329 passages), the queries and the qrels (the test split has 7,405 queries), no subset.
- How: download the zip from the BEIR host (TU Darmstadt) and check the md5 of the BEIR README and our SHA-256; the zip is used unmodified, the corpus is never cut.
- Licence: CC BY-SA 4.0 (as the BEIR paper reports it; the original owner is HotpotQA).
- Queries and expected output: https://github.com/beir-cellar/beir (README table of datasets, with the md5 of every zip).
- the members of the zip, their line counts and SHA-256 are pinned in the `members` of the file; `experiments/tools/check_beir.py` checks them, the test queries (3,452 and 7,405) and that every judged query and passage exists.

| file | where | bytes | sha256 |
|---|---|---|---|
| `beir-hotpotqa/hotpotqa.zip` | [URL](https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/hotpotqa.zip) | 654,025,350 | `c62459dbc91d31329584507b1fa564b3b1abcee58800967113054ee0f5a15c62` |

#### LDBC SNB SF10 (graph lanes)

- Size: large.
- Used for: graph lanes, large size: Interactive v1 SF10 data and updates, the factor tables and the BI SF10 data. The substitution parameters (bi-parameters-sf1-to-sf30000.zip), the BI MD5 lists and validation_params-interactive-v1.0.0-sf0.1-to-sf10 are the files of `ldbc-snb-sf1` and cover SF10 as well.
- How: download.
- Licence: LDBC Data set license (2022/03/15): no use of the words LDBC benchmark for results; see licence/ldbc-data-set-license.txt; LDBC terms; ours.
- pinned by file name and checksum, not by the scale-factor name; the MD5 of each file is the SURF record's where the host gives one (checked equal to our MD5) and ours otherwise.

| file | where | bytes | sha256 |
|---|---|---|---|
| `ldbc-snb-sf10/social_network-sf10-CsvCompositeMergeForeign-LongDateFormatter.tar.zst` | [URL](https://datasets.ldbcouncil.org/snb-interactive-v1/social_network-sf10-CsvCompositeMergeForeign-LongDateFormatter.tar.zst) | 2,332,154,858 | `628620958a769f24d33e8c31d2f83e6ecda7ba4ebe40ec6a023beed0470b862f` |
| `ldbc-snb-sf10/interactive-updates-sf10.tar.zst` | [URL](https://repository.surf.nl/api/records/dv8ar-apd97/files/interactive-updates-sf10.tar.zst/content) | 274,917,462 | `0e6e4db64f8f574405b3a63ce84859116959802dac36a580c0b3e30c169a616e` |
| `ldbc-snb-sf10/snb-sf10-factors.tar.zst` | [URL](https://repository.surf.nl/api/records/bxcrd-mv733/files/snb-sf10-factors.tar.zst/content) | 42,414,026 | `49456d2c4003b930d65ed723db422e60460cb0e71b44ce11f3503b019f161157` |
| `ldbc-snb-sf10/bi-sf10-composite-merged-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/bi-sf10-composite-merged-fk.tar.zst) | 2,217,411,313 | `47764a835e8485bbafca9531f5d52d49ea64878367ec241830e2385b1b6b4429` |
| `ldbc-snb-sf10/bi-sf10-composite-projected-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/bi-pre-audit/bi-sf10-composite-projected-fk.tar.zst) | 3,179,281,460 | `64c59d11e751001a0c750dad9e0b023155615403a295598f0fec46cd2a2fc776` |

#### LSQB SF10 (graph OLAP lane, subgraph matching)

- Size: large.
- Used for: graph OLAP lane, large size: the nine LSQB queries at SF10; the expected answers are in expected-output/expected-output.csv of ldbc/lsqb.
- How: download; the queries and the expected output are in the git repository ldbc/lsqb.
- Licence: Apache-2.0 (code); data: LDBC Data set license (SURF record 0g90h-rvh36 lists it); Apache-2.0; ours.
- Queries and expected output: https://github.com/ldbc/lsqb at commit 3e455f6255cb.
- `experiments/tools/check_lsqb.py` loads the merged-fk form into DuckDB, counts the rows of every table and compares the nine answers with expected-output.csv.

| file | where | bytes | sha256 |
|---|---|---|---|
| `lsqb-sf10/social-network-sf10-merged-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/lsqb/social-network-sf10-merged-fk.tar.zst) | 432,215,473 | `4f258746e0df49074edc6e79f41e6e2dbb3eef602714e2004c86b523553321bd` |
| `lsqb-sf10/social-network-sf10-projected-fk.tar.zst` | [URL](https://datasets.ldbcouncil.org/lsqb/social-network-sf10-projected-fk.tar.zst) | 638,144,703 | `7c63f024be0b0aa5fd890881347ccb10134e947deb6d48e5405ad0bcd0ea8a77` |

#### TPC-H SF10 from the official dbgen 3.0.1 (table lanes, large size)

- Size: large.
- Used for: table OLTP and table OLAP lanes, large size: the eight tables of scale factor 10 and the refresh data (RF1 inserts and RF2 deletes) of 150 update sets.
- How: generated with the official TPC-H tools 3.0.1, which you download from tpc.org yourself (registration form, single-use link, no re-hosting; the zip is pinned in `tpch-sf1`) and build as there; the data is never downloaded.
- Licence: TPC EULA v2.2: use allowed, results must be labelled not comparable to TPC Benchmark Results (clause 4c); do not re-host.
- generated on the laptop with a dbgen built from the pinned zip (default seed, one file per table, unmodified source, no patch); the row counts equal the specification at scale factor 10 (lineitem 59,986,052, orders 15,000,000, partsupp 8,000,000, part 2,000,000, customer 1,500,000, supplier 100,000), and region and nation equal the SF1 files byte for byte. The tpc.org kit cannot be fetched by a runner, so the weekly check does not regenerate these files: it reads the pin. Update sets (RF1 and RF2): `orders.tbl.uN` and `lineitem.tbl.uN` are the inserts and `delete.N` the deletes of set N, N from 1 to 150; the counts and the hash of the sorted listing are in `update_sets` below, per size..

| file | where | bytes | sha256 |
|---|---|---|---|
| `tpch-sf10-official/region.tbl` | generated | 389 | `6022658d673924389b54dcb70fa8c3d6da1b0d7afa3c1c017bab62a019df404f` |
| `tpch-sf10-official/nation.tbl` | generated | 2,224 | `66f96949939fa8fdf1c4ffed1e5f6c2842fe11a14b51fdc6ed1e17460031e8c5` |
| `tpch-sf10-official/supplier.tbl` | generated | 14,176,368 | `5de31112f00febc38aaa35581a7acf269b55f77b368c6ec3179fc138bf1fc996` |
| `tpch-sf10-official/customer.tbl` | generated | 244,847,642 | `d4ba00a59ddb3bdaabeb1bcf560a182f8874366c9db51cedc3bd5ec9d64d03bd` |
| `tpch-sf10-official/part.tbl` | generated | 243,336,157 | `0eba8e6d7787f4dda40916bc4e01871498f3a5c29b9711c00c13bf2231ba2904` |
| `tpch-sf10-official/partsupp.tbl` | generated | 1,204,850,769 | `0c66a4409078d92b2a1c1f66f5349468c32ce4016e4c2d198e1916552b361a60` |
| `tpch-sf10-official/orders.tbl` | generated | 1,749,195,031 | `f226ed1f69337bfd0dd2db00aa1c53d31ffb58dc03aa9386a80c7efcc24802c2` |
| `tpch-sf10-official/lineitem.tbl` | generated | 7,775,727,688 | `9a7b308b6ca31a88880421f5d1a8a540c6b9ff377d698b0401ed688534c7344d` |

Commands, run from the directory that holds `mmdb-data`:

```bash
cd 'TPC-H V3.0.1/dbgen' && cp makefile.suite Makefile && make CC="gcc -std=gnu89 -fcommon" MACHINE=LINUX DATABASE=ORACLE WORKLOAD=TPCH
mkdir -p ../../data ../../updates && DSS_PATH=../../data ./dbgen -v -f -s 10
DSS_PATH=../../updates ./dbgen -v -f -s 10 -U 150
```

#### TPC-H SF10, DuckDB dbgen STAND-IN (not the headline; the official files are `tpch-sf10-official`)

- Size: large.
- Used for: an optional second table source that a runner can regenerate (DuckDB 2.0.1); not the data of the table lanes, which use `tpch-sf10-official`.
- How: generated with `experiments/tools/check_tpch_standin.py` (DuckDB 2.0.1, `CALL dbgen(sf=10)`); it is NOT the output of the official TPC-H tools, which are behind a registration form (single-use link, no re-hosting) and could not be fetched here. Cell rows that use it must say stand-in.
- Licence: TPC EULA v2.2 applies to the TPC-H specification and results (clause 4c: not comparable to TPC Benchmark Results); DuckDB is MIT-licensed; the generated data is not re-hosted.
- at SF1 the stand-in has the official row counts for all eight tables but is byte for byte equal to the official 3.0.1 output for only 3 of 8 tables (region, nation, partsupp); supplier, customer, part, orders, lineitem differ (the bytes of every differing table, compared by `check_tpch_standin.py`). The SF10 row counts equal the specification (lineitem 59,986,052).

| file | where | bytes | sha256 |
|---|---|---|---|
| `tpch-sf10-standin/region.tbl` | generated | 389 | `6022658d673924389b54dcb70fa8c3d6da1b0d7afa3c1c017bab62a019df404f` |
| `tpch-sf10-standin/nation.tbl` | generated | 2,224 | `66f96949939fa8fdf1c4ffed1e5f6c2842fe11a14b51fdc6ed1e17460031e8c5` |
| `tpch-sf10-standin/supplier.tbl` | generated | 14,376,368 | `ae4bb569cfed423978265ce7992d956879c12379e6f89753a0e2385dc9bfec7b` |
| `tpch-sf10-standin/customer.tbl` | generated | 247,847,642 | `c5a9d526720acf100b4847c4099c80a4d5c8e3ccf193e1eac498f6dc10a517d6` |
| `tpch-sf10-standin/part.tbl` | generated | 251,336,157 | `91e2839e1bb1896f94cbf799e6bafa99202656658bbe4b9e08cf8a983c2bd1f6` |
| `tpch-sf10-standin/partsupp.tbl` | generated | 1,204,850,769 | `0c66a4409078d92b2a1c1f66f5349468c32ce4016e4c2d198e1916552b361a60` |
| `tpch-sf10-standin/orders.tbl` | generated | 1,779,195,031 | `498c5cc063a261f7bdc2021dab0974ec1fde7e7a2586381a1980a1fb41c1b5e5` |
| `tpch-sf10-standin/lineitem.tbl` | generated | 7,955,685,844 | `a34603689269a66ba99ebc3613dfaf32e2af7926a654acebef4a98b612c04cf6` |

#### TPC-C data, 10 warehouses (table lanes)

- Size: small.
- Used for: table OLTP lane, small size: the initial database of TPC-C 5.11.0 for 10 warehouses (about 5.1 million rows).
- How: generated by our own seeded generator `experiments/table_lanes/tpcc_data.py`, written from the TPC-C specification (Clause 4.3.3.1 population, 4.3.2 random rules); ours, not TPC-certified, not BenchBase; seed 20261207, load constant C_LOAD = 207, every timestamp 2026-01-01 00:00:00; `check` verifies the twelve consistency conditions of Clause 3.3.2.
- Licence: the TPC-C specification only; no TPC tool is used and nothing is downloaded; results on this data are not comparable to TPC Benchmark Results; the generated data is not re-hosted, the generator, the seed and the checksums are published.

| file | where | bytes | sha256 |
|---|---|---|---|
| `tpcc-small/item.tbl` | generated | 7,571,260 | `1bc5b72938147af4b167e7c1268204c6dcb578a5a215b364e590187323b3ce13` |
| `tpcc-small/warehouse.tbl` | generated | 901 | `13867325e5f70ca92dfe72f536597598faab67b0f3fe7a01da23a690b7b4d3d3` |
| `tpcc-small/district.tbl` | generated | 9,555 | `21908d92963c36934c037aed1ab8ce038f4c54a223b4aeb241f33d39844a4d09` |
| `tpcc-small/customer.tbl` | generated | 171,902,331 | `730a60acbaaf7301dd13be01c9d7cbe87dff199a7b4946761ba7ca8cc84077f5` |
| `tpcc-small/history.tbl` | generated | 17,407,858 | `e64cc846f0656f222b721219215f78e8b34786f30c88a05e0478dfa487ae19f9` |
| `tpcc-small/stock.tbl` | generated | 305,997,778 | `b9695b2d43278974bf8d7181e56087feae89a8de5ffbd95eddb7e010e8d6504a` |
| `tpcc-small/orders.tbl` | generated | 11,933,327 | `1968487fce161df285b0b637dca05f8d5873f1f88229fa8fc0c07d437e899b20` |
| `tpcc-small/new_order.tbl` | generated | 828,000 | `bc2c262c7cf4f80f37ed8f8033e60ddb16de1e20279f4472a4ee4f38eeb8b4ea` |
| `tpcc-small/order_line.tbl` | generated | 198,552,409 | `f2cc7661ddf9520335dfe66b5f6258717163a34391d5dc822ac4e1a3b509c2d6` |

#### TPC-C data, 100 warehouses (table lanes, large size)

- Size: large.
- Used for: table OLTP lane, large size: the initial database of TPC-C 5.11.0 for 100 warehouses (49,991,310 rows).
- How: generated by our own seeded generator `experiments/table_lanes/tpcc_data.py`, written from the TPC-C specification (Clause 4.3.3.1 population, 4.3.2 random rules); ours, not TPC-certified, not BenchBase; seed 20261207, load constant C_LOAD = 207, every timestamp 2026-01-01 00:00:00; `check` verifies the twelve consistency conditions of Clause 3.3.2.
- Licence: the TPC-C specification only; no TPC tool is used and nothing is downloaded; results on this data are not comparable to TPC Benchmark Results; the generated data is not re-hosted, the generator, the seed and the checksums are published.
- generated on the laptop in 15 minutes 46 seconds on one core and checked there (the twelve consistency conditions of Clause 3.3.2, `tpcc_data.py check --warehouses 100`, 3 minutes 14 seconds); the weekly job `tpcc` regenerates it on a runner and compares every file (about 9 minutes) and runs the conditions.

| file | where | bytes | sha256 |
|---|---|---|---|
| `tpcc-large/item.tbl` | generated | 7,571,260 | `1bc5b72938147af4b167e7c1268204c6dcb578a5a215b364e590187323b3ce13` |
| `tpcc-large/warehouse.tbl` | generated | 9,018 | `8b2df4ad6f46fa8ef0bd3ff55589d822dbc78e493c7b88fe9053ba93df4574f4` |
| `tpcc-large/district.tbl` | generated | 96,235 | `bb23d814cea3258648579cb851fe068090b92c98de6ea5ff617dd7d4ad642ece` |
| `tpcc-large/customer.tbl` | generated | 1,721,128,108 | `500153312b5e9c5e1ce36c6d989a0f800d83fe9fecd4eaef7e35d84adfc0083a` |
| `tpcc-large/history.tbl` | generated | 179,013,150 | `62fd861079d1b1c03365dd0f6bc68c1c15b50f2e5b21585935f9d07bc2c65a72` |
| `tpcc-large/stock.tbl` | generated | 3,068,223,067 | `4c720ccb81f677a3e9d9063569fdac87b528b92fe35ff65392e206284298cec3` |
| `tpcc-large/orders.tbl` | generated | 121,790,737 | `9d824f4265cb4a20904e7ba80e008abe8e5348a57f59bf1f3acb1758f86b4251` |
| `tpcc-large/new_order.tbl` | generated | 9,018,000 | `ffb13075c211724e59fc4bf1bf1b31689e62bee926b3deda81e36f559da5086d` |
| `tpcc-large/order_line.tbl` | generated | 2,033,819,013 | `d5843fd1f805e031ba11106a2a7960c516d39cb4a413a33d345979d09744a0d4` |

#### Caselaw auxiliary files: attributes, filters, filtered answers (vector and lifecycle lanes)

- Size: large.
- Used for: vector lane filtered arms and lifecycle lane: the metadata of the 7,414,023 base vectors (case id, date, court), the query filters and the published filtered answers, and the low/medium/high match-rate sets.
- How: download from the Big-ANN host (the host sends no checksum; the SHA-256 and MD5 are ours).
- Licence: Source text (COLD Cases) CC0 1.0; embeddings and auxiliary files CDLA-Permissive-2.0 per big-ann caselaw_dataset.md.

| file | where | bytes | sha256 |
|---|---|---|---|
| `caselaw-aux/caselaw_base_metadata.jsonl` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_base_metadata.jsonl) | 1,301,991,216 | `8d5972e2afb6667c6a0c9fd5666dcc9d3a94ca21674e2bf2d6fdbcbdf1b8a866` |
| `caselaw-aux/caselaw_query_metadata.jsonl` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_query_metadata.jsonl) | 15,595,530 | `a04e37f272ed56663ff4dc63eccdf261990db09eeacfd3e86dc970a6f69a15e9` |
| `caselaw-aux/caselaw_query_filters.jsonl` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_query_filters.jsonl) | 11,849,200 | `8b0cf2d50d55b79fe4d2f33d5c4e39a9884ad1995c84a1fdc05a06ed1aa37b7a` |
| `caselaw-aux/caselaw_gt_filtered.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_gt_filtered.bin) | 36,162,440 | `99983f291114fe8581371b6d8ad0bfdfa357f04056dc5c1554c4111ac7bf25e8` |
| `caselaw-aux/caselaw_gt_filtered_1M.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_gt_filtered_1M.bin) | 35,569,584 | `af190e2e61604e7253ea7dd92f60c0f861bd3832d976a609abe286ee0cd04d21` |
| `caselaw-aux/caselaw_gt_filtered_100K.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/caselaw_gt_filtered_100K.bin) | 31,435,280 | `f2e1e26db7ffe07ea6be1fc04e37f6ab443ec8364a51fc6869a4f0a5fc338263` |
| `caselaw-aux/low/query.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/low/query.bin) | 61,440,008 | `b307e8c9a1864bdf6177f9c05a40fbb335a5d903841b351d3daca4863dea62fc` |
| `caselaw-aux/low/GT.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/low/GT.bin) | 4,040,008 | `9113ce6f69e8f660997f5bfe439c164d23d8e84c7d00e01316332e553aa8a21a` |
| `caselaw-aux/low/query_filters.jsonl` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/low/query_filters.jsonl) | 1,389,711 | `384d4c8c73b89849a644af26e1a70b8059886be2f1479a2ec0878ebb52f66167` |
| `caselaw-aux/medium/query.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/medium/query.bin) | 61,440,008 | `517bd271ddcc4fb7d20ab47d933d1cedeb0789f1ca9860a4117531595443aaae` |
| `caselaw-aux/medium/GT.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/medium/GT.bin) | 4,040,008 | `8dc03cb9539ef0d41d3bf1a675af7b223465f493aa546961c445640815189aa0` |
| `caselaw-aux/medium/query_filters.jsonl` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/medium/query_filters.jsonl) | 1,161,827 | `04d679fb480122f12e5f9a184c8916a2eb186c218b87abe1de759e5b0414fec2` |
| `caselaw-aux/high/query.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/high/query.bin) | 61,440,008 | `6b979c4ad2dc45eb7fd5e0046264b23e1d661dcc8ac4245761941cc88282bb34` |
| `caselaw-aux/high/GT.bin` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/high/GT.bin) | 4,040,008 | `2b472fbe0f91b5e43ffcbf2fcc51097d082cdc37d60db8d6d712134184461c59` |
| `caselaw-aux/high/query_filters.jsonl` | [URL](https://comp21storage.z5.web.core.windows.net/caselaw/single_vector/high/query_filters.jsonl) | 826,984 | `222a4589978ad0a2054a5f455e176070fea9c305407aebcc227d8676290f84df` |

#### CourtListener citation map, 2026-09-30 (cross-model lane edges)

- Size: large.
- Used for: cross-model lane: the edges of the Caselaw graph (joined to Caselaw cases through the COLD opinion ids).
- How: download from the CourtListener bulk-data bucket.
- Licence: CourtListener bulk data: free of known copyright restrictions (CC Public Domain Mark), as the bucket README states.

| file | where | bytes | sha256 |
|---|---|---|---|
| `courtlistener/citation-map-2026-09-30.csv.bz2` | [URL](https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/bulk-data/citation-map-2026-09-30.csv.bz2) | 533,110,848 | `a992c9272fc9b5b8629189e78a6106e1d20d76c2cbfde4c30dbd610b2fc8deab` |
| `courtlistener/schema-2026-09-30.sql` | [URL](https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/bulk-data/schema-2026-09-30.sql) | 555,339 | `c43db7879ecb64a79089db5a12467c4f218b195064e787b943878be947aa061f` |

#### COLD Cases (harvard-lil/cold-cases), the case and opinion ids for the Caselaw join

- Size: large.
- Used for: cross-model lane: `id` is the Caselaw case id and `opinions[].opinion_id` the id the CourtListener citation map uses; read as two columns by range request, the 32 parts need not be downloaded in full.
- How: download from Hugging Face at the pinned revision; the weekly workflow checks the URLs and sizes only (the SHA-256 is the Hub's LFS object id, 32 GB are not read).
- Licence: CC0 1.0 (COLD Cases).
- Pinned revision: `5d8d0d8457ef63b6463af9737da21d3badd924ad`.

| file | where | bytes | sha256 |
|---|---|---|---|
| `cold-cases/part-00000-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00000-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,125,488,657 | `88eb6cd6e2803e153da19cbc40a498ee8e30c7adca24c7e2e75b5ffc747deb37` |
| `cold-cases/part-00001-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00001-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,125,803,952 | `0f0fff84d185d59933aaf23cb663fe7e7463d2d853d0a54a769e5f50091eb8a2` |
| `cold-cases/part-00002-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00002-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,129,606,303 | `d5d8302cd93a4aed0550806671bacfb1f848111db9a519d84695558e3b401c52` |
| `cold-cases/part-00003-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00003-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,130,548,311 | `df31d5a5deed0a505662245eb325c9b15c4f8d39afb840decd1a0bf19c65f153` |
| `cold-cases/part-00004-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00004-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,132,097,632 | `32cf20293f04b3aef906a019850630841e0256a2d2038e216bfee4c538881ee9` |
| `cold-cases/part-00005-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00005-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,124,458,585 | `f131b0ea7fcbf02507ab22bbf141daffb9b80eab3958505284b3fd953028c604` |
| `cold-cases/part-00006-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00006-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,119,835,193 | `4123bd9f5612d47825f03eebf354ae292eee4be65ffb012a9d971c4cd6e4f631` |
| `cold-cases/part-00007-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00007-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 1,121,832,985 | `c2bb4ac1773d33696372178242e4dd93f860afc68706d868fbdd0b2373026e36` |
| `cold-cases/part-00008-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00008-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 964,775,595 | `9021100126f2efac8c6ad3d771763040548870f5b94a396f314a09345bd45d33` |
| `cold-cases/part-00009-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00009-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 967,790,636 | `13514a3923d668e21d1446e4f517ab1b7384edb45c45f95aa863513e63e44f84` |
| `cold-cases/part-00010-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00010-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 963,419,315 | `eb6fc18bb1d64418a029df1ea66b427f3875024750dae6f5862bcb69755f8f6d` |
| `cold-cases/part-00011-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00011-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 967,554,406 | `4a8f7bf2e889df1e524725301c64cb33eb9f837bba659d3832295b5ae080c922` |
| `cold-cases/part-00012-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00012-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 969,101,221 | `6820236cdf6a23ca8ceef1082eb811a7f076341ce723ba3cef6780d553ec67d8` |
| `cold-cases/part-00013-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00013-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 961,862,406 | `b49583697115bf6ebd10fcea88ac1d89c183fc118bf08424aa20cd2577805fa1` |
| `cold-cases/part-00014-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00014-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 963,408,328 | `b66a85107702281f13e6af4521475951fe8dd33a87d5137d8d0f7f370bdc7e8b` |
| `cold-cases/part-00015-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00015-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 963,438,980 | `c033c43b6a73674778c340d82c7825168bc7675c45af32d188b4482db691a1bf` |
| `cold-cases/part-00016-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00016-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 970,799,419 | `a6f03856513d687313751e70815d52f0025fe4422931bafd8f491c514c90c339` |
| `cold-cases/part-00017-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00017-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 963,164,258 | `4ea9c2070410a01e439ec1cbc144638b8fb8a6ed13d8b40e6d167daf09825838` |
| `cold-cases/part-00018-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00018-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 964,507,358 | `f8f5c6ae0532df3c9ac01e8b7394978c0e417f8e5fbc536fef29a9948769c050` |
| `cold-cases/part-00019-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00019-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 970,806,881 | `ee647dc28a7b8ecaff8ddac10f71b5e7b2777b09283a5120347e84b0fb23b508` |
| `cold-cases/part-00020-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00020-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 963,380,629 | `aa9265cb12936937119bfcd898a675a63a6c2da8f2b644d7810a8439e9b11362` |
| `cold-cases/part-00021-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00021-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 968,184,753 | `84556bbc5ce08869f0f0cc3ece58451a5ee0f1e9f19886b514f1b26a246ba4db` |
| `cold-cases/part-00022-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00022-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 966,601,054 | `4b21cf6be48dfcdea4ad8caa3c2751be67ee77dbb39462e918d441ab2c35bbb2` |
| `cold-cases/part-00023-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00023-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 962,926,423 | `e5567928e983c57ac7b4a171355be92b742889f7ecabd7f82144410001e66873` |
| `cold-cases/part-00024-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00024-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 970,549,065 | `1be4d08b811030746d0854215cff3cb1fd25b643e05d2848f7ec7efb99acf2b7` |
| `cold-cases/part-00025-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00025-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 967,149,962 | `62dad2d39530a2d99d7781b144dc52d0d2b193aced4c7ab9912fe770e6fae7ac` |
| `cold-cases/part-00026-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00026-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 969,452,866 | `8f2c6d29ae1329e3c45971ff9124e81809e7b24e76a5790f630eac4d7f34688f` |
| `cold-cases/part-00027-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00027-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 970,688,477 | `b2f1cc31c7deb8199636fb2a8b69777370a26109938615bbe3f9fec75e5493ca` |
| `cold-cases/part-00028-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00028-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 967,240,627 | `d85eae7998fc60aaea4a3f6c9cd277444fa0564541cfa29a15043e3233e9f853` |
| `cold-cases/part-00029-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00029-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 965,958,212 | `eb467f938fb28059bee13d4f20601ef6350575a087f221e5640d70e6eeb6485f` |
| `cold-cases/part-00030-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00030-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 959,035,282 | `f69470bb88733f2ecfafe0c7a3f4b14eb5bc828155c339310d04c9765bdb5070` |
| `cold-cases/part-00031-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet` | [URL](https://huggingface.co/datasets/harvard-lil/cold-cases/resolve/5d8d0d8457ef63b6463af9737da21d3badd924ad/part-00031-bd7b5d85-e1bd-440b-8817-95ec234884f3-c000.gz.parquet) | 973,498,950 | `5cd301cffc4783ee7ebd446d92482c90fcb28d94b9a85f8d5b33c60982434e30` |

#### Caselaw cases joined to the CourtListener citation map (cross-model lane graph)

- Size: large.
- Used for: cross-model lane: nodes are the Caselaw cases in the vector lane's order (the first 1,000,000 are the small size, the first 3,000,000 the large size), edges are the citation-map edges with both ends in the prefix; decided on 2026-12-07 (open point 18 of docs/next-design.md).
- How: a derived set, built by `experiments/tools/build_caselaw_join.py` from `caselaw-aux` (case ids in base order), `cold-cases` (case id to opinion ids) and `courtlistener` (the citation map); each edge file is little-endian uint32 pairs (citing row, cited row) sorted by citing row then cited row; the weekly job `join` of Verify Datasets rebuilds the files on a runner (about 5 minutes) and compares them with this entry.
- Licence: CC0 1.0 (COLD Cases text), CDLA-Permissive-2.0 (Caselaw embeddings), CourtListener bulk data free of known copyright restrictions (CC Public Domain Mark).
- Of the 7,414,023 Caselaw rows, 7,405,493 (99.9%) have an opinion id through the COLD cases (9,033,784 COLD opinion rows, 7,691,561 of them in the Caselaw set); no opinion id is shared by two cases and there are no duplicate case ids. The citation map has 78,404,647 edges; 22,594,560 have both ends in the Caselaw set, and 22,214,919 remain as unique case-to-case edges once 49,818 self loops and repeated pairs are removed. Prefixes (prefix, case-to-case edges, nodes with an edge, nodes with an outgoing edge, median out-degree of those): first 1,000,000: 406,285, 36.2%, 25.8%, 1; first 3,000,000: 3,644,433, 54.1%, 44.8%, 2; first 7,414,023: 22,214,919, 64.5%, 57.5%, 4. The first measurement (2026-12-04, a probe script) and the rebuild by this script agree on every count..

| file | where | bytes | sha256 |
|---|---|---|---|
| `caselaw-courtlistener-join/edges_1000000.u32` | generated | 3,250,280 | `659b2cd183d522744efc79580a4430de53feeb4a3e25413a73f05c49eef431e7` |
| `caselaw-courtlistener-join/edges_3000000.u32` | generated | 29,155,464 | `ca61bb50883ff2715b116d737d4843dbe7558046934ecf91b4384dab15b56b9c` |
| `caselaw-courtlistener-join/edges_7414023.u32` | generated | 177,719,352 | `c5c5386aabd7f3188770c77a90d4bc4fd0db33392fecb8b451cb94aaa28d1908` |

The files of the small size listed above add up to 25.71 GB (25,707,621,799 bytes), the TPC-H kit zip excluded.

#### Vector files: counts, dimensions and the host checksum

The first number is the rows in the file, the second the columns: dimensions for vectors, k for answer files (queries x k). A prefix file keeps the 8-byte header of the whole file, so its header says more rows than the file holds.

| file | rows x columns | header says | the host sends an MD5 | MD5 equals ours |
|---|---|---|---|---|
| `wiki-cohere-768/wikipedia_query.bin` | 5,000 x 768 | the same | yes | yes |
| `wiki-cohere-768/wikipedia-100K` | 5,000 x 100 | the same | yes | yes |
| `wiki-cohere-768/wikipedia-1M` | 5,000 x 100 | the same | yes | yes |
| `wiki-cohere-768/wikipedia_base_prefix1M.bin` | 1,000,000 x 768 | 35,000,000 | yes | not checkable: the MD5 is of the whole file |
| `caselaw-1536/caselaw_gt_100K.bin` | 89,812 x 100 | the same | no | no host checksum |
| `caselaw-1536/caselaw_gt_1M.bin` | 89,812 x 100 | the same | no | no host checksum |
| `caselaw-1536/caselaw_query_embeddings.bin` | 89,812 x 1536 | the same | no | no host checksum |
| `caselaw-1536/caselaw_base_prefix1M.bin` | 1,000,000 x 1536 | 7,414,023 | no | not checkable: the MD5 is of the whole file |


#### What the full read of 2026-12-02 found

Every query and base vector file was read completely. A row is non-finite when it holds a NaN or an infinity, and zero when all its values are zero. For answer files, the stored scores of 300 queries were recomputed from the base vectors (the largest absolute difference is shown), the ids are all below the base size, the scores are finite and sorted, and no row repeats an id.

| file | rows read | non-finite rows | zero rows | norm, smallest to largest |
|---|---|---|---|---|
| `wiki-cohere-768/wikipedia_query.bin` | 5,000 | 0 | 0 | 0.7360206 to 0.9525173 |
| `wiki-cohere-768/wikipedia_base_prefix1M.bin` | 1,000,000 | 0 | 0 | 12.2581875 to 17.4741759 |
| `caselaw-1536/caselaw_query_embeddings.bin` | 89,812 | 0 | 0 | 0.9999999 to 1.0000001 |
| `caselaw-1536/caselaw_base_prefix1M.bin` | 1,000,000 | 0 | 0 | 0.9999999 to 1.0000001 |

| answer file | queries recomputed | largest score difference | rows with a repeated id |
|---|---|---|---|
| `wiki-cohere-768/wikipedia-100K` | 300 | 1.47e-05 | 0 |
| `wiki-cohere-768/wikipedia-1M` | 300 | 1.73e-05 | 0 |
| `caselaw-1536/caselaw_gt_100K.bin` | 300 | 9.78e-08 | 0 |
| `caselaw-1536/caselaw_gt_1M.bin` | 300 | 8.66e-08 | 0 |

#### Not in the manifest yet

- **SIFT1M and Deep (96 dimensions), the classic vector rows**: sources are the ann-benchmarks files; not in the manifest yet.
- **Cohere Wikipedia text (text search lane, unscored)**: the text of Cohere/wikipedia-22-12 and Cohere/wikipedia-22-12-en-embeddings is not downloadable (HTTP 401 anonymously, 404 when logged in; checked 2026-12-04 and 2026-12-08), so the lane uses the first 1,000,000 passages of the en configuration of CohereLabs/wikipedia-2023-11-embed-multilingual-v3 (shards en/0000.parquet to en/0009.parquet, LFS sha256 checked against the Hub), written as corpus.jsonl by experiments/text_search_lane/cohere_corpus.py (sha256 8f5c4905139c599bdd3f60c491f9cede90aa5d852dc9902f6758f0bdae33bd38, 459,663,711 bytes, 1,000,000 distinct ids); it is not aligned with the vector lane rows.

<!-- datasets-table:end -->

## Document lanes: harness and smoke

The harness of document OLTP and document OLAP (D01 to D13 of [The next design](next-design.md)) is `experiments/document_lanes`, and its rules are fixed in `experiments/document_lanes/PREREG-document-lanes.md` before any timed run. It runs the solo pass and the two-slot parallel pass of the table lanes (the same driver, schedule and verdict code, with the lane names changed), so a cell ends with a solo figure, an anchor figure, a parallel figure and a verdict. It runs SQLite, DuckDB and PostgreSQL on JSON columns, ArcadeDB on its document type, ArangoDB (a container, pinned by digest, queried in AQL and through its document API) on a collection of documents, SurrealDB (a container, pinned by digest) on a schemaless table in SurrealQL, MongoDB on a collection (a pinned container, loaded with `mongoimport`), Elasticsearch on a mapped index (a pinned container, loaded with the bulk API), and CrateDB on a table with an object column (a pinned container, loaded with bulk arguments over its HTTP endpoint). Every write cell runs in the class `bounded` (SQLite `synchronous=NORMAL`, PostgreSQL `synchronous_commit=off`, ArcadeDB `txWalFlush=0`, ArangoDB `waitForSync=false`, SurrealDB RocksDB `sync=1s`, MongoDB write concern `{w: 1, j: false}`, Elasticsearch `index.translog.durability=async` with `sync_interval=1s`, CrateDB `translog.durability=ASYNC` with `sync_interval=1s`, each read back onto the row with its loss window), and D02 also runs once at `strict` as the check cell, solo and never in the parallel pass; DuckDB has no relaxed setting, so its rows carry the flag `stricter` and it has no check cell. The other engines of the roster have stub classes: their cells are rows that say `not run` and why. The adapter smoke has a job for the ArcadeDB class (`document / arcadedb_embedded`: Java 21 and `arcadedb-jvm==26.11.1`, the forms of the pinned release on tiny stand-in data, no timing); a form the pinned release cannot run ends `rewrite` with the form named or `cannot express`.

Run the sampling kit's size step on the pool first: it reports the size of the records and the value space of every binding (the values per query that have at least 20 matching works, and the `(type, year)` pairs with a D07a predicate of 10 to 30 works) for the small and the large size, so you see that enough values exist before any engine loads the data. The data is the sampling kit's small size (the loaded works) and the next ranks of its pool (the insert set). Nothing is downloaded or re-hosted here. `make-inputs` links the small size, extracts the insert set and writes `inputs.json` with the SHA-256 of every file, and `check-data` stops on a difference.

```bash
DL=(uv run --no-project --with duckdb==2.0.1 --with arcadedb-jvm==26.11.1 --with 'psycopg[binary]==3.3.9' --with python-arango==8.3.8 --with 'surrealdb[embedded]==3.0.0' --with pymongo==4.20.2 --with elasticsearch==9.5.1 --with crate==2.4.0 python -I experiments/document_lanes/document_cli.py)
KIT=$HOME/bench-data/openalex-works ROOT=$HOME/bench-data/document_lanes-inputs W=$HOME/bench-data/document_lanes-study
"${DL[@]}" make-inputs --data-root $ROOT --small $KIT/small --pool $KIT/pool --ids $KIT/pool_ids.tsv.gz --k 1000000 --n-insert 12000
"${DL[@]}" check-data --data-root $ROOT --work $W
"${DL[@]}" prepare --data-root $ROOT --work $W                  # seeded parameters, the oracle's answers, the records of the touched keys
for b in sqlite duckdb postgresql arcadedb_embedded arangodb surrealdb mongodb elasticsearch cratedb; do
  "${DL[@]}" load --data-root $ROOT --work $W --backend $b
  "${DL[@]}" qualify --data-root $ROOT --work $W --backend $b          # untimed: the form of each cell, checked against the oracle
  "${DL[@]}" capabilities --data-root $ROOT --work $W --backend $b     # untimed: works or cannot, with the statement
done
"${DL[@]}" solo --data-root $ROOT --work $W --run-name YY.MM
"${DL[@]}" plan --data-root $ROOT --work $W --run-name YY.MM && "${DL[@]}" parallel --data-root $ROOT --work $W --run-name YY.MM && "${DL[@]}" analyze --data-root $ROOT --work $W --run-name YY.MM
```

`prepare` draws a read binding only from values that match at least 20 works (a D07a predicate matches 10 to 30 works), counts the works every binding matches apart from the draw, writes the counts into `params.json` as `match_counts`, and stops when one is outside its rule; the smoke profiles scale the floor to their small pools. `experiments/document_lanes/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny data root and prints one line per cell and engine from the rows it wrote (it is never a result of the study): `"${DL[@]}" smoke --work $HOME/build-scratch/document_lanes-smoke` uses synthetic works, and `--pool DIR --profile micro` takes a data root made from the kit's six-work smoke pool. `--parallel` also plans and runs the parallel pass.

## Time-series lane: harness and smoke

The harness of the time-series lane (the 15 TSBS `devops` query types and the load, section 3.8 of [The next design](next-design.md)) is `experiments/time_series_lane`, and its rules are fixed in `experiments/time_series_lane/PREREG-time-series-lane.md` before any timed run. It runs the solo pass and the two-slot parallel pass of the table lanes (the same driver, schedule, A/A control and verdict code, with the lane names changed), so a cell ends with a solo figure, an anchor figure, a parallel figure and a verdict. The load is one cell, `bulk-load`, by the engine's bulk path, in the class `bounded` with the engine's real setting read back onto the row, and once more at the small size in the class `strict` as the check cell (`bulk-load@strict`, solo, n=3, not in the parallel pass; an engine flagged `stricter` has only the first). It runs SQLite and DuckDB on plain tables as the reference adapters. The other engines of the roster have stub classes: their cells are rows that say `not run` and why.

`generate` calls the real `tsbs_generate_data` when it is on `PATH` (or named by `TSBS_GEN`) and records its command line and the pinned commit that you state with `--tsbs-commit`. When the binary is not there it writes a stand-in that has the same line protocol, measurements and point counts and different numbers. The stand-in is not the TSBS generator, is labelled in `inputs.json` and in every row, and is never data of a published figure. `shape-check` lists the differences between a real output and the stand-in's schema. The query bindings are drawn by our seeded program with the shape of each TSBS query, because the query generator of TSBS writes files that Python cannot read.

```bash
TS="uv run --no-project --with duckdb==2.0.1 python -I experiments/time_series_lane/time_series_cli.py"
ROOT=$HOME/bench-data/time_series_lane-inputs W=$HOME/bench-data/time_series_lane-study
$TS generate --data-root $ROOT --scale 100 --tsbs-commit <pinned commit>     # the real binary on PATH; add --standin for the stand-in
$TS check-data --data-root $ROOT --work $W --deep
$TS prepare --data-root $ROOT --work $W                  # seeded bindings, the oracle's answers
$TS print-queries --work $W --out $W/queries_sql.md      # the SQL text that is published beside the reference answers
for b in sqlite duckdb; do
  $TS load --data-root $ROOT --work $W --backend $b      # bulk load into a store for the read cells
  $TS qualify --data-root $ROOT --work $W --backend $b   # untimed: the form of each query, the bulk-loaded state equal to the manifest, the setting of each class read back and the sync calls per commit counted under strace
done
$TS solo --data-root $ROOT --work $W --run-name YY.MM
$TS plan --data-root $ROOT --work $W --run-name YY.MM && $TS parallel --data-root $ROOT --work $W --run-name YY.MM && $TS analyze --data-root $ROOT --work $W --run-name YY.MM
```

`experiments/time_series_lane/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny stand-in data root and prints one line per cell and engine from the rows it wrote (it is never a result of the study): `$TS smoke --work $HOME/build-scratch/time_series_lane-smoke`. `--parallel` also plans and runs the parallel pass.

## Graph lanes: harness and smoke

The harness of the graph lanes (graph OLTP and graph OLAP, section 3.5 of [The next design](next-design.md)) is `experiments/graph_lanes`, and its rules are fixed in `experiments/graph_lanes/PREREG-graph-lanes.md` before any timed run. It runs the solo pass and the two-slot parallel pass of the table lanes over nine cells (`G01` to `G09`, shapes of the suite queries of Interactive v1, BI and LSQB, written in `graph_cells.py`), and checks every answer against an oracle that `prepare` computes in Python from the data files (never from an engine). SQLite and DuckDB on plain tables and, in containers, Neo4j and Memgraph (one openCypher text over Bolt) are the engines it runs today; every other engine of the roster is a stub whose cells say `not run` until its adapter lands (humemai/mmdbbench#330). The registration also holds, per engine, the analytics option of the engine, its two arms and what each option needs (humemai/mmdbbench#272): `graph_cli.py options` prints it.

The loader of the pinned LDBC files is the next step of the lane. Until it is there the kit runs on a stand-in: `make-synth` writes a social graph of the same five tables from a seed, its `inputs.json` says `kind: standin`, and no row on it is a result.

```bash
GL="uv run --no-project --with duckdb==2.0.1 python -I experiments/graph_lanes/graph_cli.py"
ROOT=$HOME/bench-data/graph_lanes-inputs W=$HOME/bench-data/graph_lanes-study
$GL make-synth --data-root $ROOT --profile small          # the stand-in: five CSV files and inputs.json
$GL check-data --data-root $ROOT --work $W --profile small
$GL prepare --data-root $ROOT --work $W --profile small   # seeded bindings, the oracle's answers
$GL print-queries --out $W/queries_sql.md                 # the SQL text of the reference engines
$GL options                                               # the analytics options of the roster
for b in sqlite duckdb; do
  $GL load --data-root $ROOT --work $W --profile small --backend $b
  $GL qualify --data-root $ROOT --work $W --profile small --backend $b   # untimed: the form of each cell, its answer equal to the oracle's
done
$GL solo --data-root $ROOT --work $W --profile small --run-name YY.MM
```

`experiments/graph_lanes/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny stand-in data root and prints one line per cell and engine from the rows it wrote (never a result of the study): `$GL smoke --work $HOME/build-scratch/graph-smoke --backends sqlite,duckdb`. The adapter smoke of CI (`experiments/adapter_ci.py run --lane graph --backend sqlite,duckdb`) loads the stand-in through each engine and fails when any cell is not `answered`, `rewrite` or a declared `cannot express`.

## Key-value lane: harness and smoke

The harness of the key-value lane (YCSB 0.17.0 workloads A to F, section 3.9 of [The next design](next-design.md)) is `experiments/key_value_lane`, and its rules are fixed in `experiments/key_value_lane/PREREG-key-value-lane.md` before any timed run. It runs the solo pass and the two-slot parallel pass of the table lanes (the same driver, schedule and verdict code, with the lane name changed), so a cell ends with a solo figure, an anchor figure, a parallel figure and a verdict. A cell is a workload at a client count and, for the workloads that write, the class `bounded`; workload A at one client also runs once at `strict`, the check cell (solo, n=3, not in the parallel pass). It runs SQLite, DuckDB, HumemDB and PostgreSQL (a container) as one keyed table, MongoDB (a container) as one collection keyed by `_id`, SurrealDB (a container) as one table keyed by record id, ArangoDB (a container) as one collection keyed by `_key`, CrateDB (a container) as one keyed table, Redis as an adapter that is skipped when no server answers, and ArcadeDB (`arcadedb`, `arcadedb_jvm`, `arcadedb_server`) as a document type with a unique index on the key, each with the class set explicitly and read back onto the row; `sync-check` counts the sync calls of a class against its commits. Any engine of the roster without a class is a stub: its cells are rows that say `not run` and why.

YCSB 0.17.0 has no seed, so the harness generates the request stream of each workload once by the rules of the 0.17.0 sources, writes it as a trace file with a SHA-256, and every engine replays that file. The values follow the `dataintegrity=true` template of YCSB, and every read, scan and the final table are checked against it outside the clock. There are no data files to download. The client counts are a placeholder parameter until the registration freezes them.

```bash
KV="uv run --no-project --with duckdb==2.0.1 --with redis==8.2.0 --with humemdb==0.2.0 --with requests --with arcadedb==26.11.1.post4 python -I experiments/key_value_lane/key_value_cli.py"
ROOT=$HOME/bench-data/key_value_lane-inputs W=$HOME/bench-data/key_value_lane-study
$KV make-inputs --data-root $ROOT --profile small          # the six trace files and inputs.json
$KV check-data --data-root $ROOT --work $W
$KV prepare --data-root $ROOT --work $W                    # trace hashes, operation counts, the digest the loaded table must have
for b in sqlite duckdb redis; do
  $KV load --data-root $ROOT --work $W --backend $b                                              # the bulk path, the state the runs use
  $KV integrity --data-root $ROOT --work $W --backend $b        # untimed: every record against the template
  $KV qualify --data-root $ROOT --work $W --backend $b          # untimed: the form of each operation
  for d in bounded strict; do $KV sync-check --data-root $ROOT --work $W --backend $b --durability $d; done   # untimed: sync calls against commits (in-process engines)
done
$KV solo --data-root $ROOT --work $W --run-name YY.MM
$KV plan --data-root $ROOT --work $W --run-name YY.MM && $KV parallel --data-root $ROOT --work $W --run-name YY.MM && $KV analyze --data-root $ROOT --work $W --run-name YY.MM
```

`experiments/key_value_lane/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny data root and prints one line per cell and engine from the rows it wrote (it is never a result of the study): `$KV smoke --work $HOME/build-scratch/key_value_lane-smoke` uses the `smoke` profile, and `--parallel` also plans and runs the parallel pass.

## Lifecycle lane: harness and smoke

The harness of the lifecycle lane (ten growth steps of insert, update, delete, expire and maintain, clean restart, and `kill -9` with an acknowledgement-log oracle, section 3.11 of [The next design](next-design.md)) is `experiments/lifecycle_lane`, and its rules are fixed in `experiments/lifecycle_lane/PREREG-lifecycle-lane.md` before any timed run. The real Caselaw vectors of the shared manifest are not read by the harness yet: it runs on a seeded synthetic stand-in of the same shape, and every file and every row says `kind: standin`. An embedded engine runs in a worker process, and the kill is a SIGKILL of that worker from outside at seeded points inside five windows. The model derives the exact live set and versions at every operation number from the seeded schedule, the harness appends the operation number to a side file after the engine returned success, and after each restart the invariants INV1 to INV8 are checked and the run continues. A process kill cannot show the fsync difference between the classes, so a result reads `no loss in N kills`. It runs SQLite (records and attributes; the vector part is `does not apply` without sqlite-vec) and DuckDB when installed. SurrealDB embedded runs in the worker too (SurrealKV, class `SURREAL_SYNC_DATA`; maintenance and checkpoint are `cannot express`, as SurrealQL has no such statement). The other engines of the roster have stub classes: their cells are rows that say `not run` and why, with the class flags of 6.6.

```bash
LL="uv run --no-project --with numpy --with duckdb==2.0.1 python -I experiments/lifecycle_lane/lifecycle_cli.py"
ROOT=$HOME/bench-data/lifecycle_lane-inputs W=$HOME/bench-data/lifecycle_lane-study
$LL make-inputs --data-root $ROOT --profile small          # the growth and the kill schedule and inputs.json
$LL check-data --data-root $ROOT --work $W
$LL prepare --data-root $ROOT --work $W                    # schedule hashes, operation counts, the digest of the final model state
$LL engines                                               # the durability settings of 6.6 with the flags the harness derives
for b in sqlite duckdb; do for w in growth kill; do for d in $([ $w = kill ] && $LL kill-classes --backend $b || echo bounded); do
  $LL cell --data-root $ROOT --work $W --cell-json "{\"backend\": \"$b\", \"lane\": \"lifecycle\", \"scale\": \"small\", \"workload\": \"$w\", \"durability_class\": \"$d\"}"
done; done; done
$LL series --work $W                                      # per-step series and the measurements tables
$LL solo --data-root $ROOT --work $W --run-name YY.MM
$LL plan --data-root $ROOT --work $W --run-name YY.MM && $LL parallel --data-root $ROOT --work $W --run-name YY.MM && $LL analyze --data-root $ROOT --work $W --run-name YY.MM
```

`experiments/lifecycle_lane/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny stand-in data root, runs every cell once per engine at its classes (`bounded`, and `strict` for the kill workload of an engine with a strict setting), and prints the outcome table and the measurements tables from the rows it wrote (it is never a result of the study): `$LL smoke --work $HOME/build-scratch/lifecycle_lane-smoke`.

A served engine (PostgreSQL, Redis, MongoDB, SurrealDB, Neo4j, Memgraph, ArangoDB, CrateDB, ArcadeDB and Qdrant so far) is a container that the harness owns, with one bind-mounted data directory (`lifecycle_served.py`). The fault is `docker kill --signal KILL <container>`, as the design says in 3.11, followed by `docker start` of the same container (same data directory, flags, cpuset, memory cap and port) and a new worker that reconnects; the old worker, which holds a dead connection, is ended after the container is gone. The adapter smoke jobs `lifecycle / postgresql`, `lifecycle / redis`, `lifecycle / mongodb`, `lifecycle / surrealdb_embedded`, `lifecycle / surrealdb_served`, `lifecycle / neo4j`, `lifecycle / memgraph`, `lifecycle / arangodb`, `lifecycle / cratedb`, `lifecycle / arcadedb`, `lifecycle / qdrant`, `lifecycle / lancedb`, `lifecycle / chroma` and `lifecycle / ladybugdb` (an embedded engine with its own job: the `ladybug` package is installed, no container; `adapter_ci.py run --lane lifecycle --backend postgresql`, needs docker) run the smoke on the pinned image and fails on any cell that is not `answered`, on a failed invariant and on settings that do not read back as the class. Neo4j has no relaxed setting, so it is flagged `stricter than the class` and runs the `bounded` cells only; the forms of checkpoint, compaction and native check are probed on the pinned version when the class opens, and the job summary lists what each probe answered. CrateDB has no multi-statement transaction, so a write operation of its class is two statements (the record, then the ledger move) and the row says `no multi-statement transaction` and reports the torn count of its kills; the job `CrateDB Probes` (`experiments/lifecycle_lane/cratedb_probes.py`) shows `BEGIN`, a multi-row `INSERT` with a failing row and a `kill -9` between the two statements on the pinned image. Qdrant is the same in this respect (a write operation is two calls, the record and then the ledger upsert) and is a vector engine: its class stores the 16-dimension vector, keeps a payload index on the secondary attributes and answers the filtered top-10 of INV6; it has no relaxed setting (about one sync per upsert), so it is flagged `stricter than the class` and runs the `bounded` cells only, with `wal_config` and `flush_interval_sec` read back from the collection. The embedded engines (Chroma and LanceDB) are not served: they run in the worker process and the fault is SIGKILL of that worker, not `docker kill`. Chroma is an embedded engine with its own `chromadb==1.5.9` wheel (no container; its job installs it) and has no relaxed setting, so it is flagged `stricter than the class` and runs the `bounded` cells only; it has no multi-statement transaction across collections, so its write operation is two calls and the row says `no multi-statement transaction` and reports the torn count of its kills; its vector part is present (`l2`, filtered top-10, stored vector bytes), and the maintenance and checkpoint forms are `cannot express`. The memory columns after a clean restart of a served engine are those of the client process, and the row says so; the server's memory is not read yet.

## Text search lane: harness and smoke

The harness of the text search lane (BM25 retrieval on BEIR NQ and HotpotQA, the Boolean classes, the hybrid class and the bulk load, section 3.7 of [The next design](next-design.md)) is `experiments/text_search_lane`, and its rules are fixed in `experiments/text_search_lane/PREREG-text-search-lane.md` before any timed run. It runs the solo pass and the two-slot parallel pass of the table lanes (the same driver, schedule and verdict code, with the lane names changed). A cell is a query class (or a load, or a write cell) in one of the two configurations of the design, the aligned analyzer and the vendor idiom, and, for the cells that write, the class `bounded`, with `T09` also at `strict` as the check cell (small size, solo, n=3, not in the parallel pass). `durability` reads back the setting of each class and counts the sync calls per commit under `strace` for the in-process engines. It runs SQLite FTS5 and DuckDB `fts` as reference adapters, and ArcadeDB (embedded, `arcadedb-jvm==26.11.1`, a `FULL_TEXT` index with BM25 and an `LSM_VECTOR` index for the hybrid class; the aligned analyzer is a named rewrite and the phrase class `cannot express` at 26.11.1, see the PREREG). A relevance figure (nDCG@10 and recall@100) is computed by our own function from a top-100 run, and the run file is written in TREC format so that `pytrec_eval` or `trec_eval` can check it.

The kit downloads nothing. A BEIR zip that is already on disk is unpacked after its md5 is compared with the one the design records, and the SHA-256 of every file goes into `inputs.json`. The first data root holds BEIR NQ and the Cohere Wikipedia text prefix (the large size adds HotpotQA). The hybrid class needs the published BGE-base-en-v1.5 vectors in a raw float32 layout; the converter is a placeholder, so without them Q8 ends `cannot express`.

```bash
TX="uv run --no-project --with duckdb==2.0.1 python -I experiments/text_search_lane/text_search_cli.py"
ROOT=$HOME/bench-data/text_search_lane-inputs W=$HOME/bench-data/text_search_lane-study
$TX make-inputs --data-root $ROOT --zip nq=/path/to/nq.zip --adopt cohere      # md5 checked, nothing downloaded
$TX check-data --data-root $ROOT --work $W
$TX prepare --data-root $ROOT --work $W                  # the seeded query lists, the expected sets, the load digest, the write cells' passages
for b in sqlite duckdb; do for d in nq cohere; do for c in aligned vendor; do
  $TX load --data-root $ROOT --work $W --backend $b --dataset $d --config $c         # the bulk path, the state the runs use, checked against the oracle's digest
  $TX qualify --data-root $ROOT --work $W --backend $b --dataset $d --config $c  # untimed: the form of each class
done; done; done
$TX solo --data-root $ROOT --work $W --run-name YY.MM
$TX plan --data-root $ROOT --work $W --run-name YY.MM && $TX parallel --data-root $ROOT --work $W --run-name YY.MM && $TX analyze --data-root $ROOT --work $W --run-name YY.MM
```

`experiments/text_search_lane/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny synthetic BEIR-shaped data root and prints one line per cell and engine from the rows it wrote (it is never a result of the study): `$TX smoke --work $HOME/build-scratch/text_search_lane-smoke`, and `--parallel` also plans and runs the parallel pass.

## Cross-model lane: harness and smoke

The harness of the cross-model lane (a vector search, a one-hop graph expansion from what it found, and a record update behind each hit in one transaction, with the reads and writes that make up its parts; section 3.10 of [The next design](next-design.md)) is `experiments/cross_model_lane`, and its rules, with what each engine of the roster provides natively for each step, are fixed in `experiments/cross_model_lane/PREREG-cross-model-lane.md` before any timed run. It runs the solo pass and the two-slot parallel pass of the table lanes (the same driver, schedule, A/A control and verdict code, with the lane names changed). The cells are CM01 to CM04 (reads, class `-`) and CM06 to CM09 (writes, class `bounded`, CM06 once more at `strict` as the check cell); CM10, the atomicity trial, is untimed and is run and recorded by `qualify`. SQLite (with a brute-force vector function) and DuckDB (list inner product) are the reference adapters; the other engines of the roster have stub classes whose cells are rows that say `not run` and why.

The registered data is the Caselaw cases joined to the CourtListener citation map (`caselaw-courtlistener-join` in `datasets/manifest.json`). That derived set is not built yet, so `generate` writes only the labelled stand-in (`--standin`, profiles `smoke` and `micro`), which is never data of a published figure, and the profile `small` refuses.

```bash
CM="uv run --no-project --with duckdb==2.0.1 python -I experiments/cross_model_lane/cross_model_cli.py"
ROOT=$HOME/bench-data/cross_model_lane-inputs W=$HOME/bench-data/cross_model_lane-study
$CM generate --data-root $ROOT --profile smoke --standin
$CM check-data --data-root $ROOT --work $W --deep
$CM prepare --data-root $ROOT --work $W                  # seeded bindings, the exact top-10 of every vector step
for b in sqlite duckdb; do
  $CM load --data-root $ROOT --work $W --backend $b      # bulk load into a store for the read cells
  $CM qualify --data-root $ROOT --work $W --backend $b   # untimed: the form of each operation, the CM10 trial, the loaded state equal to the manifest, the class settings read back
done
$CM solo --data-root $ROOT --work $W --run-name YY.MM
```

`experiments/cross_model_lane/run_ab.sh` runs the same steps as one claim per phase for a host's Worker. The smoke runs every step on a tiny stand-in data root and prints one line per cell and engine from the rows it wrote (it is never a result of the study): `$CM smoke --work $HOME/build-scratch/cross_model_lane-smoke`. The adapter smoke of CI runs it per engine: `uv run --no-project python -I experiments/adapter_ci.py run --lane cross_model --backend sqlite,duckdb`.

## Mixed parallel pass: one queue over several lanes

One whole-host pass can run the cells of several lanes at once (humemai/mmdbbench#588), so a memory-heavy cell of one modality runs beside light cells of another instead of the end of a pass waiting on a few heavy cells of one kind. `experiments/mixed_pass.py` takes each lane's own arguments (the ones its `run_ab.sh` gives `parallel`), merges the lanes' schedules into one queue (one random permutation over all cells, the best of 300 seeded shuffles by `neighbour_score`, with the modality as one more balance term), and runs it on one memory budget. Each lane keeps its schedule, its A/A copy, its work folder, its rows file and its `analyze`. The table, document, key-value, lifecycle, time-series, text-search and cross-model lanes take part; the vector and graph lanes have their own queue runners and keep their own `par` phase.

```
LANES=(--lane "document=experiments/document_lanes/document_cli.py parallel --data-root $DOCROOT --work $DOCW --run-name YY.MM --backends sqlite,duckdb"
       --lane "table=experiments/table_lanes/table_cli.py parallel --data-root $TBLROOT --work $TBLW --run-name YY.MM")
mapfile -t W < <(uv run --no-project python experiments/mixed_pass.py deps "${LANES[@]}")   # the union of the lanes' --with packages, read from their run_ab.sh
MX=(uv run --no-project "${W[@]}" python -I experiments/mixed_pass.py)
"${MX[@]}" plan     --work $MIXED --workers 0-3/4-7/8-11 --budget-gb 56 --margin-mb 256 "${LANES[@]}"
"${MX[@]}" parallel --work $MIXED --workers 0-3/4-7/8-11 --budget-gb 56 --margin-mb 256 "${LANES[@]}"
"${MX[@]}" analyze "${LANES[@]}"
```

The children of the pass start with the Python of the mixed driver, not with the `--with` of each lane's `run_ab.sh`, so the driver runs in an environment that holds the packages of every lane: `deps` prints the union, read from the lanes' `run_ab.sh`. When two lanes pin one package differently (today `arcadedb-jvm` is 26.11.1 in the table, document, time-series and text-search wrappers and 26.11.1.post4 in the cross-model and graph ones), `deps` refuses and names the packages; the lanes then need one pin, or separate passes. `parallel` also refuses to start when a package of a lane's wrapper is not installed in its environment. Every lane's containers carry the one label `mmdb.table_lanes=1` (the lifecycle lane too), which is how the driver tells the study's containers from foreign ones.

Before the pass: setup, loads, `solo` (where the lane has one) and the lane's own `plan` (with `--peak-fallback-gb`) are done for every lane, and the disk holds the sum of the lanes' stores. `plan` writes `$MIXED/queue_mixed.json` and prints the runs per modality and the score without running anything. `parallel` calibrates each lane's capped cells, writes the queue, and runs it. Its rows carry the pass id (`--pass-id`, default: the lanes and run names), and a restart counts only the rows of that pass, so a per-lane pass of the same run name in the same folder is neither resumed from nor analyzed with it. `analyze` runs each lane's own `analyze` over the rows of the pass.

## Licences

- TPC-H: the data is generated with TPC's own tools under the TPC EULA. A result made with it must say that it is not comparable to a TPC Benchmark result, and the kit is not re-hosted.
- TPC-C: the specification only. The generator and the transaction driver are ours, written from it, and the data is not TPC-certified. A result made with it must say that it is not comparable to a TPC Benchmark result.
- LDBC SNB and LSQB: the LDBC data licence. A result must not call itself an LDBC benchmark result.
- The vector sets: see the licence line of each set above. The Cohere Wikipedia embeddings have a licence that is not confirmed from its source, and the page says so until it is.
- YCSB (Apache-2.0) and TSBS (MIT).

## What this page does not cover

The datasets under "Not in the manifest yet" are not claimed here. The cross-model lane uses the Caselaw vectors with the CourtListener citation map. A later run may adopt a newer version of a dataset; the manifest of that run says so and the earlier figures keep their version ([The next design, section 5](next-design.md#5-runs)).
