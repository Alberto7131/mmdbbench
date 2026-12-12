"""Engines of the text-search lane behind one small interface (design 3.7, 6.1, 6.4).

An engine object is one (engine, configuration, dataset, durability class), the class `bounded` of every timed write or the `strict` of the check cell (design 3.0, `bounded_class`). The configuration is one of the two of the design, `aligned` and
`vendor` (`text_search_data.CONFIG_SPEC`); each engine class says in `ANALYZER` what it does for each. A store is loaded once per (engine, configuration, dataset) by
`load`, then every run calls `open(store, run_dir, writable)`, the contract of the table lanes' engines whose class these extend (settings read back from the
running engine, a copy of the store for a writing run, `fresh` for a run that loads).

The query interface is structured, as the design says (3.7): the harness never sends a query string, it sends a binding built by one program,
`{"op", "terms", "k", "filter"}`, and each engine writes its own statement from it. Every query form returns `{"ids": [id in rank order], "total": int or None}`:

  q_term q_or q_and q_phrase q_count q_filtered q_prefix   the classes T01 to T07 (`total` is exact for q_count and None otherwise)
  count_hits(binding)    the exact number of matching documents (untimed, used to check the aligned configuration)
  match_all(binding)     the ids of every matching document (untimed, for the sample whose whole set is compared)
  vector_top(qvec, k)    the ids of the k nearest documents (the vector side of the hybrid class; an adapter without a vector index raises NotImplementedError)
  insert_batch(docs), insert_one(doc), insert_visible(doc)   the write cells

An operation that the engine's documented language has no form for raises NotImplementedError, and the cell ends `cannot express` with what was tried.
`FORMS` maps a class to the methods tried in order: the first is the engine's own form and a later one is a named rewrite.

Engines that run here: SQLite FTS5 (the stock `sqlite3`; BM25 through `bm25()`) and DuckDB `fts` (when the package and the extension are available), the two
reference adapters. Engines of the roster that this harness does not run are stubs: every one of their cells is a row with outcome `not run` and the reason.
"""

import csv
import importlib.util
import json
import math
import os
import re
import shutil
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(os.path.dirname(HERE), "table_lanes")
GL = os.path.join(os.path.dirname(HERE), "graph_lanes")
for p_ in (
    HERE,
    TL,
    GL,
    os.path.dirname(HERE),
):  # the experiments directory last: `vector_lane.scoring` gives the fixed ladder of the vector side of T08
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import text_search_data as data  # noqa: E402
import table_engines as tl  # noqa: E402
import table_engine_cratedb as tc  # noqa: E402
import table_engine_surrealdb as ts  # noqa: E402
import graph_engine_bolt as gb  # noqa: E402
import table_engine_arangodb as tar  # noqa: E402

EXP = os.path.dirname(HERE)
if EXP not in sys.path:
    sys.path.insert(0, EXP)
import bounded_class as bc  # noqa: E402

BULK_BATCH = 5000
VISIBLE_CAP_S = 30.0  # the poll of an insert that is never searchable stops here and the operation is an error
CLASSES = ["T01", "T02", "T03", "T04", "T05", "T06", "T07", "T08"]
DEFAULT_FORMS = {
    "T01": ["q_term"],
    "T02": ["q_or"],
    "T03": ["q_and"],
    "T04": ["q_phrase"],
    "T05": ["q_count"],
    "T06": ["q_filtered"],
    "T07": ["q_prefix"],
    "T08": ["hybrid"],
    "insert-batch": ["insert_batch"],
    "T09": ["insert_visible"],
}
OP_FORM = {
    "term": "q_term",
    "or": "q_or",
    "and": "q_and",
    "phrase": "q_phrase",
    "count": "q_count",
    "filtered": "q_filtered",
    "prefix": "q_prefix",
}


def quote(term):
    return '"' + term.replace('"', '""') + '"'


class TextMixin:
    """What the engines share: the forms, the class flag, the state digest, the polling insert."""

    FORMS = {}
    SCAN_CELLS = set()
    STUB = False
    ANALYZER = {}
    fresh = False
    DESIGN_ROW = (
        None  # the key of this engine's row in design 6.6 (`bounded_class.ROWS`); None: the engine has no row there
    )

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, **kw):
        """The class is this kit's own rule (`bounded_class.check_class`), not the table lanes' one: the table lanes' constructor is called without a class."""
        bc.check_class(durability)
        super().__init__(cpus, mem_gb, **kw)
        self.durability = durability

    @classmethod
    def unavailable_reason(cls):
        """None when the engine can run here, else the sentence that goes into the `not run` rows of its cells."""
        return None

    def class_flag(self):
        """None, `stricter` or `class unreachable`, from the Flag column of design 6.6 for this engine's row."""
        return bc.flag_of(self.DESIGN_ROW)

    def durability_fields(self):
        """What the row says about its class: the setting asked (words of 6.6), the setting read back from the running engine, the loss window of 6.6 and the
        flag. The read-back is taken from the engine here and never copied from the request; when it cannot be taken the row says so."""
        try:
            back = self.durability_readback()
        except Exception as e:  # noqa: BLE001  a closed or failed engine: say so on the row, never drop the fields
            back = {"error": f"{type(e).__name__}: {e}"[:200]}
        out = bc.row_fields(self.DESIGN_ROW, self.durability, back) if self.DESIGN_ROW else bc.not_in_design(self.name)
        out["durability_readback"] = back
        out["durability_class_engine"] = self.durability
        return out

    def durability_readback(self):
        raise NotImplementedError

    def forms_of(self, wl):
        return self.FORMS.get(wl, DEFAULT_FORMS.get(wl, [wl]))

    def run_stats(self):
        out = {
            "config": self.config,
            "analyzer": self.ANALYZER.get(self.config, {}).get("analyzer"),
            "bm25": self.ANALYZER.get(self.config, {}).get("bm25"),
        }
        out.update(self.durability_fields())
        flag = self.class_flag()
        if flag:
            out["class_flag"] = flag
        return out

    def index_plan(self):
        return [self.ANALYZER[self.config]["index"]]

    def attach_vectors(self, ids, matrix):
        """Give the engine the document vectors of the hybrid class. An adapter that has a vector index overrides this and `vector_top`."""
        self.vec_ids, self.vec_matrix = ids, matrix

    def vector_top(self, qvec, k):
        raise NotImplementedError(
            "this adapter has no vector index: the engine's documented language has no vector top-k here"
        )

    def insert_visible(self, doc):
        """Insert one document and return when a search for its marker finds it (design 3.7, T09). The poll is part of the operation."""
        self.insert_one(doc)
        t0 = time.perf_counter()
        while self.count_hits({"op": "and", "terms": [doc["marker"].lower()]}) < 1:
            if time.perf_counter() - t0 > VISIBLE_CAP_S:
                raise RuntimeError(f"the inserted document {doc['id']} was not searchable after {VISIBLE_CAP_S} s")
            time.sleep(0.001)

    def settle(self):
        """Make every acknowledged write searchable, outside the clock (an engine with a refresh interval overrides it). T09 does not call it: it polls."""

    def insert_one(self, doc):
        raise NotImplementedError("no single-document insert form")

    def commit_probe(self, doc):
        """One single-statement autocommit write, for the untimed count of durability calls against commits (design 3.0). The engine's own insert where it has one."""
        self.insert_one(doc)

    # capabilities (design 3.7): works or cannot with the statement, never timed
    def cap_bm25_params(self):
        raise NotImplementedError("not probed")

    def cap_analyzer_choice(self):
        raise NotImplementedError("not probed")

    def cap_fusion(self):
        raise NotImplementedError(
            "the adapter has no fusion feature of its own: the lane fuses in the client with reciprocal rank fusion"
        )

    def load(self, data_dir, store):
        """Load the dataset into `store` once, by the engine's documented bulk-load path, and return the load record (timings, state digest, settings read back)."""
        prep = data.prep_docs(os.path.join(data_dir, self.dataset, data.CORPUS))
        self.fresh = True
        self.open(None, store, True)
        try:
            rows = self.prepare_rows(prep, store)
            info = self.ingest_rows(rows, store)
            dig = self.digest()
            self.finish_store()
            n = self.count()
            size = self.store_bytes()
        finally:
            self.close()
        return {
            "build_s": info["load_s"] + info["index_build_s"],
            "load_s": info["load_s"],
            "index_build_s": info["index_build_s"],
            "rows": {"docs": n},
            "store_bytes": size,
            "indexes": self.index_plan(),
            "ingest_path": info["path"],
            "load_durability": info["load_durability"],
            "digest": dig["digest"],
            "digest_rows": dig["rows"],
            "config": self.config,
            "dataset": self.dataset,
        }

    def state_digest(self):
        return self.digest()


# ---------------------------------------------------------------- SQLite FTS5


class TextSQLite(TextMixin, tl.SQLiteEngine):
    name = "sqlite"
    FILE = "text.sqlite"
    ANALYZER = {
        "aligned": {
            "analyzer": "FTS5 `unicode61 remove_diacritics 0`: lowercase, Unicode letters and digits as tokens, no stop words, no stemming",
            "bm25": "`bm25()`, k1 1.2 and b 0.75 fixed in the source (not settable)",
            "fields": "one indexed column `contents`",
            "index": "fts5(id UNINDEXED, share UNINDEXED, contents, tokenize='unicode61 remove_diacritics 0')",
        },
        "vendor": {
            "analyzer": "FTS5 `porter unicode61` (English stemming; the default diacritic folding); FTS5 has no stop word list",
            "bm25": "`bm25()` with the default column weights",
            "fields": "two indexed columns `title` and `text`",
            "index": "fts5(id UNINDEXED, share UNINDEXED, title, text, tokenize='porter unicode61')",
        },
    }

    DESIGN_ROW = "sqlite"
    PRAGMA_SYNC = {
        bc.BOUNDED: "NORMAL",
        bc.STRICT: "FULL",
    }  # design 6.6: WAL with `synchronous=NORMAL` is `bounded`, `synchronous=FULL` is `strict`

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.path, self._wal = config, dataset, None, False

    # state ------------------------------------------------------------
    def _connect(self, path, ro=False):
        import sqlite3

        self.sqlite3 = sqlite3
        if ro:
            return sqlite3.connect(f"file:{path}?mode=ro", uri=True, isolation_level=None, check_same_thread=False)
        return sqlite3.connect(path, isolation_level=None, check_same_thread=False)

    def _schema(self, cx):
        cx.execute(f"CREATE VIRTUAL TABLE fts USING {self.ANALYZER[self.config]['index']}")

    def open(self, store, run_dir, writable):
        import sqlite3

        self.sqlite3 = sqlite3
        if self.fresh:
            os.makedirs(run_dir, exist_ok=True)
            self.path = os.path.join(run_dir, self.FILE)
            for suffix in ("", "-wal", "-shm"):
                if os.path.exists(self.path + suffix):
                    os.remove(self.path + suffix)
            self.cx = self._connect(self.path)
            self.cx.execute("PRAGMA journal_mode=WAL")
            self._wal = True
            self._schema(self.cx)
        elif writable:
            os.makedirs(run_dir, exist_ok=True)
            self.path = os.path.join(run_dir, self.FILE)
            shutil.copyfile(os.path.join(store, self.FILE), self.path)
            self.cx = self._connect(self.path)
            self.cx.execute("PRAGMA journal_mode=WAL")
            self._wal = True
        else:
            self.path = os.path.join(store, self.FILE)
            self.cx = self._connect(self.path, ro=True)
            self._wal = False
        self.cx.execute(
            f"PRAGMA synchronous={self.PRAGMA_SYNC[self.durability]}"
        )  # the class, set explicitly and read back (`durability_readback`)

    def expected_settings(self):
        return {"synchronous": self.PRAGMA_SYNC[self.durability], **({"journal_mode": "WAL"} if self._wal else {})}

    def prepare_rows(self, prep, run_dir):
        """Outside the clock: the rows in the shape of this configuration's table."""
        if self.config == "aligned":
            return [(i, share, data.flat_text(t, x)) for i, share, t, x in prep]
        return [(i, share, t, x) for i, share, t, x in prep]

    def _insert_sql(self):
        return (
            "INSERT INTO fts(id, share, contents) VALUES (?, ?, ?)"
            if self.config == "aligned"
            else "INSERT INTO fts(id, share, title, text) VALUES (?, ?, ?, ?)"
        )

    def ingest_rows(self, rows, run_dir):
        """The load, timed by the caller as a whole; the steps are timed inside so that the load and the index build are reported apart. The documented bulk
        path of FTS5: `executemany` in one transaction. The path takes no class; the engine is configured in its class (`bounded` for a load) and the setting is read back."""
        cx = self.cx
        sql = self._insert_sql()
        t0 = time.perf_counter()
        cx.execute("BEGIN")
        for i in range(0, len(rows), BULK_BATCH):
            cx.executemany(sql, rows[i : i + BULK_BATCH])
        cx.execute("COMMIT")
        t1 = time.perf_counter()
        cx.execute("INSERT INTO fts(fts) VALUES('optimize')")  # the index step: merge the segments into one
        t2 = time.perf_counter()
        back = {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}[cx.execute("PRAGMA synchronous").fetchone()[0]]
        return {
            "path": "executemany in one transaction",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                "synchronous": back,
            },
        }

    def finish_store(self):
        self.cx.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        self.cx.execute("PRAGMA journal_mode=DELETE")

    def store_bytes(self):
        return os.path.getsize(self.path)

    def count(self):
        return int(self.cx.execute("SELECT count(*) FROM fts").fetchone()[0])

    def digest(self):
        flat = (
            "contents"
            if self.config == "aligned"
            else "CASE WHEN title = '' THEN text ELSE title || char(10) || text END"
        )
        return data.table_digest(self.cx.execute(f"SELECT id, share, {flat} FROM fts"))

    def durability_readback(self):
        s = self.settings()  # PRAGMA journal_mode; PRAGMA synchronous (design 6.6)
        return {"synchronous": s["synchronous"], "journal_mode": s["journal_mode"]}

    # queries ----------------------------------------------------------
    def _top(self, expr, k, extra="", params=()):
        if not expr:
            return {"ids": [], "total": None}
        rows = self.cx.execute(
            f"SELECT id FROM fts WHERE fts MATCH ?{extra} ORDER BY rank LIMIT ?", (expr, *params, k)
        ).fetchall()
        return {"ids": [r[0] for r in rows], "total": None}

    def _expr(self, b, joiner):
        return f" {joiner} ".join(quote(t) for t in b["terms"])

    def q_term(self, b):
        return self._top(self._expr(b, "OR"), b["k"])

    def q_or(self, b):
        return self._top(self._expr(b, "OR"), b["k"])

    def q_and(self, b):
        return self._top(self._expr(b, "AND"), b["k"])

    def q_phrase(self, b):
        return self._top(quote(" ".join(b["terms"])), b["k"])

    def q_prefix(self, b):
        return self._top(quote(b["terms"][0]) + " *", b["k"])

    def q_filtered(self, b):
        return self._top(self._expr(b, "OR"), b["k"], " AND share < ?", (b["filter"]["share_lt"],))

    def q_count(self, b):
        r = self._top(self._expr(b, "OR"), b["k"])
        r["total"] = self.count_hits(b)
        return r

    def _expr_of(self, b):
        op = b["op"]
        if op == "phrase":
            return quote(" ".join(b["terms"]))
        if op == "prefix":
            return quote(b["terms"][0]) + " *"
        return self._expr(b, "AND" if op == "and" else "OR")

    def count_hits(self, b):
        e = self._expr_of(b)
        if not e:
            return 0
        extra, params = (" AND share < ?", (b["filter"]["share_lt"],)) if b.get("filter") else ("", ())
        return int(self.cx.execute(f"SELECT count(*) FROM fts WHERE fts MATCH ?{extra}", (e, *params)).fetchone()[0])

    def match_all(self, b):
        e = self._expr_of(b)
        if not e:
            return []
        extra, params = (" AND share < ?", (b["filter"]["share_lt"],)) if b.get("filter") else ("", ())
        return [r[0] for r in self.cx.execute(f"SELECT id FROM fts WHERE fts MATCH ?{extra}", (e, *params)).fetchall()]

    # writes -----------------------------------------------------------
    def _doc_row(self, d):
        return (
            (d["id"], d["share"], data.flat_text(d["title"], d["text"]))
            if self.config == "aligned"
            else (d["id"], d["share"], d["title"], d["text"])
        )

    def insert_batch(self, docs):
        self.cx.execute("BEGIN")
        self.cx.executemany(self._insert_sql(), [self._doc_row(d) for d in docs])
        self.cx.execute("COMMIT")

    def insert_one(self, doc):
        self.cx.execute(
            self._insert_sql(), self._doc_row(doc)
        )  # autocommit: one commit per document, in the engine's class

    def cap_bm25_params(self):
        raise NotImplementedError(
            "FTS5 `bm25()` takes column weights only; k1 1.2 and b 0.75 are fixed in the source (SQLite documentation, FTS5 section 7.1)"
        )

    def cap_analyzer_choice(self):
        return "CREATE VIRTUAL TABLE ... USING fts5(..., tokenize='unicode61 remove_diacritics 0') or tokenize='porter unicode61'"

    def is_syntax_error(self, exc):
        m = str(exc).lower()
        return isinstance(exc, self.sqlite3.OperationalError) and (
            "syntax error" in m or "no such function" in m or "fts5:" in m or "no such column" in m
        )


# ---------------------------------------------------------------- DuckDB fts


class TextDuckDB(TextMixin, tl.DuckDBEngine):
    """DuckDB with the `fts` extension. The index is static: it is built by one pragma and does not follow later inserts, so an incremental insert with the
    index current is a rewrite (insert, then rebuild), and `insert_visible` (T09) has no form (design 3.7, "Cannot run")."""

    name = "duckdb"
    FILE = "text.duckdb"
    _fts_state = None
    IGNORE = r"[^\p{L}\p{N}]+"
    ANALYZER = {
        "aligned": {
            "analyzer": "`create_fts_index(..., stemmer='none', stopwords='none', ignore='[^\\p{L}\\p{N}]+', strip_accents=0, lower=1)`: lowercase, Unicode letters "
            "and digits as tokens, no stop words, no stemming",
            "bm25": "`match_bm25(..., k := 1.2, b := 0.75)` per query",
            "fields": "one indexed column `contents`",
            "index": "PRAGMA create_fts_index('docs', 'id', 'contents', stemmer='none', stopwords='none', ignore='[^\\p{L}\\p{N}]+', strip_accents=0, lower=1)",
        },
        "vendor": {
            "analyzer": "the defaults of `create_fts_index`: Porter stemmer, English stop words, `ignore='(\\\\.|[^a-z])+'` (ASCII letters only, so digits are dropped), "
            "accents stripped, lowercase",
            "bm25": "`match_bm25` defaults (k 1.2, b 0.75)",
            "fields": "two indexed columns `title` and `text`",
            "index": "PRAGMA create_fts_index('docs', 'id', 'title', 'text')",
        },
    }

    DESIGN_ROW = "duckdb"

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.path = config, dataset, None
        self.FORMS = {"insert-batch": ["insert_batch", "insert_batch_rebuild"], "T09": ["insert_visible"]}

    @classmethod
    def unavailable_reason(cls):
        if importlib.util.find_spec("duckdb") is None:
            return "the duckdb package is not installed in this environment"
        if cls._fts_state is None:
            import duckdb

            cx = duckdb.connect(":memory:")
            try:
                try:
                    cx.execute("LOAD fts")
                except Exception:
                    cx.execute("INSTALL fts")
                    cx.execute("LOAD fts")
                cls._fts_state = ""
            except Exception as e:
                cls._fts_state = f"the DuckDB fts extension cannot be loaded or installed here ({type(e).__name__})"
            finally:
                cx.close()
        return cls._fts_state or None

    # strict_mode off: fields hold line breaks; a null string no field has, so '' stays ''.
    # PARALLEL false: with quoted fields that hold line breaks the parallel CSV reader cannot find row starts at a chunk
    # boundary and fails ("The Parallel CSV Reader currently does not support a full read on this file", duckdb 2.0.1, nq
    # corpus of 1.39 GB); DuckDB's documented remedy is the single-threaded reader. The index build after the load stays parallel.
    COPY_OPTIONS = "FORMAT csv, HEADER false, DELIMITER ',', QUOTE '\"', ESCAPE '\"', AUTO_DETECT false, STRICT_MODE false, NULLSTR '\\x01NULL', PARALLEL false"

    def _ddl(self):
        return (
            "CREATE TABLE docs (id VARCHAR, share INTEGER, contents VARCHAR)"
            if self.config == "aligned"
            else "CREATE TABLE docs (id VARCHAR, share INTEGER, title VARCHAR, text VARCHAR)"
        )

    def _index(self):
        if self.config == "aligned":
            self.cx.execute(
                f"PRAGMA create_fts_index('docs', 'id', 'contents', stemmer='none', stopwords='none', ignore='{self.IGNORE}', strip_accents=0, lower=1, overwrite=1)"
            )
        else:
            self.cx.execute("PRAGMA create_fts_index('docs', 'id', 'title', 'text', overwrite=1)")

    def open(self, store, run_dir, writable):
        import duckdb

        self.duckdb = duckdb
        cfg = {"memory_limit": self.duckdb_memory_limit()}
        if self.fresh:
            os.makedirs(run_dir, exist_ok=True)
            self.path = os.path.join(run_dir, self.FILE)
            for suffix in ("", ".wal"):
                if os.path.exists(self.path + suffix):
                    os.remove(self.path + suffix)
            self.cx = duckdb.connect(self.path, config=cfg)
            self.cx.execute("LOAD fts")
            self.cx.execute(self._ddl())
        elif writable:
            os.makedirs(run_dir, exist_ok=True)
            self.path = os.path.join(run_dir, self.FILE)
            shutil.copyfile(os.path.join(store, self.FILE), self.path)
            self.cx = duckdb.connect(self.path, config=cfg)
            self.cx.execute("LOAD fts")
        else:
            self.path = os.path.join(store, self.FILE)
            self.cx = duckdb.connect(self.path, read_only=True, config=cfg)
            self.cx.execute("LOAD fts")

    def prepare_rows(self, prep, run_dir):
        rows = (
            [(i, share, data.flat_text(t, x)) for i, share, t, x in prep]
            if self.config == "aligned"
            else [(i, share, t, x) for i, share, t, x in prep]
        )
        os.makedirs(run_dir, exist_ok=True)
        path = os.path.join(run_dir, "load.csv")
        with open(path, "w", newline="", encoding="utf-8") as fh:  # the documented bulk path: COPY from a CSV file
            csv.writer(fh, quoting=csv.QUOTE_ALL).writerows(
                rows
            )  # all fields quoted: an empty title is an empty string, not a null
        return {"csv": path, "rows": len(rows)}

    def ingest_rows(self, rows, run_dir):
        cx = self.cx
        t0 = time.perf_counter()
        cx.execute(f"COPY docs FROM '{rows['csv']}' ({self.COPY_OPTIONS})")
        t1 = time.perf_counter()
        self._index()
        t2 = time.perf_counter()
        os.remove(rows["csv"])
        return {
            "path": "COPY from a CSV file",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": "none (COPY); fsync at commit, not configurable (flagged `stricter`)",
                "fsync": "at commit, not configurable",
            },
        }

    def finish_store(self):
        self.cx.execute("CHECKPOINT")

    def store_bytes(self):
        return os.path.getsize(self.path)

    def count(self):
        return int(self.cx.execute("SELECT count(*) FROM docs").fetchone()[0])

    def digest(self):
        flat = (
            "contents"
            if self.config == "aligned"
            else "CASE WHEN title = '' THEN text ELSE title || chr(10) || text END"
        )
        return data.table_digest(self.cx.execute(f"SELECT id, share, {flat} FROM docs").fetchall())

    def durability_readback(self):
        """The read-back of 6.6 (`SELECT name, value FROM duckdb_settings()`, the wal, sync and checkpoint entries) beside the fact that the engine has no setting."""
        rows = self.cx.execute(
            "SELECT name, value FROM duckdb_settings() WHERE name ILIKE '%wal%' OR name ILIKE '%sync%' OR name ILIKE '%checkpoint%' ORDER BY name"
        ).fetchall()
        return {"fsync": "at commit, not configurable", "duckdb_settings": {n: v for n, v in rows}}

    # queries ----------------------------------------------------------
    def _score(self, terms, conjunctive):
        q = " ".join(terms)
        if self.config == "aligned":
            return "fts_main_docs.match_bm25(id, ?, fields := 'contents', k := 1.2, b := 0.75, conjunctive := ?)", (
                q,
                1 if conjunctive else 0,
            )
        return "fts_main_docs.match_bm25(id, ?, conjunctive := ?)", (q, 1 if conjunctive else 0)

    def _select(self, b, conjunctive, limit):
        if not b["terms"]:
            return []
        expr, params = self._score(b["terms"], conjunctive)
        flt, fp = (" AND share < ?", (b["filter"]["share_lt"],)) if b.get("filter") else ("", ())
        lim = " LIMIT ?" if limit is not None else ""
        sql = f"SELECT id FROM (SELECT id, share, {expr} AS s FROM docs) WHERE s IS NOT NULL{flt} ORDER BY s DESC, id{lim}"
        return [r[0] for r in self.cx.execute(sql, [*params, *fp, *([limit] if limit is not None else [])]).fetchall()]

    def q_term(self, b):
        return {"ids": self._select(b, False, b["k"]), "total": None}

    q_or = q_term

    def q_and(self, b):
        return {"ids": self._select(b, True, b["k"]), "total": None}

    def q_filtered(self, b):
        return {"ids": self._select(b, False, b["k"]), "total": None}

    def q_count(self, b):
        return {"ids": self._select(b, False, b["k"]), "total": self.count_hits(b)}

    def q_phrase(self, b):
        raise NotImplementedError(
            "`match_bm25` has no phrase form: its query is a bag of terms (DuckDB fts documentation)"
        )

    def q_prefix(self, b):
        raise NotImplementedError(
            "`match_bm25` has no prefix form: its query is a bag of whole terms (DuckDB fts documentation)"
        )

    def count_hits(self, b):
        if b["op"] in ("phrase", "prefix"):
            raise NotImplementedError(f"no {b['op']} form in `match_bm25`")
        return len(self._select(b, b["op"] == "and", None))

    def match_all(self, b):
        if b["op"] in ("phrase", "prefix"):
            raise NotImplementedError(f"no {b['op']} form in `match_bm25`")
        return self._select(b, b["op"] == "and", None)

    # writes -----------------------------------------------------------
    def _doc_row(self, d):
        return (
            (d["id"], d["share"], data.flat_text(d["title"], d["text"]))
            if self.config == "aligned"
            else (d["id"], d["share"], d["title"], d["text"])
        )

    def insert_batch(self, docs):
        raise NotImplementedError(
            "the fts index does not follow inserts: the documents are stored but not searchable until the index is rebuilt (DuckDB fts documentation)"
        )

    def insert_batch_rebuild(self, docs):
        self.cx.execute("BEGIN")
        self.cx.executemany(
            f"INSERT INTO docs VALUES ({', '.join('?' * len(self._doc_row(docs[0])))})",
            [self._doc_row(d) for d in docs],
        )
        self.cx.execute("COMMIT")
        self.cx.execute("PRAGMA drop_fts_index('docs')")
        self._index()

    def insert_one(self, doc):
        raise NotImplementedError(
            "the fts index is static: a single inserted document is not searchable without a rebuild of the whole index"
        )

    def commit_probe(self, doc):
        self.cx.execute(
            f"INSERT INTO docs VALUES ({', '.join('?' * len(self._doc_row(doc)))})", list(self._doc_row(doc))
        )  # autocommit; the index is not touched

    def cap_bm25_params(self):
        """The macro lives in the schema of the index, `fts_main_docs` (DuckDB fts documentation): an unqualified call is a catalog error in either configuration, so the
        probe calls it qualified, with the fields the configuration indexed, and runs in both."""
        fields = "contents" if self.config == "aligned" else "title,text"
        stmt = f"fts_main_docs.match_bm25(id, 'q', fields := '{fields}', k := 0.9, b := 0.4)"
        self.cx.execute(f"SELECT {stmt} FROM docs LIMIT 1").fetchall()
        return stmt

    def cap_analyzer_choice(self):
        return "PRAGMA create_fts_index(table, id, fields..., stemmer, stopwords, ignore, strip_accents, lower)"

    def is_syntax_error(self, exc):
        n = type(exc).__name__
        return n in ("ParserException", "BinderException", "CatalogException") or "syntax error" in str(exc).lower()


# ---------------------------------------------------------------- PostgreSQL tsvector


class TextPostgres(TextMixin, tl.PostgresEngine):
    """PostgreSQL full text search: a `tsvector` column with a GIN index, ranked by `ts_rank` (not BM25: the roster shows it as `partial`; a BM25 extension is a later,
    labelled arm). The image is the table lanes' pinned digest. The index is a generated stored column plus a GIN index, both built after the bulk load, so that the
    analysis cost is in the index step as it is for the other engines. The index follows every insert (GIN pending list), so T09 has a form.
    The aligned analyzer is the `simple` configuration over the text with every character that is not a letter or digit replaced by a space (lowercase, no stop words, no
    stemming); the qualification checks its match counts against the oracle's."""

    name = "postgresql"
    DBNAME = "textlane"
    DESIGN_ROW = "postgresql"
    FILE = "store.json"
    ANALYZER = {
        "aligned": {
            "analyzer": "`to_tsvector('simple', regexp_replace(contents, '[^[:alnum:]]+', ' ', 'g'))`: lowercase, letters and digits as tokens, no stop words, no stemming",
            "bm25": "none: `ts_rank` (term frequency and weights, no document length normalisation by default); BM25 is not built in",
            "fields": "one indexed column `contents`",
            "index": "tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', regexp_replace(contents, '[^[:alnum:]]+', ' ', 'g'))) STORED; CREATE INDEX ... USING gin (tsv)",
        },
        "vendor": {
            "analyzer": "`to_tsvector('english', title || ' ' || text)`: the documented English configuration (Snowball stemmer, English stop words)",
            "bm25": "none: `ts_rank` at its defaults",
            "fields": "two columns `title` and `text`, indexed as one `tsvector`",
            "index": "tsv tsvector GENERATED ALWAYS AS (to_tsvector('english', title || ' ' || text)) STORED; CREATE INDEX ... USING gin (tsv)",
        },
    }

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.store_dir, self._loaded, self.run_vol = config, dataset, None, False, None

    @property
    def regconfig(self):
        return "simple" if self.config == "aligned" else "english"

    def _ddl(self):
        if self.config == "aligned":
            return "CREATE TABLE docs (id text PRIMARY KEY, share integer NOT NULL, contents text NOT NULL)"
        return (
            "CREATE TABLE docs (id text PRIMARY KEY, share integer NOT NULL, title text NOT NULL, text text NOT NULL)"
        )

    def _tsv_expr(self):
        if self.config == "aligned":
            return "to_tsvector('simple', regexp_replace(contents, '[^[:alnum:]]+', ' ', 'g'))"
        return "to_tsvector('english', title || ' ' || text)"

    # state ------------------------------------------------------------
    def open(self, store, run_dir, writable):
        if not self.fresh:
            return super().open(
                store, run_dir, writable
            )  # clone of the loaded volume, started with the class's `synchronous_commit`
        os.makedirs(run_dir, exist_ok=True)
        self.store_dir = run_dir
        self.golden_vol = f"tl_pg_golden_{tl.uuid.uuid4().hex[:8]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.golden_vol)
        cx = self._start(
            self.golden_vol,
            None,
            ("-c", f"synchronous_commit={self.CLASS_SETTINGS[self.durability]['synchronous_commit']}"),
        )
        cx.execute(f"CREATE DATABASE {self.DBNAME}")
        cx.close()
        self.cx = self.psycopg.connect(
            host="127.0.0.1", port=self.port, user="postgres", password="bench", dbname=self.DBNAME, autocommit=True
        )
        self.cx.execute(self._ddl())

    def prepare_rows(self, prep, run_dir):
        return (
            [(i, share, data.flat_text(t, x)) for i, share, t, x in prep]
            if self.config == "aligned"
            else [(i, share, t, x) for i, share, t, x in prep]
        )

    def ingest_rows(self, rows, run_dir):
        """The documented bulk path, `COPY FROM STDIN`; then the index step: the generated `tsvector` column and the GIN index."""
        cols = "(id, share, contents)" if self.config == "aligned" else "(id, share, title, text)"
        t0 = time.perf_counter()
        with self.cx.cursor() as cur, cur.copy(f"COPY docs {cols} FROM STDIN") as cp:
            for r in rows:
                cp.write_row(r)
        t1 = time.perf_counter()
        self.cx.execute(f"ALTER TABLE docs ADD COLUMN tsv tsvector GENERATED ALWAYS AS ({self._tsv_expr()}) STORED")
        self.cx.execute("CREATE INDEX docs_tsv ON docs USING gin (tsv)")
        self.cx.execute("ANALYZE docs")
        t2 = time.perf_counter()
        return {
            "path": "`COPY FROM STDIN`, then a generated tsvector column and a GIN index",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        self.cx.execute("CHECKPOINT")
        self._loaded = True

    def close(self):
        if self.fresh and self._loaded and self.cx is not None:
            self.cx.close()
            self.cx = None
            tl._sh("docker", "stop", "-t", "120", self.cname)
            with open(os.path.join(self.store_dir, self.FILE), "w") as fh:
                json.dump({"volume": self.golden_vol, "image": tl.PG_IMAGE}, fh)
            self._loaded = False
        super().close()

    def store_bytes(self):
        return int(self.cx.execute("SELECT pg_database_size(current_database())").fetchone()[0])

    def count(self):
        return int(self.cx.execute("SELECT count(*) FROM docs").fetchone()[0])

    def digest(self):
        flat = (
            "contents"
            if self.config == "aligned"
            else "CASE WHEN title = '' THEN text ELSE title || chr(10) || text END"
        )
        return data.table_digest(self.cx.execute(f"SELECT id, share, {flat} FROM docs").fetchall())

    def durability_readback(self):
        s = self.settings()
        return {k: s[k] for k in ("synchronous_commit", "fsync", "wal_writer_delay")}

    def server_sync_count(self, docs):
        """The durability calls of the server for `len(docs)` single-statement commits, from the server's own counter: `fsyncs` of `pg_stat_io` for the object `wal`
        (PostgreSQL 19). The server runs in a container, so a tracer on the client process sees none of its calls. Statistics are flushed by the sessions that wrote
        them, so each end of the window forces its own flush first. A count, never a timing."""
        q = "SELECT coalesce(sum(fsyncs), 0) FROM pg_stat_io WHERE object = 'wal'"

        def read():
            self.cx.execute("SELECT pg_stat_force_next_flush()")
            return int(self.cx.execute(q).fetchone()[0])

        self.cx.execute(
            "SET statement_timeout = '60s'"
        )  # a stalled server ends the probe with an error instead of holding the phase (the traced path had its 900 s limit)
        before = read()
        for d in docs:
            self.commit_probe(d)
        time.sleep(
            1.5
        )  # the wal writer's own fsyncs of the window (the class `bounded`) reach the shared statistics within a second
        return {
            "calls": read() - before,
            "commits": len(docs),
            "tracer": "pg_stat_io fsyncs of object wal (the server's own counter; the client tracer cannot see a container)",
        }

    def run_stats(self):
        return {**tl.PostgresEngine.run_stats(self), **TextMixin.run_stats(self)}

    # queries ----------------------------------------------------------
    @staticmethod
    def _lex(t):
        return "'" + t.replace("'", "''").replace("\\", "\\\\") + "'"

    def _tsq(self, b):
        """The tsquery text of a binding: every term quoted as a lexeme, so that no term is read as an operator."""
        op, terms = b["op"], b["terms"]
        if op == "phrase":
            return " <-> ".join(self._lex(t) for t in terms)
        if op == "prefix":
            return self._lex(terms[0]) + ":*"
        return (" & " if op == "and" else " | ").join(self._lex(t) for t in terms)

    def _where(self, b):
        flt, fp = (" AND share < %s", (b["filter"]["share_lt"],)) if b.get("filter") else ("", ())
        return f"tsv @@ to_tsquery('{self.regconfig}', %s){flt}", (self._tsq(b), *fp)

    def _top(self, b, k):
        if not b["terms"]:
            return {"ids": [], "total": None}
        where, params = self._where(b)
        q = f"to_tsquery('{self.regconfig}', %s)"
        rows = self.cx.execute(
            f"SELECT id FROM docs WHERE {where} ORDER BY ts_rank(tsv, {q}) DESC, id LIMIT %s",
            (*params, self._tsq(b), k),
        ).fetchall()
        return {"ids": [r[0] for r in rows], "total": None}

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_phrase = q_prefix = q_filtered = q_term

    def q_count(self, b):
        r = self._top(b, b["k"])
        r["total"] = self.count_hits(b)
        return r

    def count_hits(self, b):
        if not b["terms"]:
            return 0
        where, params = self._where(b)
        return int(self.cx.execute(f"SELECT count(*) FROM docs WHERE {where}", params).fetchone()[0])

    def match_all(self, b):
        if not b["terms"]:
            return []
        where, params = self._where(b)
        return [r[0] for r in self.cx.execute(f"SELECT id FROM docs WHERE {where}", params).fetchall()]

    # writes -----------------------------------------------------------
    def _doc_row(self, d):
        return (
            (d["id"], d["share"], data.flat_text(d["title"], d["text"]))
            if self.config == "aligned"
            else (d["id"], d["share"], d["title"], d["text"])
        )

    def _insert_sql(self):
        return (
            "INSERT INTO docs (id, share, contents) VALUES (%s, %s, %s)"
            if self.config == "aligned"
            else "INSERT INTO docs (id, share, title, text) VALUES (%s, %s, %s, %s)"
        )

    def insert_batch(self, docs):
        with self.cx.transaction(), self.cx.cursor() as cur:
            cur.executemany(self._insert_sql(), [self._doc_row(d) for d in docs])

    def insert_one(self, doc):
        self.cx.execute(
            self._insert_sql(), self._doc_row(doc)
        )  # autocommit: one commit per document, in the engine's class

    def vector_top(self, qvec, k):
        raise NotImplementedError(
            "the pinned PostgreSQL image has no vector type: `pgvector` is an extension that the image does not ship (PostgreSQL documentation, Full Text Search)"
        )

    def cap_bm25_params(self):
        raise NotImplementedError(
            "`ts_rank` and `ts_rank_cd` take weights and a normalisation flag, not k1 and b; BM25 is not built into PostgreSQL (PostgreSQL documentation, Controlling Text Search, 12.3.3)"
        )

    def cap_analyzer_choice(self):
        self.cx.execute("SELECT to_tsvector('simple', 'a b'), to_tsvector('english', 'a b')")
        return "to_tsvector(regconfig, text) with 'simple' or 'english'; CREATE TEXT SEARCH CONFIGURATION for a custom chain"


# ---------------------------------------------------------------- Elasticsearch

# server 9.5.4 by digest: the pin of the other lanes and of the durability audit (COMPARATORS.md); the same value as the document lanes' class
ES_IMAGE = os.environ.get(
    "TEXTLANE_ES_IMAGE",
    "docker.elastic.co/elasticsearch/elasticsearch@sha256:33178ff49e06da93e3c51c5d87401b26e7a6dea0ef9bb26539cfddc46478b420",
)
ES_INDEX = "docs"
ES_DATA = "/usr/share/elasticsearch/data"
ES_BULK_CHUNK, ES_BULK_BYTES, ES_BULK_THREADS = 2000, 15 * 1024 * 1024, 4


class TextElasticsearch(TextMixin, tl.Engine):
    """Elasticsearch: a served engine (a container of the pinned image, the Python client over HTTP), one index of one shard and no replica, BM25 (Lucene).
    Aligned: a custom analyzer, the `pattern` tokenizer splitting on every run of characters that are not letters or digits, then `lowercase` (no stop words, no stemming),
    one field, and the BM25 parameters set to k1 1.2 and b 0.75 on the index. Vendor: the built-in `english` analyzer on two fields `title` and `text`, the default similarity.
    The index is near real time: a document is searchable after the next refresh (1 s by default), which T09 measures; `settle` refreshes outside the clock for the checks
    that are not T09. The load is the `_bulk` API through `parallel_bulk`, refresh off, then one refresh, one force-merge to one segment and one flush (the settle step of the
    other lanes, FAIRNESS.md)."""

    name = "elasticsearch"
    klass = "served"
    DESIGN_ROW = "elasticsearch"
    CLASS_SETTINGS = {
        tl.CLASS_BOUNDED: {"index.translog.durability": "async", "index.translog.sync_interval": "1s"},
        tl.CLASS_STRICT: {"index.translog.durability": "request"},
    }
    FIELDS = {"aligned": ["contents"], "vendor": ["title", "text"]}
    ANALYZER = {
        "aligned": {
            "analyzer": "custom analyzer: `pattern` tokenizer on `[^\\p{L}\\p{N}]+`, then `lowercase`: Unicode letters and digits as tokens, no stop words, no stemming",
            "bm25": "index similarity `default` = BM25 with k1 1.2 and b 0.75, set explicitly",
            "fields": "one indexed field `contents`",
            "index": "text field `contents` with the custom analyzer; keyword `id`; integer `share`",
        },
        "vendor": {
            "analyzer": "the built-in `english` analyzer (English stemming and stop words) on `title` and `text`",
            "bm25": "the default similarity (BM25, k1 1.2, b 0.75 as shipped)",
            "fields": "two indexed fields `title` and `text`",
            "index": "text fields `title` and `text` with analyzer `english`; keyword `id`; integer `share`",
        },
    }

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.store_dir, self._loaded, self.run_vol, self.es = (
            config,
            dataset,
            None,
            False,
            None,
            None,
        )

    def _index_body(self, refresh):
        props = {"id": {"type": "keyword"}, "share": {"type": "integer"}}
        settings = {
            "number_of_shards": 1,
            "number_of_replicas": 0,
            "refresh_interval": "-1" if refresh is False else "1s",
            **self.CLASS_SETTINGS[bc.BOUNDED],
        }
        if self.config == "aligned":
            props["contents"] = {"type": "text", "analyzer": "aligned"}
            settings["analysis"] = {
                "tokenizer": {"aligned_tok": {"type": "pattern", "pattern": "[^\\p{L}\\p{N}]+"}},
                "analyzer": {"aligned": {"type": "custom", "tokenizer": "aligned_tok", "filter": ["lowercase"]}},
            }
            settings["similarity"] = {"default": {"type": "BM25", "k1": 1.2, "b": 0.75}}
        else:
            props["title"] = props["text"] = {"type": "text", "analyzer": "english"}
        return settings, {"dynamic": False, "properties": props}

    # the container ------------------------------------------------------
    def _start(self, volume):
        from elasticsearch import Elasticsearch
        import vendor_memory

        cname = f"tl-es-{tl.uuid.uuid4().hex[:10]}"
        heap = vendor_memory.elasticsearch_heap(f"{int(self.mem_gb * 1024) // 2}m", f"{self.mem_gb}g")
        args = [
            "docker",
            "run",
            *tl.JOB_LABEL,
            "-d",
            "--name",
            cname,
            "--label",
            tl.LABEL,
            "--label",
            tl.RUN_LABEL,
            "--cpuset-cpus",
            self.cpus,
            "--memory",
            tl.docker_memory(self.mem_gb),
            "--memory-swap",
            tl.docker_memory(self.mem_gb),
            "-e",
            "discovery.type=single-node",
            "-e",
            "xpack.security.enabled=false",
            "-e",
            "ingest.geoip.downloader.enabled=false",
            "-e",
            f"ES_JAVA_OPTS=-Xms{heap} -Xmx{heap}",
            "-v",
            f"{volume}:{ES_DATA}",
            "-p",
            "127.0.0.1::9200",
            ES_IMAGE,
        ]
        r = tl.subprocess.run(args, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError("docker run failed: " + r.stderr.strip()[:300])
        self.cname = cname
        port = int(tl._sh("docker", "port", cname, "9200/tcp").stdout.split(":")[-1].strip())
        es = Elasticsearch(
            f"http://127.0.0.1:{port}", request_timeout=600, max_retries=0, retry_on_timeout=False
        )  # no retry: a retried request would hide a failure
        deadline = time.time() + 300
        while True:
            try:
                es.cluster.health(wait_for_status="yellow", timeout="5s")
                break
            except Exception:
                if time.time() > deadline:
                    raise RuntimeError(
                        "elasticsearch did not start: "
                        + tl._sh("docker", "logs", "--tail", "5", cname, check=False).stderr[-300:]
                    )
                time.sleep(1)
        self.port, self.es, self.cx = port, es, es
        return es

    def open(self, store, run_dir, writable):
        if self.fresh:
            os.makedirs(run_dir, exist_ok=True)
            self.store_dir = run_dir
            self.golden_vol = f"tl_es_golden_{tl.uuid.uuid4().hex[:8]}"
            tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.golden_vol)
            es = self._start(self.golden_vol)
            settings, mappings = self._index_body(refresh=False)
            es.indices.create(index=ES_INDEX, settings=settings, mappings=mappings)
            # the index is created at the load's class; a fresh engine of another class (the durability step) is set to its own and read back
            if self.durability != bc.BOUNDED:
                es.indices.put_settings(index=ES_INDEX, settings=dict(self.CLASS_SETTINGS[self.durability]))
            return
        vol = json.load(open(os.path.join(store, "store.json")))["volume"]
        self.run_vol = f"tl_es_run_{tl.uuid.uuid4().hex[:10]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.run_vol)
        r = tl.subprocess.run(
            [
                "docker",
                "run",
                *tl.JOB_LABEL,
                "--rm",
                "--user",
                "root",
                "--label",
                tl.LABEL,
                "--label",
                tl.RUN_LABEL,
                "--entrypoint",
                "cp",
                "-v",
                f"{vol}:/from:ro",
                "-v",
                f"{self.run_vol}:/to",
                ES_IMAGE,
                "-a",
                "/from/.",
                "/to/",
            ],
            capture_output=True,
            text=True,
        )
        if r.returncode:
            raise RuntimeError("clone failed: " + r.stderr.strip()[:300])
        es = self._start(self.run_vol)
        es.cluster.health(index=ES_INDEX, wait_for_status="green", timeout="120s")
        es.indices.put_settings(
            index=ES_INDEX, settings=dict(self.CLASS_SETTINGS[self.durability])
        )  # the class, set explicitly and read back by `settings()`

    def close(self):
        try:
            if self.fresh and self._loaded and self.es is not None:
                self.es.close()
                self.es = None
                tl._sh("docker", "stop", "-t", "120", self.cname)
                with open(os.path.join(self.store_dir, "store.json"), "w") as fh:
                    json.dump({"volume": self.golden_vol, "image": ES_IMAGE}, fh)
                self._loaded = False
            if self.es is not None:
                self.es.close()
        finally:
            self.es = self.cx = None
            if getattr(self, "cname", None):
                tl._sh("docker", "rm", "-f", self.cname, check=False)
            if self.run_vol:
                tl._sh("docker", "volume", "rm", "-f", self.run_vol, check=False)

    run_stats_container = tl.PostgresEngine.run_stats

    def run_stats(self):
        return {**self.run_stats_container(), **TextMixin.run_stats(self)}

    def version(self):
        return "elasticsearch " + self.es.info()["version"]["number"] + " image " + ES_IMAGE.split("@")[-1][:19]

    def settings(self):
        s = self.es.indices.get_settings(index=ES_INDEX, flat_settings=True, include_defaults=True)[ES_INDEX]
        flat = {**s.get("defaults", {}), **s.get("settings", {})}
        return {
            k: flat.get(k)
            for k in (
                "index.translog.durability",
                "index.translog.sync_interval",
                "index.number_of_shards",
                "index.number_of_replicas",
            )
        }

    def expected_settings(self):
        return dict(self.CLASS_SETTINGS[self.durability])

    def durability_readback(self):
        s = self.settings()
        return {k: s[k] for k in ("index.translog.durability", "index.translog.sync_interval")}

    def is_syntax_error(self, exc):
        if getattr(getattr(exc, "meta", None), "status", None) != 400:
            return False
        kind = str(getattr(exc, "error", "")) + " " + str(getattr(exc, "body", ""))
        return bool(
            re.search(
                r"\b(parsing_exception|x_content_parse_exception|illegal_argument_exception|query_shard_exception)\b",
                kind,
            )
        )

    # load -------------------------------------------------------------
    def prepare_rows(self, prep, run_dir):
        return (
            [(i, share, data.flat_text(t, x)) for i, share, t, x in prep]
            if self.config == "aligned"
            else [(i, share, t, x) for i, share, t, x in prep]
        )

    def _source(self, row):
        return (
            {"id": row[0], "share": row[1], "contents": row[2]}
            if self.config == "aligned"
            else {"id": row[0], "share": row[1], "title": row[2], "text": row[3]}
        )

    def ingest_rows(self, rows, run_dir):
        from elasticsearch import helpers

        t0 = time.perf_counter()
        actions = ({"_index": ES_INDEX, "_id": r[0], "_source": self._source(r)} for r in rows)
        for ok, item in helpers.parallel_bulk(
            self.es,
            actions,
            thread_count=ES_BULK_THREADS,
            chunk_size=ES_BULK_CHUNK,
            max_chunk_bytes=ES_BULK_BYTES,
            request_timeout=600,
        ):
            if not ok:
                raise RuntimeError(f"bulk item failed: {item}")
        t1 = time.perf_counter()
        self.es.indices.put_settings(index=ES_INDEX, settings={"refresh_interval": "1s"})
        self.es.indices.refresh(index=ES_INDEX)
        self.es.indices.forcemerge(index=ES_INDEX, max_num_segments=1)
        self.es.indices.flush(index=ES_INDEX)
        t2 = time.perf_counter()
        return {
            "path": "`parallel_bulk` (the `_bulk` API), refresh off during the load, then refresh, force-merge to one segment and flush",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        self._loaded = True

    def store_bytes(self):
        return int(self.es.indices.stats(index=ES_INDEX, metric="store")["_all"]["primaries"]["store"]["size_in_bytes"])

    def settle(self):
        self.es.indices.refresh(index=ES_INDEX)

    def count(self):
        self.settle()
        return int(self.es.count(index=ES_INDEX)["count"])

    def digest(self):
        from elasticsearch import helpers

        flat = (
            (lambda s: s["contents"])
            if self.config == "aligned"
            else (lambda s: s["title"] + "\n" + s["text"] if s["title"] else s["text"])
        )
        return data.table_digest(
            (h["_source"]["id"], h["_source"]["share"], flat(h["_source"]))
            for h in helpers.scan(self.es, index=ES_INDEX, query={"query": {"match_all": {}}})
        )

    # queries ----------------------------------------------------------
    def _query(self, b):
        op, terms, fields = b["op"], b["terms"], self.FIELDS[self.config]
        text = " ".join(terms)
        if op == "prefix":
            clauses = [{"prefix": {f: {"value": terms[0]}}} for f in fields]
            q = clauses[0] if len(clauses) == 1 else {"bool": {"should": clauses, "minimum_should_match": 1}}
        elif op == "phrase":
            q = {"multi_match": {"query": text, "fields": fields, "type": "phrase"}}
        elif op == "and":
            q = {"multi_match": {"query": text, "fields": fields, "type": "cross_fields", "operator": "and"}}
        else:
            q = {"multi_match": {"query": text, "fields": fields, "type": "best_fields", "operator": "or"}}
        if b.get("filter"):
            q = {"bool": {"must": [q], "filter": [{"range": {"share": {"lt": b["filter"]["share_lt"]}}}]}}
        return q

    def _top(self, b, k, total=False):
        if not b["terms"]:
            return {"ids": [], "total": 0 if total else None}
        r = self.es.search(
            index=ES_INDEX,
            query=self._query(b),
            size=k,
            sort=[{"_score": "desc"}, {"id": "asc"}],
            source=False,
            docvalue_fields=["id"],
            track_total_hits=bool(total),
        )
        return {
            "ids": [h["fields"]["id"][0] for h in r["hits"]["hits"]],
            "total": int(r["hits"]["total"]["value"]) if total else None,
        }

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_phrase = q_prefix = q_filtered = q_term

    def q_count(self, b):
        return self._top(b, b["k"], total=True)

    def count_hits(self, b):
        return int(self.es.count(index=ES_INDEX, query=self._query(b))["count"]) if b["terms"] else 0

    def match_all(self, b):
        from elasticsearch import helpers

        if not b["terms"]:
            return []
        return [
            h["_id"] for h in helpers.scan(self.es, index=ES_INDEX, query={"query": self._query(b), "_source": False})
        ]

    # writes -----------------------------------------------------------
    def insert_batch(self, docs):
        from elasticsearch import helpers

        helpers.bulk(
            self.es,
            ({"_index": ES_INDEX, "_id": d["id"], "_source": self._source(self._doc_row(d))} for d in docs),
            refresh=False,
        )

    def _doc_row(self, d):
        return (
            (d["id"], d["share"], data.flat_text(d["title"], d["text"]))
            if self.config == "aligned"
            else (d["id"], d["share"], d["title"], d["text"])
        )

    def insert_one(self, doc):
        self.es.index(
            index=ES_INDEX, id=doc["id"], document=self._source(self._doc_row(doc)), refresh=False
        )  # visible after the next refresh: T09 polls for it

    def attach_vectors(self, ids, matrix):
        """The vector side of the hybrid class (T08): a `dense_vector` field `vec` (cosine, HNSW) is added to the index mapping and every document gets its vector by a bulk
        partial update, then one refresh. This is outside the clock: it runs when the cell attaches its vectors, once per store (the same call again finds the field)."""
        from elasticsearch import helpers

        super().attach_vectors(ids, matrix)
        dim = len(matrix[0])
        if getattr(self, "_vec_dim", None) == dim:
            return
        self.es.indices.put_mapping(
            index=ES_INDEX,
            properties={
                "vec": {
                    "type": "dense_vector",
                    "dims": dim,
                    "index": True,
                    "similarity": "cosine",
                    "index_options": {"type": "hnsw"},
                }
            },
        )
        helpers.bulk(
            self.es,
            (
                {"_op_type": "update", "_index": ES_INDEX, "_id": i, "doc": {"vec": [float(x) for x in row]}}
                for i, row in zip(ids, matrix)
            ),
            refresh=False,
        )
        self.es.indices.refresh(index=ES_INDEX)
        self._vec_dim = dim

    def vector_top(self, qvec, k):
        """The k nearest documents by the `knn` search of the `_search` API on `vec` (Elasticsearch documentation, k-nearest neighbor search): `num_candidates` is 10 times k, at
        least 100, the vendor's own guidance for a recall near the exact answer; the cell compares the set with the brute-force top k."""
        r = self.es.search(
            index=ES_INDEX,
            knn={
                "field": "vec",
                "query_vector": [float(x) for x in qvec],
                "k": k,
                "num_candidates": min(10000, max(100, 10 * k)),
            },
            size=k,
            source=False,
        )
        return [h["_id"] for h in r["hits"]["hits"]]

    def cap_bm25_params(self):
        body = {
            "similarity": {"default": {"type": "BM25", "k1": 0.9, "b": 0.4}},
            "number_of_shards": 1,
            "number_of_replicas": 0,
        }
        self.es.indices.create(index="probe_bm25", settings=body)
        try:
            got = self.es.indices.get_settings(index="probe_bm25", flat_settings=True)["probe_bm25"]["settings"]
            if got.get("index.similarity.default.k1") != "0.9":
                raise RuntimeError(f"k1 was not taken: {got}")
        finally:
            self.es.indices.delete(index="probe_bm25")
        return "PUT index settings similarity.default = {type: BM25, k1: 0.9, b: 0.4}, read back"

    def cap_analyzer_choice(self):
        self.es.indices.analyze(analyzer="english", text="running dogs")
        return "analysis.analyzer with a built-in (`english`) or custom analyzer (tokenizer, token filters) per field"


# ---------------------------------------------------------------- CrateDB


class TextCrateDB(TextMixin, tc.CrateEngine):
    """CrateDB: a served engine (the pinned image of the table lanes, the `crate` client over HTTP), one table `docs` of one shard and no replica, a `FULLTEXT` index per text
    column, searched with `MATCH` and ranked by `_score`. The reference documents `_score` as a relative relevance value and names no similarity, so the BM25 label is not claimed.
    Aligned: a custom analyzer, the `pattern` tokenizer on `[^\\p{L}\\p{N}]+` then `lowercase` (the same chain as the Elasticsearch class). Vendor: the built-in `english` analyzer
    on `title` and `text`. A row is searchable after the next refresh (1 s by default), which T09 measures; `settle` runs `REFRESH TABLE` outside the clock. The load is the
    client's bulk insert (`executemany`), refresh off, then one refresh and one `OPTIMIZE` to one segment. The translog is set with `ALTER TABLE` and read back from
    `information_schema.tables`."""

    name = "cratedb"
    klass = "served"
    DESIGN_ROW = "cratedb"
    IMAGE = tc.CRATE_IMAGE
    FIELDS = {"aligned": ["contents"], "vendor": ["title", "text"]}
    ANALYZER = {
        "aligned": {
            "analyzer": "custom analyzer: `pattern` tokenizer on `[^\\p{L}\\p{N}]+`, then `lowercase`: Unicode letters and digits as tokens, no stop words, no stemming",
            "bm25": "none claimed: `_score` is documented as a relative relevance value, with no named similarity and no k1 or b setting",
            "fields": "one indexed column `contents`",
            "index": "contents TEXT INDEX USING FULLTEXT WITH (analyzer = 'aligned'); id TEXT PRIMARY KEY; share INTEGER",
        },
        "vendor": {
            "analyzer": "the built-in `english` analyzer (English stemming and stop words) on `title` and `text`",
            "bm25": "none claimed: `_score` at its defaults",
            "fields": "two indexed columns `title` and `text`",
            "index": "title and text TEXT INDEX USING FULLTEXT WITH (analyzer = 'english'); id TEXT PRIMARY KEY; share INTEGER",
        },
    }

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.store_dir, self._loaded, self.run_vol = config, dataset, None, False, None

    @classmethod
    def unavailable_reason(cls):
        return None if importlib.util.find_spec("crate") else "the `crate` client is not installed"

    def _ddl(self):
        cols = (
            "contents TEXT INDEX USING FULLTEXT WITH (analyzer = 'aligned')"
            if self.config == "aligned"
            else "title TEXT INDEX USING FULLTEXT WITH (analyzer = 'english'), text TEXT INDEX USING FULLTEXT WITH (analyzer = 'english')"
        )
        c = self.CLASS_SETTINGS[bc.BOUNDED]
        return (
            f"CREATE TABLE docs (id TEXT PRIMARY KEY, share INTEGER, {cols}) CLUSTERED INTO 1 SHARDS WITH (number_of_replicas = 0, \"translog.durability\" = '{c['translog.durability']}', "
            f"\"translog.sync_interval\" = '{c['translog.sync_interval_ms']}ms')"
        )

    def open(self, store, run_dir, writable):
        if self.fresh:
            os.makedirs(run_dir, exist_ok=True)
            self.store_dir = run_dir
            self.golden_vol = f"tl_crate_golden_{tl.uuid.uuid4().hex[:8]}"
            tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.golden_vol)
            self._start(self.golden_vol)
            if self.config == "aligned":
                self.cur.execute(
                    "CREATE ANALYZER aligned (TOKENIZER aligned_tok WITH (type = 'pattern', pattern = '[^\\p{L}\\p{N}]+'), TOKEN_FILTERS (lowercase))"
                )
            self.cur.execute(self._ddl())
            self._wait_green()
            # the table is created at the load's class; a fresh engine of another class (the durability step) is set to its own
            if self.durability != bc.BOUNDED:
                self._set_class()
            return
        vol = json.load(open(os.path.join(store, "store.json")))["volume"]
        self.run_vol = f"tl_crate_run_{tl.uuid.uuid4().hex[:10]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.run_vol)
        r = tl.subprocess.run(
            [
                "docker",
                "run",
                *tl.JOB_LABEL,
                "--rm",
                "--label",
                tl.LABEL,
                "--label",
                tl.RUN_LABEL,
                "--entrypoint",
                "cp",
                "-v",
                f"{vol}:/from:ro",
                "-v",
                f"{self.run_vol}:/to",
                tc.CRATE_IMAGE,
                "-a",
                "/from/.",
                "/to/",
            ],
            capture_output=True,
            text=True,
        )
        if r.returncode:
            raise RuntimeError("clone failed: " + r.stderr.strip()[:300])
        self._start(self.run_vol)
        self._wait_green()
        self._set_class()

    def _set_class(self):
        want = self.CLASS_SETTINGS[self.durability]
        sync = (
            f", \"translog.sync_interval\" = '{want['translog.sync_interval_ms']}ms'"
            if "translog.sync_interval_ms" in want
            else ""
        )
        self.cur.execute(
            f"ALTER TABLE docs SET (\"translog.durability\" = '{want['translog.durability']}'{sync})"
        )  # the class, set explicitly and read back by `settings()`
        self._wait_green()

    def close(self):
        try:
            if self.fresh and self._loaded and self.cx is not None:
                self.cx.close()
                self.cx = self.cur = None
                tl._sh("docker", "stop", "-t", "120", self.cname)
                with open(os.path.join(self.store_dir, "store.json"), "w") as fh:
                    json.dump({"volume": self.golden_vol, "image": tc.CRATE_IMAGE}, fh)
                self._loaded = False
        finally:
            if self.cx is not None:
                try:
                    self.cx.close()
                except Exception:  # noqa: BLE001
                    pass
            self.cx = self.cur = None
            self._stop_container()
            if self.run_vol:
                tl._sh("docker", "volume", "rm", "-f", self.run_vol, check=False)

    def run_stats(self):
        return {**tl.PostgresEngine.run_stats(self), **TextMixin.run_stats(self)}

    def settings(self):
        self.cur.execute(
            "SELECT settings['translog']['durability'], settings['translog']['sync_interval'], number_of_shards, number_of_replicas FROM information_schema.tables "
            "WHERE table_schema = 'doc' AND table_name = 'docs'"
        )
        d, sync, shards, reps = self.cur.fetchall()[0]
        return {
            "translog.durability": d,
            "translog.sync_interval_ms": int(sync) if sync is not None else None,
            "shards": shards,
            "replicas": str(reps),
        }

    def expected_settings(self):
        return dict(self.CLASS_SETTINGS[self.durability])

    def durability_readback(self):
        s = self.settings()
        return {k: s[k] for k in ("translog.durability", "translog.sync_interval_ms")}

    # load -------------------------------------------------------------
    def prepare_rows(self, prep, run_dir):
        return (
            [(i, share, data.flat_text(t, x)) for i, share, t, x in prep]
            if self.config == "aligned"
            else [(i, share, t, x) for i, share, t, x in prep]
        )

    def _insert_sql(self):
        return (
            "INSERT INTO docs (id, share, contents) VALUES (?, ?, ?)"
            if self.config == "aligned"
            else "INSERT INTO docs (id, share, title, text) VALUES (?, ?, ?, ?)"
        )

    def ingest_rows(self, rows, run_dir):
        t0 = time.perf_counter()
        self.cur.execute("ALTER TABLE docs SET (refresh_interval = 0)")
        for i in range(0, len(rows), BULK_BATCH):
            self.many(self._insert_sql(), rows[i : i + BULK_BATCH])
        t1 = time.perf_counter()
        self.cur.execute("ALTER TABLE docs SET (refresh_interval = 1000)")
        self.cur.execute("REFRESH TABLE docs")
        self.cur.execute("OPTIMIZE TABLE docs WITH (max_num_segments = 1)")
        self.cur.execute("ANALYZE")
        t2 = time.perf_counter()
        return {
            "path": "the client's bulk insert (`executemany`), refresh off during the load, then refresh, `OPTIMIZE` to one segment and `ANALYZE`",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        self._loaded = True

    def store_bytes(self):
        self.cur.execute(
            "SELECT coalesce(sum(size), 0) FROM sys.shards WHERE schema_name = 'doc' AND table_name = 'docs' AND \"primary\""
        )
        return int(self.cur.fetchall()[0][0])

    def settle(self):
        self.cur.execute("REFRESH TABLE docs")

    def count(self):
        self.settle()
        self.cur.execute("SELECT count(*) FROM docs")
        return int(self.cur.fetchall()[0][0])

    def digest(self):
        self.settle()
        flat = "contents" if self.config == "aligned" else "title, text"
        return data.table_digest(self._digest_rows(flat))

    DIGEST_PAGE = 20000

    def _digest_rows(self, flat):
        """The rows in pages by id (keyset): one result of every document passes CrateDB's query breaker at the small size (2,681,468 docs, `result-buffer`)."""
        last = None
        while True:
            where, params = ("WHERE id > ? ", [last]) if last is not None else ("", [])
            self.cur.execute(f"SELECT id, share, {flat} FROM docs {where}ORDER BY id LIMIT {self.DIGEST_PAGE}", params)
            page = self.cur.fetchall()
            for r in page:
                yield (r[0], r[1], r[2] if self.config == "aligned" else (r[2] + "\n" + r[3] if r[2] else r[3]))
            if len(page) < self.DIGEST_PAGE:
                return
            last = page[-1][0]

    # queries ----------------------------------------------------------
    def _where(self, b):
        """The `MATCH` predicate of a binding (the terms are the bound text, analysed by the column's analyzer) and its parameters."""
        op, cols = b["op"], self.FIELDS[self.config]
        target = cols[0] if len(cols) == 1 else "(" + ", ".join(cols) + ")"
        if op == "phrase":
            using = "USING phrase"
        elif op == "prefix":
            using = "USING phrase_prefix"
        elif op == "and":
            using = (
                "USING best_fields WITH (operator = 'and')"
                if len(cols) == 1
                else "USING cross_fields WITH (operator = 'and')"
            )
        else:
            using = "USING best_fields WITH (operator = 'or')"
        sql, params = f"MATCH({target}, ?) {using}", [" ".join(b["terms"])]
        if b.get("filter"):
            sql += " AND share < ?"
            params.append(b["filter"]["share_lt"])
        return sql, params

    def _top(self, b, k):
        if not b["terms"]:
            return {"ids": [], "total": None}
        sql, params = self._where(b)
        self.cur.execute(f"SELECT id FROM docs WHERE {sql} ORDER BY _score DESC, id LIMIT {int(k)}", params)
        return {"ids": [r[0] for r in self.cur.fetchall()], "total": None}

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_phrase = q_prefix = q_filtered = q_term

    def q_count(self, b):
        r = self._top(b, b["k"])
        r["total"] = self.count_hits(b)
        return r

    def count_hits(self, b):
        if not b["terms"]:
            return 0
        sql, params = self._where(b)
        self.cur.execute(f"SELECT count(*) FROM docs WHERE {sql}", params)
        return int(self.cur.fetchall()[0][0])

    def match_all(self, b):
        if not b["terms"]:
            return []
        sql, params = self._where(b)
        self.cur.execute(f"SELECT id FROM docs WHERE {sql}", params)
        return [r[0] for r in self.cur.fetchall()]

    # writes -----------------------------------------------------------
    def _doc_row(self, d):
        return (
            (d["id"], d["share"], data.flat_text(d["title"], d["text"]))
            if self.config == "aligned"
            else (d["id"], d["share"], d["title"], d["text"])
        )

    def insert_batch(self, docs):
        self.many(self._insert_sql(), [self._doc_row(d) for d in docs])

    def insert_one(self, doc):
        self.cur.execute(
            self._insert_sql(), self._doc_row(doc)
        )  # one statement, one request, in the engine's class; visible after the next refresh: T09 polls for it

    def attach_vectors(self, ids, matrix):
        """The vector side of T08: a `FLOAT_VECTOR(dim)` column `vec`, filled by a bulk `UPDATE` by primary key, searched with `knn_match` (CrateDB reference, vector search)."""
        super().attach_vectors(ids, matrix)
        dim = len(matrix[0])
        if getattr(self, "_vec_dim", None) == dim:
            return
        self.cur.execute(f"ALTER TABLE docs ADD COLUMN vec FLOAT_VECTOR({dim})")
        self.many("UPDATE docs SET vec = ? WHERE id = ?", [([float(x) for x in row], i) for i, row in zip(ids, matrix)])
        self.settle()
        self._vec_dim = dim

    def vector_top(self, qvec, k):
        self.cur.execute(
            f"SELECT id FROM docs WHERE knn_match(vec, ?, ?) ORDER BY _score DESC, id LIMIT {int(k)}",
            ([float(x) for x in qvec], max(100, 10 * int(k))),
        )
        return [r[0] for r in self.cur.fetchall()]

    def cap_bm25_params(self):
        raise NotImplementedError(
            "the reference documents `_score` as a relative relevance value and names no similarity; neither `CREATE TABLE` nor `CREATE ANALYZER` offers k1 or b (CrateDB reference, Full-text search, MATCH predicate)"
        )

    def cap_analyzer_choice(self):
        self.cur.execute("SELECT 1 FROM information_schema.routines WHERE routine_type = 'ANALYZER' LIMIT 1")
        return "CREATE ANALYZER with a tokenizer, token filters and char filters, or a built-in analyzer (`english`) per column in `INDEX USING FULLTEXT WITH (analyzer = ...)`"


# ---------------------------------------------------------------- SurrealDB


class TextSurreal(TextMixin, ts.SurrealEngine):
    """SurrealDB (served): the pinned v3.2.6 image of the table lanes, the vendor's Python SDK over the WebSocket RPC, one schemaless table `docs` (record id = the document id, the id
    again in `docid`), a `FULLTEXT` index on one field, searched with the matches operator `@0,OR@` or `@0,AND@` and ranked by `search::score(0)` (BM25, `BM25(1.2, 0.75)` set explicitly on
    the index, as for Elasticsearch). Aligned: `TOKENIZERS blank, punct` and the `lowercase` filter (letters and digits as tokens, no stop words, no stemming). Vendor: the same tokenizers
    with `lowercase` and `snowball(english)`, over `contents`, a field the engine computes (`DEFINE FIELD ... VALUE string::concat(title, ' ', text)`) because a full-text index takes one field.
    The index is built after the load (`CONCURRENTLY`, polled until `ready`) and follows every later write inside its transaction, so a written document is searchable at once and `settle` has
    nothing to do. A phrase and a prefix have no operator in the full-text documentation of the pinned version and returned 0 rows in the forms tried (design 6.4): those two classes are
    `cannot express`. The vector side of T08 is an `HNSW` index (cosine) searched with the `<|k,ef|>` operator. The class is the RocksDB path option `sync` (`1s` at `bounded`, `every` at
    `strict`) of `surreal start`, read back from the startup log."""

    name = "surrealdb"
    klass = "served"
    DESIGN_ROW = "surrealdb_served"
    DOC = "https://surrealdb.com/docs/surrealdb/models/full-text-search"
    ANALYZER = {
        "aligned": {
            "analyzer": "`DEFINE ANALYZER ... TOKENIZERS blank, punct FILTERS lowercase`: lowercase, letters and digits as tokens, no stop words, no stemming",
            "bm25": "`BM25(1.2, 0.75)` set explicitly on the full-text index; `search::score`",
            "fields": "one indexed field `contents`",
            "index": "DEFINE INDEX ft ON docs FIELDS contents FULLTEXT ANALYZER aligned BM25(1.2, 0.75) CONCURRENTLY",
        },
        "vendor": {
            "analyzer": "`TOKENIZERS blank, punct FILTERS lowercase, snowball(english)`: English stemming, no stop word list",
            "bm25": "`BM25(1.2, 0.75)` set explicitly on the full-text index",
            "fields": "two fields `title` and `text`, indexed as one computed field `contents` (`string::concat(title, ' ', text)`)",
            "index": "DEFINE FIELD contents ON docs VALUE string::concat(title, ' ', text); DEFINE INDEX ft ON docs FIELDS contents FULLTEXT ANALYZER vendor BM25(1.2, 0.75) CONCURRENTLY",
        },
    }
    ANALYZER_DDL = {
        "aligned": "DEFINE ANALYZER aligned TOKENIZERS blank, punct FILTERS lowercase",
        "vendor": "DEFINE ANALYZER vendor TOKENIZERS blank, punct FILTERS lowercase, snowball(english)",
    }
    EF = 200

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.store_dir, self._loaded, self.run_vol, self._vec_dim = (
            config,
            dataset,
            None,
            False,
            None,
            None,
        )

    @classmethod
    def unavailable_reason(cls):
        return None if importlib.util.find_spec("surrealdb") else "the `surrealdb` client is not installed"

    def _q(self, sql, vars=None):
        return self._retry(sql, vars)

    def open(self, store, run_dir, writable):
        if not self.fresh:
            return ts.SurrealEngine.open(
                self, store, run_dir, writable
            )  # a copy of the loaded volume, started with the `sync` option of the class
        os.makedirs(run_dir, exist_ok=True)
        self.store_dir = run_dir
        self.golden_vol = f"tl_sdb_golden_{tl.uuid.uuid4().hex[:8]}"
        self._prepare_volume(self.golden_vol)
        self._start(self.golden_vol)
        self._q("DEFINE TABLE docs SCHEMALESS")
        self._q(self.ANALYZER_DDL[self.config])
        if self.config == "vendor":
            self._q("DEFINE FIELD contents ON docs VALUE string::concat(title, ' ', text)")

    def close(self):
        if self.fresh and self._loaded and self.cx is not None:
            try:
                self.cx.close()
            except Exception:  # noqa: BLE001
                pass
            self.cx = self.db = None
            tl._sh("docker", "stop", "-t", "120", self.cname)
            with open(os.path.join(self.store_dir, "store.json"), "w") as fh:
                json.dump({"volume": self.golden_vol, "image": ts.SURREAL_IMAGE}, fh)
            self._loaded = False
        ts.SurrealEngine.close(self)

    def run_stats(self):
        return {**ts.SurrealEngine.run_stats(self), **TextMixin.run_stats(self)}

    def expected_settings(self):
        return dict(self.CLASS_SETTINGS[self.durability])

    def durability_readback(self):
        s = self.settings()
        return {k: s[k] for k in self.CLASS_SETTINGS[self.durability]}

    # load -------------------------------------------------------------
    def prepare_rows(self, prep, run_dir):
        if self.config == "aligned":
            return [{"id": i, "docid": i, "share": share, "contents": data.flat_text(t, x)} for i, share, t, x in prep]
        return [{"id": i, "docid": i, "share": share, "title": t, "text": x} for i, share, t, x in prep]

    def _await_index(self, name):
        deadline = time.time() + ts.INDEX_WAIT_S
        while True:
            info = self._q(f"INFO FOR INDEX {name} ON docs")
            last = info["building"] if isinstance(info, dict) and "building" in info else info
            st = last["status"] if isinstance(last, dict) else last
            if st == "ready":
                return
            if st == "error" or time.time() > deadline:
                raise RuntimeError(f"index {name} is {st} ({last})")
            time.sleep(ts.INDEX_POLL_S)

    def ingest_rows(self, rows, run_dir):
        t0 = time.perf_counter()
        for i in range(0, len(rows), ts.BATCH):
            self._q("INSERT INTO docs $docs RETURN NONE", {"docs": rows[i : i + ts.BATCH]})
        t1 = time.perf_counter()
        self._q(f"DEFINE INDEX ft ON docs FIELDS contents FULLTEXT ANALYZER {self.config} BM25(1.2, 0.75) CONCURRENTLY")
        self._await_index("ft")
        t2 = time.perf_counter()
        return {
            "path": f"`INSERT INTO docs $docs RETURN NONE`, {ts.BATCH} records per statement over the WebSocket RPC, then `DEFINE INDEX ... FULLTEXT ... CONCURRENTLY` polled until `ready`",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        self._loaded = True

    def store_bytes(self):
        r = tl._sh(
            "docker",
            "run",
            *tl.JOB_LABEL,
            "--rm",
            "--label",
            tl.RUN_LABEL,
            "--entrypoint",
            "du",
            "-v",
            f"{self.golden_vol}:/d:ro",
            tl.PG_IMAGE,
            "-sb",
            "/d",
        )
        return int(r.stdout.split()[0])

    def settle(self):
        """A write is in the index when its transaction commits: nothing to wait for."""

    def count(self):
        r = self._q("SELECT count() AS n FROM docs GROUP ALL")
        return int(r[0]["n"]) if r else 0

    def digest(self):
        cols = "contents" if self.config == "aligned" else "title, text"
        rows, page, start = [], 20000, 0
        while True:
            got = self._q(f"SELECT docid, share, {cols} FROM docs ORDER BY docid LIMIT {page} START {start}")
            rows += [
                (
                    r["docid"],
                    r["share"],
                    r["contents"]
                    if self.config == "aligned"
                    else data.flat_text(r.get("title", ""), r.get("text", "")),
                )
                for r in got
            ]
            if len(got) < page:
                break
            start += page
        return data.table_digest(rows)

    # queries ----------------------------------------------------------
    def _where(self, b):
        op = "AND" if b["op"] == "and" else "OR"
        sql, vars_ = f"contents @0,{op}@ $q", {"q": " ".join(b["terms"])}
        if b.get("filter"):
            sql += " AND share < $s"
            vars_["s"] = b["filter"]["share_lt"]
        return sql, vars_

    def _top(self, b, k):
        if not b["terms"]:
            return {"ids": [], "total": None}
        sql, vars_ = self._where(b)
        rows = self._q(
            f"SELECT docid, search::score(0) AS score FROM docs WHERE {sql} ORDER BY score DESC, docid LIMIT {int(k)}",
            vars_,
        )
        return {"ids": [r["docid"] for r in rows], "total": None}

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_filtered = q_term

    def q_phrase(self, b):
        raise NotImplementedError(
            f"the full-text search page of the pinned version (v3.2.6) documents the matches operator `@@` over analysed terms and no phrase operator; the forms tried in design 6.4 returned 0 rows ({self.DOC})"
        )

    def q_prefix(self, b):
        raise NotImplementedError(
            f"the full-text search page of the pinned version (v3.2.6) documents no prefix operator, and an edge-ngram filter is a different analyzer from the aligned one; the forms tried in design 6.4 returned 0 rows ({self.DOC})"
        )

    def q_count(self, b):
        r = self._top(b, b["k"])
        r["total"] = self.count_hits(b)
        return r

    def count_hits(self, b):
        if not b["terms"]:
            return 0
        sql, vars_ = self._where(b)
        r = self._q(f"SELECT count() AS n FROM docs WHERE {sql} GROUP ALL", vars_)
        return int(r[0]["n"]) if r else 0

    def match_all(self, b):
        if not b["terms"]:
            return []
        sql, vars_ = self._where(b)
        return [r["docid"] for r in self._q(f"SELECT docid FROM docs WHERE {sql}", vars_)]

    # writes -----------------------------------------------------------
    def _doc(self, d):
        if self.config == "aligned":
            return {
                "id": d["id"],
                "docid": d["id"],
                "share": d["share"],
                "contents": data.flat_text(d["title"], d["text"]),
            }
        return {"id": d["id"], "docid": d["id"], "share": d["share"], "title": d["title"], "text": d["text"]}

    def insert_batch(self, docs):
        self._q("INSERT INTO docs $docs RETURN NONE", {"docs": [self._doc(d) for d in docs]})

    def insert_one(self, doc):
        self._q("INSERT INTO docs $docs RETURN NONE", {"docs": [self._doc(doc)]})

    def attach_vectors(self, ids, matrix):
        """The vector side of T08: a field `vec` filled by bulk updates by record id, an `HNSW` index (cosine) built after, searched with `<|k,ef|>`."""
        super().attach_vectors(ids, matrix)
        dim = len(matrix[0])
        if self._vec_dim == dim:
            return
        for i in range(0, len(ids), 500):
            rows = [{"id": d, "v": [float(x) for x in v]} for d, v in zip(ids[i : i + 500], matrix[i : i + 500])]
            self._q(
                "FOR $r IN $rows { UPDATE type::record('docs', $r.id) SET vec = $r.v RETURN NONE; }", {"rows": rows}
            )
        self._q(f"DEFINE INDEX hv ON docs FIELDS vec HNSW DIMENSION {dim} DIST COSINE CONCURRENTLY")
        self._await_index("hv")
        self._vec_dim = dim

    def vector_top(self, qvec, k):
        rows = self._q(
            f"SELECT docid, vector::distance::knn() AS d FROM docs WHERE vec <|{int(k)},{max(self.EF, 10 * int(k))}|> $q ORDER BY d, docid",
            {"q": [float(x) for x in qvec]},
        )
        return [r["docid"] for r in rows]

    def cap_bm25_params(self):
        return "DEFINE INDEX ft ON docs FIELDS contents FULLTEXT ANALYZER aligned BM25(1.2, 0.75): k1 and b are arguments of the index definition (SurrealDB documentation, DEFINE INDEX, full-text index)"

    def cap_analyzer_choice(self):
        return "DEFINE ANALYZER name TOKENIZERS blank, punct, class, camel FILTERS lowercase, ascii, snowball(english), ngram, edgengram, then FULLTEXT ANALYZER name on the index"


# ---------------------------------------------------------------- ArcadeDB embedded


class ArcadeTextSql:
    """The statements of the text-search lane on ArcadeDB, shared by the embedded class and the server class: the two indexes, the Lucene query strings, the SQL of T01 to T07
    and the capability probes. A class supplies `_rows(sql, *params)` (the rows of a query as dicts) and `_cmd(sql, *params)` (one command). The description of each arm is in its own class."""

    DOC_URL = "https://docs.arcadedb.com/arcadedb/how-to/data-modeling/full-text-index"
    ANALYZER = {
        "aligned": {
            "analyzer": "rewrite: the client writes the lane's tokens (lowercase runs of letters and digits) into a property `tokens` joined by spaces, indexed with Lucene `WhitespaceAnalyzer`; "
            "no stop words, no stemming (no documented analyzer of the engine splits on every non-letter, non-digit character)",
            "bm25": "`similarity` BM25 with `bm25_k1` 1.2 and `bm25_b` 0.75 in the index METADATA, set explicitly",
            "fields": "one indexed property `tokens` (the published text stays in `contents`)",
            "index": 'CREATE INDEX ON docs (tokens) FULL_TEXT METADATA {"analyzer": "org.apache.lucene.analysis.core.WhitespaceAnalyzer", "similarity": "BM25", "bm25_k1": 1.2, "bm25_b": 0.75}',
        },
        "vendor": {
            "analyzer": "Lucene `EnglishAnalyzer` (English stemming and stop words) on `title` and `text`",
            "bm25": "BM25 at the index defaults (k1 1.2, b 0.75), set explicitly",
            "fields": "two indexed properties `title` and `text`, one multi-property index",
            "index": "CREATE INDEX ON docs (title, text) FULL_TEXT METADATA {analyzer EnglishAnalyzer, BM25 k1 1.2 b 0.75}",
        },
    }
    EN = "org.apache.lucene.analysis.en.EnglishAnalyzer"
    WS = "org.apache.lucene.analysis.core.WhitespaceAnalyzer"

    def _meta(self):
        base = '"similarity": "BM25", "bm25_k1": 1.2, "bm25_b": 0.75'
        return "{" + f'"analyzer": "{self.WS if self.config == "aligned" else self.EN}", {base}' + "}"

    def _props(self):
        return ["contents", "tokens"] if self.config == "aligned" else ["title", "text"]

    def _indexed(self):
        return ["tokens"] if self.config == "aligned" else ["title", "text"]

    def _create_indexes(self):
        self._cmd(f"CREATE INDEX ON docs ({', '.join(self._indexed())}) FULL_TEXT METADATA {self._meta()}")

    def prepare_rows(self, prep, run_dir):
        if self.config == "aligned":
            return [
                {
                    "id": i,
                    "share": share,
                    "contents": data.flat_text(t, x),
                    "tokens": " ".join(data.tokenize(data.flat_text(t, x))),
                }
                for i, share, t, x in prep
            ]
        return [{"id": i, "share": share, "title": t, "text": x} for i, share, t, x in prep]

    def _search(self):
        return "SEARCH_INDEX('docs[tokens]', ?)" if self.config == "aligned" else "SEARCH_FIELDS(['title', 'text'], ?)"

    def _lucene(self, b):
        t = b["terms"]
        op = b["op"]
        if op == "and":
            return " ".join("+" + x for x in t)
        if op == "prefix":
            return t[0] + "*"
        if op == "phrase":
            return '"' + " ".join(t) + '"'
        return " ".join(t)

    def _where(self, b):
        sql, params = f"{self._search()} = true", [self._lucene(b)]
        if b.get("filter"):
            sql += " AND share < ?"
            params.append(b["filter"]["share_lt"])
        return sql, params

    def _top(self, b, k):
        if not b["terms"]:
            return {"ids": [], "total": None}
        sql, params = self._where(b)
        rows = self._rows(f"SELECT id FROM docs WHERE {sql} ORDER BY $score DESC, id LIMIT {int(k)}", *params)
        return {"ids": [r["id"] for r in rows], "total": None}

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_prefix = q_filtered = q_term

    def q_phrase(self, b):
        self.phrase_guard(b)
        return self._top(b, b["k"])

    def q_count(self, b):
        r = self._top(b, b["k"])
        r["total"] = self.count_hits(b)
        return r

    def count_hits(self, b):
        if b["op"] == "phrase":
            self.phrase_guard(b)
        if not b["terms"]:
            return 0
        sql, params = self._where(b)
        return int(self._rows(f"SELECT count(*) AS n FROM docs WHERE {sql}", *params)[0]["n"])

    def match_all(self, b):
        if b["op"] == "phrase":
            self.phrase_guard(b)
        if not b["terms"]:
            return []
        sql, params = self._where(b)
        return [r["id"] for r in self._rows(f"SELECT id FROM docs WHERE {sql}", *params)]

    def _doc_row(self, d):
        if self.config == "aligned":
            flat = data.flat_text(d["title"], d["text"])
            return (d["id"], d["share"], flat, " ".join(data.tokenize(flat)))
        return (d["id"], d["share"], d["title"], d["text"])

    def _insert_sql(self):
        return (
            "INSERT INTO docs SET id = ?, share = ?, contents = ?, tokens = ?"
            if self.config == "aligned"
            else "INSERT INTO docs SET id = ?, share = ?, title = ?, text = ?"
        )

    def cap_bm25_params(self):
        stmt = 'CREATE INDEX ON capprobe (t) FULL_TEXT METADATA {"similarity": "BM25", "bm25_k1": 0.9, "bm25_b": 0.4}'
        self._cmd("CREATE DOCUMENT TYPE capprobe")
        self._cmd("CREATE PROPERTY capprobe.t STRING")
        self._cmd(stmt)
        return stmt

    def cap_analyzer_choice(self):
        return 'CREATE INDEX ON docs (col) FULL_TEXT METADATA {"analyzer": "org.apache.lucene.analysis.en.EnglishAnalyzer"} (any Lucene analyzer class with a no-argument constructor)'


class TextArcadeDB(ArcadeTextSql, TextMixin, tl.ArcadeEngine):
    """ArcadeDB in the process (`arcadedb-jvm`, the pinned release of the lane): a document type `docs`, a `FULL_TEXT` index (Lucene analyzers over the engine's own LSM postings,
    BM25 as the similarity with `bm25_k1` and `bm25_b` in the index `METADATA`), searched with `SEARCH_INDEX` and `SEARCH_FIELDS` in SQL and ranked by `$score`
    (ArcadeDB documentation, "Full-text index": https://docs.arcadedb.com/arcadedb/how-to/data-modeling/full-text-index).
    Aligned: the documented analyzers of the engine are `StandardAnalyzer` (UAX 29 segmentation: an apostrophe, an underscore or a decimal point does not split a token), `SimpleAnalyzer`
    (letters only, digits dropped) and `WhitespaceAnalyzer`, and none of them splits on every character that is not a letter or a digit, so the aligned configuration is a rewrite:
    the type carries the published `contents` and a second property `tokens`, the lane's own tokens (`data.tokenize`: lowercase runs of letters and digits) joined by single spaces,
    made in the client at load and at every insert (the counterpart of PostgreSQL's generated `tsvector` column), and the index is on `tokens` with `WhitespaceAnalyzer`, k1 1.2 and b 0.75 set
    explicitly. Vendor: `EnglishAnalyzer` on `title` and `text`, one multi-property index, searched with `SEARCH_FIELDS`. A committed document is searchable at commit
    (there is no refresh step). The load is `insert_many` (the engine's batch insert API), then `CREATE INDEX` on the loaded type. The class is `txWalFlush`, set at process start
    (JVM argument) and read back from the open database."""

    name = "arcadedb_embedded"
    klass = "in-process"
    OWN_JOB = True
    EXTRA_DEPS = ["arcadedb-jvm==26.11.1"]
    JAVA = "21"
    DESIGN_ROW = "arcadedb"

    def phrase_guard(self, b):
        raise NotImplementedError(
            f"a phrase query matches every record that holds all its terms, in any order, before v26.12.1 (the pinned release is 26.11.1): no phrase form ({self.DOC_URL})"
        )

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.path, self.db, self.cx, self._vec_dim = config, dataset, None, None, None, None

    @classmethod
    def unavailable_reason(cls):
        import importlib.metadata as md

        try:
            md.version("arcadedb-jvm")
        except md.PackageNotFoundError:
            return (
                "the arcadedb-jvm package is not installed in this environment (install it with `uv add arcadedb-jvm`)"
            )
        return None

    _jvm_started = False  # the JVM arguments and the heap are fixed by the first database of the process

    def _kw(self):
        if TextArcadeDB._jvm_started:
            return {}  # a second open in the process (the read-back opens both classes): the class is then applied by `ALTER DATABASE` and a reopen, and read back after it
        TextArcadeDB._jvm_started = True
        return tl.ArcadeEngine._kw(self)

    def _rows(self, sql, *params):
        return self.db.query("sql", sql, *params).to_list()

    def _cmd(self, sql, *params):
        return self.db.command("sql", sql, *params)

    # state ------------------------------------------------------------
    def open(self, store, run_dir, writable):
        arcadedb = self._lib()
        os.makedirs(run_dir, exist_ok=True)
        dst = os.path.join(run_dir, "db")
        shutil.rmtree(dst, ignore_errors=True)
        self.path = dst
        if self.fresh:
            self.db = arcadedb.create_database(dst, **self._kw())
            self.cx = self.db
            self.db.command("sql", "CREATE DOCUMENT TYPE docs")
            for c, t in (("id", "STRING"), ("share", "INTEGER"), *[(c, "STRING") for c in self._props()]):
                self.db.command("sql", f"CREATE PROPERTY docs.{c} {t}")
            return
        shutil.copytree(os.path.join(store, "db"), dst)  # one JVM per database directory: every run has its own copy
        self.db = arcadedb.open_database(dst, **self._kw())
        self.cx = self.db
        want = self.CLASS_SETTINGS[self.durability]["txWalFlush"]
        if self.tx_wal_flush() != want:
            # a database keeps the `txWalFlush` it was created under; `ALTER DATABASE` reads back at once and takes effect after a close and reopen (ArcadeData/arcadedb#15265)
            self.db.command("sql", f"ALTER DATABASE `arcadedb.txWalFlush` {want}")
            self.db.close()
            self.db = self.cx = arcadedb.open_database(dst, **self._kw())

    def expected_settings(self):
        return dict(self.CLASS_SETTINGS[self.durability])

    def durability_readback(self):
        return {"txWalFlush": self.tx_wal_flush()}

    def run_stats(self):
        return TextMixin.run_stats(self)

    def ingest_rows(self, rows, run_dir):
        t0 = time.perf_counter()
        for i in range(0, len(rows), BULK_BATCH):
            self.db.insert_many("docs", rows[i : i + BULK_BATCH], parallel=True)
        t1 = time.perf_counter()
        self._create_indexes()
        t2 = time.perf_counter()
        return {
            "path": "`insert_many(parallel=True)` batches of 5,000 (the engine's batch insert API), then `CREATE INDEX ... FULL_TEXT` on the loaded type",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        pass

    def store_bytes(self):
        return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(self.path) for f in fs)

    def count(self):
        return int(self.db.query("sql", "SELECT count(*) AS n FROM docs").to_list()[0]["n"])

    def digest(self):
        rows = self.db.query(
            "sql", "SELECT id, share, " + ("contents" if self.config == "aligned" else "title, text") + " FROM docs"
        ).to_list()
        if self.config == "aligned":
            return data.table_digest([(r["id"], r["share"], r["contents"]) for r in rows])
        return data.table_digest(
            [(r["id"], r["share"], (r["title"] + "\n" + r["text"]) if r["title"] else r["text"]) for r in rows]
        )

    # writes -----------------------------------------------------------
    def insert_batch(self, docs):
        with self.db.transaction():
            for d in docs:
                self.db.command("sql", self._insert_sql(), *self._doc_row(d))

    def insert_one(self, doc):
        with (
            self.db.transaction()
        ):  # one commit per document, in the engine's class; searchable at commit, T09 polls for it
            self.db.command("sql", self._insert_sql(), *self._doc_row(doc))

    def attach_vectors(self, ids, matrix):
        """The vector side of T08: an `ARRAY_OF_FLOATS` property `vec` filled by `UPDATE` by id, an `LSM_VECTOR` index (cosine), searched with `vectorNeighbors`."""
        super().attach_vectors(ids, matrix)
        dim = len(matrix[0])
        if self._vec_dim == dim:
            return
        conv = getattr(self._lib(), "to_java_float_array", None)
        self.db.command("sql", "CREATE PROPERTY docs.vec ARRAY_OF_FLOATS")
        self.db.command("sql", "CREATE INDEX ON docs (id) NOTUNIQUE")
        for i in range(0, len(ids), 2000):
            with self.db.transaction():
                for j in range(i, min(i + 2000, len(ids))):
                    row = [float(x) for x in matrix[j]]
                    self.db.command("sql", "UPDATE docs SET vec = ? WHERE id = ?", conv(row) if conv else row, ids[j])
        self.db.command(
            "sql", f'CREATE INDEX ON docs (vec) LSM_VECTOR METADATA {{ "dimensions": {dim}, "similarity": "COSINE" }}'
        )
        self._vec_dim = dim

    def vector_top(self, qvec, k):
        conv = getattr(self._lib(), "to_java_float_array", None)
        q = [float(x) for x in qvec]
        rows = self.db.query(
            "sql",
            "SELECT id FROM (SELECT expand(vectorNeighbors(?, ?, ?, ?))) ORDER BY distance",
            "docs[vec]",
            conv(q) if conv else q,
            int(k),
            max(100, 10 * int(k)),
        ).to_list()
        return [r["id"] for r in rows]


# ---------------------------------------------------------------- Neo4j


class TextNeo4j(TextMixin, tl.Engine):
    """Neo4j (served): the pinned 2026.10.2 community image of the graph lanes, the vendor's Python driver over Bolt, one node label `Doc` (`docid`, `share`, and the text properties), a
    Lucene fulltext index (`CREATE FULLTEXT INDEX ... FOR (d:Doc) ON EACH [...]`, `fulltext.eventually_consistent` false so a committed write is in the index at commit), searched with the
    procedure `db.index.fulltext.queryNodes` (a Lucene query string built from the binding: `a b` for OR, `+a +b` for AND, `"a b"` for a phrase, `abc*` for a prefix) and ranked by its score
    (Lucene's default similarity, BM25; the index definition has no k1 or b option, so none is claimed as set: `cap_bm25_params` tries the key and records the answer).
    Aligned: the documented analyzers (`db.index.fulltext.listAvailableAnalyzers`) include `standard-no-stop-words`, `simple` (letters only) and `whitespace`, and none splits on every
    character that is not a letter or a digit, so the aligned configuration is a rewrite: the node carries the published `contents` and a second property `tokens`, the lane's own tokens
    (`data.tokenize`) joined by single spaces, written by the client at load and at every insert, and the index is on `tokens` with the `whitespace` analyzer. Vendor: the `english` analyzer
    on `title` and `text`, one index over both properties. The load is `UNWIND $rows` batches over Bolt (the client path the graph lanes use), then the fulltext index, polled until online
    (`db.awaitIndexes`). The class: Neo4j has no relaxed setting, it syncs the transaction log at every commit, so the engine is flagged `stricter than the class` (design 3.0, 6.6) and the row
    reads back the settings whose names hold `tx_log`, `checkpoint`, `sync` or `flush`. The vector side of T08 is a vector index (cosine, quantization `NONE`, search expansion 1.0 set and read
    back) searched with the Cypher 25 `SEARCH` clause."""

    name = "neo4j"
    klass = "served"
    DESIGN_ROW = "neo4j"
    DOC = "https://neo4j.com/docs/cypher-manual/current/indexes/semantic-indexes/full-text-indexes/"
    IMAGE = gb.NEO4J_IMAGE
    DATA_DIR = "/data"
    BOLT_PORT = 7687
    AUTH = ("neo4j", gb.NEO4J_PASSWORD)
    EF = 100
    ANALYZER = {
        "aligned": {
            "analyzer": "rewrite: the client writes the lane's tokens (lowercase runs of letters and digits) into a property `tokens` joined by spaces, indexed with the `whitespace` analyzer; "
            "no stop words, no stemming (no listed analyzer splits on every non-letter, non-digit character)",
            "bm25": "Lucene's default similarity (BM25, k1 1.2 and b 0.75 are Lucene's defaults); the index definition has no option for either, so neither is set",
            "fields": "one indexed property `tokens` (the published text stays in `contents`)",
            "index": "CREATE FULLTEXT INDEX ft FOR (d:Doc) ON EACH [d.tokens] OPTIONS {indexConfig: {`fulltext.analyzer`: 'whitespace', `fulltext.eventually_consistent`: false}}",
        },
        "vendor": {
            "analyzer": "the `english` analyzer (English stemming and stop words) on `title` and `text`",
            "bm25": "Lucene's default similarity (BM25), not settable",
            "fields": "two indexed properties `title` and `text`, one index",
            "index": "CREATE FULLTEXT INDEX ft FOR (d:Doc) ON EACH [d.title, d.text] OPTIONS {indexConfig: {`fulltext.analyzer`: 'english', `fulltext.eventually_consistent`: false}}",
        },
    }
    memory = gb.GraphNeo4j.memory
    container_args = gb.GraphNeo4j.container_args
    server_version = gb.GraphNeo4j.server_version
    _start = gb.GraphBolt._start
    _stop = gb.GraphBolt._stop

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.store_dir, self._loaded = config, dataset, None, False
        self.cname = self.volume = self.driver = None
        self.own_volume = False
        self._vec_dim = None

    @classmethod
    def unavailable_reason(cls):
        return None if importlib.util.find_spec("neo4j") else "the `neo4j` driver is not installed"

    def server_flags(self):
        return []

    def _run(self, text, **params):
        with self.driver.session() as s:
            return [r.data() for r in s.run(text, **params)]

    def _props(self):
        return ["contents", "tokens"] if self.config == "aligned" else ["title", "text"]

    def _index_ddl(self):
        on = "[d.tokens]" if self.config == "aligned" else "[d.title, d.text]"
        an = "whitespace" if self.config == "aligned" else "english"
        return f"CREATE FULLTEXT INDEX ft IF NOT EXISTS FOR (d:Doc) ON EACH {on} OPTIONS {{indexConfig: {{`fulltext.analyzer`: '{an}', `fulltext.eventually_consistent`: false}}}}"

    # state ------------------------------------------------------------
    def open(self, store, run_dir, writable):
        if self.fresh:
            os.makedirs(run_dir, exist_ok=True)
            self.store_dir = run_dir
            self.volume = f"tx_neo4j_golden_{tl.uuid.uuid4().hex[:8]}"
            gb._docker("volume", "create", "--label", tl.LABEL, "--label", tl.RUN_LABEL, self.volume)
            self.own_volume = True
            self._start(self.volume)
            return
        golden = open(os.path.join(store, "volume.txt")).read().strip()
        self.volume = f"tx_neo4j_run_{tl.uuid.uuid4().hex[:10]}"
        self.own_volume = True
        gb._docker("volume", "create", "--label", tl.LABEL, "--label", tl.RUN_LABEL, self.volume)
        gb._docker(
            "run",
            *tl.JOB_LABEL,
            "--rm",
            "--user",
            "0",
            "--entrypoint",
            "cp",
            "-v",
            f"{golden}:/from:ro",
            "-v",
            f"{self.volume}:/to",
            self.IMAGE,
            "-a",
            "/from/.",
            "/to/",
        )
        self._start(self.volume)

    def close(self):
        if self.fresh and self._loaded and self.driver is not None:
            self._stop(clean=True)
            with open(os.path.join(self.store_dir, "store.json"), "w") as fh:
                json.dump({"volume": self.volume, "image": self.IMAGE}, fh)
            with open(os.path.join(self.store_dir, "volume.txt"), "w") as fh:
                fh.write(self.volume)
            self._loaded = self.own_volume = False  # the loaded volume is the store: a run copies it
            self.volume = None
            return
        self._stop(clean=False)
        if self.volume and self.own_volume:
            gb._docker("volume", "rm", "-f", self.volume, check=False)
        self.volume = None

    def run_stats(self):
        return {**TextMixin.run_stats(self), **self.settings()}

    def version(self):
        return self.server_version()

    def settings(self):
        heap, cache, source = self.memory()
        return {"heap": heap, "pagecache": cache, "memory_source": source}

    def expected_settings(self):
        return {}

    def durability_readback(self):
        rows = self._run(
            "SHOW SETTINGS YIELD name, value WHERE name CONTAINS 'tx_log' OR name CONTAINS 'checkpoint' OR name CONTAINS 'sync' OR name CONTAINS 'flush' RETURN name, value ORDER BY name"
        )
        return {
            "relaxed_setting": "none found: the settings whose names hold tx_log, checkpoint, sync or flush are listed, none loosens the commit",
            "settings": {r["name"]: r["value"] for r in rows},
        }

    def is_syntax_error(self, exc):
        m = f"{type(exc).__name__} {exc}".lower()
        return "syntaxerror" in m or "syntax error" in m or "invalid input" in m

    # load -------------------------------------------------------------
    def prepare_rows(self, prep, run_dir):
        return [self._doc(dict(id=i, share=share, title=t, text=x)) for i, share, t, x in prep]

    def _doc(self, d):
        if self.config == "aligned":
            flat = data.flat_text(d["title"], d["text"])
            return {"id": d["id"], "share": d["share"], "contents": flat, "tokens": " ".join(data.tokenize(flat))}
        return {"id": d["id"], "share": d["share"], "title": d["title"], "text": d["text"]}

    def _create(self):
        sets = ", ".join(f"{p}: r.{p}" for p in self._props())
        return f"UNWIND $rows AS r CREATE (:Doc {{docid: r.id, share: r.share, {sets}}})"

    def ingest_rows(self, rows, run_dir):
        t0 = time.perf_counter()
        for i in range(0, len(rows), 1000):
            self._run(self._create(), rows=rows[i : i + 1000])
        t1 = time.perf_counter()
        self._run(self._index_ddl())
        self._run("CALL db.awaitIndexes(3600)")
        t2 = time.perf_counter()
        return {
            "path": "`UNWIND $rows AS r CREATE (:Doc {...})` batches of 1,000 over Bolt (the client path of the graph lanes; the import tool is an offline path and is not used), then `CREATE FULLTEXT INDEX` on the loaded label, polled with `db.awaitIndexes`",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine has no relaxed setting and syncs at commit ({self.durability} asked)",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        self._loaded = True

    def store_bytes(self):
        r = tl._sh(
            "docker",
            "run",
            *tl.JOB_LABEL,
            "--rm",
            "--label",
            tl.RUN_LABEL,
            "--entrypoint",
            "du",
            "-v",
            f"{self.volume}:/d:ro",
            tl.PG_IMAGE,
            "-sb",
            "/d",
        )
        return int(r.stdout.split()[0])

    def count(self):
        return int(self._run("MATCH (d:Doc) RETURN count(d) AS n")[0]["n"])

    def digest(self):
        cols = "d.contents AS c" if self.config == "aligned" else "d.title AS t, d.text AS x"
        rows = []
        with self.driver.session() as s:
            for r in s.run(f"MATCH (d:Doc) RETURN d.docid AS i, d.share AS sh, {cols}"):
                rows.append((r["i"], r["sh"], r["c"] if self.config == "aligned" else data.flat_text(r["t"], r["x"])))
        return data.table_digest(rows)

    # queries ----------------------------------------------------------
    def _lucene(self, b):
        t, op = b["terms"], b["op"]
        if op == "and":
            return " ".join("+" + x for x in t)
        if op == "phrase":
            return '"' + " ".join(t) + '"'
        if op == "prefix":
            return t[0] + "*"
        return " ".join(t)

    def _call(self, b, limit=None):
        opt = f", {{limit: {int(limit)}}}" if limit else ""
        return f"CALL db.index.fulltext.queryNodes('ft', $q{opt}) YIELD node, score", {"q": self._lucene(b)}

    def _top(self, b, k):
        if not b["terms"]:
            return {"ids": [], "total": None}
        if b.get("filter"):
            call, params = self._call(b)
            where, params["s"] = " WHERE node.share < $s", b["filter"]["share_lt"]
        else:
            call, params = self._call(b, k)
            where = ""
        rows = self._run(
            f"{call}{where} RETURN node.docid AS id, score ORDER BY score DESC, id LIMIT {int(k)}", **params
        )
        return {"ids": [r["id"] for r in rows], "total": None}

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_phrase = q_prefix = q_filtered = q_term

    def q_count(self, b):
        r = self._top(b, b["k"])
        r["total"] = self.count_hits(b)
        return r

    def count_hits(self, b):
        if not b["terms"]:
            return 0
        call, params = self._call(b)
        where = ""
        if b.get("filter"):
            where, params["s"] = " WHERE node.share < $s", b["filter"]["share_lt"]
        return int(self._run(f"{call}{where} RETURN count(node) AS n", **params)[0]["n"])

    def match_all(self, b):
        if not b["terms"]:
            return []
        call, params = self._call(b)
        return [r["id"] for r in self._run(f"{call} RETURN node.docid AS id", **params)]

    # writes -----------------------------------------------------------
    def insert_batch(self, docs):
        self._run(self._create(), rows=[self._doc(d) for d in docs])

    def insert_one(self, doc):
        self._run(
            self._create(), rows=[self._doc(doc)]
        )  # one autocommit transaction, in the index at commit (not eventually consistent)

    def attach_vectors(self, ids, matrix):
        """The vector side of T08: a property `vec` set by `docid` (a uniqueness constraint gives the lookup an index), a vector index (cosine, quantization `NONE`, search expansion 1.0, set
        and read back: the defaults of the version quantize), searched with the Cypher 25 `SEARCH` clause asking for `EF` candidates and keeping the best k."""
        super().attach_vectors(ids, matrix)
        dim = len(matrix[0])
        if self._vec_dim == dim:
            return
        self._run("CREATE CONSTRAINT doc_id IF NOT EXISTS FOR (d:Doc) REQUIRE d.docid IS UNIQUE")
        self._run("CALL db.awaitIndexes(3600)")
        for i in range(0, len(ids), 500):
            rows = [{"id": d, "v": [float(x) for x in v]} for d, v in zip(ids[i : i + 500], matrix[i : i + 500])]
            self._run("UNWIND $rows AS r MATCH (d:Doc {docid: r.id}) SET d.vec = r.v", rows=rows)
        self._run(
            f"CREATE VECTOR INDEX hv IF NOT EXISTS FOR (d:Doc) ON (d.vec) OPTIONS {{indexConfig: {{`vector.dimensions`: {dim}, `vector.similarity_function`: 'cosine', "
            "`vector.quantization.type`: 'NONE', `vector.default_search_expansion_factor`: 1.0}}"
        )
        self._run("CALL db.awaitIndexes(3600)")
        cfg = self._run("SHOW VECTOR INDEXES YIELD name, options WHERE name = 'hv' RETURN options.indexConfig AS c")[0][
            "c"
        ]
        if (
            cfg.get("vector.quantization.type") != "NONE"
            or float(cfg.get("vector.default_search_expansion_factor") or 0) != 1.0
        ):
            raise RuntimeError(f"the vector index was read back as {cfg}, not quantization NONE and expansion 1.0")
        self._vec_dim = dim

    def vector_top(self, qvec, k):
        rows = self._run(
            "CYPHER 25 MATCH (d:Doc) SEARCH d IN (VECTOR INDEX hv FOR $q LIMIT $ef) SCORE AS score RETURN d.docid AS id ORDER BY score DESC, id LIMIT $k",
            q=[float(x) for x in qvec],
            ef=max(int(k), self.EF),
            k=int(k),
        )
        return [r["id"] for r in rows]

    def cap_bm25_params(self):
        """Try the one place a similarity setting could be: the index options. The statement is run on the pinned version, then the index config is read back."""
        stmt = "CREATE FULLTEXT INDEX capprobe FOR (d:CapProbe) ON EACH [d.t] OPTIONS {indexConfig: {`fulltext.analyzer`: 'standard-no-stop-words', `fulltext.bm25.k1`: 0.9, `fulltext.bm25.b`: 0.4}}"
        try:
            self._run(stmt)
        except Exception as e:  # noqa: BLE001
            raise NotImplementedError(
                f"the pinned version refuses the options: {type(e).__name__}: {str(e)[:200]} ({self.DOC})"
            )
        try:
            cfg = self._run(
                "SHOW FULLTEXT INDEXES YIELD name, options WHERE name = 'capprobe' RETURN options.indexConfig AS c"
            )[0]["c"]
        finally:
            self._run("DROP INDEX capprobe IF EXISTS")
        if "fulltext.bm25.k1" not in cfg:
            raise NotImplementedError(
                f"the statement `{stmt}` ran but the index config read back holds only {sorted(cfg)}: k1 and b are not stored ({self.DOC})"
            )
        return stmt

    def cap_analyzer_choice(self):
        rows = self._run(
            "CALL db.index.fulltext.listAvailableAnalyzers() YIELD analyzer RETURN collect(analyzer) AS a"
        )[0]["a"]
        return (
            "CREATE FULLTEXT INDEX ... OPTIONS {indexConfig: {`fulltext.analyzer`: <name>}} with a name from `db.index.fulltext.listAvailableAnalyzers()`: "
            + ", ".join(sorted(rows))
        )


# ---------------------------------------------------------------- stubs

# ---------------------------------------------------------------- ArangoDB (ArangoSearch)


class TextArango(TextMixin, tar.ArangoEngine):
    """ArangoDB 3.12.14 (served): the table lanes' pinned container and `python-arango` over HTTP, one collection `docs` in the database `textsearch`, searched through an `arangosearch` view with
    a link on `docs`, in AQL (`SEARCH`, `ANALYZER`, `PHRASE`, `STARTS_WITH`), ranked by `BM25(d, 1.2, 0.75)` with k1 and b given in every query (ArangoSearch takes them per query, not in the view;
    https://docs.arango.ai/arangodb/3.12/aql/functions/arangosearch/#bm25). Aligned: the documented analyzers of the pinned version either keep ICU word segmentation (a decimal point or an underscore does not split
    a token) or break on one fixed delimiter, so the configuration is a named rewrite: the document carries the published `contents` and a second attribute `tokens`, the lane's own tokens
    (`data.tokenize`) joined by spaces, made in the client at load and at every insert, and the view indexes `tokens` with a `delimiter` analyzer on a space (features `frequency`, `norm`, `position`).
    Vendor: the built-in `text_en` analyzer (English stemming and stop words) on `title` and `text`, both linked in the view. The view is created after the load and the first query waits for it
    (`OPTIONS {waitForSync: true}`, inside the clock of the index build); a later write is searchable after the view's commit interval (1 s, the default), which T09 measures, and `settle` waits with the same
    option outside the clock. The load is `POST /_api/import` through `import_bulk`, 5,000 documents per call. T08: ArangoSearch has no vector operator, so the vector side is the engine's vector
    index (FAISS IVF, cosine; the server is started with `--vector-index true`, the opt-in of 3.12) on a stored `vec` attribute, searched with the AQL function `APPROX_NEAR_COSINE` at its smallest
    `nProbe` that reaches a recall@10 of 0.95 against the exact scan (design 3.7: "each engine searches at its own smallest breadth that reaches it", #336). `nLists` is `4 * sqrt(n)`, the rule of the
    vector lane. The `nProbe` is the first value of the fixed ladder of the vector lane (`vector_lane/scoring.py`, never derived from one engine's results) whose recall on the first 100 query vectors
    reaches the target; it is chosen once per store, outside the clock, and read from the row (`arangodb_nprobe`, `arangodb_nlists`, `arangodb_vector_recall`). The exact scan with `COSINE_SIMILARITY`
    stays as `vector_top_exact`, a diagnostic that no cell times. The class is the collection property `waitForSync` (`false` at
    `bounded`, `true` at `strict`), read back from `properties()` and `/_admin/options`."""

    name = "arangodb"
    klass = "served"
    DESIGN_ROW = "arangodb"
    IMAGE = tar.ARANGO_IMAGE
    DBNAME = "textsearch"
    VIEW = "docs_view"
    BATCH = 5000
    CLASS_SETTINGS = tar.ArangoEngine.CLASS_SETTINGS
    SERVER_FLAGS = ("--vector-index", "true")
    VECTOR_TARGET = 0.95  # the recall@10 of the design for every engine (3.7, #239)
    VECTOR_CALIBRATION_QUERIES = 100  # the first query vectors of the dataset, a fixed slice
    VECTOR_K = 10
    nprobe = nlists = None
    vector_recall = None
    DOC = "https://docs.arango.ai/arangodb/3.12/index-and-search/arangosearch/"
    ANALYZER = {
        "aligned": {
            "analyzer": "rewrite: the client writes the lane's tokens (lowercase runs of letters and digits) into an attribute `tokens` joined by spaces, indexed with an analyzer of type `delimiter` on a space "
            "(features frequency, norm, position); no stop words, no stemming (no documented analyzer of the pinned version splits on every non-letter, non-digit character)",
            "bm25": "`BM25(d, 1.2, 0.75)` in every query, set explicitly (ArangoSearch takes k1 and b per query)",
            "fields": "one indexed attribute `tokens` (the published text stays in `contents`)",
            "index": "arangosearch view over docs, link fields {tokens: {analyzers: [aligned]}}, commitIntervalMsec 1000 (the default)",
        },
        "vendor": {
            "analyzer": "the built-in `text_en` analyzer (English stemming and stop words) on `title` and `text`",
            "bm25": "`BM25(d, 1.2, 0.75)` in every query, set explicitly (the engine's own defaults)",
            "fields": "two indexed attributes `title` and `text`, linked in one view",
            "index": "arangosearch view over docs, link fields {title: {analyzers: [text_en]}, text: {analyzers: [text_en]}}, commitIntervalMsec 1000 (the default)",
        },
    }

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        super().__init__(cpus, mem_gb, durability)
        self.config, self.dataset, self.store_dir, self._loaded, self.run_vol, self._vec_dim, self.golden_vol = (
            config,
            dataset,
            None,
            False,
            None,
            None,
            None,
        )
        self.cname = None

    @classmethod
    def unavailable_reason(cls):
        if importlib.util.find_spec("arango") is None:
            return "the `python-arango` client is not installed"
        if not shutil.which("docker"):
            return "docker is not available"
        r = tl.subprocess.run(["docker", "image", "inspect", cls.IMAGE], capture_output=True, text=True)
        return None if r.returncode == 0 else f"the image {cls.IMAGE} is not present (docker pull it)"

    @property
    def analyzer(self):
        return "aligned" if self.config == "aligned" else "text_en"

    @property
    def fields(self):
        return ["tokens"] if self.config == "aligned" else ["title", "text"]

    def _connect(self):
        self.db = self.client.db(self.DBNAME, username="root", password=tar.PASSWORD, verify=True)

    def _sync(self):
        return bool(self.CLASS_SETTINGS[self.durability]["waitForSync"])

    def aql(self, query, **bind):
        return list(self.db.aql.execute(query, bind_vars=bind, batch_size=10000))

    def _create_view(self):
        links = {f: {"analyzers": [self.analyzer]} for f in self.fields}
        self.db.create_arangosearch_view(self.VIEW, {"links": {"docs": {"includeAllFields": False, "fields": links}}})

    def open(self, store, run_dir, writable):
        if self.fresh:
            os.makedirs(run_dir, exist_ok=True)
            self.store_dir = run_dir
            self.golden_vol = f"tl_arango_text_golden_{tl.uuid.uuid4().hex[:8]}"
            tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.golden_vol)
            self._start(self.golden_vol)
            self.sysdb.create_database(self.DBNAME)
            self._connect()
            self.db.create_collection("docs", sync=self._sync())
            if self.config == "aligned":  # the analyzer is created before the view that names it
                self.db.create_analyzer("aligned", "delimiter", {"delimiter": " "}, ["frequency", "norm", "position"])
            return
        vol = json.load(open(os.path.join(store, "store.json")))["volume"]
        self.run_vol = f"tl_arango_text_run_{tl.uuid.uuid4().hex[:10]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.run_vol)
        r = tl.subprocess.run(
            [
                "docker",
                "run",
                *tl.JOB_LABEL,
                "--rm",
                "--label",
                tl.LABEL,
                "--label",
                tl.RUN_LABEL,
                "--entrypoint",
                "cp",
                "-v",
                f"{vol}:/from:ro",
                "-v",
                f"{self.run_vol}:/to",
                self.IMAGE,
                "-a",
                "/from/.",
                "/to/",
            ],
            capture_output=True,
            text=True,
        )
        if r.returncode:
            raise RuntimeError("clone failed: " + r.stderr.strip()[:300])
        self._start(self.run_vol)
        self._connect()
        self.db.collection("docs").configure(
            sync=self._sync()
        )  # the class, set explicitly on the clone and read back by `settings()`
        self.settle()  # the view of the copy opens and catches up before any query

    def close(self):
        if self.fresh and self._loaded and self.client is not None:
            self.client.close()
            self.client = self.db = None
            self._stop()
            with open(os.path.join(self.store_dir, "store.json"), "w") as fh:
                json.dump({"volume": self.golden_vol, "image": self.IMAGE}, fh)
            self._loaded = False
            self.cname = None
        tar.ArangoEngine.close(self)

    def run_stats(self):
        out = {**tl.PostgresEngine.run_stats(self), **TextMixin.run_stats(self)}
        if self.nprobe is not None and self.vector_recall is not None:
            out.update(
                {
                    "arangodb_nlists": self.nlists,
                    "arangodb_nprobe": self.nprobe,
                    "arangodb_vector_recall": self.vector_recall,
                    "arangodb_vector_target": self.VECTOR_TARGET,
                    "arangodb_vector_outcome": self.vector_outcome,
                    "arangodb_vector_sample_recall": getattr(self, "sample_recall", None),
                    "arangodb_vector_tried": [[b, r] for b, r in self.vector_tried],
                }
            )
        return out

    def settings(self):
        o = self._options()
        return {
            "waitForSync": bool(self.db.collection("docs").properties().get("sync")),
            "rocksdb.sync-interval": o.get("rocksdb.sync-interval"),
        }

    settings_ok = tl.Engine.settings_ok

    def expected_settings(self):
        return dict(self.CLASS_SETTINGS[self.durability])

    def durability_readback(self):
        return self.settings()

    def is_syntax_error(self, exc):
        return isinstance(exc, NotImplementedError) or getattr(exc, "error_code", None) in (
            1501,
            1540,
            1582,
        )  # parse error, unknown function, wrong argument count

    # load -------------------------------------------------------------
    def _doc(self, i, share, t, x):
        if self.config == "aligned":
            flat = data.flat_text(t, x)
            return {"docid": i, "share": share, "contents": flat, "tokens": " ".join(data.tokenize(flat))}
        return {"docid": i, "share": share, "title": t, "text": x}

    def prepare_rows(self, prep, run_dir):
        return [self._doc(i, share, t, x) for i, share, t, x in prep]

    def ingest_rows(self, rows, run_dir):
        import arango_common as ac

        col = self.db.collection("docs")
        t0 = time.perf_counter()
        for i in range(0, len(rows), self.BATCH):
            ac.imported(
                col.import_bulk(rows[i : i + self.BATCH], halt_on_error=True, details=False, sync=self._sync()),
                len(rows[i : i + self.BATCH]),
            )
        t1 = time.perf_counter()
        col.add_persistent_index(
            fields=["docid"], name="ix_docid"
        )  # the vector side finds a document by its id; the digest sorts by it
        self._create_view()
        self.settle()
        t2 = time.perf_counter()
        return {
            "path": f"`POST /_api/import` through `import_bulk`, {self.BATCH} documents per call, `waitForSync` as the class, then a persistent index on `docid` and the `arangosearch` view, waited for with `OPTIONS {{waitForSync: true}}`",
            "load_s": t1 - t0,
            "index_build_s": t2 - t1,
            "load_durability": {
                "requested": f"none (bulk path); the engine is configured {self.durability}",
                **self.durability_readback(),
            },
        }

    def finish_store(self):
        self._loaded = True

    def store_bytes(self):
        r = tl._sh(
            "docker",
            "run",
            *tl.JOB_LABEL,
            "--rm",
            "--label",
            tl.RUN_LABEL,
            "--entrypoint",
            "du",
            "-v",
            f"{self.golden_vol}:/d:ro",
            tl.PG_IMAGE,
            "-sb",
            "/d",
        )
        return int(r.stdout.split()[0])

    def settle(self):
        """Wait until the view has applied every acknowledged write: a query with `waitForSync: true` returns after the view's next commit."""
        self.aql(f"FOR d IN {self.VIEW} OPTIONS {{waitForSync: true}} LIMIT 1 RETURN 1")

    def count(self):
        return int(self.aql("RETURN LENGTH(docs)")[0])

    def digest(self):
        cols = "d.contents" if self.config == "aligned" else "d.title, d.text"
        rows = []
        for r in self.db.aql.execute(f"FOR d IN docs SORT d.docid RETURN [d.docid, d.share, {cols}]", batch_size=20000):
            rows.append((r[0], r[1], r[2] if self.config == "aligned" else data.flat_text(r[2], r[3])))
        return data.table_digest(rows)

    # queries ----------------------------------------------------------
    def _search(self, b):
        """(SEARCH clause, bind variables, FILTER or empty) of a binding. The expression is inside ANALYZER(..., analyzer) so that every term goes through the same analyzer as the field."""
        op, terms, fields = b["op"], b["terms"], self.fields
        bind = {}
        if op == "prefix":
            bind["t0"] = terms[0]
            expr = " OR ".join(f"STARTS_WITH(d.{f}, @t0)" for f in fields)
        elif op == "phrase":
            bind["terms"] = list(terms)
            expr = " OR ".join(f"PHRASE(d.{f}, @terms)" for f in fields)
        elif op == "and":
            parts = []
            for i, t in enumerate(terms):
                bind[f"t{i}"] = t
                parts.append("(" + " OR ".join(f"d.{f} == @t{i}" for f in fields) + ")")
            expr = " AND ".join(parts)
        else:
            bind["terms"] = list(terms)
            expr = " OR ".join(f"d.{f} IN @terms" for f in fields)
        flt = ""
        if b.get("filter"):
            flt, bind["share_lt"] = " FILTER d.share < @share_lt", b["filter"]["share_lt"]
        return f'SEARCH ANALYZER({expr}, "{self.analyzer}")', bind, flt

    def _top(self, b, k):
        if not b["terms"]:
            return {"ids": [], "total": None}
        search, bind, flt = self._search(b)
        rows = self.aql(
            f"FOR d IN {self.VIEW} {search}{flt} LET s = BM25(d, 1.2, 0.75) SORT s DESC, d.docid LIMIT {int(k)} RETURN d.docid",
            **bind,
        )
        return {"ids": rows, "total": None}

    def q_term(self, b):
        return self._top(b, b["k"])

    q_or = q_and = q_phrase = q_prefix = q_filtered = q_term

    def q_count(self, b):
        r = self._top(b, b["k"])
        r["total"] = self.count_hits(b)
        return r

    def count_hits(self, b):
        if not b["terms"]:
            return 0
        search, bind, flt = self._search(b)
        return int(self.aql(f"FOR d IN {self.VIEW} {search}{flt} COLLECT WITH COUNT INTO n RETURN n", **bind)[0])

    def match_all(self, b):
        if not b["terms"]:
            return []
        search, bind, flt = self._search(b)
        return self.aql(f"FOR d IN {self.VIEW} {search}{flt} RETURN d.docid", **bind)

    # writes -----------------------------------------------------------
    def insert_batch(self, docs):
        self.db.collection("docs").insert_many(
            [self._doc(d["id"], d["share"], d["title"], d["text"]) for d in docs], silent=True
        )

    def insert_one(self, doc):
        self.db.collection("docs").insert(
            self._doc(doc["id"], doc["share"], doc["title"], doc["text"]), silent=True
        )  # searchable after the view's next commit: T09 polls for it

    def attach_vectors(self, ids, matrix):
        """The vector side of T08: a `vec` attribute set on every document by id (one AQL statement per 500 documents, on the `docid` index), once per store."""
        super().attach_vectors(ids, matrix)
        dim = len(matrix[0])
        if self._vec_dim == dim:
            return
        for i in range(0, len(ids), 500):
            rows = [{"id": d, "v": [float(x) for x in v]} for d, v in zip(ids[i : i + 500], matrix[i : i + 500])]
            self.aql("FOR r IN @rows FOR d IN docs FILTER d.docid == r.id UPDATE d WITH {vec: r.v} IN docs", rows=rows)
        self.nlists = max(1, min(len(ids), max(4, int(round(4 * math.sqrt(len(ids)))))))
        self.db.collection("docs").add_index(
            {
                "type": "vector",
                "fields": ["vec"],
                "sparse": True,
                "params": {"metric": "cosine", "dimension": dim, "nLists": self.nlists},
            }
        )
        idx = [
            i for i in self.db.collection("docs").indexes(with_hidden=True) if i.get("type") == "vector"
        ]  # the hidden fields carry the training state
        if not idx or idx[0].get("training_state") != "ready":
            raise RuntimeError(f"the vector index is not ready: {idx}")
        self._vec_dim = dim
        self.calibrate_nprobe()

    @staticmethod
    def ladder(nlists):
        """The fixed ladder of the vector lane, cut at `nLists` (a probe of every list is the last step)."""
        import vector_lane.scoring as vs

        return [b for b in vs.LADDER if b < nlists] + [nlists]

    def exact_top(self, qs, k):
        """The exact top-k document ids by cosine over the corpus matrix of the cell, for each row of `qs` (numpy, float32, outside the clock)."""
        import numpy as np

        m = np.asarray(self.vec_matrix, dtype=np.float32)
        m = m / np.maximum(np.linalg.norm(m, axis=1, keepdims=True), 1e-12)
        q = np.asarray(qs, dtype=np.float32)
        q = q / np.maximum(np.linalg.norm(q, axis=1, keepdims=True), 1e-12)
        k = min(k, len(self.vec_ids))
        rank = np.argsort(
            np.argsort(np.asarray(self.vec_ids))
        )  # the document-id order, the tie-break of the exact scan
        out = []
        for i in range(
            0, len(q), 8
        ):  # blocks of eight queries: the score matrix of a large corpus stays at a few hundred MB
            for row in q[i : i + 8] @ m.T:
                out.append([self.vec_ids[j] for j in np.lexsort((rank, -row))[:k]])
        return out

    def calibrate_nprobe(self):
        """The smallest `nProbe` of the fixed ladder whose recall@10 on the first query vectors reaches the target, against the exact top 10 (`select_operating_point` of the vector lane)."""
        import vector_lane.scoring as vs

        qs = list(self.qvecs[: self.VECTOR_CALIBRATION_QUERIES])
        kk = min(self.VECTOR_K, len(self.vec_ids))  # a corpus of fewer than ten documents has fewer neighbours to find
        want = self.exact_top(qs, kk)

        def measure(np_):
            self.nprobe = np_
            hit = sum(len(set(self.vector_top(q, kk)) & set(w)) for q, w in zip(qs, want))
            return hit / (kk * len(qs))

        pt = vs.select_operating_point(measure, self.ladder(self.nlists), self.VECTOR_TARGET)
        self.nprobe, self.vector_recall, self.vector_tried = pt["breadth"], pt["recall"], pt["tried"]
        self.vector_outcome = pt["outcome"]
        if self.vector_outcome == "not reached":
            raise RuntimeError(
                f"no nProbe of the ladder reached recall {self.VECTOR_TARGET}: best {self.vector_recall} at {self.nprobe}; no timed query runs on this index"
            )

    def vector_top(self, qvec, k):
        """The k nearest documents by `APPROX_NEAR_COSINE` on the vector index at the calibrated `nProbe` (AQL documentation, vector functions)."""
        return self.aql(
            "FOR d IN docs LET s = APPROX_NEAR_COSINE(d.vec, @q, {nProbe: @np}) SORT s DESC LIMIT @k RETURN d.docid",
            q=[float(x) for x in qvec],
            np=int(self.nprobe),
            k=int(k),
        )

    def vector_top_exact(self, qvec, k):
        """The diagnostic: the k nearest documents by `COSINE_SIMILARITY` over the stored vectors, an exact scan (AQL documentation, numeric functions). No cell times it."""
        return self.aql(
            "FOR d IN docs FILTER HAS(d, 'vec') LET s = COSINE_SIMILARITY(d.vec, @q) SORT s DESC, d.docid LIMIT @k RETURN d.docid",
            q=[float(x) for x in qvec],
            k=int(k),
        )

    def cap_bm25_params(self):
        self.aql(
            f'FOR d IN {self.VIEW} SEARCH ANALYZER(d.{self.fields[0]} == @t, "{self.analyzer}") LET s = BM25(d, 0.9, 0.4) LIMIT 1 RETURN s',
            t="probe",
        )
        return "BM25(d, k, b) takes k1 and b as arguments in the query (ArangoSearch functions, BM25); the query with 0.9 and 0.4 ran"

    def cap_analyzer_choice(self):
        names = [a["name"].split("::")[-1] for a in self.db.analyzers()]
        if "text_en" not in names:
            raise RuntimeError(f"the built-in text_en analyzer is not listed: {names}")
        return "db.create_analyzer(name, type, properties, features) with types such as text, delimiter, norm, stem, ngram and pipeline, named per link field in the view"


class StubEngine(tl.Engine):
    """An engine of the design's roster whose class is not written yet. Every cell ends `not run` with this reason (a result, not a missing row)."""

    STUB = True
    reason = "the engine class is a stub: not implemented in this harness"
    FORMS, SCAN_CELLS, ANALYZER = {}, set(), {}

    DESIGN_ROW = None

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS, config="aligned", dataset="nq"):
        bc.check_class(durability)
        super().__init__(cpus, mem_gb)
        self.durability = durability
        self.config, self.dataset = config, dataset

    @classmethod
    def unavailable_reason(cls):
        return cls.reason

    def class_flag(self):
        return bc.flag_of(self.DESIGN_ROW)

    def load(self, data_dir, store):
        raise NotImplementedError(self.reason)

    open = load


def _stub(name, klass, note=""):
    return type(
        "Stub_" + name,
        (StubEngine,),
        {
            "name": name,
            "klass": klass,
            "reason": StubEngine.reason + (f" ({note})" if note else ""),
            "DESIGN_ROW": data.ENGINE_DESIGN_ROW[name],
        },
    )


ENGINES = {
    c.name: c
    for c in (
        TextSQLite,
        TextDuckDB,
        TextPostgres,
        TextElasticsearch,
        TextCrateDB,
        TextSurreal,
        TextArcadeDB,
        TextNeo4j,
        TextArango,
    )
}
STUBS = {n: _stub(n, k, note) for n, k, note in (("mongodb_search", "served", "Search through `mongot`"),)}

# the engines whose classes are in their own files (they take `TextMixin` from this module, so they are imported here, after it exists)
import text_search_engine_mongodb_text  # noqa: E402,F401
import text_search_engine_mongodb_search  # noqa: E402,F401
import text_search_engine_arcadedb_server  # noqa: E402,F401
import text_search_engine_humemdb  # noqa: E402,F401
