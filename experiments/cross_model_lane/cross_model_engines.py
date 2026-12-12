"""Engines of the cross-model lane. Two run here, as the reference adapters of the design: SQLite (with a brute-force vector function) and DuckDB (with its list inner product,
brute force too, no extension), both in-process with a Python client, on three plain tables. They reuse the table lanes' engine classes (open of a store or a copy of it,
settings read-back, the classes of `bounded_class`). Every engine of the roster that this kit does not run yet is a stub whose cells are rows that say `not run` and why.

THE ADAPTER INTERFACE (what the harness calls; `CmBase` documents the defaults):

  load(data_dir, store)                  bulk-load the corpus into a store for the read cells; returns {build_s, rows, bulk_path, store_bytes, indexes}
  open(store, run_dir, writable)         a store, or a copy of it for a write cell
  settings(), expected_settings()        read back from the running engine, never assumed (design 3.0); `settings_ok()` compares them
  class_flag(), durability_fields()      from design 6.6, read back onto the row
  MODELS                                 how the engine gets to the three models (humemai/mmdbbench#47): {"vector", "graph", "record"}, in the fixed vocabulary of HOW below
  KIND[op]                               the printed form of a cell: `one`, `txn`, `glue` or `cannot`
  FORMS[op] -> [method names]            the first is the engine's own form, a later one a named rewrite; the default is the lower-case op id (`cm01`)
  cm01(b) .. cm04(b)                     {"seeds": [ids], "rows": [...]}   the read operations (rows as cross_model_data.Corpus builds them)
  cm06(b)                                {"paper": [...], "refs": [...]}  read, then update one counter and one validity field, in one transaction
  cm07(b)                                {"seeds": [...]}                 vector top-10, one hop, `views = views + 1` on each touched paper, in one transaction
  cm08(b), cm09(b)                       insert, delete (record, vector, edges), in one transaction
  state_of(ids), totals()                the post-state the harness checks against its own copy of the corpus
  trial_atomicity(n, id0, dim)           CM10: n trials with a failure between the record write and the vector write; returns the number of torn states

Layout: records(id, title, year, court, cites, views, valid), edges(src, dst) with an index on dst, vectors(id, v). The layout is the same for the SQL engines and is written down;
an engine that stores the corpus in its own best form (a graph, a document) says so in its own class.
"""

import json
import os
import shutil
import struct
import subprocess
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(os.path.dirname(HERE), "table_lanes")
DL = os.path.join(os.path.dirname(HERE), "document_lanes")
GL = os.path.join(os.path.dirname(HERE), "graph_lanes")
for p_ in (HERE, TL, DL, GL, os.path.dirname(HERE)):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import cross_model_data as data  # noqa: E402
import table_engines as tl  # noqa: E402
from document_engine_arangodb import ARANGO_IMAGE, LOAD_BATCH, PASSWORD, SYNTAX_ERRORS, DocArango  # noqa: E402
from document_engine_surrealdb import IMAGE as SURREAL_IMAGE, DocSurreal  # noqa: E402
import graph_engine_arcadedb as ga  # noqa: E402
import graph_engine_bolt as gb  # noqa: E402

EXP = os.path.dirname(HERE)
if EXP not in sys.path:
    sys.path.insert(0, EXP)
import bounded_class as bc  # noqa: E402

K = data.K
# the words of the `MODELS` declaration (docs/methodology.md, the tags of mmdbbench#47)
HOW = ("built in", "extension (", "separate process (", "separate product (", "none (")
RECORD = ("document", "table row", "node properties")
READ_KIND = {"CM01": "one", "CM02": "one", "CM03": "one", "CM04": "one"}
TXN_KIND = {"CM06": "txn", "CM07": "txn", "CM08": "txn", "CM09": "txn", "CM10": "txn"}


class InjectedFailure(Exception):
    """The failure of CM10, raised between the record write and the vector write."""


class CmBase:
    """The SQL of the reference adapters: one text for every SQL engine, written by us from the logical definitions of cross_model_cells.py. A subclass names its placeholder,
    how a vector is passed and scored, and its bulk path (and inherits the table lanes' engine class for `open`, `settings` and the classes)."""

    MODELS = {}
    KIND = {**READ_KIND, **TXN_KIND}
    FORMS = {}
    BULK_PATH = ""
    dim = 0
    CANNOT = {}

    # -- how a vector is passed to the engine and scored: a subclass sets both
    IP = "ip(v.v, ?)"

    def qv(self, q):
        raise NotImplementedError

    # -- schema
    def schema_ddl(self):
        return [
            "CREATE TABLE records (id BIGINT PRIMARY KEY, title VARCHAR, year INTEGER, court VARCHAR, cites INTEGER, views INTEGER, valid INTEGER)",
            "CREATE TABLE edges (src BIGINT, dst BIGINT, PRIMARY KEY (src, dst))",
            f"CREATE TABLE vectors (id BIGINT PRIMARY KEY, v {self.VTYPE})",
        ]

    def index_ddl(self):
        return ["CREATE INDEX ix_edges_dst ON edges (dst)", "CREATE INDEX ix_records_year ON records (year)"]

    def index_plan(self):
        return [
            "records: primary key on id, an index on year (the CM02 filter and the CM04 filter)",
            "edges: primary key (src, dst), an index on dst (the in-edges of CM09)",
            "vectors: primary key on id; no vector index (brute force, an exact scan): the vector step is exact on this engine",
        ]

    # -- the logical text of the vector step: the exact top-K by inner product, ties by id
    def top_sql(self, filt):
        if filt:
            return (
                f"SELECT v.id AS id, {self.IP} AS s FROM vectors v JOIN records r ON r.id = v.id WHERE r.year BETWEEN {self.ph} AND {self.ph} "
                f"ORDER BY s DESC, v.id ASC LIMIT {K}"
            )
        return f"SELECT v.id AS id, {self.IP} AS s FROM vectors v ORDER BY s DESC, v.id ASC LIMIT {K}"

    def _p(self, sql):
        return sql.replace("?", self.ph)

    def top_params(self, b, filt):
        """The parameters of `top_sql`, in the order of its placeholders."""
        return [self.qv(b["q"])] + (list(b["year"]) if filt else [])

    def cm01(self, b, filt=False):
        top = self._p(self.top_sql(filt))
        sql = f"WITH top AS ({top}) SELECT r.id, r.title, r.year, r.court, r.cites FROM top JOIN records r ON r.id = top.id ORDER BY top.s DESC, top.id ASC"
        rows = [list(r) for r in self.fetch(sql, self.top_params(b, filt))]
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm02(self, b):
        return self.cm01(b, filt=True)

    def cm03(self, b):
        top = self._p(self.top_sql(False))
        sql = (
            f"WITH top AS ({top}) SELECT top.id, e.dst, r.title, r.year, r.court, r.cites FROM top LEFT JOIN edges e ON e.src = top.id "
            "LEFT JOIN records r ON r.id = e.dst ORDER BY top.id, e.dst"
        )
        rows = self.fetch(sql, self.top_params(b, False))
        seeds = sorted({r[0] for r in rows})
        return {"seeds": seeds, "rows": [[r[0], r[1], r[2], r[3], r[4], r[5]] for r in rows if r[1] is not None]}

    def cm04(self, b):
        top = self._p(self.top_sql(False))
        sql = (
            f"WITH top AS ({top}), h1 AS (SELECT DISTINCT e.dst AS id FROM top JOIN edges e ON e.src = top.id), "
            "h2 AS (SELECT DISTINCT e.dst AS id FROM h1 JOIN edges e ON e.src = h1.id), reach AS (SELECT id FROM h1 UNION SELECT id FROM h2) "
            "SELECT tag, id, title, year, court, cites FROM ("
            f"SELECT 0 AS tag, top.id AS id, CAST(NULL AS VARCHAR) AS title, CAST(NULL AS INTEGER) AS year, CAST(NULL AS VARCHAR) AS court, CAST(NULL AS INTEGER) AS cites FROM top "
            "UNION ALL SELECT 1, q.id, q.title, q.year, q.court, q.cites FROM ("
            f"SELECT r.id, r.title, r.year, r.court, r.cites FROM reach JOIN records r ON r.id = reach.id WHERE r.year >= {self.ph} AND r.id NOT IN (SELECT id FROM top) "
            f"ORDER BY r.cites DESC, r.id ASC LIMIT {K}) q) u ORDER BY tag, cites DESC, id ASC"
        )
        rows = self.fetch(sql, [*self.top_params(b, False), b["year_min"]])
        return {"seeds": [r[1] for r in rows if r[0] == 0], "rows": [list(r[1:]) for r in rows if r[0] == 1]}

    # -- transactions
    def rollback(self):
        self.exec("ROLLBACK")

    def txn(self, fn):
        self.begin()
        try:
            out = fn()
        except BaseException:
            self.rollback()
            raise
        self.commit()
        return out

    def cm06(self, b):
        def body():
            paper = self.fetch(
                f"SELECT id, title, year, court, cites, views, valid FROM records WHERE id = {self.ph}", [b["id"]]
            )[0]
            refs = [r[0] for r in self.fetch(f"SELECT dst FROM edges WHERE src = {self.ph} ORDER BY dst", [b["id"]])]
            self.exec(f"UPDATE records SET views = views + 1, valid = 1 WHERE id = {self.ph}", [b["id"]])
            return {"paper": list(paper), "refs": refs}

        return self.txn(body)

    def cm07(self, b):
        def body():
            top = self._p(self.top_sql(False))
            seeds = [r[0] for r in self.fetch(top, self.top_params(b, False))]
            marks = ", ".join([self.ph] * len(seeds))
            hop = [r[0] for r in self.fetch(f"SELECT DISTINCT dst FROM edges WHERE src IN ({marks})", seeds)]
            touched = sorted(set(seeds) | set(hop))
            self.exec(
                f"UPDATE records SET views = views + 1 WHERE id IN ({', '.join([self.ph] * len(touched))})", touched
            )
            return {"seeds": seeds}

        return self.txn(body)

    def cm08(self, b):
        def body():
            self.exec(f"INSERT INTO records VALUES ({', '.join([self.ph] * 7)})", [b["id"], *b["record"]])
            self.exec(f"INSERT INTO vectors VALUES ({self.ph}, {self.ph})", [b["id"], self.vv(b["vector"])])
            for d in b["refs"]:
                self.exec(f"INSERT INTO edges VALUES ({self.ph}, {self.ph})", [b["id"], d])
            return {}

        return self.txn(body)

    def cm09(self, b):
        def body():
            self.exec(f"DELETE FROM edges WHERE src = {self.ph} OR dst = {self.ph}", [b["id"], b["id"]])
            self.exec(f"DELETE FROM vectors WHERE id = {self.ph}", [b["id"]])
            self.exec(f"DELETE FROM records WHERE id = {self.ph}", [b["id"]])
            return {}

        return self.txn(body)

    def vv(self, v):
        """The value a vector column takes on a write."""
        return self.qv(v)

    # -- state
    def state_of(self, ids):
        out = {}
        for i in ids:
            rec = self.fetch(f"SELECT title, year, court, cites, views, valid FROM records WHERE id = {self.ph}", [i])
            out[str(i)] = {
                "rec": list(rec[0]) if rec else None,
                "out": sorted(r[0] for r in self.fetch(f"SELECT dst FROM edges WHERE src = {self.ph}", [i])),
                "in": sorted(r[0] for r in self.fetch(f"SELECT src FROM edges WHERE dst = {self.ph}", [i])),
                "vec": bool(self.fetch(f"SELECT 1 FROM vectors WHERE id = {self.ph}", [i])),
            }
        return out

    def totals(self):
        r = self.fetch("SELECT count(*), coalesce(sum(views), 0), coalesce(sum(valid), 0) FROM records")[0]
        return {
            "records": int(r[0]),
            "edges": int(self.fetch("SELECT count(*) FROM edges")[0][0]),
            "vectors": int(self.fetch("SELECT count(*) FROM vectors")[0][0]),
            "views_sum": int(r[1]),
            "valid_sum": int(r[2]),
        }

    def trial_atomicity(self, n, id0, dim):
        """CM10. Each trial: begin, write the record, fail, roll back (the failure is raised where the vector write would be), then read both models. A record or a vector left
        behind is torn. A control commits one full write and reads it back, so that a zero is not an engine that wrote nothing."""
        self.dim = dim
        torn = 0
        for t in range(n):
            i = id0 + t
            self.begin()
            try:
                self.exec(
                    f"INSERT INTO records VALUES ({', '.join([self.ph] * 7)})",
                    [i, f"trial {t}", 2000, "scotus", 0, 0, 1],
                )
                raise InjectedFailure(f"failure between the record write and the vector write, trial {t}")
            except InjectedFailure:
                self.rollback()
            left = self.fetch(
                f"SELECT (SELECT count(*) FROM records WHERE id = {self.ph}) + (SELECT count(*) FROM vectors WHERE id = {self.ph})",
                [i, i],
            )[0][0]
            torn += 1 if left else 0
        c = id0 + n
        self.txn(
            lambda: (
                self.exec(
                    f"INSERT INTO records VALUES ({', '.join([self.ph] * 7)})", [c, "control", 2000, "scotus", 0, 0, 1]
                ),
                self.exec(f"INSERT INTO vectors VALUES ({self.ph}, {self.ph})", [c, self.vv([0.0] * dim)]),
            )
        )
        if self.state_of([c])[str(c)]["rec"] is None or not self.state_of([c])[str(c)]["vec"]:
            raise RuntimeError("the control write of the atomicity trial is not visible: the trial proves nothing")
        return torn

    # -- bulk
    def load_rows(self, data_dir):
        p = data.files_of(data_dir)
        return list(data.read_gz(p["records"])), list(data.read_gz(p["edges"])), list(data.read_gz(p["vectors"]))

    def bulk_insert(self, rec, edges, vec):
        self.begin()
        self.many(f"INSERT INTO records VALUES ({', '.join([self.ph] * 7)})", rec)
        self.many(f"INSERT INTO edges VALUES ({self.ph}, {self.ph})", edges)
        self.many(f"INSERT INTO vectors VALUES ({self.ph}, {self.ph})", [(i, self.vv(v)) for i, v in vec])
        self.commit()

    def state_digests(self):
        """Count and order-independent row hash per table, to check the loaded state against the manifest (vectors by id)."""
        out = {}
        for m, sql in (
            ("records", "SELECT id, title, year, court, cites, views, valid FROM records"),
            ("edges", "SELECT src, dst FROM edges"),
            ("vectors", "SELECT id FROM vectors"),
        ):
            d = data.Digest()
            for r in self.fetch(sql):
                d.add(r[0] if m == "vectors" else list(r))
            out[m] = d.to_json()
        return out

    def counts(self):
        t = self.totals()
        return {"records": t["records"], "edges": t["edges"], "vectors": t["vectors"]}

    def load_info(self, build, path):
        return {
            "build_s": build,
            "rows": self.counts(),
            "store_bytes": os.path.getsize(path),
            "bulk_path": self.BULK_PATH,
            "indexes": self.index_plan(),
        }

    def class_flag(self):
        return bc.flag_of(self.DESIGN_ROW)


# ---------------------------------------------------------------- SQLite


class CmSQLite(CmBase, tl.SQLiteEngine):
    name = "sqlite"
    FILE = "cross_model_lane.sqlite"
    VTYPE = "BLOB"
    BULK_PATH = "one transaction of batched `executemany` INSERTs (SQLite has no bulk loader in its Python client), indexes created after"
    MODELS = {
        "vector": "none (a client function over a BLOB column: an exact scan)",
        "graph": "none (the hop is a join on the edge table)",
        "record": "table row",
    }

    def qv(self, q):
        return struct.pack(f"{len(q)}f", *q)

    def _register(self):
        def ip(a, b):
            n = len(a) // 4
            return sum(x * y for x, y in zip(struct.unpack(f"{n}f", a), struct.unpack(f"{n}f", b)))

        self.cx.create_function("ip", 2, ip, deterministic=True)

    def open(self, store, run_dir, writable):
        super().open(store, run_dir, writable)
        self._register()

    def rollback(self):
        self.cx.execute("ROLLBACK")

    def load(self, data_dir, store):
        import sqlite3

        os.makedirs(store, exist_ok=True)
        path = os.path.join(store, self.FILE)
        for suffix in ("", "-wal", "-shm"):
            if os.path.exists(path + suffix):
                os.remove(path + suffix)
        rec, edges, vec = self.load_rows(data_dir)
        self.sqlite3 = sqlite3
        self.cx = sqlite3.connect(path, isolation_level=None)
        self.cx.execute("PRAGMA journal_mode=WAL")
        self.cx.execute("PRAGMA synchronous=OFF")  # the bulk load only; every run sets its class explicitly
        t0 = time.time()
        for s in self.schema_ddl():
            self.exec(s)
        self.bulk_insert(rec, edges, vec)
        for s in self.index_ddl():
            self.exec(s)
        self.exec("ANALYZE")
        self.exec("PRAGMA wal_checkpoint(TRUNCATE)")
        build = time.time() - t0
        self._register()
        info = self.load_info(build, path)
        self.close()
        return info


# ---------------------------------------------------------------- DuckDB


class CmDuckDB(CmBase, tl.DuckDBEngine):
    name = "duckdb"
    FILE = "cross_model_lane.duckdb"
    VTYPE = "FLOAT[]"
    IP = "list_inner_product(v.v, ?::FLOAT[])"
    BULK_PATH = "batched `executemany` INSERTs in one transaction (the lane's stand-in scale; the Appender and COPY are for the real size), indexes created after"
    MODELS = {
        "vector": "built in",
        "graph": "none (the hop is a join on the edge table)",
        "record": "table row",
    }  # the list inner product is in core; no index on this arm: an exact scan

    def qv(self, q):
        return [float(x) for x in q]

    def load(self, data_dir, store):
        import duckdb

        os.makedirs(store, exist_ok=True)
        path = os.path.join(store, self.FILE)
        for suffix in ("", ".wal"):
            if os.path.exists(path + suffix):
                os.remove(path + suffix)
        rec, edges, vec = self.load_rows(data_dir)
        self.duckdb = duckdb
        self.cx = duckdb.connect(path, config={"memory_limit": self.duckdb_memory_limit()})
        t0 = time.time()
        for s in self.schema_ddl():
            self.exec(s)
        self.bulk_insert(rec, edges, vec)
        for s in self.index_ddl():
            self.exec(s)
        self.exec("CHECKPOINT")
        build = time.time() - t0
        info = self.load_info(build, path)
        self.close()
        return info

    def many(self, sql, rows):
        self.cx.executemany(sql, [list(r) for r in rows])

    def begin(self):
        self.exec("BEGIN TRANSACTION")


# ---------------------------------------------------------------- PostgreSQL with pgvector (a container)

PGVECTOR_IMAGE = "pgvector/pgvector@sha256:9fd1e61398799f1d6b64a852bce2bb59863c0ebbcd96178e20c7b10059e9ea5e"  # 0.8.7-pg19, the image of the vector lane


class CmPostgres(CmBase, tl.PostgresEngine):
    """PostgreSQL 19 with pgvector 0.8.7 in a container pinned by digest (the image of the vector lane), one database, three plain tables and an HNSW index on the vectors at the
    extension's defaults (`vector_ip_ops`, m 16, ef_construction 64, ef_search 40), through psycopg in autocommit with explicit transactions. The vector step is the documented
    index form, `ORDER BY v <#> q LIMIT 10`, so it is approximate and its recall is measured against the exact top-10; for the filtered cell the documented answer to a filter that
    removes index candidates, `hnsw.iterative_scan = strict_order` (pgvector 0.8), is set on the connection and read back. The class is `synchronous_commit` as a server flag at the
    start of the container (design 6.6), read back with `SHOW`; one container per run on a clone of the loaded volume. The hop is a join on the edge table (the AGE extension is a
    separate arm). The sync calls of a served engine are counted on the server side by `experiments/durability_audit`, so `qualify` records them as `not run` for this class."""

    name = "postgresql"
    klass = "served"
    IMAGE = PGVECTOR_IMAGE
    DBNAME = "crossmodel"
    DESIGN_ROW = "postgresql"
    ph = "%s"
    VTYPE = "vector(DIM)"
    IP = "-(v.v <#> ?::vector)"
    BULK_PATH = "`COPY FROM STDIN` per table (PostgreSQL's documented bulk-load path), the HNSW and btree indexes created after the load"
    MODELS = {
        "vector": "extension (pgvector)",
        "graph": "none (the hop is a join on the edge table)",
        "record": "table row",
    }

    def schema_ddl(self):
        return ["CREATE EXTENSION IF NOT EXISTS vector"] + [
            s.replace("vector(DIM)", f"vector({self.dim})") for s in super().schema_ddl()
        ]

    def index_ddl(self):
        return super().index_ddl() + ["CREATE INDEX ix_vectors_hnsw ON vectors USING hnsw (v vector_ip_ops)"]

    def index_plan(self):
        return super().index_plan()[:2] + [
            "vectors: primary key on id and an HNSW index (`vector_ip_ops`, m 16, ef_construction 64, ef_search 40: the extension's defaults)"
        ]

    def top_sql(self, filt):
        where = f" WHERE r.year BETWEEN {self.ph} AND {self.ph}" if filt else ""
        join = " JOIN records r ON r.id = v.id" if filt else ""
        return f"SELECT v.id AS id, {self.IP} AS s FROM vectors v{join}{where} ORDER BY v.v <#> ?::vector LIMIT {K}"

    def top_params(self, b, filt):
        q = self.qv(b["q"])
        return [q] + (list(b["year"]) if filt else []) + [q]

    def qv(self, q):
        return "[" + ",".join(repr(float(x)) for x in q) + "]"

    def _flags(self):
        return ("-c", f"synchronous_commit={self.CLASS_SETTINGS[self.durability]['synchronous_commit']}")

    def _start(self, volume, data_dir=None, flags=()):
        """The table lanes' start of a container with this class's image (theirs is the plain PostgreSQL image)."""
        import subprocess
        import uuid

        cname = f"cm-pg-{uuid.uuid4().hex[:10]}"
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
            "--shm-size",
            "1g",
            "-e",
            "POSTGRES_PASSWORD=bench",
            "-v",
            f"{volume}:/var/lib/postgresql",
            "-p",
            "127.0.0.1::5432",
            self.IMAGE,
            "postgres",
            *self.memory_flags(),
            *flags,
        ]
        self.cname = cname
        with tl.term_deferred():
            r = subprocess.run(args, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError("docker run failed: " + r.stderr.strip()[:300])
        port = tl._sh("docker", "port", cname, "5432/tcp").stdout.split(":")[-1].strip()
        import psycopg

        self.psycopg = psycopg
        deadline = time.time() + 120
        while True:
            try:
                cx = psycopg.connect(
                    host="127.0.0.1",
                    port=int(port),
                    user="postgres",
                    password="bench",
                    dbname="postgres",
                    autocommit=True,
                    connect_timeout=3,
                )
                break
            except Exception:  # noqa: BLE001
                if time.time() > deadline:
                    raise RuntimeError(
                        "postgres did not start: "
                        + tl._sh("docker", "logs", "--tail", "5", cname, check=False).stderr[-300:]
                    )
                time.sleep(0.5)
        self.port = int(port)
        return cx

    def _connect(self):
        cx = self.psycopg.connect(
            host="127.0.0.1", port=self.port, user="postgres", password="bench", dbname=self.DBNAME, autocommit=True
        )
        cx.execute("SET hnsw.iterative_scan = strict_order")
        return cx

    @classmethod
    def unavailable_reason(cls):
        import importlib.util
        import subprocess

        if importlib.util.find_spec("psycopg") is None:
            return "the psycopg package is not installed in this environment"
        if not shutil.which("docker"):
            return "docker is not available"
        r = subprocess.run(["docker", "image", "inspect", cls.IMAGE], capture_output=True, text=True)
        return None if r.returncode == 0 else f"the image {cls.IMAGE} is not present (docker pull it)"

    def bulk_insert(self, rec, edges, vec):
        with self.cx.cursor() as cur:
            for table, rows in (("records", rec), ("edges", edges), ("vectors", [(i, self.qv(v)) for i, v in vec])):
                with cur.copy(f"COPY {table} FROM STDIN") as cp:
                    for r in rows:
                        cp.write_row(r)

    def load(self, data_dir, store):
        import json
        import uuid

        os.makedirs(store, exist_ok=True)
        rec, edges, vec = self.load_rows(data_dir)
        self.dim = len(vec[0][1])
        vol = f"cm_pg_golden_{uuid.uuid4().hex[:8]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, vol)
        t0 = time.time()
        cx0 = self._start(vol, None, self._flags())
        cx0.execute(f"CREATE DATABASE {self.DBNAME}")
        cx0.close()
        self.cx = self._connect()
        for s in self.schema_ddl():
            self.exec(s)
        self.bulk_insert(rec, edges, vec)
        for s in self.index_ddl():
            self.exec(s)
        self.exec("ANALYZE")
        self.exec("CHECKPOINT")
        build = time.time() - t0
        rows = self.counts()
        self.cx.close()
        self.cx = None
        tl._sh("docker", "stop", "-t", "120", self.cname)
        tl._sh("docker", "rm", "-f", self.cname)
        self.cname = None
        with open(os.path.join(store, "store.json"), "w") as fh:
            json.dump({"volume": vol, "image": self.IMAGE}, fh)
        return {
            "build_s": build,
            "rows": rows,
            "volume": vol,
            "bulk_path": self.BULK_PATH,
            "indexes": self.index_plan(),
        }

    def open(self, store, run_dir, writable):
        import json
        import subprocess
        import uuid

        vol = json.load(open(os.path.join(store, "store.json")))["volume"]
        self.run_vol = f"cm_pg_run_{uuid.uuid4().hex[:10]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.run_vol)
        r = subprocess.run(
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
        self._start(self.run_vol, None, self._flags()).close()
        self.cx = self._connect()

    def version(self):
        return (
            "postgresql "
            + self.cx.execute("SHOW server_version").fetchone()[0]
            + " with pgvector "
            + self.cx.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'").fetchone()[0]
            + " image "
            + self.IMAGE.split("@")[-1][:19]
        )

    def settings(self):
        self.cx.execute(
            "SELECT '[1]'::vector"
        )  # the extension's settings exist once its library is loaded in the session
        return {
            **super().settings(),
            "hnsw.iterative_scan": self.cx.execute("SHOW hnsw.iterative_scan").fetchone()[0],
            "hnsw.ef_search": self.cx.execute("SHOW hnsw.ef_search").fetchone()[0],
        }

    def expected_settings(self):
        return {**super().expected_settings(), "hnsw.iterative_scan": "strict_order", "hnsw.ef_search": "40"}

    def many(self, sql, rows):
        with self.cx.cursor() as cur:
            cur.executemany(sql, rows)


# ---------------------------------------------------------------- ArangoDB (a container)


class CmArango(DocArango):
    """ArangoDB 3.12.14 served (the image of the document lanes, by digest), `python-arango` over HTTP. The corpus in its own best form: a document collection `records` (the case
    as a document, its vector in the attribute `embedding`, so the record and its vector are one write) and an edge collection `edges` (`_from`, `_to`). The vector step is the
    documented index form, `APPROX_NEAR_L2` over the vector index (FAISS IVF, `--vector-index true`, built after the load, `nLists` and `defaultNProbe` as the other lanes' ArangoDB arms
    set them, `arango_common.ivf_params`); L2 and the inner product rank unit vectors alike. The filtered cell is the exact form (a `FILTER`, then a sort by `L2_DISTANCE`), because a
    filter between the index and the sort takes the index out of the plan. The hop is an AQL traversal. Writes run in a stream transaction over the collections they touch; CM07 first
    tries the whole operation, the vector search included, in the transaction and, when the server refuses that, the update alone (`glue`, the form the 26.12 arms used). The class is
    `waitForSync` on both collections, set explicitly and read back. One container per run on a clone of the loaded volume."""

    name = "arangodb"
    MODELS = {"vector": "built in", "graph": "built in", "record": "document"}
    KIND = {**READ_KIND, **TXN_KIND}
    KIND_OF = {"cm07_update_only": "glue"}
    FORMS = {"CM07": ["cm07", "cm07_update_only"]}
    DBNAME = "crossmodel"
    TOP = "FOR d IN records LET s = APPROX_NEAR_L2(d.embedding, @q) SORT s LIMIT 10"
    FIELDS = "[d.id, d.title, d.year, d.court, d.cites]"
    dim = 0

    def _connect(self):
        self.db = self.client.db(self.DBNAME, username="root", password=PASSWORD, verify=True)
        self.col = self.db.collection("records")
        self.edges = self.db.collection("edges")

    def index_plan(self):
        return [
            "records: primary index on _key (the case id as text)",
            "records: persistent index on year (the CM02 filter)",
            "edges: the edge index on _from and _to (automatic)",
            "records.embedding: vector index (FAISS IVF, metric L2, nLists and defaultNProbe from arango_common.ivf_params), created after the load",
        ]

    def load(self, data_dir, store):
        import arango_common

        os.makedirs(store, exist_ok=True)
        rec, edges, vec = CmBase.load_rows(self, data_dir)
        self.dim = len(vec[0][1])
        vol = f"cm_arango_golden_{uuid.uuid4().hex[:8]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, vol)
        t0 = time.time()
        self._start(vol, ("--vector-index", "true"))
        try:
            self.sysdb.create_database(self.DBNAME)
            self._connect()
            sync = self.CLASS_SETTINGS[tl.CLASS_BOUNDED]["waitForSync"]
            col = self.db.create_collection("records", sync=sync)
            ecol = self.db.create_collection("edges", edge=True, sync=sync)
            vmap = {i: v for i, v in vec}
            docs = [
                {
                    "_key": str(r[0]),
                    "id": r[0],
                    "title": r[1],
                    "year": r[2],
                    "court": r[3],
                    "cites": r[4],
                    "views": r[5],
                    "valid": r[6],
                    "embedding": vmap[r[0]],
                }
                for r in rec
            ]
            for i in range(0, len(docs), LOAD_BATCH):
                arango_common.imported(
                    col.import_bulk(docs[i : i + LOAD_BATCH], halt_on_error=True, details=False, sync=False),
                    len(docs[i : i + LOAD_BATCH]),
                )
            es = [{"_from": f"records/{a}", "_to": f"records/{b}"} for a, b in edges]
            for i in range(0, len(es), LOAD_BATCH):
                arango_common.imported(
                    ecol.import_bulk(es[i : i + LOAD_BATCH], halt_on_error=True, details=False, sync=False),
                    len(es[i : i + LOAD_BATCH]),
                )
            t_load = time.time() - t0
            t1 = time.time()
            col.add_persistent_index(fields=["year"], name="ix_year")
            nlists, nprobe = arango_common.vector_index(col, "embedding", self.dim, len(docs))
            index_s = time.time() - t1
            rows = {"records": col.count(), "edges": ecol.count(), "vectors": col.count()}
        finally:
            try:
                self._stop()
            except Exception:  # noqa: BLE001
                tl._sh("docker", "rm", "-f", "-v", self.cname, check=False)
        with open(os.path.join(store, "store.json"), "w") as fh:
            json.dump({"volume": vol, "image": ARANGO_IMAGE}, fh)
        return {
            "build_s": time.time() - t0,
            "load_s": t_load,
            "index_s": index_s,
            "rows": rows,
            "volume": vol,
            "store_bytes": self._volume_bytes(vol),
            "indexes": self.index_plan(),
            "ivf_nlists": nlists,
            "ivf_default_nprobe": nprobe,
            "bulk_path": f"`POST /_api/import` through `import_bulk`, batches of {LOAD_BATCH}, `waitForSync=false`, the indexes after the load",
        }

    BULK_PATH = "`POST /_api/import` through `import_bulk` (the endpoint `arangoimport` uses), indexes after the load"

    def open(self, store, run_dir, writable):
        vol = json.load(open(os.path.join(store, "store.json")))["volume"]
        self.run_vol = f"cm_arango_run_{uuid.uuid4().hex[:10]}"
        tl._sh("docker", "volume", "create", "--label", tl.RUN_LABEL, self.run_vol)
        r = subprocess.run(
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
                ARANGO_IMAGE,
                "-a",
                "/from/.",
                "/to/",
            ],
            capture_output=True,
            text=True,
        )
        if r.returncode:
            raise RuntimeError("clone failed: " + r.stderr.strip()[:300])
        self._start(self.run_vol, ("--vector-index", "true"))
        self._connect()
        sync = self.CLASS_SETTINGS[self.durability]["waitForSync"]
        self.col.configure(sync=sync)
        self.edges.configure(sync=sync)
        self.cx = self.db

    @classmethod
    def unavailable_reason(cls):
        import importlib.util

        if importlib.util.find_spec("arango") is None:
            return "the python-arango package is not installed in this environment"
        if not shutil.which("docker"):
            return "docker is not available"
        r = subprocess.run(["docker", "image", "inspect", ARANGO_IMAGE], capture_output=True, text=True)
        return None if r.returncode == 0 else f"the image {ARANGO_IMAGE} is not present (docker pull it)"

    IMAGE = ARANGO_IMAGE

    # -- reads
    def cm01(self, b):
        rows = self.aql(f"{self.TOP} RETURN {self.FIELDS}", q=[float(x) for x in b["q"]])
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm02(self, b):
        rows = self.aql(
            f"FOR d IN records FILTER d.year >= @y0 AND d.year <= @y1 LET s = L2_DISTANCE(d.embedding, @q) SORT s, d.id LIMIT 10 RETURN {self.FIELDS}",
            q=[float(x) for x in b["q"]],
            y0=b["year"][0],
            y1=b["year"][1],
        )
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm03(self, b):
        res = self.aql(
            f"{self.TOP} LET hop = (FOR v IN 1..1 OUTBOUND d edges RETURN [d.id, v.id, v.title, v.year, v.court, v.cites]) RETURN {{seed: d.id, hop: hop}}",
            q=[float(x) for x in b["q"]],
        )
        return {"seeds": sorted(r["seed"] for r in res), "rows": sorted(h for r in res for h in r["hop"])}

    def cm04(self, b):
        res = self.aql(
            f"LET top = ({self.TOP} RETURN d) LET reach = UNIQUE((FOR d IN top FOR v IN 1..2 OUTBOUND d edges RETURN v)) "
            "LET picked = (FOR v IN reach FILTER v.year >= @ym AND v._key NOT IN top[*]._key SORT v.cites DESC, v.id ASC LIMIT 10 RETURN [v.id, v.title, v.year, v.court, v.cites]) "
            "RETURN {seeds: top[*].id, rows: picked}",
            q=[float(x) for x in b["q"]],
            ym=b["year_min"],
        )[0]
        return {"seeds": res["seeds"], "rows": res["rows"]}

    # -- transactions (a stream transaction over the collections it touches)
    def _txn(self, read, write, fn):
        t = self.db.begin_transaction(read=read, write=write, allow_implicit=False)
        try:
            out = fn(t)
        except BaseException:
            t.abort_transaction()
            raise
        t.commit_transaction()
        return out

    def cm06(self, b):
        k = str(b["id"])

        def body(t):
            d = list(t.aql.execute("RETURN DOCUMENT('records', @k)", bind_vars={"k": k}))[0]
            refs = sorted(
                t.aql.execute("FOR v IN 1..1 OUTBOUND CONCAT('records/', @k) edges RETURN v.id", bind_vars={"k": k})
            )
            t.aql.execute("UPDATE @k WITH {views: @v + 1, valid: 1} IN records", bind_vars={"k": k, "v": d["views"]})
            return {
                "paper": [d["id"], d["title"], d["year"], d["court"], d["cites"], d["views"], d["valid"]],
                "refs": refs,
            }

        return self._txn(["records", "edges"], ["records"], body)

    def cm07(self, b):
        def body(t):
            seeds = list(t.aql.execute(f"{self.TOP} RETURN d.id", bind_vars={"q": [float(x) for x in b["q"]]}))
            hop = list(
                t.aql.execute(
                    "FOR s IN @seeds FOR v IN 1..1 OUTBOUND CONCAT('records/', s) edges RETURN DISTINCT v.id",
                    bind_vars={"seeds": [str(i) for i in seeds]},
                )
            )
            touched = sorted(set(seeds) | set(hop))
            t.aql.execute(
                "FOR k IN @keys LET d = DOCUMENT('records', k) UPDATE d WITH {views: d.views + 1} IN records",
                bind_vars={"keys": [str(i) for i in touched]},
            )
            return {"seeds": seeds}

        return self._txn(["records", "edges"], ["records"], body)

    def cm07_update_only(self, b):
        seeds = self.aql(f"{self.TOP} RETURN d.id", q=[float(x) for x in b["q"]])
        hop = self.aql(
            "FOR s IN @seeds FOR v IN 1..1 OUTBOUND CONCAT('records/', s) edges RETURN DISTINCT v.id",
            seeds=[str(i) for i in seeds],
        )
        touched = sorted(set(seeds) | set(hop))
        self._txn(
            [],
            ["records"],
            lambda t: t.aql.execute(
                "FOR k IN @keys LET d = DOCUMENT('records', k) UPDATE d WITH {views: d.views + 1} IN records",
                bind_vars={"keys": [str(i) for i in touched]},
            ),
        )
        return {"seeds": seeds}

    def cm08(self, b):
        doc = {
            "_key": str(b["id"]),
            "id": b["id"],
            "title": b["record"][0],
            "year": b["record"][1],
            "court": b["record"][2],
            "cites": b["record"][3],
            "views": b["record"][4],
            "valid": b["record"][5],
            "embedding": [float(x) for x in b["vector"]],
        }

        def body(t):
            t.collection("records").insert(doc)
            t.aql.execute(
                "FOR r IN @refs INSERT {_from: @f, _to: CONCAT('records/', r)} INTO edges",
                bind_vars={"refs": [str(r) for r in b["refs"]], "f": f"records/{b['id']}"},
            )
            return {}

        return self._txn([], ["records", "edges"], body)

    def cm09(self, b):
        k = str(b["id"])

        def body(t):
            t.aql.execute(
                "FOR e IN edges FILTER e._from == CONCAT('records/', @k) OR e._to == CONCAT('records/', @k) REMOVE e IN edges",
                bind_vars={"k": k},
            )
            t.aql.execute("REMOVE @k IN records", bind_vars={"k": k})
            return {}

        return self._txn([], ["records", "edges"], body)

    # -- state
    def state_of(self, ids):
        out = {}
        for i in ids:
            k = str(i)
            d = self.aql("RETURN DOCUMENT('records', @k)", k=k)[0]
            out[k] = {
                "rec": [d["title"], d["year"], d["court"], d["cites"], d["views"], d["valid"]] if d else None,
                "out": sorted(
                    self.aql(
                        "FOR e IN edges FILTER e._from == CONCAT('records/', @k) RETURN TO_NUMBER(PARSE_IDENTIFIER(e._to).key)",
                        k=k,
                    )
                ),
                "in": sorted(
                    self.aql(
                        "FOR e IN edges FILTER e._to == CONCAT('records/', @k) RETURN TO_NUMBER(PARSE_IDENTIFIER(e._from).key)",
                        k=k,
                    )
                ),
                "vec": bool(d and d.get("embedding")),
            }
        return out

    def totals(self):
        r = self.aql(
            "FOR d IN records COLLECT AGGREGATE n = COUNT(1), v = SUM(d.views), a = SUM(d.valid), e = SUM(d.embedding ? 1 : 0) RETURN {n: n, v: v, a: a, e: e}"
        )[0]
        return {
            "records": int(r["n"]),
            "edges": int(self.edges.count()),
            "vectors": int(r["e"] or 0),
            "views_sum": int(r["v"] or 0),
            "valid_sum": int(r["a"] or 0),
        }

    def state_digests(self):
        out = {}
        for m, q in (
            ("records", "FOR d IN records RETURN [d.id, d.title, d.year, d.court, d.cites, d.views, d.valid]"),
            (
                "edges",
                "FOR e IN edges RETURN [TO_NUMBER(PARSE_IDENTIFIER(e._from).key), TO_NUMBER(PARSE_IDENTIFIER(e._to).key)]",
            ),
            ("vectors", "FOR d IN records FILTER d.embedding != null RETURN d.id"),
        ):
            d = data.Digest()
            for r in self.aql(q):
                d.add(r)
            out[m] = d.to_json()
        return out

    def counts(self):
        t = self.totals()
        return {"records": t["records"], "edges": t["edges"], "vectors": t["vectors"]}

    def trial_atomicity(self, n, id0, dim):
        """CM10. The vector is an attribute of the record and the vector index refuses a document without it (`vector field not present`, measured on 3.12.14), so the two
        are one write: the failure is injected after that one write, inside the stream transaction, which is then aborted; the state is read after. A control commits one whole write."""
        torn = 0
        for t_ in range(n):
            i = str(id0 + t_)
            t = self.db.begin_transaction(write=["records"], allow_implicit=False)
            try:
                t.collection("records").insert(
                    {
                        "_key": i,
                        "id": id0 + t_,
                        "title": "trial",
                        "year": 2000,
                        "court": "scotus",
                        "cites": 0,
                        "views": 0,
                        "valid": 1,
                        "embedding": [0.0] * dim,
                    }
                )
                raise InjectedFailure(f"failure between the record write and the vector write, trial {t_}")
            except InjectedFailure:
                t.abort_transaction()
            torn += 1 if self.aql("RETURN DOCUMENT('records', @k)", k=i)[0] else 0
        c = id0 + n
        self._txn(
            [],
            ["records"],
            lambda t: t.collection("records").insert(
                {
                    "_key": str(c),
                    "id": c,
                    "title": "control",
                    "year": 2000,
                    "court": "scotus",
                    "cites": 0,
                    "views": 0,
                    "valid": 1,
                    "embedding": [0.0] * dim,
                }
            ),
        )
        st = self.state_of([c])[str(c)]
        if st["rec"] is None or not st["vec"]:
            raise RuntimeError("the control write of the atomicity trial is not visible: the trial proves nothing")
        return torn

    def is_syntax_error(self, exc):
        return getattr(exc, "error_code", None) in SYNTAX_ERRORS


class CmSurreal(DocSurreal):
    """SurrealDB served (the image of the document lanes, by digest), the vendor's Python SDK over the WebSocket RPC. The corpus in its own best form: a table `records` (the case id
    is the record id and also the field `cid`, the vector is the field `embedding` of the same record, so the record and its vector are one write) and the relation table `cites`
    (`RELATE records:a->cites->records:b`, the engine's graph edge). The vector step is the documented HNSW index (`DEFINE INDEX ... HNSW DIMENSION d DIST COSINE`, defined before
    the load as the engine's own order and awaited until it has caught up, `surreal_common.await_hnsw_settled`) searched with the KNN operator `<|10,40|>`; cosine and the inner product
    rank unit vectors alike. The filtered cell is the exact form (a `WHERE`, then a sort by `vector::similarity::cosine`). The hop is a graph path (`->cites->records`). Writes run in
    `BEGIN ... COMMIT` of one query; CM07 first tries the whole operation, the vector search included, in the transaction and, when the server refuses that, the update alone (`glue`).
    The class is the RocksDB path option `sync` (`1s` at `bounded`, `every` at `strict`), set explicitly and read back from the startup log. One container per run on a clone of the
    loaded volume."""

    name = "surrealdb_server"
    TABLE = "records"
    MODELS = {"vector": "built in", "graph": "built in", "record": "document"}
    KIND = {**READ_KIND, **TXN_KIND}
    KIND_OF = {"cm07_update_only": "glue"}
    FORMS = {"CM07": ["cm07", "cm07_update_only"]}
    BULK_PATH = "`INSERT INTO records $docs RETURN NONE` and `INSERT RELATION INTO cites $edges` over the WebSocket RPC, batches of 1,000; the HNSW index is defined before the load (the engine's own order) and awaited"
    EF = 40
    FIELDS = "cid, title, year, court, cites"
    dim = 0

    def index_plan(self):
        return [
            "records: record id = the case id, also the field `cid`",
            "records: DEFINE INDEX ix_year ON records FIELDS year (the CM02 filter)",
            "cites: relation table (in, out), the edge index is the engine's own",
            "records.embedding: DEFINE INDEX ix_emb ... HNSW DIMENSION d DIST COSINE TYPE F32 (the engine's defaults for M and EFC), defined before the load and awaited until it has caught up",
        ]

    @classmethod
    def unavailable_reason(cls):
        import importlib.util

        if importlib.util.find_spec("surrealdb") is None:
            return "the surrealdb package is not installed in this environment"
        if not shutil.which("docker"):
            return "docker is not available"
        r = subprocess.run(["docker", "image", "inspect", SURREAL_IMAGE], capture_output=True, text=True)
        return None if r.returncode == 0 else f"the image {SURREAL_IMAGE} is not present (docker pull it)"

    IMAGE = SURREAL_IMAGE

    def _rid(self, key):
        from surrealdb import RecordID

        return RecordID("records", int(key))

    def raw(self, sql, vars=None):
        """The result of each statement of a multi-statement query, in order. A statement that failed raises (a transaction that failed is rolled back by the server)."""
        out = self.cx.query_raw(sql, vars)
        res = out.get("result", out) if isinstance(out, dict) else out
        if isinstance(out, dict) and out.get("error"):
            raise RuntimeError(str(out["error"]))
        rows = []
        for st in res:
            if isinstance(st, dict) and st.get("status") not in (None, "OK"):
                rows.append(st)
            else:
                rows.append(st.get("result") if isinstance(st, dict) else st)
        bad = [r for r in rows if isinstance(r, dict) and r.get("status") == "ERR"]
        if bad:  # the statements after the failing one of a transaction all say "not executed due to a failed transaction": the cause is the other message
            causes = [str(r.get("result")) for r in bad if "failed transaction" not in str(r.get("result"))]
            raise RuntimeError((causes or [str(bad[0].get("result"))])[0][:300])
        return rows

    def load(self, data_dir, store):
        import surreal_common

        os.makedirs(store, exist_ok=True)
        rec, edges, vec = CmBase.load_rows(self, data_dir)
        self.dim = len(vec[0][1])
        self.load_conflict_retries = 0
        vol = f"cm_sdb_golden_{uuid.uuid4().hex[:8]}"
        self._prepare_volume(vol)
        t0 = time.time()
        ok = False
        try:
            self._start(vol)
            self._retry_conflict(
                f"DEFINE INDEX ix_emb ON records FIELDS embedding HNSW DIMENSION {self.dim} DIST COSINE TYPE F32"
            )
            self._retry_conflict("DEFINE TABLE cites TYPE RELATION IN records OUT records")
            vmap = {i: v for i, v in vec}
            docs = [
                {
                    "id": r[0],
                    "cid": r[0],
                    "title": r[1],
                    "year": r[2],
                    "court": r[3],
                    "cites": r[4],
                    "views": r[5],
                    "valid": r[6],
                    "embedding": [float(x) for x in vmap[r[0]]],
                }
                for r in rec
            ]
            for i in range(0, len(docs), LOAD_BATCH):
                self._retry_conflict("INSERT INTO records $docs RETURN NONE", {"docs": docs[i : i + LOAD_BATCH]})
            es = [{"in": self._rid(a), "out": self._rid(b)} for a, b in edges]
            for i in range(0, len(es), LOAD_BATCH):
                self._retry_conflict("INSERT RELATION INTO cites $edges RETURN NONE", {"edges": es[i : i + LOAD_BATCH]})
            t_load = time.time() - t0
            t1 = time.time()
            self._define_index("ix_year", "year")
            settle = surreal_common.await_hnsw_settled(self.cx, "records", "embedding", self.dim)
            index_s = time.time() - t1
            rows = self.counts()
            tl._sh("docker", "stop", "-t", "120", self.cname)
            tl._sh("docker", "rm", "-f", self.cname)
            self.cname = None
            ok = True
        finally:
            if not ok:
                if getattr(self, "cname", None):
                    tl._sh("docker", "rm", "-f", self.cname, check=False)
                    self.cname = None
                tl._sh("docker", "volume", "rm", "-f", vol, check=False)
        du = tl._sh(
            "docker",
            "run",
            *tl.JOB_LABEL,
            "--rm",
            "--entrypoint",
            "du",
            "-v",
            f"{vol}:/d:ro",
            tl.PG_IMAGE,
            "-sb",
            "/d",
            check=False,
        ).stdout.split()
        with open(os.path.join(store, "store.json"), "w") as fh:
            json.dump({"volume": vol, "image": SURREAL_IMAGE}, fh)
        return {
            "build_s": time.time() - t0,
            "load_s": t_load,
            "index_s": index_s,
            "rows": rows,
            "volume": vol,
            "store_bytes": int(du[0]) if du else None,
            "indexes": self.index_plan(),
            "hnsw_settle": settle,
            "load_conflict_retries": self.load_conflict_retries,
            "bulk_path": self.BULK_PATH,
        }

    # -- reads
    def _top(self):
        return f"SELECT {self.FIELDS}, vector::distance::knn() AS d FROM records WHERE embedding <|10,{self.EF}|> $q ORDER BY d"

    def cm01(self, b):
        rows = [
            [r["cid"], r["title"], r["year"], r["court"], r["cites"]]
            for r in self.cx.query(self._top(), {"q": [float(x) for x in b["q"]]}).execute()[-1]
        ]
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm02(self, b):
        res = self.cx.query(
            f"SELECT {self.FIELDS}, vector::similarity::cosine(embedding, $q) AS s FROM records WHERE year >= $y0 AND year <= $y1 ORDER BY s DESC, cid ASC LIMIT 10",
            {"q": [float(x) for x in b["q"]], "y0": b["year"][0], "y1": b["year"][1]},
        ).execute()[-1]
        rows = [[r["cid"], r["title"], r["year"], r["court"], r["cites"]] for r in res]
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm03(self, b):
        res = self.cx.query(
            "SELECT cid, ->cites->records.{cid, title, year, court, cites} AS hop FROM records WHERE embedding <|10,"
            + str(self.EF)
            + "|> $q",
            {"q": [float(x) for x in b["q"]]},
        ).execute()[-1]
        return {
            "seeds": sorted(r["cid"] for r in res),
            "rows": sorted(
                [r["cid"], h["cid"], h["title"], h["year"], h["court"], h["cites"]] for r in res for h in r["hop"]
            ),
        }

    def cm04(self, b):
        res = self.cx.query(
            f"""RETURN {{
LET $top = (SELECT VALUE id FROM records WHERE embedding <|10,{self.EF}|> $q);
LET $reach = array::distinct(array::flatten((SELECT VALUE array::concat(->cites->records, ->cites->records->cites->records) FROM $top)));
RETURN {{ seeds: (SELECT VALUE cid FROM $top), rows: (SELECT cid, title, year, court, cites FROM $reach WHERE year >= $ym AND id NOT IN $top ORDER BY cites DESC, cid ASC LIMIT 10) }};
}};""",
            {"q": [float(x) for x in b["q"]], "ym": b["year_min"]},
        ).execute()[-1]
        return {
            "seeds": res["seeds"],
            "rows": [[r["cid"], r["title"], r["year"], r["court"], r["cites"]] for r in res["rows"]],
        }

    # -- transactions (one BEGIN ... COMMIT per query)
    def cm06(self, b):
        r = self.raw(
            "BEGIN; SELECT cid, title, year, court, cites, views, valid FROM $rid; SELECT VALUE out.cid FROM cites WHERE in = $rid; UPDATE $rid SET views += 1, valid = 1 RETURN NONE; COMMIT;",
            {"rid": self._rid(b["id"])},
        )
        paper = [r[1][0][k] for k in ("cid", "title", "year", "court", "cites", "views", "valid")]
        return {"paper": paper, "refs": sorted(r[2])}

    def cm07(self, b):
        r = self.raw(
            f"""BEGIN;
LET $top = (SELECT VALUE id FROM records WHERE embedding <|10,{self.EF}|> $q);
LET $touched = array::distinct(array::concat($top, (SELECT VALUE out FROM cites WHERE in IN $top)));
UPDATE $touched SET views += 1 RETURN NONE;
RETURN (SELECT VALUE cid FROM $top);
COMMIT;""",
            {"q": [float(x) for x in b["q"]]},
        )
        return {"seeds": r[4]}

    def cm07_update_only(self, b):
        seeds = [r["cid"] for r in self.cx.query(self._top(), {"q": [float(x) for x in b["q"]]}).execute()[-1]]
        ids = [self._rid(i) for i in seeds]
        hop = self.cx.query("SELECT VALUE out.cid FROM cites WHERE in IN $ids", {"ids": ids}).execute()[-1]
        touched = [self._rid(i) for i in sorted(set(seeds) | set(hop))]
        self.raw("BEGIN; UPDATE $touched SET views += 1 RETURN NONE; COMMIT;", {"touched": touched})
        return {"seeds": seeds}

    def cm08(self, b):
        doc = {
            "cid": b["id"],
            "title": b["record"][0],
            "year": b["record"][1],
            "court": b["record"][2],
            "cites": b["record"][3],
            "views": b["record"][4],
            "valid": b["record"][5],
            "embedding": [float(x) for x in b["vector"]],
        }
        self.raw(
            "BEGIN; CREATE $rid CONTENT $doc RETURN NONE; INSERT RELATION INTO cites $edges RETURN NONE; COMMIT;",
            {
                "rid": self._rid(b["id"]),
                "doc": doc,
                "edges": [{"in": self._rid(b["id"]), "out": self._rid(r)} for r in b["refs"]],
            },
        )
        return {}

    def cm09(self, b):
        self.raw(
            "BEGIN; DELETE cites WHERE in = $rid OR out = $rid RETURN NONE; DELETE $rid RETURN NONE; COMMIT;",
            {"rid": self._rid(b["id"])},
        )
        return {}

    # -- state
    def state_of(self, ids):
        out = {}
        for i in ids:
            rid = self._rid(i)
            d = self.cx.query(
                "SELECT title, year, court, cites, views, valid, embedding != NONE AS vec FROM $rid", {"rid": rid}
            ).execute()[-1]
            d = d[0] if d else None
            out[str(i)] = {
                "rec": [d["title"], d["year"], d["court"], d["cites"], d["views"], d["valid"]] if d else None,
                "out": sorted(
                    self.cx.query("SELECT VALUE out.cid FROM cites WHERE in = $rid", {"rid": rid}).execute()[-1]
                ),
                "in": sorted(
                    self.cx.query("SELECT VALUE in.cid FROM cites WHERE out = $rid", {"rid": rid}).execute()[-1]
                ),
                "vec": bool(d and d["vec"]),
            }
        return out

    def totals(self):
        r = self.cx.query(
            "SELECT count() AS n, math::sum(views) AS v, math::sum(valid) AS a FROM records GROUP ALL"
        ).execute()[-1]
        r = r[0] if r else {"n": 0, "v": 0, "a": 0}
        e = self.cx.query("SELECT count() AS n FROM cites GROUP ALL").execute()[-1]
        m = self.cx.query("SELECT count() AS n FROM records WHERE embedding != NONE GROUP ALL").execute()[-1]
        return {
            "records": int(r["n"]),
            "edges": int(e[0]["n"]) if e else 0,
            "vectors": int(m[0]["n"]) if m else 0,
            "views_sum": int(r["v"] or 0),
            "valid_sum": int(r["a"] or 0),
        }

    def state_digests(self):
        out = {}
        for m, q in (
            ("records", "SELECT VALUE [cid, title, year, court, cites, views, valid] FROM records"),
            ("edges", "SELECT VALUE [in.cid, out.cid] FROM cites"),
            ("vectors", "SELECT VALUE cid FROM records WHERE embedding != NONE"),
        ):
            d = data.Digest()
            for r in self.cx.query(q).execute()[-1]:
                d.add(r)
            out[m] = d.to_json()
        return out

    def counts(self):
        t = self.totals()
        return {"records": t["records"], "edges": t["edges"], "vectors": t["vectors"]}

    def trial_atomicity(self, n, id0, dim):
        """CM10. The vector is a field of the record, so the two are one write: the failure (`THROW`) is injected after that one write inside the transaction, which the server then
        rolls back; the state is read after. A control commits one whole write."""
        torn = 0
        for t_ in range(n):
            i = id0 + t_
            doc = {
                "cid": i,
                "title": "trial",
                "year": 2000,
                "court": "scotus",
                "cites": 0,
                "views": 0,
                "valid": 1,
                "embedding": [0.0] * dim,
            }
            try:
                self.raw(
                    "BEGIN; CREATE $rid CONTENT $doc RETURN NONE; THROW 'failure between the record write and the vector write'; COMMIT;",
                    {"rid": self._rid(i), "doc": doc},
                )
            except Exception as e:  # noqa: BLE001
                if "failure between" not in str(e):
                    raise
            torn += 1 if self.state_of([i])[str(i)]["rec"] is not None else 0
        c = id0 + n
        self.raw(
            "BEGIN; CREATE $rid CONTENT $doc RETURN NONE; COMMIT;",
            {
                "rid": self._rid(c),
                "doc": {
                    "cid": c,
                    "title": "control",
                    "year": 2000,
                    "court": "scotus",
                    "cites": 0,
                    "views": 0,
                    "valid": 1,
                    "embedding": [0.0] * dim,
                },
            },
        )
        st = self.state_of([c])[str(c)]
        if st["rec"] is None or not st["vec"]:
            raise RuntimeError("the control write of the atomicity trial is not visible: the trial proves nothing")
        return torn


# ---------------------------------------------------------------- ArcadeDB (embedded and served)


class CmArcadeMixin:
    """ArcadeDB in the cross-model lane, on the classes of the graph lanes (`graph_engine_arcadedb`: the package or the pinned container, the bulk graph loader, `txWalFlush`).
    The corpus in the engine's own graph model: a vertex type `Paper` (the case id as `id`, the attributes and the vector as the property `embedding`, so the record and its vector
    are one write) and the edge type `CITES`. The vector step is the documented index form: `CREATE INDEX ON Paper (embedding) LSM_VECTOR METADATA {dimensions, similarity:
    COSINE, quantization: NONE}` (fp32, the engine's other settings at their defaults), built after the bulk load inside the clock, searched with `vectorNeighbors('Paper[embedding]',
    q, 10)`; cosine and the inner product rank unit vectors alike. The filtered cell is the exact form (a `WHERE`, then a sort by `vectorCosineSimilarity`). The hop is the
    graph function `out('CITES')` and the two-hop reach a `TRAVERSE` of depth 2, in the engine's SQL (the engine has no ad hoc JOIN, design 6.2). The two statements of CM04 (the
    seeds and the reach) have no shared snapshot, so the form is `glue`. A write is one `sqlscript` with `BEGIN ... COMMIT`; CM07 runs the vector search inside the transaction.
    CM10 injects the failure as a second write that the engine rejects (a duplicate key) in the same transaction."""

    MODELS = {"vector": "built in", "graph": "built in", "record": "node properties"}
    KIND = {**READ_KIND, **TXN_KIND}
    KIND_OF = {"cm04": "glue"}
    FORMS = {}
    FIELDS = "id, title, year, court, cites"
    TOP = "(SELECT expand(vectorNeighbors('Paper[embedding]', :q, 10)))"
    SEEDS = f"Paper WHERE id IN (SELECT id FROM {TOP})"
    dim = 0
    BULK_PATH = ""
    INDEXES = [
        "Paper: UNIQUE on id, NOTUNIQUE on year (the CM02 filter and the CM04 filter)",
        "CITES: the engine's own edge lists (out and in)",
        "Paper.embedding: LSM_VECTOR (HNSW), cosine, fp32, the engine's defaults for the graph parameters, built after the load",
    ]

    def plan(self, data_dir):
        rec, edges, vec = CmBase.load_rows(self, data_dir)
        self.dim = len(vec[0][1])
        self.loaded = {"records": len(rec), "edges": len(edges), "vectors": len(vec)}
        vmap = {i: v for i, v in vec}
        rows = [
            {
                "id": r[0],
                "title": r[1],
                "year": r[2],
                "court": r[3],
                "cites": r[4],
                "views": r[5],
                "valid": r[6],
                "embedding": [float(x) for x in vmap[r[0]]],
            }
            for r in rec
        ]
        return {
            "schema": [
                "CREATE VERTEX TYPE Paper",
                "CREATE PROPERTY Paper.id LONG",
                "CREATE PROPERTY Paper.title STRING",
                "CREATE PROPERTY Paper.year INTEGER",
                "CREATE PROPERTY Paper.court STRING",
                "CREATE PROPERTY Paper.cites INTEGER",
                "CREATE PROPERTY Paper.views INTEGER",
                "CREATE PROPERTY Paper.valid INTEGER",
                "CREATE PROPERTY Paper.embedding ARRAY_OF_FLOATS",
                "CREATE EDGE TYPE CITES",
                "CREATE INDEX ON Paper (id) UNIQUE",
                "CREATE INDEX ON Paper (year) NOTUNIQUE",
            ],
            "vertices": [("Paper", "p", rows)],
            "edges": [("CITES", [(f"p{a}", f"p{b}") for a, b in edges], None)],
        }

    def after_load(self, plan):
        self.command(
            "sql",
            f'CREATE INDEX ON Paper (embedding) LSM_VECTOR METADATA {{"dimensions": {self.dim}, "similarity": "COSINE", "quantization": "NONE"}}',
        )

    def verify_load(self):
        got = self.counts()
        if got != self.loaded:
            raise SystemExit(f"the load lost records: stored {got}, files {self.loaded}")
        return got

    def _q(self, b):
        return {"q": [float(x) for x in b["q"]]}

    def _rows(self, res):
        return [[r["id"], r["title"], r["year"], r["court"], r["cites"]] for r in res]

    def cm01(self, b):
        rows = self._rows(
            self.run("sql", f"SELECT {self.FIELDS}, distance FROM {self.TOP} ORDER BY distance ASC, id ASC", self._q(b))
        )
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm02(self, b):
        rows = self._rows(
            self.run(
                "sql",
                f"SELECT {self.FIELDS} FROM Paper WHERE year >= :y0 AND year <= :y1 ORDER BY vectorCosineSimilarity(embedding, :q) DESC, id ASC LIMIT {K}",
                {**self._q(b), "y0": b["year"][0], "y1": b["year"][1]},
            )
        )
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm03(self, b):
        res = self.run(
            "sql",
            "SELECT id AS seed, out('CITES').id AS i, out('CITES').title AS t, out('CITES').year AS y, out('CITES').court AS c, out('CITES').cites AS k "
            f"FROM {self.SEEDS}",
            self._q(b),
        )
        rows = [[r["seed"], *h] for r in res for h in zip(*[r[k] or [] for k in ("i", "t", "y", "c", "k")])]
        return {"seeds": sorted(r["seed"] for r in res), "rows": sorted(rows, key=lambda x: (x[0], x[1]))}

    def cm04(self, b):
        q = self._q(b)
        seeds = [
            r["id"] for r in self.run("sql", f"SELECT id, distance FROM {self.TOP} ORDER BY distance ASC, id ASC", q)
        ]
        rows = self.run(
            "sql",
            f"SELECT {self.FIELDS} FROM (TRAVERSE out('CITES') FROM (SELECT FROM {self.SEEDS}) WHILE $depth <= 2) "
            f"WHERE $depth >= 1 AND year >= :ym AND id NOT IN (SELECT id FROM {self.TOP}) ORDER BY cites DESC, id ASC LIMIT {K}",
            {**q, "ym": b["year_min"]},
        )
        return {"seeds": seeds, "rows": self._rows(rows)}

    # -- transactions (one sqlscript each)
    def cm06(self, b):
        r = self.sqlscript(
            "BEGIN;\nLET $p = SELECT id, title, year, court, cites, views, valid, out('CITES').id AS refs FROM Paper WHERE id = :id;\n"
            "UPDATE Paper SET views = views + 1, valid = 1 WHERE id = :id;\nCOMMIT;\nSELECT expand($p);",
            {"id": b["id"]},
        )[0]
        return {
            "paper": [r[k] for k in ("id", "title", "year", "court", "cites", "views", "valid")],
            "refs": sorted(r["refs"] or []),
        }

    def cm07(self, b):
        r = self.sqlscript(
            "BEGIN;\nLET $top = SELECT expand(vectorNeighbors('Paper[embedding]', :q, 10));\n"
            "UPDATE Paper SET views = views + 1 WHERE id IN (SELECT id FROM $top) OR id IN (SELECT id FROM (SELECT expand(out('CITES')) FROM Paper WHERE id IN (SELECT id FROM $top)));\n"
            "COMMIT;\nSELECT id FROM $top;",
            self._q(b),
        )
        return {"seeds": sorted(x["id"] for x in r)}

    def cm08(self, b):
        doc = dict(zip(("id", "title", "year", "court", "cites", "views", "valid"), [b["id"], *b["record"]]))
        doc["embedding"] = [float(x) for x in b["vector"]]
        edge = (
            "CREATE EDGE CITES FROM (SELECT FROM Paper WHERE id = :id) TO (SELECT FROM Paper WHERE id IN :refs);\n"
            if b["refs"]
            else ""
        )
        self.sqlscript(
            f"BEGIN;\nCREATE VERTEX Paper CONTENT :doc;\n{edge}COMMIT;",
            {"id": b["id"], "doc": doc, "refs": list(b["refs"])},
        )
        return {}

    def cm09(self, b):
        self.sqlscript("BEGIN;\nDELETE VERTEX FROM Paper WHERE id = :id;\nCOMMIT;", {"id": b["id"]})
        return {}

    # -- state
    def state_of(self, ids):
        out = {}
        for i in ids:
            d = self.run(
                "sql",
                "SELECT title, year, court, cites, views, valid, out('CITES').id AS o, in('CITES').id AS n FROM Paper WHERE id = :i",
                {"i": i},
            )
            d = d[0] if d else None
            has_vec = (
                bool(d)
                and int(
                    self.run(
                        "sql", "SELECT count(*) AS n FROM Paper WHERE id = :i AND embedding IS NOT NULL", {"i": i}
                    )[0]["n"]
                )
                > 0
            )
            out[str(i)] = {
                "rec": [d[k] for k in ("title", "year", "court", "cites", "views", "valid")] if d else None,
                "out": sorted((d or {}).get("o") or []),
                "in": sorted((d or {}).get("n") or []),
                "vec": has_vec,
            }
        return out

    def totals(self):
        r = self.run("sql", "SELECT count(*) AS n, sum(views) AS v, sum(valid) AS a FROM Paper")[0]
        return {
            "records": int(r["n"]),
            "edges": int(self.run("sql", "SELECT count(*) AS n FROM CITES")[0]["n"]),
            "vectors": int(self.run("sql", "SELECT count(*) AS n FROM Paper WHERE embedding IS NOT NULL")[0]["n"]),
            "views_sum": int(r["v"] or 0),
            "valid_sum": int(r["a"] or 0),
        }

    def counts(self):
        t = self.totals()
        return {"records": t["records"], "edges": t["edges"], "vectors": t["vectors"]}

    def state_digests(self):
        out = {}
        for m, q, cols in (
            (
                "records",
                "SELECT id, title, year, court, cites, views, valid FROM Paper",
                ("id", "title", "year", "court", "cites", "views", "valid"),
            ),
            ("edges", "SELECT out.id AS a, in.id AS b FROM CITES", ("a", "b")),
            ("vectors", "SELECT id FROM Paper WHERE embedding IS NOT NULL", ("id",)),
        ):
            d = data.Digest()
            for r in self.run("sql", q):
                d.add(r["id"] if m == "vectors" else [r[c] for c in cols])
            out[m] = d.to_json()
        return out

    def _trial_doc(self, i, title):
        return {
            "id": i,
            "title": title,
            "year": 2000,
            "court": "scotus",
            "cites": 0,
            "views": 0,
            "valid": 1,
            "embedding": [0.0] * self.dim,
        }

    def trial_atomicity(self, n, id0, dim):
        """CM10. Each trial is one transaction that writes the record (with its vector, one write) and then a second write the engine rejects (the same key again); the
        failure rolls the transaction back and the state is read after. A control commits one whole write, so that a zero is not an engine that wrote nothing."""
        self.dim = dim
        torn = 0
        for t_ in range(n):
            i = id0 + t_
            try:
                self.sqlscript(
                    "BEGIN;\nCREATE VERTEX Paper CONTENT :doc;\nCREATE VERTEX Paper CONTENT :doc;\nCOMMIT;",
                    {"doc": self._trial_doc(i, "trial")},
                )
            except Exception as e:  # noqa: BLE001
                if "uplicat" not in str(e):
                    raise
            torn += 1 if self.state_of([i])[str(i)]["rec"] is not None else 0
        c = id0 + n
        self.sqlscript("BEGIN;\nCREATE VERTEX Paper CONTENT :doc;\nCOMMIT;", {"doc": self._trial_doc(c, "control")})
        st = self.state_of([c])[str(c)]
        if st["rec"] is None or not st["vec"]:
            raise RuntimeError("the control write of the atomicity trial is not visible: the trial proves nothing")
        return torn


class CmArcadeEmbedded(CmArcadeMixin, ga.GraphArcadeEmbedded):
    BULK_PATH = "`GraphBatch` (`db.graph_batch`, the engine's bulk graph loader) with the write-ahead log on and the edge count given; the vector index is created after the load"
    FORMS = {}


class CmArcadeServer(CmArcadeMixin, ga.GraphArcadeServer):
    BULK_PATH = "`POST /api/v1/batch/<db>` (JSONL, the server's `GraphBatch` loader, `wal=true`, the edge count given); the vector index is created after the load"
    FORMS = {}


class CmSurrealEmbedded(CmSurreal):
    """SurrealDB embedded: the vendor's Python SDK `surrealdb` 2.0.0 opens the SurrealKV disk store in the process (`surrealkv://<dir>?sync=...`), the SDK 3.0.0 carries core 4.0.0 (the pin of design 6.6).
    The same model, statements and cells as the served class `CmSurreal` (a `records` table with the vector as a field, a `cites` relation, the HNSW index awaited, the hop as a graph path,
    writes in `BEGIN ... COMMIT`, CM10 by `THROW`); the statements are the ones the 3.x and 4.x pages document (https://surrealdb.com/docs/surrealdb/surrealql/statements/define/indexes#hnsw,
    https://surrealdb.com/docs/surrealdb/surrealql/statements/begin), and where the pinned core refuses one the cell says so (`glue`, as CM07 does on the served class).
    Class `bounded`: the store path option `sync=1s`; the check cell at `strict`: `sync=every`, part of the path the store opens with (the core reads it then) and read back from that path,
    the one place the engine has it (design 6.6). A run works on a copy of the loaded store."""

    name = "surrealdb_embedded"
    klass = "in-process"
    OWN_JOB = True
    DESIGN_ROW = "surrealdb_embedded"
    CLASS_SETTINGS = {tl.CLASS_BOUNDED: {"sync": "1s"}, tl.CLASS_STRICT: {"sync": "every"}}
    DIRNAME = "surrealkv"
    BULK_PATH = (
        "`INSERT INTO records $docs RETURN NONE` and `INSERT RELATION INTO cites $edges` through the in-process SDK on the SurrealKV store, batches of 1,000; the HNSW index is defined "
        "before the load (the engine's own order) and awaited"
    )
    run_stats_cgroup = None

    @classmethod
    def unavailable_reason(cls):
        import importlib.util

        return (
            None
            if importlib.util.find_spec("surrealdb") is not None
            else "the surrealdb package is not installed in this environment"
        )

    IMAGE = ""

    def _open_store(self, path):
        import surreal_common
        from surrealdb import Surreal

        self._opened_url = surreal_common.with_sync("surrealkv://" + path, self.durability)
        self.cx = self.db = Surreal(self._opened_url)
        self.cx.use("bench", "bench")

    def load(self, data_dir, store):
        import surreal_common

        os.makedirs(store, exist_ok=True)
        rec, edges, vec = CmBase.load_rows(self, data_dir)
        self.dim = len(vec[0][1])
        self.load_conflict_retries = 0
        path = os.path.join(store, self.DIRNAME)
        shutil.rmtree(path, ignore_errors=True)
        t0 = time.time()
        self._open_store(path)
        self._retry_conflict(
            f"DEFINE INDEX ix_emb ON records FIELDS embedding HNSW DIMENSION {self.dim} DIST COSINE TYPE F32"
        )
        self._retry_conflict("DEFINE TABLE cites TYPE RELATION IN records OUT records")
        vmap = {i: v for i, v in vec}
        docs = [
            {
                "id": r[0],
                "cid": r[0],
                "title": r[1],
                "year": r[2],
                "court": r[3],
                "cites": r[4],
                "views": r[5],
                "valid": r[6],
                "embedding": [float(x) for x in vmap[r[0]]],
            }
            for r in rec
        ]
        for i in range(0, len(docs), LOAD_BATCH):
            self._retry_conflict("INSERT INTO records $docs RETURN NONE", {"docs": docs[i : i + LOAD_BATCH]})
        es = [{"in": self._rid(a), "out": self._rid(b)} for a, b in edges]
        for i in range(0, len(es), LOAD_BATCH):
            self._retry_conflict("INSERT RELATION INTO cites $edges RETURN NONE", {"edges": es[i : i + LOAD_BATCH]})
        t_load = time.time() - t0
        t1 = time.time()
        self._define_index("ix_year", "year")
        settle = surreal_common.await_hnsw_settled(self.cx, "records", "embedding", self.dim)
        index_s = time.time() - t1
        rows = self.counts()
        self.close()
        size = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(path) for f in fs)
        return {
            "build_s": time.time() - t0,
            "load_s": t_load,
            "index_s": index_s,
            "rows": rows,
            "store_bytes": size,
            "indexes": self.index_plan(),
            "hnsw_settle": settle,
            "load_conflict_retries": self.load_conflict_retries,
            "bulk_path": self.BULK_PATH,
        }

    def open(self, store, run_dir, writable):
        os.makedirs(run_dir, exist_ok=True)
        dst = os.path.join(run_dir, self.DIRNAME)
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(os.path.join(store, self.DIRNAME), dst)
        self._open_store(dst)

    def probe_open(self, run_dir):
        os.makedirs(run_dir, exist_ok=True)
        path = os.path.join(run_dir, "probe_" + self.DIRNAME)
        shutil.rmtree(path, ignore_errors=True)
        self._open_store(path)

    def probe_commit(self, i):
        self.cx.query("CREATE probe SET v = 'x'").execute()

    def close(self):
        if self.cx:
            try:
                self.cx.close()
            except Exception:
                pass
        self.cx = self.db = None

    def run_stats(self):
        return {}

    def version(self):
        import surreal_common

        return surreal_common.engine_stamp(self.cx)

    def settings(self):
        import surreal_common

        return {"sync": surreal_common.sync_of(self._opened_url)}


class CmBoltMixin:
    """Neo4j and Memgraph in the cross-model lane, on the Bolt classes of the graph lanes (`graph_engine_bolt`: the pinned container by digest, the `neo4j` driver, the volume that
    is stopped cleanly and copied for every run). The corpus in the engines' own graph model, openCypher over Bolt for both: `(:Paper {id, title, year, court, cites, views,
    valid, embedding})` and `(:Paper)-[:CITES]->(:Paper)`, so a record and its vector are one write. A unique constraint on `id` and an index on `year` are created before the
    load (`UNWIND $rows` batches, the engines' client bulk path); the vector index is created after it, cosine over fp32, the engine's other index settings at their defaults,
    and read back. The vector step is the engine's documented procedure; the filtered cell (CM02) is the exact form (a `WHERE`, then a sort by the engine's cosine function).
    The hop is a pattern, the two-hop reach a variable-length pattern `*1..2`; the seeds and the reach of CM04 are one statement. A write is one explicit transaction over Bolt.
    CM10 injects the failure as a second write that the engine rejects (the unique constraint) in the same transaction."""

    MODELS = {"vector": "built in", "graph": "built in", "record": "node properties"}
    KIND = {**READ_KIND, **TXN_KIND}
    KIND_OF = {}
    FORMS = {}
    CANNOT = {}
    LOAD_ROWS = 1000
    VEC_INDEX = "paper_emb"
    TOP = ""  # the vector step: yields `node` and the engine's ranking value
    RANK = ""  # the order of that value, best first
    dim = 0

    def drop_clause(self):
        return ""

    def make_vector_index(self, s, n):
        raise NotImplementedError

    def cosine(self):
        raise NotImplementedError

    def read_session(self, text, **params):
        with self.driver.session() as s:
            return [list(r.values()) for r in s.run(text, **params)]

    def load(self, data_dir, store):
        os.makedirs(store, exist_ok=True)
        golden = f"gl_{self.name}_{uuid.uuid4().hex[:8]}"
        gb._docker("volume", "create", "--label", tl.LABEL, golden)
        rec, edges, vec = CmBase.load_rows(self, data_dir)
        self.dim = len(vec[0][1])
        vmap = {i: v for i, v in vec}
        rows = [
            {
                "id": r[0],
                "title": r[1],
                "year": r[2],
                "court": r[3],
                "cites": r[4],
                "views": r[5],
                "valid": r[6],
                "embedding": [float(x) for x in vmap[r[0]]],
            }
            for r in rec
        ]
        t0 = time.time()
        self._start(golden)
        try:
            with self.driver.session() as s:
                for ddl in self.schema_ddl():
                    s.run(ddl).consume()
                for i in range(0, len(rows), self.LOAD_ROWS):
                    s.run(
                        "UNWIND $rows AS r CREATE (:Paper {id: r.id, title: r.title, year: r.year, court: r.court, cites: r.cites, views: r.views, valid: r.valid, "
                        "embedding: r.embedding})",
                        rows=rows[i : i + self.LOAD_ROWS],
                    ).consume()
                for i in range(0, len(edges), gb.INGEST_BATCH):
                    s.run(
                        "UNWIND $rows AS r MATCH (a:Paper {id: r[0]}), (b:Paper {id: r[1]}) CREATE (a)-[:CITES]->(b)",
                        rows=[list(e) for e in edges[i : i + gb.INGEST_BATCH]],
                    ).consume()
                t_load = time.time() - t0
                t1 = time.time()
                self.make_vector_index(s, len(rows))
                index_s = time.time() - t1
            counts = self.counts()
            if counts != {"records": len(rec), "edges": len(edges), "vectors": len(vec)}:
                raise SystemExit(f"the load lost records: stored {counts}, files {len(rec)} {len(edges)} {len(vec)}")
            version = self.server_version()
        finally:
            self._stop(clean=True)
        with open(os.path.join(store, "volume.txt"), "w") as fh:
            fh.write(golden)
        return {
            "build_s": time.time() - t0,
            "load_s": t_load,
            "index_s": index_s,
            "rows": counts,
            "store_bytes": None,
            "bulk_path": self.BULK_PATH,
            "indexes": self.INDEXES,
            "volume": golden,
            "server_version": version,
        }

    def schema_ddl(self):
        raise NotImplementedError

    # -- reads
    def _q(self, b):
        return {"q": [float(x) for x in b["q"]]}

    def cm01(self, b):
        rows = self.read_session(
            f"{self.TOP} RETURN node.id, node.title, node.year, node.court, node.cites ORDER BY {self.RANK}, node.id ASC",
            **self._q(b),
        )
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm02(self, b):
        rows = self.read_session(
            f"MATCH (p:Paper) WHERE p.year >= $y0 AND p.year <= $y1 RETURN p.id, p.title, p.year, p.court, p.cites "
            f"ORDER BY {self.cosine()} DESC, p.id ASC LIMIT {K}",
            **self._q(b),
            y0=b["year"][0],
            y1=b["year"][1],
        )
        return {"seeds": [r[0] for r in rows], "rows": rows}

    def cm03(self, b):
        res = self.read_session(
            f"{self.TOP} OPTIONAL MATCH (node)-[:CITES]->(r:Paper) RETURN node.id, r.id, r.title, r.year, r.court, r.cites ORDER BY node.id ASC, r.id ASC",
            **self._q(b),
        )
        return {"seeds": sorted({r[0] for r in res}), "rows": [r for r in res if r[1] is not None]}

    def cm04(self, b):
        res = self.read_session(
            f"{self.TOP} WITH collect(node) AS seeds UNWIND seeds AS s OPTIONAL MATCH (s)-[:CITES*1..2]->(r:Paper) WHERE r.year >= $ym AND NOT r IN seeds "
            "WITH seeds, collect(DISTINCT r) AS reach UNWIND (CASE WHEN size(reach) = 0 THEN [null] ELSE reach END) AS r "
            f"WITH seeds, r ORDER BY r.cites DESC, r.id ASC LIMIT {K} "
            "RETURN [x IN seeds | x.id] AS seeds, collect(CASE WHEN r IS NULL THEN null ELSE [r.id, r.title, r.year, r.court, r.cites] END) AS rows",
            **self._q(b),
            ym=b["year_min"],
        )
        return {"seeds": res[0][0], "rows": [list(x) for x in res[0][1]]}

    # -- transactions (one explicit transaction over Bolt each)
    def _txn(self, fn):
        with self.driver.session() as s:
            tx = s.begin_transaction()
            try:
                out = fn(tx)
                tx.commit()
                return out
            except BaseException:
                try:
                    tx.rollback()
                except Exception:  # noqa: BLE001
                    pass
                raise
            finally:
                tx.close()

    def cm06(self, b):
        def body(tx):
            r = list(
                tx.run(
                    "MATCH (p:Paper {id: $id}) OPTIONAL MATCH (p)-[:CITES]->(c:Paper) "
                    "WITH p, collect(c.id) AS refs, p.title AS t, p.year AS y, p.court AS co, p.cites AS k, p.views AS v, p.valid AS a "
                    "SET p.views = p.views + 1, p.valid = 1 RETURN p.id, t, y, co, k, v, a, refs",
                    id=b["id"],
                )
            )[0]
            return {"paper": list(r.values())[:7], "refs": sorted(r["refs"])}

        return self._txn(body)

    def cm07(self, b):
        def body(tx):
            seeds = [r[0] for r in tx.run(f"{self.TOP} RETURN node.id ORDER BY {self.RANK}, node.id ASC", **self._q(b))]
            tx.run(
                "MATCH (s:Paper) WHERE s.id IN $seeds OPTIONAL MATCH (s)-[:CITES]->(h:Paper) WITH collect(DISTINCT s) + collect(DISTINCT h) AS t "
                "UNWIND t AS n WITH DISTINCT n SET n.views = n.views + 1",
                seeds=seeds,
            ).consume()
            return {"seeds": sorted(seeds)}

        return self._txn(body)

    def _insert(self, tx, i, rec, vec):
        tx.run(
            "CREATE (:Paper {id: $id, title: $t, year: $y, court: $c, cites: $k, views: $v, valid: $a, embedding: $e})",
            id=i,
            t=rec[0],
            y=rec[1],
            c=rec[2],
            k=rec[3],
            v=rec[4],
            a=rec[5],
            e=[float(x) for x in vec],
        ).consume()

    def cm08(self, b):
        def body(tx):
            self._insert(tx, b["id"], b["record"], b["vector"])
            if b["refs"]:
                tx.run(
                    "MATCH (p:Paper {id: $id}) UNWIND $refs AS d MATCH (t:Paper {id: d}) CREATE (p)-[:CITES]->(t)",
                    id=b["id"],
                    refs=list(b["refs"]),
                ).consume()
            return {}

        return self._txn(body)

    def cm09(self, b):
        self._txn(lambda tx: tx.run("MATCH (p:Paper {id: $id}) DETACH DELETE p", id=b["id"]).consume())
        return {}

    # -- state
    def state_of(self, ids):
        out = {}
        for i in ids:
            r = self.read_session(
                "MATCH (p:Paper {id: $i}) OPTIONAL MATCH (p)-[:CITES]->(o:Paper) WITH p, collect(o.id) AS outs OPTIONAL MATCH (n:Paper)-[:CITES]->(p) "
                "RETURN p.title, p.year, p.court, p.cites, p.views, p.valid, outs, collect(n.id) AS ins, p.embedding IS NOT NULL",
                i=i,
            )
            r = r[0] if r else None
            out[str(i)] = {
                "rec": r[:6] if r else None,
                "out": sorted(r[6]) if r else [],
                "in": sorted(r[7]) if r else [],
                "vec": bool(r and r[8]),
            }
        return out

    def totals(self):
        r = self.read_session(
            "MATCH (p:Paper) RETURN count(p), coalesce(sum(p.views), 0), coalesce(sum(p.valid), 0), count(p.embedding)"
        )[0]
        e = self.read_session("MATCH (:Paper)-[r:CITES]->(:Paper) RETURN count(r)")[0][0]
        return {
            "records": int(r[0]),
            "edges": int(e),
            "vectors": int(r[3]),
            "views_sum": int(r[1]),
            "valid_sum": int(r[2]),
        }

    def counts(self):
        t = self.totals()
        return {"records": t["records"], "edges": t["edges"], "vectors": t["vectors"]}

    def state_digests(self):
        out = {}
        for m, q in (
            ("records", "MATCH (p:Paper) RETURN p.id, p.title, p.year, p.court, p.cites, p.views, p.valid"),
            ("edges", "MATCH (a:Paper)-[:CITES]->(b:Paper) RETURN a.id, b.id"),
            ("vectors", "MATCH (p:Paper) WHERE p.embedding IS NOT NULL RETURN p.id"),
        ):
            d = data.Digest()
            for r in self.read_session(q):
                d.add(r[0] if m == "vectors" else r)
            out[m] = d.to_json()
        return out

    def trial_atomicity(self, n, id0, dim):
        """CM10. Each trial is one transaction that writes the record (with its vector, one write) and then a second write the engine rejects (the same key again, the unique
        constraint); the failure rolls the transaction back and the state is read after. A control commits one whole write, so that a zero is not an engine that wrote nothing."""
        self.dim = dim
        torn = 0
        for t_ in range(n):
            i = id0 + t_

            def body(tx, i=i):
                self._insert(tx, i, ["trial", 2000, "scotus", 0, 0, 1], [0.0] * dim)
                self._insert(tx, i, ["trial", 2000, "scotus", 0, 0, 1], [0.0] * dim)

            try:
                self._txn(body)
                raise RuntimeError(
                    "the second write of the trial was accepted: the engine does not reject a duplicate key"
                )
            except RuntimeError:
                raise
            except Exception:  # noqa: BLE001
                pass
            torn += 1 if self.state_of([i])[str(i)]["rec"] is not None else 0
        c = id0 + n
        self._txn(lambda tx: self._insert(tx, c, ["control", 2000, "scotus", 0, 0, 1], [0.0] * dim))
        st = self.state_of([c])[str(c)]
        if st["rec"] is None or not st["vec"]:
            raise RuntimeError("the control write of the atomicity trial is not visible: the trial proves nothing")
        return torn


class CmNeo4j(CmBoltMixin, gb.GraphNeo4j):
    """Neo4j 2026.10.2 community, served. Vector step: the documented procedure `db.index.vector.queryNodes(index, k, vector)` over a vector index `CREATE VECTOR INDEX ... OPTIONS
    {indexConfig: {`vector.dimensions`, `vector.similarity_function`: 'cosine', `vector.quantization.type`: 'NONE'}}` (the quantization named, never the default of the release),
    awaited and read back. CM02 sorts by `vector.similarity.cosine`. The class: no relaxed setting is documented, the commit syncs: `stricter than the class` on every row, the
    one cell (design 6.6); `SHOW SETTINGS` is read back onto the row. Writes in an explicit transaction; the procedure runs inside it in CM07 (tested in the smoke job)."""

    TOP = "CALL db.index.vector.queryNodes('paper_emb', 10, $q) YIELD node, score"
    RANK = "score DESC"
    BULK_PATH = (
        "`UNWIND $rows` batches of 1,000 over Bolt (the engine's client bulk path) after the unique constraint on `id` and the index on `year`; the vector index is created after "
        "the load and awaited (`db.awaitIndexes`)"
    )
    INDEXES = [
        "Paper: unique constraint on id (with its index), range index on year (the CM02 filter and the CM04 filter)",
        "CITES: the engine's own relationship chains (out and in)",
        "Paper.embedding: vector index (HNSW), cosine, fp32 (`vector.quantization.type` NONE), the engine's defaults for the graph parameters, built after the load",
    ]

    def schema_ddl(self):
        return [
            "CREATE CONSTRAINT paper_id IF NOT EXISTS FOR (p:Paper) REQUIRE p.id IS UNIQUE",
            "CREATE INDEX paper_year IF NOT EXISTS FOR (p:Paper) ON (p.year)",
        ]

    def make_vector_index(self, s, n):
        s.run(
            f"CREATE VECTOR INDEX {self.VEC_INDEX} IF NOT EXISTS FOR (p:Paper) ON (p.embedding) OPTIONS {{indexConfig: {{`vector.dimensions`: {self.dim}, "
            "`vector.similarity_function`: 'cosine', `vector.quantization.type`: 'NONE'}}"
        ).consume()
        s.run("CALL db.awaitIndexes(36000)").consume()
        cfg = s.run(
            f"SHOW VECTOR INDEXES YIELD name, options WHERE name = '{self.VEC_INDEX}' RETURN options.indexConfig AS c"
        ).single()["c"]
        if (
            cfg.get("vector.quantization.type") != "NONE"
            or str(cfg.get("vector.similarity_function")).lower() != "cosine"
        ):
            raise RuntimeError(f"neo4j vector index read back {cfg}, not cosine with quantization NONE")
        self.index_config = {k: v for k, v in cfg.items()}

    def cosine(self):
        return "vector.similarity.cosine(p.embedding, $q)"

    def settings(self):
        out = super().settings()
        try:
            with self.driver.session() as s:
                out["sync_related"] = {
                    r["name"]: r["value"]
                    for r in s.run(
                        "SHOW SETTINGS YIELD name, value WHERE name CONTAINS 'tx_log' OR name CONTAINS 'checkpoint' OR name CONTAINS 'sync'"
                    )
                }
        except Exception as e:  # noqa: BLE001
            out["sync_related"] = f"not read: {type(e).__name__}: {e}"[:200]
        return out


class CmMemgraph(CmBoltMixin, gb.GraphMemgraph):
    """Memgraph 3.14.0, served, IN_MEMORY_TRANSACTIONAL. Vector step: the documented vector index `CREATE VECTOR INDEX name ON :Paper(embedding) WITH CONFIG {"dimension", "capacity",
    "metric": "cos"}` (fp32; the index takes no graph parameters, so they stay at the engine's defaults) searched with `CALL vector_search.search(index, k, vector)`; the capacity is the
    node count plus 1,024 for the inserts of CM08. CM02 sorts by `vector_search.cosine_similarity`. CM04 runs as one statement, CM07 runs the procedure inside the transaction (both
    tested in the smoke job). The class `bounded`: the WAL on and `--storage-wal-file-flush-every-n-tx=100000` set explicitly and read back from `SHOW CONFIG` (design 6.6); the check
    cell at `strict`: the flush every transaction (`1`)."""

    TOP = "CALL vector_search.search('paper_emb', 10, $q) YIELD node, distance"
    RANK = "distance ASC"
    CLASS_SETTINGS = {
        bc.BOUNDED: {"storage_wal_enabled": "true", "storage_wal_file_flush_every_n_tx": "100000"},
        bc.STRICT: {"storage_wal_enabled": "true", "storage_wal_file_flush_every_n_tx": "1"},
    }
    BULK_PATH = (
        "`UNWIND $rows` batches of 1,000 over Bolt (the engine's client bulk path) after the unique constraint on `id` and the indexes on `id` and `year`; the vector index is "
        "created after the load"
    )
    INDEXES = [
        "Paper: unique constraint on id and an index on id, an index on year (the CM02 filter and the CM04 filter)",
        "CITES: the engine's own edge lists (out and in)",
        "Paper.embedding: vector index (HNSW), cosine, fp32, the engine's defaults for the graph parameters, built after the load",
    ]

    def server_flags(self):
        flags = super().server_flags()
        return flags + [
            f"--storage-wal-file-flush-every-n-tx={self.CLASS_SETTINGS[self.durability]['storage_wal_file_flush_every_n_tx']}"
        ]

    FORMS = {"CM09": ["cm09", "cm09_remove_vector_first", "cm09_edges_then_node"]}

    def cm09(self, b):
        try:
            return super().cm09(b)
        except Exception as e:  # noqa: BLE001
            print(f"memgraph CM09 probe: the plain DETACH DELETE failed: {type(e).__name__}: {e}"[:500], flush=True)
            raise

    def cm09_remove_vector_first(self, b):
        """A rewrite, named: the property of the vector index is removed before the node is deleted, in the same transaction (the plain `DETACH DELETE` of the pinned version fails
        on a node that is in the vector index: `Trying to get properties from a deleted object`)."""

        def body(tx):
            tx.run("MATCH (p:Paper {id: $id}) REMOVE p.embedding", id=b["id"]).consume()
            tx.run("MATCH (p:Paper {id: $id}) DETACH DELETE p", id=b["id"]).consume()

        self._txn(body)
        print("memgraph CM09 probe: remove the vector property first, then DETACH DELETE: accepted", flush=True)
        return {}

    def cm09_edges_then_node(self, b):
        """A rewrite, named: the relationships are deleted first, then the node, in the same transaction."""

        def body(tx):
            tx.run("MATCH (:Paper {id: $id})-[r:CITES]-(:Paper) DELETE r", id=b["id"]).consume()
            tx.run("MATCH (p:Paper {id: $id}) DELETE p", id=b["id"]).consume()

        self._txn(body)
        print("memgraph CM09 probe: delete the relationships, then the node: accepted", flush=True)
        return {}

    def schema_ddl(self):
        return [
            "CREATE INDEX ON :Paper(id)",
            "CREATE CONSTRAINT ON (p:Paper) ASSERT p.id IS UNIQUE",
            "CREATE INDEX ON :Paper(year)",
        ]

    def make_vector_index(self, s, n):
        s.run(
            f'CREATE VECTOR INDEX {self.VEC_INDEX} ON :Paper(embedding) WITH CONFIG {{"dimension": {self.dim}, "capacity": {n + 1024}, "metric": "cos"}}'
        ).consume()
        info = [dict(r) for r in s.run("SHOW VECTOR INDEX INFO")]
        mine = next((r for r in info if r.get("index_name") == self.VEC_INDEX), {})
        if int(mine.get("size") or 0) != n:
            raise RuntimeError(
                f"memgraph: the vector index holds {mine.get('size')} of {n} nodes after its build: {mine}"
            )
        self.index_config = mine

    def cosine(self):
        return "vector_search.cosine_similarity(p.embedding, $q)"


# ---------------------------------------------------------------- the roster's other engines


class StubEngine(tl.Engine):
    """An engine of the design's roster whose class is not written yet. Every cell ends `not run` with this reason (a result, not a missing row)."""

    STUB = True
    reason = "the engine class is a stub: not implemented in this harness"
    FORMS, CANNOT, MODELS = {}, {}, {}
    DESIGN_ROW = None
    KIND = {**READ_KIND, **TXN_KIND}

    def load(self, data_dir, store):
        raise NotImplementedError(self.reason)

    open = load


def _stub(name, klass, design_row):
    return type("Stub_" + name, (StubEngine,), {"name": name, "klass": klass, "DESIGN_ROW": design_row})


import cross_model_ladybug as cm_ladybug  # noqa: E402
import cross_model_composed as cm_composed  # noqa: E402

ENGINES = {
    c.name: c
    for c in (
        CmSQLite,
        CmDuckDB,
        CmPostgres,
        CmArango,
        CmSurreal,
        CmSurrealEmbedded,
        CmArcadeEmbedded,
        CmArcadeServer,
        CmNeo4j,
        CmMemgraph,
        *cm_ladybug.CLASSES,
        *cm_composed.CLASSES,
    )
}
STUBS = {n: _stub(n, k, None) for n, k in (("mongodb", "served"),)}

# the engine classes in their own files (they take their base classes from this module, so they are imported here, after it exists)
import cross_model_engine_mongodb  # noqa: E402,F401
