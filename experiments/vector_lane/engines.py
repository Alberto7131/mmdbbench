"""One loader, index build and search per engine (PREREG-vector-lane.md sections 3 and 4).

An engine builds its index with its documented defaults. The only parameter the harness sets beyond what the engine requires
(dimensions, metric) is resource fitting, the same rule for every engine (memory settings from the cell's cap, threads from the slot).
The one tuning knob family is the search breadth: `breadth_kind` names the engine's own parameter, or is None for an exact scan.

Durability (design 3.0 and 6.6, #354): every engine is opened in a class, `bounded` by default (no sync on the commit path, a background flush) or `strict` (a sync at
every commit, for the check cell of a write cell that this cut does not have yet). The setting of the class is set explicitly where the engine is started or opened,
READ BACK from the running engine in `durability_readback()`, compared with what the class asks (`verify_durability()`: a mismatch is an error row, never a silent
default), and stamped on the row by `row_fields()` with the loss window of 6.6 and the flag (`stricter` for DuckDB, which has no setting that loosens the commit). The load is the
engine's bulk path and takes no class of its own: it runs in the setting the engine was opened in.
"""

import math
import glob
import hashlib
import os
import subprocess
import sys
import time
import uuid

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
if os.path.dirname(HERE) not in sys.path:
    sys.path.insert(0, os.path.dirname(HERE))
import bench_common  # noqa: E402
from hostjob import JOB_LABEL  # noqa: E402  the label of a host job's containers (humem-ops#971)
import bounded_class as bc  # noqa: E402
from . import containers  # noqa: E402
from .schedule import RUN_CAP_S  # noqa: E402

PG_IMAGE = "pgvector/pgvector@sha256:4bdc16048580b56345bca441bffe8d9b45dd2f5d76963808c853df1661df6e00"  # 0.8.7-pg18
DUCKDB_VERSION = "2.0.1"
REDIS_IMAGE = "redis@sha256:29f0fcb48d8fe958e80767ca3f92d30aae798f940f257764620be3eec1b2fce5"  # 8.12.0
MONGO_SEARCH_IMAGE = (
    "dbbench:mongo-search"  # built from Dockerfile.mongosearch, which pins mongod 9.0.8 and mongot 1.79.1 by digest
)
ARANGO_IMAGE = "arangodb@sha256:b3a7b110e12770ea9558e125b34d672703daf2473bdad5447f026364cb338899"  # 3.12.14
QDRANT_IMAGE = "qdrant/qdrant@sha256:c5e32ee251293d2e1f4dd34890ad75eeee5a4f3821a121d6d8b7e4323448b386"  # v1.20.2
CHUNK = 10_000


class NotInstalled(Exception):
    pass


class CannotExpress(Exception):
    pass


class Config:
    def __init__(
        self,
        dim,
        metric,
        n_cpus,
        mem_gib=24,
        cpuset=None,
        workdir=bench_common.workdir_path("vector_lane"),
        heap="16g",
        run_id=None,
        durability=bc.DEFAULT_CLASS,
        path=None,
        mem_limit_mb=None,
    ):
        self.mem_limit_mb = mem_limit_mb  # the hard memory limit of a served engine's container when the queue gives one (never above the cap); the engine's memory settings follow mem_gib
        self.durability = bc.check_class(durability)
        self.path = path  # the file or directory of an in-process engine's store; None: a fresh name under `workdir` (a monolithic run)
        self.dim, self.metric, self.n_cpus, self.mem_gib = dim, metric, n_cpus, mem_gib
        self.cpuset, self.workdir, self.heap = cpuset, workdir, heap
        self.run_id = run_id or uuid.uuid4().hex[:8]

    def container_memory(self):
        """The `docker run --memory` of a served engine: the queue's limit for this run (the learned peak times 1.2 plus the margin, or the cap plus the margin
        in the calibration block) but never above the cell's cap; without one, the cap. The user systemd scope of the run does not contain dockerd's containers,
        so this is what makes the per-run limit real for them."""
        cap = int(self.mem_gib * 1024)
        return f"{min(self.mem_limit_mb, cap)}m" if self.mem_limit_mb else f"{self.mem_gib}g"


class Engine:
    arm = "?"
    metrics = frozenset()
    breadth_kind = None
    breadth_note = ""
    engine_backend = None
    container_image = None
    CANNOT = {}  # metric -> the reason this engine's documented interface cannot express it, where the default sentence is not enough
    DESIGN_ROW = None  # the key of this engine's row in design 6.6 (`bounded_class.ROWS`); None: no row there
    COPY_KIND = None  # how a built store is copied for a measure run (store.py): "file", "directory", or None = it cannot be (the cell stays one claim)
    COPY_NOTE = "no copy of the built state is defined for this engine: its cells build and measure in one claim"

    def __init__(self, cfg):
        self.cfg = cfg
        self.durability = getattr(cfg, "durability", bc.DEFAULT_CLASS)
        self.version = "unknown"
        self.ingest_s = None
        self.index_s = None
        self.extra = {}

    @classmethod
    def check_metric(cls, metric):
        if metric not in cls.metrics:
            raise CannotExpress(
                cls.CANNOT.get(metric) or f"{cls.arm} offers no {metric} distance in its documented interface"
            )

    def open(self, existing=False):
        """Start the engine on a new store (`existing` False: the data is loaded next) or on a built store that is already at `cfg.path` (`existing` True: nothing is loaded)."""
        raise NotImplementedError

    def row_count(self):
        """The number of vectors the open store holds, read back from the engine (a measure run checks it against the build's record)."""
        raise NotImplementedError

    def load(self, base):
        raise NotImplementedError

    def build_index(self):
        raise NotImplementedError

    def set_breadth(self, value):
        pass

    def search(self, q, k):
        raise NotImplementedError

    def close(self):
        pass

    def durability_readback(self):
        """The setting of the class as the RUNNING engine reports it. Overridden by an engine that has a setting or a read-back command (design 6.6)."""
        raise NotImplementedError

    def expected_readback(self):
        """The keys of `durability_readback()` that the class pins, and their values."""
        return {}

    def verify_durability(self):
        got, want = self.durability_readback(), self.expected_readback()
        bad = {k: (got.get(k), v) for k, v in want.items() if str(got.get(k)) != str(v)}
        if bad:
            raise RuntimeError(
                f"{self.arm}: the setting read back from the running engine is not the class {self.durability}: {bad} (read back, asked)"
            )
        return got

    def durability_fields(self):
        """What the row says about its class: the setting asked (words of 6.6), the setting read back, the loss window of 6.6 and the flag."""
        try:
            back = self.durability_readback()
        except Exception as e:  # noqa: BLE001  not open, or an engine with no read-back: the row says so
            back = {"error": f"{type(e).__name__}: {e}"[:200]}
        out = bc.row_fields(self.DESIGN_ROW, self.durability, back) if self.DESIGN_ROW else bc.not_in_design(self.arm)
        out["durability_readback"] = back
        out["durability_class_engine"] = self.durability
        out["durability_flag"] = bc.flag_of(self.DESIGN_ROW)
        return out

    def row_fields(self):
        return {
            "engine_version": self.version,
            "engine_backend": self.engine_backend,
            "container_image": self.container_image,
            **self.durability_fields(),
            **self.extra,
        }


def chunks(base, size=CHUNK):
    for s in range(0, len(base), size):
        yield s, np.asarray(base[s : s + size], dtype=np.float32)


class ArcadeDB(Engine):
    """ArcadeDB embedded, JVector index through `CREATE INDEX ... LSM_VECTOR`, index defaults (no maxConnections or beamWidth set)."""

    metrics = frozenset({"ip", "l2", "cosine"})
    breadth_kind = "efSearch"
    SIMILARITY = {"ip": "DOT_PRODUCT", "l2": "EUCLIDEAN", "cosine": "COSINE"}
    want_backend = None
    DESIGN_ROW = "arcadedb"
    TX_WAL_FLUSH = {
        bc.BOUNDED: 0,
        bc.STRICT: 1,
    }  # design 6.6: `txWalFlush=0` is bounded (no flush at commit), `1` is strict (a data-only sync at every commit)
    COPY_KIND = "directory"
    COPY_NOTE = "the database directory, copied whole after a clean close"

    def open(self, existing=False):
        sys.path.insert(0, os.path.dirname(HERE))
        import _arcadedb_import

        self._imp = _arcadedb_import
        self._a = _arcadedb_import.load()
        have = _arcadedb_import.backend()
        if self.want_backend and have != self.want_backend:
            raise NotInstalled(f"{self.arm} needs the {self.want_backend} build, this environment loaded {have}")
        self.engine_backend = have
        self.version = _arcadedb_import.dist_version()
        path = self.cfg.path or os.path.join(self.cfg.workdir, f"arcade-{self.cfg.run_id}")
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.path = path
        # txWalFlush is a system property read when the engine starts: set explicitly as a JVM argument (the native build turns the same argument into an isolate
        # argument of ARCADEDB_NATIVE_ISOLATE_ARGS, `_arcadedb_import`), never left at the engine's default, and read back below after the database exists
        opener = self._a.open_database if existing else self._a.create_database
        self.db = opener(
            path,
            jvm_kwargs={
                "heap_size": self.cfg.heap,
                "jvm_args": f"-Darcadedb.txWalFlush={self.TX_WAL_FLUSH[self.durability]}",
            },
        )
        self.verify_durability()

    def row_count(self):
        return int(self.db.query("sql", "SELECT count(*) AS n FROM Article").first().to_dict()["n"])

    def durability_readback(self):
        import bench_common

        v = bench_common.engine_database_settings(self.db).get("arcadedb.txWalFlush")
        return {
            "txWalFlush": None if v is None else int(v),
            "via": "SELECT settings FROM schema:database, read after the database was created with the flag set at process start",
        }

    def expected_readback(self):
        return {"txWalFlush": self.TX_WAL_FLUSH[self.durability]}

    def load(self, base):
        db = self.db
        db.command("sql", "CREATE VERTEX TYPE Article")
        db.command("sql", "CREATE PROPERTY Article.vid INTEGER")
        db.command("sql", "CREATE PROPERTY Article.embedding ARRAY_OF_FLOATS")
        conv = getattr(self._a, "to_java_float_array", None)
        t0 = time.perf_counter()
        with db.graph_batch(batch_size=CHUNK, commit_every=CHUNK, use_wal=True) as gb:
            for s, block in chunks(base):
                gb.create_vertices(
                    "Article",
                    [
                        {"vid": s + j, "embedding": conv(block[j]) if conv else block[j].tolist()}
                        for j in range(len(block))
                    ],
                )
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        t0 = time.perf_counter()
        self.db.command(
            "sql",
            f'CREATE INDEX ON Article (embedding) LSM_VECTOR METADATA {{ "dimensions": {self.cfg.dim}, "similarity": "{self.SIMILARITY[self.cfg.metric]}" }}',
        )
        self.index_s = time.perf_counter() - t0

    def set_breadth(self, value):
        self.ef = int(value)

    def search(self, q, k):
        conv = getattr(self._a, "to_java_float_array", None)
        rows = self.db.query(
            "sql",
            "SELECT vid FROM (SELECT expand(vectorNeighbors(?, ?, ?, ?))) ORDER BY distance",
            "Article[embedding]",
            conv(q) if conv else q.tolist(),
            k,
            self.ef,
        ).to_list()
        return [int(r["vid"]) for r in rows]

    def row_fields(self):
        out = super().row_fields()
        if self.engine_backend == "jvm":
            sys.path.insert(0, os.path.dirname(HERE))
            import bench_common

            out.update(bench_common.jvm_fields())
        out["heap"] = self.cfg.heap
        return out

    def close(self):
        self.db.close()


class ArcadeNative(ArcadeDB):
    arm = "arcadedb_native"
    want_backend = "native"


class ArcadeJvm(ArcadeDB):
    arm = "arcadedb_jvm"
    want_backend = "jvm"


class DuckVSS(Engine):
    arm = "duckdb_vss"
    metrics = frozenset({"ip", "l2", "cosine"})
    breadth_kind = "hnsw_ef_search"
    OPS = {
        "ip": ("ip", "array_negative_inner_product"),
        "l2": ("l2sq", "array_distance"),
        "cosine": ("cosine", "array_cosine_distance"),
    }
    DESIGN_ROW = "duckdb"  # flagged `stricter` by design 6.6: no setting that loosens the commit, a sync at every commit; one cell, at its only setting
    COPY_KIND = "file"
    COPY_NOTE = "the database file with its persisted HNSW index, copied after a clean close (a checkpoint)"

    def durability_readback(self):
        rows = self.cx.execute(
            "SELECT name, value FROM duckdb_settings() WHERE name ILIKE '%wal%' OR name ILIKE '%sync%' OR name ILIKE '%checkpoint%' ORDER BY name"
        ).fetchall()
        return {"fsync": "at commit, not configurable", "duckdb_settings": {n: v for n, v in rows}}

    def open(self, existing=False):
        import duckdb

        if duckdb.__version__ != DUCKDB_VERSION:
            raise NotInstalled(f"duckdb {duckdb.__version__} loaded, {DUCKDB_VERSION} is pinned")
        self.version = f"duckdb {duckdb.__version__} + vss"
        os.makedirs(self.cfg.workdir, exist_ok=True)
        self.path = self.cfg.path or os.path.join(self.cfg.workdir, f"duck-{self.cfg.run_id}.db")
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self.cx = duckdb.connect(self.path)
        self.cx.execute(f"SET threads={self.cfg.n_cpus}")
        self.cx.execute(f"SET memory_limit='{int(self.cfg.mem_gib * 0.8)}GB'")
        self.cx.execute("INSTALL vss; LOAD vss;")
        self.cx.execute("SET hnsw_enable_experimental_persistence=true;")
        self.verify_durability()

    def row_count(self):
        return int(self.cx.execute("SELECT count(*) FROM t").fetchone()[0])

    def load(self, base):
        import pyarrow as pa

        d = self.cfg.dim
        self.cx.execute(f"CREATE TABLE t (id BIGINT, vec FLOAT[{d}])")
        t0 = time.perf_counter()
        for s, block in chunks(base):
            flat = pa.array(block.reshape(-1), type=pa.float32())
            src = pa.table(
                {
                    "id": pa.array(range(s, s + len(block)), type=pa.int64()),
                    "vec": pa.FixedSizeListArray.from_arrays(flat, d),
                }
            )
            self.cx.register("src", src)
            self.cx.execute(f"INSERT INTO t SELECT id, vec::FLOAT[{d}] FROM src")
            self.cx.unregister("src")
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        t0 = time.perf_counter()
        self.cx.execute(f"CREATE INDEX hn ON t USING HNSW (vec) WITH (metric = '{self.OPS[self.cfg.metric][0]}')")
        self.index_s = time.perf_counter() - t0

    def set_breadth(self, value):
        self.cx.execute(f"SET hnsw_ef_search = {int(value)}")

    def search(self, q, k):
        fn = self.OPS[self.cfg.metric][1]
        rows = self.cx.execute(
            f"SELECT id FROM t ORDER BY {fn}(vec, ?::FLOAT[{self.cfg.dim}]) LIMIT {int(k)}", [q.tolist()]
        ).fetchall()
        return [int(r[0]) for r in rows]

    def close(self):
        self.cx.close()


class SqliteVec(Engine):
    """SQLite with sqlite-vec (`vec0`): an exact scan, so no breadth. It offers L2 and cosine only."""

    arm = "sqlite_vec"
    metrics = frozenset({"l2", "cosine"})
    breadth_kind = None
    breadth_note = "exact scan: there is no search breadth and recall is read as measured"
    DESIGN_ROW = "sqlite"
    SYNCHRONOUS = {
        bc.BOUNDED: "NORMAL",
        bc.STRICT: "FULL",
    }  # design 6.6: WAL with `synchronous=NORMAL` is bounded, `synchronous=FULL` is strict
    NAMES = {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}
    COPY_KIND = "file"
    COPY_NOTE = "the database file, copied after a clean close (the WAL is checkpointed and removed)"

    def durability_readback(self):
        return {
            "journal_mode": self.cx.execute("PRAGMA journal_mode").fetchone()[0].upper(),
            "synchronous": self.NAMES[self.cx.execute("PRAGMA synchronous").fetchone()[0]],
        }

    def expected_readback(self):
        return {"journal_mode": "WAL", "synchronous": self.SYNCHRONOUS[self.durability]}

    def open(self, existing=False):
        import sqlite3
        import sqlite_vec
        from importlib.metadata import version

        self.version = f"sqlite-vec {version('sqlite-vec')} on SQLite {sqlite3.sqlite_version}"
        os.makedirs(self.cfg.workdir, exist_ok=True)
        self.path = self.cfg.path or os.path.join(self.cfg.workdir, f"sqlitevec-{self.cfg.run_id}.db")
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self.cx = sqlite3.connect(self.path)
        self.cx.enable_load_extension(True)
        sqlite_vec.load(self.cx)
        self.cx.enable_load_extension(False)
        self.cx.execute("PRAGMA journal_mode=WAL")
        self.cx.execute(f"PRAGMA synchronous={self.SYNCHRONOUS[self.durability]}")  # the class, set explicitly
        self.verify_durability()

    def row_count(self):
        return int(self.cx.execute("SELECT count(*) FROM v").fetchone()[0])

    def load(self, base):
        opt = " distance_metric=cosine" if self.cfg.metric == "cosine" else ""
        self.cx.execute(f"CREATE VIRTUAL TABLE v USING vec0(embedding float[{self.cfg.dim}]{opt})")
        t0 = time.perf_counter()
        for s, block in chunks(base):
            self.cx.executemany(
                "INSERT INTO v (rowid, embedding) VALUES (?, ?)",
                [(s + j, block[j].tobytes()) for j in range(len(block))],
            )
            self.cx.commit()
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        self.index_s = 0.0  # vec0 has no separate index build

    def search(self, q, k):
        rows = self.cx.execute(
            "SELECT rowid FROM v WHERE embedding MATCH ? AND k = ? ORDER BY distance", (q.tobytes(), k)
        ).fetchall()
        return [int(r[0]) for r in rows]

    def close(self):
        """Checkpoint the WAL into the database file and refuse to go on unless it all landed: a clean `close()` can return when the final checkpoint failed, and a
        store copied as the database file alone would then miss rows. The checkpoint runs after the last timed query, so no measured quantity includes it."""
        try:
            busy, log, done = self.cx.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        finally:
            self.cx.close()  # closed even when the checkpoint raises; its exception still refuses the store
        wal = f"{self.path}-wal"
        if busy != 0 or log != done or (os.path.exists(wal) and os.path.getsize(wal) > 0):
            raise RuntimeError(
                f"{self.arm}: the WAL checkpoint of {self.path} did not complete (busy={busy}, log frames={log}, checkpointed={done}, "
                f"-wal bytes={os.path.getsize(wal) if os.path.exists(wal) else 0}): the database file alone is not the store"
            )


class SqliteVec1(SqliteVec):
    """SQLite with its own `vec1` extension, flat index: an exact scan, so no breadth. It offers L2 and cosine only (dot product is on the extension's list of future work).

    `vec1` is compiled from the pinned SQLite source release and loaded into `apsw`, pinned to the SQLite library of the same release (vec1_ext.py). The index is the
    documented `flat` mode (`rebuild` with `{index:"flat", distance:...}`, the one command that also sets the metric); the approximate IVF mode is not registered
    (PREREG section 15): its documented training defaults are no buckets and no codes, and a useful model needs parameters that the extension has no default for.
    """

    arm = "sqlite_vec1"
    CANNOT = {
        "ip": "vec1 offers L2 and cosine distance only; dot product is on the list of future work in its documentation"
    }
    DISTANCE = {"l2": "l2", "cosine": "cos"}  # the `distance` of the rebuild command

    def open(self, existing=False):
        import apsw
        from . import vec1_ext

        if apsw.sqlite_lib_version() != vec1_ext.SQLITE_VERSION:
            raise RuntimeError(
                f"vec1 is pinned to SQLite {vec1_ext.SQLITE_VERSION} and apsw runs {apsw.sqlite_lib_version()}: vec1 must run in the library of its own release"
            )
        os.makedirs(self.cfg.workdir, exist_ok=True)
        so = vec1_ext.ensure(self.cfg.workdir)
        self.path = self.cfg.path or os.path.join(self.cfg.workdir, f"sqlitevec1-{self.cfg.run_id}.db")
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        self.cx = apsw.Connection(self.path)
        self.cx.enable_load_extension(True)
        self.cx.load_extension(so)
        self.cx.enable_load_extension(False)
        info = self.cx.execute("SELECT vec1_info()").fetchone()[0]
        self.version = (
            f"vec1 {info} (ext/vec1/vec1.c of SQLite source release {vec1_ext.RELEASE}, SHA-256 {vec1_ext.VEC1_SHA256[:12]}, "
            f"cc {' '.join(vec1_ext.flags())}) on SQLite {apsw.sqlite_lib_version()} (apsw {apsw.apswversion()})"
        )
        self.cx.execute("PRAGMA journal_mode=WAL")
        self.cx.execute(f"PRAGMA synchronous={self.SYNCHRONOUS[self.durability]}")  # the class, set explicitly
        self.verify_durability()

    def load(self, base):
        self.cx.execute(
            "CREATE VIRTUAL TABLE v USING vec1(vector)"
        )  # no index yet: the default mode, one vector per row
        t0 = time.perf_counter()
        for s, block in chunks(base):
            with self.cx:  # one transaction per chunk
                self.cx.executemany(
                    "INSERT INTO v (rowid, vector) VALUES (?, ?)",
                    [(s + j, block[j].tobytes()) for j in range(len(block))],
                )
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        t0 = time.perf_counter()
        arg = '{index: "flat", distance: "%s"}' % self.DISTANCE[self.cfg.metric]
        self.cx.execute("INSERT INTO v(cmd, arg) VALUES('rebuild', ?)", (arg,))
        self.index_s = time.perf_counter() - t0

    def search(self, q, k):
        rows = self.cx.execute(
            "SELECT rowid FROM v(?, ?)", (q.tobytes(), int(k))
        ).fetchall()  # an integer second argument is K
        return [int(r[0]) for r in rows]


class PgVector(Engine):
    """PostgreSQL 18 with pgvector 0.8.7 in a container pinned by digest; HNSW at the extension's defaults."""

    arm = "pgvector"
    metrics = frozenset({"ip", "l2", "cosine"})
    breadth_kind = "hnsw.ef_search"
    container_image = PG_IMAGE
    OPS = {"ip": ("vector_ip_ops", "<#>"), "l2": ("vector_l2_ops", "<->"), "cosine": ("vector_cosine_ops", "<=>")}
    DESIGN_ROW = "postgresql"
    SYNC_COMMIT = {
        bc.BOUNDED: "off",
        bc.STRICT: "on",
    }  # design 6.6: `synchronous_commit=off` with `fsync=on` is bounded, `on` is strict
    COPY_NOTE = (
        "served: the copy would be a snapshot of the container's data volume (a `pg_dump` restore rebuilds the HNSW index, so it would be a second build); "
        "not built yet, so its cells build and measure in one claim"
    )

    def durability_readback(self):
        with (
            self.cx.cursor() as c
        ):  # SELECT current_setting('synchronous_commit'), current_setting('wal_writer_delay') (design 6.6), and fsync
            c.execute(
                "SELECT current_setting('synchronous_commit'), current_setting('fsync'), current_setting('wal_writer_delay')"
            )
            sc, fs, wd = c.fetchone()
        return {"synchronous_commit": sc, "fsync": fs, "wal_writer_delay": wd}

    def expected_readback(self):
        return {"synchronous_commit": self.SYNC_COMMIT[self.durability], "fsync": "on"}

    def docker_args(self):
        gib = self.cfg.mem_gib
        # /dev/shm of a container is 64 MB by default, and the parallel HNSW build of pgvector asks the server for a shared memory segment of
        # maintenance_work_mem (12 GiB at the 24 GiB cap): "DiskFull: could not resize shared memory segment". The segment lives in the container's
        # memory cap, so /dev/shm gets maintenance_work_mem plus 1 GiB. Resource fitting of the documented memory setting, not a tuning knob.
        a = [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            f"vector_lane-{self.cfg.run_id}",
            "--memory",
            self.cfg.container_memory(),
            "--shm-size",
            f"{gib // 2 + 1}g",
            "-e",
            "POSTGRES_PASSWORD=vector_lane",
            "-p",
            "127.0.0.1::5432",
        ]
        if self.cfg.cpuset:
            a += ["--cpuset-cpus", self.cfg.cpuset]
        a += containers.owner_labels()  # the label of this harness and the owner process: the sweep removes what an owner that is gone left (containers.py)
        a += JOB_LABEL  # the host's job runner finds a job's containers by this label (hostjob.py)
        a += [
            PG_IMAGE,
            "postgres",
            "-c",
            f"shared_buffers={gib // 4}GB",
            "-c",
            f"maintenance_work_mem={gib // 2}GB",
            "-c",
            f"effective_cache_size={gib * 3 // 4}GB",
            "-c",
            f"max_parallel_maintenance_workers={max(self.cfg.n_cpus - 1, 0)}",
            "-c",
            f"max_parallel_workers={self.cfg.n_cpus}",
            "-c",
            "max_wal_size=8GB",
            "-c",
            f"synchronous_commit={self.SYNC_COMMIT[self.durability]}",
            "-c",
            "fsync=on",
        ]  # the class, set explicitly (not left at the image default)
        return a

    def open(self, existing=False):
        if existing:
            raise NotInstalled("pgvector has no store copy yet (see COPY_NOTE)")
        import psycopg

        self.name = f"vector_lane-{self.cfg.run_id}"
        subprocess.run(self.docker_args(), check=True, capture_output=True, text=True)
        port = (
            subprocess.run(["docker", "port", self.name, "5432/tcp"], check=True, capture_output=True, text=True)
            .stdout.split(":")[-1]
            .strip()
        )
        end = time.time() + 120
        while True:
            try:
                self.cx = psycopg.connect(
                    f"host=127.0.0.1 port={port} dbname=postgres user=postgres password=vector_lane", autocommit=True
                )
                break
            except psycopg.OperationalError:
                if time.time() > end:
                    raise
                time.sleep(1.0)
        from pgvector.psycopg import register_vector

        with self.cx.cursor() as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS vector")
            c.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
            ev = c.fetchone()[0]
            c.execute("SHOW server_version")
            pv = c.fetchone()[0]
        register_vector(self.cx)
        self.verify_durability()
        self.version = f"pgvector {ev} on PostgreSQL {pv}"
        self.extra["image_id"] = subprocess.run(
            ["docker", "inspect", "--format", "{{.Image}}", self.name], capture_output=True, text=True
        ).stdout.strip()

    def row_count(self):
        with self.cx.cursor() as c:
            c.execute("SELECT count(*) FROM t")
            return int(c.fetchone()[0])

    def load(self, base):
        with self.cx.cursor() as c:
            c.execute(f"CREATE TABLE t (id integer PRIMARY KEY, embedding vector({self.cfg.dim}))")
            t0 = time.perf_counter()
            with c.copy("COPY t (id, embedding) FROM STDIN WITH (FORMAT BINARY)") as cp:
                cp.set_types(["int4", "vector"])
                for s, block in chunks(base):
                    for j in range(len(block)):
                        cp.write_row((s + j, block[j]))
            self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        ops = self.OPS[self.cfg.metric][0]
        t0 = time.perf_counter()
        with self.cx.cursor() as c:
            c.execute(f"CREATE INDEX ON t USING hnsw (embedding {ops})")
        self.index_s = time.perf_counter() - t0

    def set_breadth(self, value):
        with self.cx.cursor() as c:
            c.execute(f"SET hnsw.ef_search = {int(value)}")

    def search(self, q, k):
        op = self.OPS[self.cfg.metric][1]
        with self.cx.cursor() as c:
            c.execute(f"SELECT id FROM t ORDER BY embedding {op} %s LIMIT %s", (q, k))
            return [int(r[0]) for r in c.fetchall()]

    def close(self):
        try:
            cx = getattr(self, "cx", None)
            if cx is not None:
                cx.close()
        finally:
            if getattr(self, "name", None):
                containers.remove(self.name)


def start_container(cfg, image, ports, args=(), command=()):
    """`docker run` for a served engine of this lane, labelled so that `containers.sweep_dead_owners` removes it when its owner is gone. Returns the container
    name and {container port: host port} (published on 127.0.0.1 only). The memory cap and the cpuset are the cell's, the one resource-fitting rule of the lane."""
    name = f"vector_lane-{cfg.run_id}"
    a = ["docker", "run", "-d", "--rm", "--name", name, "--memory", cfg.container_memory()]
    if cfg.cpuset:
        a += ["--cpuset-cpus", cfg.cpuset]
    for p in ports:
        a += ["-p", f"127.0.0.1::{p}"]
    a += containers.owner_labels()
    a += JOB_LABEL
    subprocess.run([*a, *args, image, *command], check=True, capture_output=True, text=True)
    mapped = {}
    for p in ports:
        out = subprocess.run(["docker", "port", name, f"{p}/tcp"], check=True, capture_output=True, text=True).stdout
        mapped[p] = int(out.splitlines()[0].split(":")[-1])
    return name, mapped


def wait_until(fn, what, seconds=120):
    """Call `fn` until it returns without raising; the last error is the error of the wait."""
    end = time.time() + seconds
    while True:
        try:
            return fn()
        except Exception as e:  # noqa: BLE001  the server is still starting
            if time.time() > end:
                raise RuntimeError(f"{what} not ready after {seconds} s: {type(e).__name__}: {e}") from e
            time.sleep(1.0)


class ServedEngine(Engine):
    """An engine that runs in a container started by the cell: the container is removed on close, and by the sweep when the cell is killed."""

    name = None

    def image_id(self):
        return subprocess.run(
            ["docker", "inspect", "--format", "{{.Image}}", self.name], capture_output=True, text=True
        ).stdout.strip()

    def close(self):
        try:
            self.close_client()
        finally:
            if self.name:
                containers.remove(self.name)

    def close_client(self):
        pass


class Qdrant(ServedEngine):
    """Qdrant v1.20.2 in a container pinned by digest, one collection, the HNSW index at the engine's defaults (no `m` or `ef_construct` set), over gRPC.

    gRPC is the transport the vendor recommends and the dense lane already uses (DECISIONS #169). Qdrant has no setting that loosens the commit (design 6.6, flagged
    `stricter`): the one cell runs at the only setting, every upsert waits for its acknowledgement (`wait=True`), and the WAL and flush settings are read back
    from the collection onto the row. A collection that stays under the optimizer's `indexing_threshold` is searched without an HNSW graph, so a very small
    collection answers exactly; the smoke is sized above the threshold.
    """

    arm = "qdrant"
    metrics = frozenset({"ip", "l2", "cosine"})
    breadth_kind = "hnsw_ef"
    container_image = QDRANT_IMAGE
    DESIGN_ROW = "qdrant"
    DISTANCE = {"ip": "Dot", "l2": "Euclid", "cosine": "Cosine"}
    COLLECTION = "articles"
    UPSERT = 1000

    def open(self):
        from qdrant_client import QdrantClient

        self.name, ports = start_container(self.cfg, QDRANT_IMAGE, [6333, 6334])
        self.cl = QdrantClient(host="127.0.0.1", port=ports[6333], grpc_port=ports[6334], prefer_grpc=True, timeout=600)
        wait_until(self.cl.get_collections, "qdrant")
        self.version = f"qdrant v{self.cl.info().version}"
        self.extra["image_id"] = self.image_id()
        self.extra["qdrant_transport"] = "grpc"

    def durability_readback(self):
        c = self.cl.get_collection(self.COLLECTION).config
        return {
            "upsert_wait": True,
            "wal_config": c.wal_config.model_dump() if c.wal_config else None,
            "flush_interval_sec": c.optimizer_config.flush_interval_sec,
            "via": "GET /collections/c (config.wal_config, config.optimizer_config)",
            "note": "no setting loosens the commit: the one cell runs at the only setting",
        }

    def load(self, base):
        from qdrant_client import models as qm

        self.cl.create_collection(
            self.COLLECTION,
            vectors_config=qm.VectorParams(
                size=self.cfg.dim, distance=getattr(qm.Distance, self.DISTANCE[self.cfg.metric].upper())
            ),
        )
        t0 = time.perf_counter()
        for s, block in chunks(base, self.UPSERT):
            self.cl.upsert(
                self.COLLECTION, points=qm.Batch(ids=list(range(s, s + len(block))), vectors=block.tolist()), wait=True
            )
        self.ingest_s = time.perf_counter() - t0
        self.verify_durability()

    def build_index(self):
        from qdrant_client import models as qm

        t0 = time.perf_counter()
        wait_until(
            lambda: self._green(qm), "qdrant collection status green", seconds=RUN_CAP_S
        )  # no cap below the registered run cap; a direct `cell` run that never gets ready also ends there
        self.index_s = time.perf_counter() - t0

    def _green(self, qm):
        c = self.cl.get_collection(self.COLLECTION)
        if c.status != qm.CollectionStatus.GREEN:
            raise RuntimeError(f"status {c.status}")
        return c

    def set_breadth(self, value):
        self.ef = int(value)

    def search(self, q, k):
        from qdrant_client import models as qm

        res = self.cl.query_points(
            self.COLLECTION, query=q.tolist(), limit=k, search_params=qm.SearchParams(hnsw_ef=self.ef)
        )
        return [int(p.id) for p in res.points]

    def close_client(self):
        cl = getattr(self, "cl", None)
        if cl is not None:
            cl.close()


class Redis(ServedEngine):
    """Redis 8.12.0 (the official image, with the Query Engine) in a container pinned by digest: a hash per vector, one `FT.CREATE ... VECTOR HNSW` index at the
    engine's defaults (no `M` or `EF_CONSTRUCTION` set), `FT.SEARCH` with a `KNN` clause and `EF_RUNTIME` as the search breadth.

    The index is created after the load, so that the load and the index build are two timers, the way the other engines of the lane have them: the build runs in the
    background and `FT.INFO` says when it is done. Redis keeps everything in memory, so the memory cap of the cell bounds the collection.
    Durability (design 6.6): `bounded` is `appendonly yes` with `appendfsync everysec`, `strict` is `appendfsync always`; both are passed on the command line and read
    back with `CONFIG GET`.
    """

    arm = "redis"
    metrics = frozenset({"ip", "l2", "cosine"})
    breadth_kind = "ef_runtime"
    container_image = REDIS_IMAGE
    DESIGN_ROW = "redis"
    DISTANCE = {"ip": "IP", "l2": "L2", "cosine": "COSINE"}
    APPENDFSYNC = {bc.BOUNDED: "everysec", bc.STRICT: "always"}  # design 6.6
    INDEX = "idx"
    PIPELINE = 1000

    def command(self):
        """The server's command line: the two settings of the class, set explicitly and not left at the image default."""
        return ["redis-server", "--appendonly", "yes", "--appendfsync", self.APPENDFSYNC[self.durability]]

    def expected_readback(self):
        return {"appendonly": "yes", "appendfsync": self.APPENDFSYNC[self.durability]}

    def durability_readback(self):
        got = {k: v for k, v in self.cl.config_get("appendonly").items()}
        got.update(self.cl.config_get("appendfsync"))
        got["via"] = "CONFIG GET appendonly appendfsync"
        return got

    def open(self):
        import redis

        self.name, ports = start_container(self.cfg, REDIS_IMAGE, [6379], command=self.command())
        self.cl = redis.Redis(host="127.0.0.1", port=ports[6379], decode_responses=False)
        wait_until(self.cl.ping, "redis")
        info = self.cl.info("server")
        mods = [
            {
                (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
                for k, v in m.items()
            }
            for m in self.cl.module_list()
        ]
        search = next((m for m in mods if m.get("name") in ("search", "ft")), None)
        self.version = f"redis {info['redis_version']}" + (f" + search module {search.get('ver')}" if search else "")
        self.extra["image_id"] = self.image_id()
        self.verify_durability()

    def load(self, base):
        t0 = time.perf_counter()
        for s, block in chunks(base, self.PIPELINE):
            pipe = self.cl.pipeline(transaction=False)
            for j in range(len(block)):
                pipe.hset(f"d:{s + j}", mapping={"vec": block[j].tobytes()})
            pipe.execute()
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        from redis.commands.search.field import VectorField
        from redis.commands.search.index_definition import IndexDefinition, IndexType

        t0 = time.perf_counter()
        self.cl.ft(self.INDEX).create_index(
            [
                VectorField(
                    "vec",
                    "HNSW",
                    {"TYPE": "FLOAT32", "DIM": self.cfg.dim, "DISTANCE_METRIC": self.DISTANCE[self.cfg.metric]},
                )
            ],
            definition=IndexDefinition(prefix=["d:"], index_type=IndexType.HASH),
        )
        wait_until(
            self._indexed, "redis index build", seconds=RUN_CAP_S
        )  # no cap below the registered run cap; a direct `cell` run that never gets ready also ends there
        self.index_s = time.perf_counter() - t0

    def _indexed(self):
        d = self.cl.ft(self.INDEX).info()
        d = {(k.decode() if isinstance(k, bytes) else k): v for k, v in d.items()}
        if float(d.get("percent_indexed", 1)) < 1 or int(d.get("indexing", 0)):
            raise RuntimeError("still indexing")
        return d

    def set_breadth(self, value):
        self.ef = int(value)

    def search(self, q, k):
        from redis.commands.search.query import Query

        query = (
            Query(f"*=>[KNN {int(k)} @vec $q EF_RUNTIME {self.ef} AS dist]")
            .sort_by("dist")
            .no_content()
            .dialect(2)
            .paging(0, int(k))
        )
        return [
            int(doc.id.split(":")[1])
            for doc in self.cl.ft(self.INDEX).search(query, query_params={"q": q.tobytes()}).docs
        ]

    def close_client(self):
        cl = getattr(self, "cl", None)
        if cl is not None:
            cl.close()


class MongoDB(ServedEngine):
    """MongoDB 9.0.8 with MongoDB Search (mongot) Community 1.79.1 in one container, the image of `Dockerfile.mongosearch` (both digests pinned in that file), queried with
    `$vectorSearch` over a `vectorSearch` index at the index defaults (no `maxEdges`, `numEdgeCandidates` or `quantization` set); `numCandidates` is the search breadth.

    mongot builds the index out of band from the oplog, so the build is the wait until the index reports READY and queryable, and that wait is `index_s`. mongot needs
    access control on; that is a property of the feature and the row names it. Durability (design 6.6): `bounded` is write concern `{w: 1, j: false}` with
    `storage.journal.commitIntervalMs` 100 (passed to `mongod` as `--journalCommitInterval 100`), `strict` is `{w: 1, j: true}`; the journal interval is read back with
    `getCmdLineOpts` and the write concern from the collection handle.
    """

    arm = "mongodb"
    metrics = frozenset({"ip", "l2", "cosine"})
    breadth_kind = "numCandidates"
    container_image = MONGO_SEARCH_IMAGE
    DESIGN_ROW = "mongodb"
    SIMILARITY = {"ip": "dotProduct", "l2": "euclidean", "cosine": "cosine"}
    COMMIT_INTERVAL_MS = 100
    USER, PASSWORD = "root", "dbbenchpass"  # the entrypoint of the image creates this user
    INDEX = "vidx"
    BATCH = 1000

    def journal_ack(self):
        return self.durability == bc.STRICT

    def command(self):
        return ["--journalCommitInterval", str(self.COMMIT_INTERVAL_MS)]

    def expected_readback(self):
        return {"commitIntervalMs": self.COMMIT_INTERVAL_MS, "w": 1, "j": self.journal_ack()}

    def durability_readback(self):
        opts = self.cl.admin.command("getCmdLineOpts").get("parsed", {})
        wc = self.coll.write_concern.document
        return {
            "commitIntervalMs": (opts.get("storage", {}).get("journal", {}) or {}).get("commitIntervalMs"),
            "w": wc.get("w"),
            "j": bool(wc.get("j")),
            "via": "db.adminCommand({getCmdLineOpts: 1}); the write concern of the collection handle",
        }

    def open(self):
        import pymongo
        from pymongo import WriteConcern

        if subprocess.run(["docker", "image", "inspect", MONGO_SEARCH_IMAGE], capture_output=True).returncode:
            raise NotInstalled(
                f"{MONGO_SEARCH_IMAGE} is not on this host: build it with `docker build -t {MONGO_SEARCH_IMAGE} -f experiments/Dockerfile.mongosearch experiments`"
            )
        self.name, ports = start_container(self.cfg, MONGO_SEARCH_IMAGE, [27017], command=self.command())

        def ready():  # the entrypoint prints this line last, once mongod is primary and mongot answers SERVING
            out = subprocess.run(["docker", "logs", self.name], capture_output=True, text=True)
            if "DBBENCH mongod+mongot ready" not in out.stdout + out.stderr:
                raise RuntimeError("not ready")

        wait_until(ready, "mongod and mongot", seconds=300)
        self.cl = pymongo.MongoClient(
            f"mongodb://{self.USER}:{self.PASSWORD}@127.0.0.1:{ports[27017]}/?directConnection=true&authSource=admin",
            serverSelectionTimeoutMS=60000,
        )

        def primary():
            if not self.cl.admin.command("hello").get("isWritablePrimary"):
                raise RuntimeError("not primary")

        wait_until(primary, "mongod primary")
        self.coll = self.cl["bench"].get_collection("articles", write_concern=WriteConcern(w=1, j=self.journal_ack()))
        build = self.cl["dbbench"]["build"].find_one({"_id": "mongot"}) or {}
        self.version = (
            f"mongodb {self.cl.server_info()['version']} + mongot {build.get('version', 'not recorded by the image')}"
        )
        self.extra["image_id"] = self.image_id()
        self.extra["mongo_access_control"] = True
        self.verify_durability()

    def load(self, base):
        t0 = time.perf_counter()
        for s, block in chunks(base, self.BATCH):
            self.coll.insert_many(
                [{"_id": s + j, "embedding": block[j].tolist()} for j in range(len(block))], ordered=False
            )
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        from pymongo.operations import SearchIndexModel

        t0 = time.perf_counter()
        field = {
            "type": "vector",
            "path": "embedding",
            "numDimensions": self.cfg.dim,
            "similarity": self.SIMILARITY[self.cfg.metric],
        }
        self.coll.create_search_index(
            SearchIndexModel(definition={"fields": [field]}, name=self.INDEX, type="vectorSearch")
        )
        wait_until(
            self._queryable, "mongot vector index", seconds=RUN_CAP_S
        )  # no cap below the registered run cap; a direct `cell` run that never gets ready also ends there
        self.index_s = time.perf_counter() - t0

    def _queryable(self):
        idx = [i for i in self.coll.list_search_indexes() if i.get("name") == self.INDEX]
        if not (idx and idx[0].get("status") == "READY" and idx[0].get("queryable")):
            raise RuntimeError(f"index {idx[0].get('status') if idx else 'absent'}")

    def set_breadth(self, value):
        self.ef = int(value)

    def search(self, q, k):
        rows = self.coll.aggregate(
            [
                {
                    "$vectorSearch": {
                        "index": self.INDEX,
                        "path": "embedding",
                        "queryVector": q.tolist(),
                        "numCandidates": max(k, self.ef),
                        "limit": k,
                    }
                },
                {"$project": {"_id": 1}},
            ]
        )
        return [int(r["_id"]) for r in rows]

    def close_client(self):
        cl = getattr(self, "cl", None)
        if cl is not None:
            cl.close()


def find_key(node, suffix):
    """The value of the first key that ends in `suffix` in a nested JSON answer (the server's option listing nests by section on some builds)."""
    if isinstance(node, dict):
        for k, v in node.items():
            if str(k).endswith(suffix):
                return v
        for v in node.values():
            got = find_key(v, suffix)
            if got is not None:
                return got
    return None


class ArangoDB(ServedEngine):
    """ArangoDB 3.12.14 served (the image has the one self-managed build, started with `--vector-index true`, the opt-in of the feature in 3.12): one collection, a
    `vector` index (FAISS IVF, trained on the documents that are there, so it is created after the load), queried with `APPROX_NEAR_L2` or `APPROX_NEAR_COSINE`.

    The index has no HNSW graph: it needs `nLists` (the number of centroids), which has no default, so it is set by the rule `4 * sqrt(n)` of the dense lane
    (`arango_common.ivf_params`, a resource-fitting rule that is the same for every collection size); the search breadth is `nProbe`, capped at `nLists`.
    Durability (design 6.6): `bounded` is `waitForSync=false` on the collection, `strict` is `waitForSync=true`; the collection's property and the server's
    `rocksdb.sync-interval` are read back.
    """

    arm = "arangodb"
    breadth_kind = "nProbe"
    container_image = ARANGO_IMAGE
    DESIGN_ROW = "arangodb"
    PASSWORD = "dbbenchpass"
    DB = "bench"
    COLLECTION = "articles"
    # metric of the lane -> (`metric` of the index, AQL function, sort direction)
    FORMS = {
        "l2": ("l2", "APPROX_NEAR_L2", "ASC"),
        "cosine": ("cosine", "APPROX_NEAR_COSINE", "DESC"),
        "ip": ("innerProduct", "APPROX_NEAR_INNER_PRODUCT", "DESC"),
    }
    metrics = frozenset(FORMS)
    BATCH = 5000

    def sync(self):
        return self.durability == bc.STRICT

    def expected_readback(self):
        return {"waitForSync": self.sync()}

    def durability_readback(self):
        import base64
        import json
        import urllib.request

        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/_admin/options",
            headers={"Authorization": "Basic " + base64.b64encode(f"root:{self.PASSWORD}".encode()).decode()},
        )
        opts = json.load(urllib.request.urlopen(req, timeout=30))
        got = {
            "waitForSync": bool(self.db.collection(self.COLLECTION).properties().get("sync")),
            "via": "GET /_api/collection/c/properties; GET /_admin/options",
        }
        got["rocksdb.sync-interval"] = find_key(opts, "sync-interval")
        return got

    def open(self):
        from arango import ArangoClient

        self.name, ports = start_container(
            self.cfg,
            ARANGO_IMAGE,
            [8529],
            args=["-e", f"ARANGO_ROOT_PASSWORD={self.PASSWORD}"],
            command=["arangod", "--vector-index", "true", "--server.options-api", "admin"],
        )  # the second option only lets the root user read /_admin/options (the read-back)
        self.port = ports[8529]
        self.cl = ArangoClient(hosts=f"http://127.0.0.1:{self.port}", request_timeout=None)
        sysdb = wait_until(lambda: self._sysdb(), "arangodb")
        sysdb.create_database(self.DB)
        self.db = self.cl.db(self.DB, username="root", password=self.PASSWORD)
        self.version = f"arangodb {sysdb.version()}"
        self.extra["image_id"] = self.image_id()

    def _sysdb(self):
        db = self.cl.db("_system", username="root", password=self.PASSWORD, verify=True)
        db.version()
        return db

    def load(self, base):
        col = self.db.create_collection(self.COLLECTION, sync=self.sync())
        self.verify_durability()
        t0 = time.perf_counter()
        for s, block in chunks(base, self.BATCH):
            res = col.import_bulk([{"_key": str(s + j), "embedding": block[j].tolist()} for j in range(len(block))])
            if res.get("created") != len(block) or res.get("errors"):
                raise RuntimeError(
                    f"arangodb import_bulk: sent {len(block)}, created {res.get('created')}, errors {res.get('errors')}"
                )
        self.ingest_s = time.perf_counter() - t0
        self.n = len(base)

    def build_index(self):
        metric, self.fn, self.order = self.FORMS[self.cfg.metric]
        self.nlists = max(4, int(round(4 * math.sqrt(self.n))))
        t0 = time.perf_counter()
        self.db.collection(self.COLLECTION).add_index(
            {
                "type": "vector",
                "fields": ["embedding"],
                "params": {"metric": metric, "dimension": self.cfg.dim, "nLists": self.nlists},
            }
        )
        self.index_s = time.perf_counter() - t0
        idx = [i for i in self.db.collection(self.COLLECTION).indexes() if i.get("type") == "vector"]
        if not idx or idx[0].get("trainingState", "ready") != "ready":
            raise RuntimeError(f"the vector index is not ready: {idx}")
        self.extra["arangodb_nlists"] = self.nlists

    def set_breadth(self, value):
        self.nprobe = min(int(value), self.nlists)

    def search(self, q, k):
        cur = self.db.aql.execute(
            f"FOR d IN {self.COLLECTION} LET s = {self.fn}(d.embedding, @q, {{nProbe: @np}}) SORT s {self.order} LIMIT @k RETURN d._key",
            bind_vars={"q": q.tolist(), "np": self.nprobe, "k": int(k)},
        )
        return [int(x) for x in cur]

    def close_client(self):
        cl = getattr(self, "cl", None)
        if cl is not None:
            cl.close()


class LadybugDB(Engine):
    """LadybugDB 0.23.1, embedded, with the official `vector` extension: a node table with a `FLOAT[dim]` column loaded by `COPY` from an Arrow table, then
    `CREATE_VECTOR_INDEX` (a two-layer HNSW), queried with `QUERY_VECTOR_INDEX`, `efs` as the search breadth.

    Degree. At the engine's defaults (`mu` 30, `ml` 60, `efc` 200) the recall of the 10,000-vector, 1536-dimension stand-in stops under the lane's floor of 0.95 and does
    not move when `efs` goes from 10 to 1000 (0.84 to 0.95 over runs, the build is multi-threaded); `mu` 60 and `ml` 120 gave 0.981 and `efc` 500 alone gave 0.941 (probe on
    the stand-in, 2026-12-07). The class therefore sets `mu` and `ml` to twice their defaults, and says so on the row (`ladybug_mu`, `ladybug_ml`). The registration
    (PREREG section 11) keeps this degree: the dense lane's rule counts in another engine's units and is not used.

    Metrics. The extension page lists `cosine`, `l2`, `l2sq` and `dotproduct` and defines none of them. `l2` and `cosine` rank as their names say (checked on 2,000 random
    vectors against numpy: the same ten neighbours). `dotproduct` does not rank by similarity: its distance is the dot product itself, so the nearest neighbours
    are the vectors with the lowest dot product (the top 10 had no vector of the true top 10, on unit-length vectors too). The lane asks for the inner product, so
    `ip` is declared as not expressible, with that reason, and no transform of the query is made to get it.

    Durability (design 6.6): LadybugDB syncs at every commit and has no setting that loosens it (FAIRNESS F10), so it is flagged `stricter` and its one cell runs at its
    only setting. What the row reads back is what the running engine reports: its checkpoint settings and the thread count.
    """

    arm = "ladybugdb"
    metrics = frozenset({"l2", "cosine"})
    breadth_kind = "efs"
    DESIGN_ROW = "ladybugdb"
    CANNOT = {
        "ip": "the vector extension lists a `dotproduct` metric and does not define it; on 0.23.1 its distance is the dot product itself, so the nearest are the lowest "
        "dot products (measured, 0 of the top 10 by similarity), and no query transform is applied to get an inner product"
    }
    METRIC = {"l2": "l2", "cosine": "cosine"}
    TABLE, INDEX = "Article", "art"
    MU, ML = 60, 120

    def open(self):
        import ladybug

        self.version = f"ladybug {ladybug.__version__} + vector"
        os.makedirs(self.cfg.workdir, exist_ok=True)
        self.db = ladybug.Database(
            os.path.join(self.cfg.workdir, f"ladybug-{self.cfg.run_id}"),
            max_num_threads=self.cfg.n_cpus,
            buffer_pool_size=int(self.cfg.mem_gib * 0.8) << 30,
        )
        self.cx = ladybug.Connection(self.db)
        self.cx.execute("INSTALL vector")
        self.cx.execute("LOAD vector")
        found = glob.glob(os.path.expanduser("~/.lbdb/extension/*/*/vector/libvector.lbug_extension"))
        if len(found) == 1:
            with open(found[0], "rb") as fh:
                self.extra["ladybug_vector_extension_sha256"] = hashlib.sha256(fh.read()).hexdigest()
        self.verify_durability()

    def setting(self, name):
        r = self.cx.execute(f"CALL current_setting('{name}') RETURN *")
        return r.get_next()[0]

    def durability_readback(self):
        return {
            "fsync": "at commit, not configurable",
            "auto_checkpoint": self.setting("auto_checkpoint"),
            "checkpoint_threshold": self.setting("checkpoint_threshold"),
            "threads": self.setting("threads"),
            "via": "CALL current_setting(...)",
            "note": "no setting loosens the commit: the one cell runs at the only setting",
        }

    def load(self, base):
        import pyarrow as pa

        d = self.cfg.dim
        self.cx.execute(f"CREATE NODE TABLE {self.TABLE}(vid INT64, embedding FLOAT[{d}], PRIMARY KEY(vid))")
        t0 = time.perf_counter()
        for s, block in chunks(base):
            tbl = pa.table(
                {
                    "vid": pa.array(range(s, s + len(block)), type=pa.int64()),
                    "embedding": pa.FixedSizeListArray.from_arrays(pa.array(block.reshape(-1), type=pa.float32()), d),
                }
            )
            self.cx.execute(f"COPY {self.TABLE} FROM tbl")  # the engine finds the Arrow table by this name
            del tbl
        self.ingest_s = time.perf_counter() - t0

    def build_index(self):
        t0 = time.perf_counter()
        self.cx.execute(
            f"CALL CREATE_VECTOR_INDEX('{self.TABLE}', '{self.INDEX}', 'embedding', metric := '{self.METRIC[self.cfg.metric]}', mu := {self.MU}, ml := {self.ML})"
        )
        self.index_s = time.perf_counter() - t0
        self.extra.update({"ladybug_mu": self.MU, "ladybug_ml": self.ML})

    def set_breadth(self, value):
        self.ef = int(value)

    def search(self, q, k):
        r = self.cx.execute(
            f"CALL QUERY_VECTOR_INDEX('{self.TABLE}', '{self.INDEX}', $q, $k, efs := {max(int(k), self.ef)}) RETURN node.vid ORDER BY distance",
            {"q": q.tolist(), "k": int(k)},
        )
        out = []
        while r.has_next():
            out.append(int(r.get_next()[0]))
        return out

    def close(self):
        self.cx.close()
        self.db.close()


class Tiervec(Engine):
    """Extension point. tiervec reads the same data manifest (tiervec#321, #338); no installable release is read here.

    To add it: set `metrics` and `breadth_kind`, implement open, load, build_index, search and close, and add the class to ENGINES and to
    SCHEDULED. Nothing else in the harness changes.
    """

    arm = "tiervec"
    metrics = frozenset()

    def open(self, existing=False):
        raise NotInstalled("tiervec has no installable release in this harness yet (extension point)")


ENGINES = {
    c.arm: c
    for c in (
        ArcadeNative,
        ArcadeJvm,
        DuckVSS,
        SqliteVec,
        SqliteVec1,
        PgVector,
        Qdrant,
        Redis,
        MongoDB,
        ArangoDB,
        LadybugDB,
        Tiervec,
    )
}
# The arms of the registration (PREREG-vector-lane.md, sections 4 and 11). A new arm joins by a dated amendment of the registration.
SCHEDULED = (
    "arcadedb_native",
    "arcadedb_jvm",
    "duckdb_vss",
    "sqlite_vec",
    "sqlite_vec1",
    "pgvector",
    "qdrant",
    "redis",
    "mongodb",
    "arangodb",
    "ladybugdb",
)


def support_table():
    return {a: set(ENGINES[a].metrics) for a in SCHEDULED}
