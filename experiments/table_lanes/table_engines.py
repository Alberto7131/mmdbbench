"""The engines of the table lanes (SQLite, DuckDB, PostgreSQL, ArcadeDB embedded and server, and the classes in their own files), behind one small interface.

An engine is loaded once into a store directory (`load`), then every run calls `open(store, run_dir, writable)` and works on that store: a
read-only open of the file (SQLite, DuckDB), or a copy of it in the run's own directory or volume (writes, and every run of a database that
takes a lock or a data directory of its own: PostgreSQL, ArcadeDB). Settings are asked from the running engine, never assumed.

Durability (design 3.0 and 6.6): the class of every write cell is `bounded`, with the closest documented setting of each engine set explicitly, and `strict`
is the class of the check cell only. An engine that has no relaxed setting (DuckDB) runs the one setting it has and carries the flag `stricter`; an engine whose
class cannot be reached carries `class unreachable`. Both flags, the setting as read back and the engine's loss window (the words of section 6.6) go on every
write row through `durability_fields()`.
"""

import contextlib
import os
import shutil
import signal
import subprocess
import sys
import time
import uuid

import table_tpch as tpch

HERE = os.path.dirname(os.path.abspath(__file__))
EXPERIMENTS = os.path.dirname(HERE)
if EXPERIMENTS not in sys.path:
    sys.path.insert(0, EXPERIMENTS)

import bounded_class as bc  # noqa: E402
import memory_peak  # noqa: E402
from hostjob import JOB_LABEL  # noqa: E402  the label of a host job's containers (humem-ops#971)

# postgres:19.0 by digest (the amd64 manifest): the tag can move, the digest cannot.
PG_IMAGE = os.environ.get(
    "TABLELANES_PG_IMAGE", "postgres@sha256:3fb624f672a1cb628d0bdc0f533cffad31345421eedf16ab1f85ed1ea0d07d2e"
)
MEM_LIMIT_ENV = "TABLELANES_MEM_LIMIT_MB"


def docker_memory(mem_gb, env=None):
    """The `docker run --memory` (and `--memory-swap`) of a served engine: the queue's limit for this run (the learned peak times 1.2 plus the margin, or the cap plus
    the margin in the calibration block) but never above the cell's cap `mem_gb`; without one, the cap. The user systemd scope of a run does not contain
    dockerd's containers, so this is what makes the per-run limit real for them. The engine's own memory settings (heap, buffers) still follow `mem_gb`."""
    env = os.environ if env is None else env
    lim = env.get(MEM_LIMIT_ENV)
    return f"{min(int(lim), int(mem_gb * 1024))}m" if lim else f"{mem_gb}g"


LABEL = "mmdb.table_lanes=1"
RUN_LABEL = "mmdb.table_lanes.run=" + os.environ.get("TABLELANES_RUN_ID", "manual")
DB = "tpch"

CLASS_BOUNDED, CLASS_STRICT = bc.BOUNDED, bc.STRICT

# The rewrite rules each engine may use, in the order tried (PREREG section 4). Dates are ISO text in SQLite and ArcadeDB.
RULES = {
    "duckdb": ["interval-precision"],
    "postgresql": ["interval-precision"],
    "sqlite": ["interval-precision", "fold-date-arith", "extract-substring", "fold-literal-arith"],
    "humemdb": [
        "interval-precision",
        "fold-date-arith",
        "extract-substring",
        "fold-literal-arith",
    ],  # SQLite SQL on a SQLite file
    "arcadedb_embedded": ["interval-precision", "fold-date-arith", "fold-literal-arith"],
    "arcadedb_server": ["interval-precision", "fold-date-arith", "fold-literal-arith"],
    "cratedb": ["interval-precision", "fold-date-arith", "fold-literal-arith"],
}


def _sh(*args, check=True, **kw):
    return subprocess.run(list(args), capture_output=True, text=True, check=check, **kw)


# A run ends by SIGTERM when the driver stops a filler (table_driver.Run.kill). Python's default action ends the process with no `finally`, and a SIGTERM that
# lands while `docker run -d` is in flight kills the docker client after the daemon has taken the request: the container then appears after the run's cleanup
# and nothing removes it (#370). So the run turns the signals into SystemExit, which runs the `finally` and the engine's close, and a signal that arrives during
# `docker run -d` waits until the call has returned and the container's name is recorded.
_TERM = {"depth": 0, "pending": None}


def _raise_term(signum, frame):
    if _TERM["depth"]:
        _TERM["pending"] = signum
        return
    raise SystemExit(128 + signum)


def install_term_handlers():
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, _raise_term)


@contextlib.contextmanager
def term_deferred():
    """A termination signal that arrives inside this block is raised as SystemExit when the block ends."""
    _TERM["depth"] += 1
    try:
        yield
    finally:
        _TERM["depth"] -= 1
        if not _TERM["depth"] and _TERM["pending"] is not None:
            sig, _TERM["pending"] = _TERM["pending"], None
            raise SystemExit(128 + sig)


class Engine:
    name = ""
    klass = "in-process"
    ph = "?"
    has_txn = True
    TXN_CHECK = False  # True: the adapter job also runs `table_cli.py txncheck` (a failure inside a read_modify_write leaves no partial write, #547)

    # Durability (design 3.0 and 6.6). DESIGN_ROW is the key of the engine's row in `bounded_class.ROWS`, which holds the words of 6.6 (the setting, the loss window,
    # the flag) and the rules of the class; None for an engine class that declares nothing (a stub, or the engine of a lane whose kit declares its own), which
    # puts no durability fields on its rows. CLASS_SETTINGS is what this kit reads back from the running engine at each class, {setting: value}, and checks.
    DESIGN_ROW = None
    CLASS_SETTINGS = {CLASS_BOUNDED: {}, CLASS_STRICT: {}}

    def __init__(self, cpus="0-5", mem_gb=6, durability=bc.DEFAULT_CLASS):
        self.cpus, self.mem_gb, self.durability = cpus, mem_gb, bc.check_class(durability)
        self.cx = None
        self.extra = {}

    @classmethod
    def declares_durability(cls):
        return cls.DESIGN_ROW is not None

    @classmethod
    def has_check_cell(cls):
        """The check cell runs an engine a second time at `strict`. An engine that is stricter than the class, or whose class cannot be reached, has only the one
        cell (the Flag column of 6.6), and an engine class that is a stub has no cell to check."""
        return cls.declares_durability() and not getattr(cls, "STUB", False) and bc.has_check_cell(cls.DESIGN_ROW)

    def durability_flag(self):
        """`stricter`, `class unreachable` or None, from the Flag column of 6.6."""
        return bc.flag_of(self.DESIGN_ROW)

    def durability_fields(self):
        """The fields every write row carries about durability (design 3.0): the class, the setting asked and the setting READ BACK from the running engine, the
        loss window of 6.6 and whether it is within 1 s, the engine's row of 6.6 and the flag. Call it after `open`: the read-back is the engine's answer."""
        got = self.settings()
        readback = {k: got.get(k) for k in self.CLASS_SETTINGS[self.durability]}
        out = bc.row_fields(self.DESIGN_ROW, self.durability, readback)
        out.update({"durability_class": self.durability, "durability_flag": self.durability_flag()})
        return out

    # a short untimed pass of single-statement commits, for the count of durability calls (design 3.0); in-process engines only
    def probe_open(self, run_dir):
        raise NotImplementedError(
            f"{self.name} is a served engine: its calls are counted on the server side by experiments/durability_audit, not under this tracer"
        )

    def probe_commit(self, i):
        raise NotImplementedError

    def forms(self):
        return tpch.chain(RULES[self.name])

    # interface -------------------------------------------------------
    def load(self, data_dir, store):
        raise NotImplementedError

    def open(self, store, run_dir, writable):
        raise NotImplementedError

    def close(self):
        pass

    def version(self):
        raise NotImplementedError

    def settings(self):
        return {}

    def expected_settings(self):
        return dict(self.CLASS_SETTINGS[self.durability])

    def settings_ok(self):
        got, want = self.settings(), self.expected_settings()
        bad = {k: (got.get(k), v) for k, v in want.items() if str(got.get(k)) != str(v)}
        return (not bad), bad

    def query(self, sql):
        raise NotImplementedError

    def script(self, stmts):
        """Run the statements in order and return the rows of the select (Q15 creates a view, selects from it and drops it)."""
        rows = None
        for s in stmts:
            if s.lstrip().lower().startswith(("select", "with")):
                rows = self.query(s)
            else:
                self.exec(s)
        return rows

    def exec(self, sql, params=()):
        raise NotImplementedError

    def fetch(self, sql, params=()):
        raise NotImplementedError

    def many(self, sql, rows):
        for r in rows:
            self.exec(sql, r)

    def key_value(self, v):
        """A key read inside a transaction, as the next statement of the cell takes it (a class that defers the read to the server overrides this)."""
        return int(v)

    def begin(self):
        self.exec("BEGIN")

    def commit(self):
        self.exec("COMMIT")

    def rollback(self):
        """Undo the open transaction. Called only on an engine with `has_txn` (a failure inside `begin` .. `commit` of a cell, `table_cells.transaction`)."""
        self.exec("ROLLBACK")

    def insert_sql(self, table):
        cols = [c for c, _ in tpch.TABLES[table]]
        return f"INSERT INTO {table} VALUES ({', '.join([self.ph] * len(cols))})"

    def is_syntax_error(self, exc):
        return False

    def adapt_row(self, table, row):
        """Text values from an update file to the values the engine's column types take."""
        out = []
        for (c, k), v in zip(tpch.TABLES[table], row):
            out.append(int(v) if k == "int" else (float(v) if k == "dec" else v))
        return tuple(out)

    def run_stats(self):
        return {}

    def ddl_type(self, kind):
        raise NotImplementedError


# ---------------------------------------------------------------- SQLite


class SQLiteEngine(Engine):
    name = "sqlite"
    FILE = "tpch.sqlite"  # a lane family with another data set names its own file
    TYPES = {"int": "INTEGER", "dec": "REAL", "text": "TEXT", "date": "TEXT"}
    DESIGN_ROW = "sqlite"
    CLASS_SETTINGS = {
        CLASS_BOUNDED: {"journal_mode": "WAL", "synchronous": "NORMAL"},
        CLASS_STRICT: {"journal_mode": "WAL", "synchronous": "FULL"},
    }

    def load(self, data_dir, store):
        import sqlite3

        os.makedirs(store, exist_ok=True)
        path = os.path.join(store, self.FILE)
        for suffix in ("", "-wal", "-shm"):
            if os.path.exists(path + suffix):
                os.remove(path + suffix)
        cx = sqlite3.connect(path, isolation_level=None)
        cx.execute("PRAGMA journal_mode=WAL")
        cx.execute("PRAGMA synchronous=OFF")  # the bulk load only; every run sets its class (NORMAL or FULL) explicitly
        t0 = time.time()
        counts = {}
        for t in tpch.LOAD_ORDER:
            cols = tpch.TABLES[t]
            cx.execute(f"CREATE TABLE {t} ({', '.join(f'{c} {self.TYPES[k]}' for c, k in cols)})")
            sql = f"INSERT INTO {t} VALUES ({', '.join('?' * len(cols))})"
            cx.execute("BEGIN")
            batch, n = [], 0
            for row in tpch.read_table(os.path.join(data_dir, f"{t}.tbl"), t, as_decimal=False):
                batch.append(row)
                n += 1
                if len(batch) >= 50000:
                    cx.executemany(sql, batch)
                    batch = []
            if batch:
                cx.executemany(sql, batch)
            cx.execute("COMMIT")
            counts[t] = n
        for t, cols, uniq in tpch.INDEXES:
            cx.execute(
                f"CREATE {'UNIQUE ' if uniq else ''}INDEX {tpch.index_name(t, cols, uniq)} ON {t} ({', '.join(cols)})"
            )
        cx.execute("ANALYZE")
        cx.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        cx.close()
        return {
            "build_s": time.time() - t0,
            "rows": counts,
            "store_bytes": os.path.getsize(path),
            "ingest_path": "batched `executemany` INSERT, one transaction per table (SQLite has no bulk-load tool), `synchronous=OFF` for the load",
        }

    def open(self, store, run_dir, writable):
        import sqlite3

        src = os.path.join(store, self.FILE)
        if writable:
            os.makedirs(run_dir, exist_ok=True)
            dst = os.path.join(run_dir, self.FILE)
            shutil.copyfile(src, dst)
            self.cx = sqlite3.connect(dst, isolation_level=None)
            self.cx.execute("PRAGMA journal_mode=WAL")
        else:
            self.cx = sqlite3.connect(f"file:{src}?mode=ro", uri=True, isolation_level=None)
        self.cx.execute(f"PRAGMA synchronous={self.CLASS_SETTINGS[self.durability]['synchronous']}")
        self.sqlite3 = sqlite3

    def probe_open(self, run_dir):
        import sqlite3

        os.makedirs(run_dir, exist_ok=True)
        self.sqlite3 = sqlite3
        self.cx = sqlite3.connect(os.path.join(run_dir, "probe.sqlite"), isolation_level=None)
        self.cx.execute("PRAGMA journal_mode=WAL")
        self.cx.execute(f"PRAGMA synchronous={self.CLASS_SETTINGS[self.durability]['synchronous']}")
        self.cx.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY, v TEXT)")

    def probe_commit(self, i):
        self.cx.execute("INSERT INTO probe VALUES (?, 'x')", (i,))

    def close(self):
        if self.cx:
            self.cx.close()
            self.cx = None

    def version(self):
        return f"sqlite {self.sqlite3.sqlite_version}"

    def settings(self):
        c = self.cx
        return {
            "synchronous": {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}[
                c.execute("PRAGMA synchronous").fetchone()[0]
            ],
            "journal_mode": c.execute("PRAGMA journal_mode").fetchone()[0].upper(),
            "cache_size": c.execute("PRAGMA cache_size").fetchone()[0],
        }

    def expected_settings(self):
        # `journal_mode` is read back onto the row, and the open of a write run sets WAL explicitly; the check is on the class's own setting, as it was
        return {"synchronous": self.CLASS_SETTINGS[self.durability]["synchronous"]}

    def query(self, sql):
        return self.cx.execute(sql).fetchall()

    def exec(self, sql, params=()):
        self.cx.execute(sql, params)

    def fetch(self, sql, params=()):
        return self.cx.execute(sql, params).fetchall()

    def many(self, sql, rows):
        self.cx.executemany(sql, rows)

    def is_syntax_error(self, exc):
        m = str(exc).lower()
        return isinstance(exc, self.sqlite3.OperationalError) and (
            "syntax error" in m or "no such function" in m or "near" in m
        )


# ---------------------------------------------------------------- DuckDB


class DuckDBEngine(Engine):
    name = "duckdb"
    FILE = "tpch.duckdb"
    TYPES = {"int": "INTEGER", "dec": "DECIMAL(15,2)", "text": "VARCHAR", "date": "DATE"}
    DESIGN_ROW = "duckdb"

    def load(self, data_dir, store):
        import duckdb

        os.makedirs(store, exist_ok=True)
        path = os.path.join(store, self.FILE)
        for suffix in ("", ".wal"):
            if os.path.exists(path + suffix):
                os.remove(path + suffix)
        cx = duckdb.connect(path, config={"memory_limit": self.duckdb_memory_limit()})
        t0 = time.time()
        counts = {}
        for t in tpch.LOAD_ORDER:
            cols = tpch.TABLES[t]
            cx.execute(f"CREATE TABLE {t} ({', '.join(f'{c} {self.TYPES[k]}' for c, k in cols)})")
            spec = ", ".join(f"'{c}': '{self.TYPES[k]}'" for c, k in cols) + ", 'dummy': 'VARCHAR'"
            cx.execute(
                f"INSERT INTO {t} SELECT {', '.join(c for c, _ in cols)} FROM read_csv('{os.path.join(data_dir, t + '.tbl')}', "
                f"delim='|', header=false, columns={{{spec}}})"
            )
            counts[t] = cx.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        for t, cols, uniq in tpch.INDEXES:
            cx.execute(
                f"CREATE {'UNIQUE ' if uniq else ''}INDEX {tpch.index_name(t, cols, uniq)} ON {t} ({', '.join(cols)})"
            )
        cx.execute("CHECKPOINT")
        cx.close()
        return {
            "build_s": time.time() - t0,
            "rows": counts,
            "store_bytes": os.path.getsize(path),
            "ingest_path": "`INSERT ... SELECT FROM read_csv` (DuckDB's CSV bulk path)",
        }

    def open(self, store, run_dir, writable):
        import duckdb

        self.duckdb = duckdb
        src = os.path.join(store, self.FILE)
        if writable:
            os.makedirs(run_dir, exist_ok=True)
            dst = os.path.join(run_dir, self.FILE)
            shutil.copyfile(src, dst)
            self.cx = duckdb.connect(dst, config={"memory_limit": self.duckdb_memory_limit()})
        else:
            self.cx = duckdb.connect(src, read_only=True, config={"memory_limit": self.duckdb_memory_limit()})

    def close(self):
        if self.cx:
            self.cx.close()
            self.cx = None

    def probe_open(self, run_dir):
        import duckdb

        self.duckdb = duckdb
        os.makedirs(run_dir, exist_ok=True)
        self.cx = duckdb.connect(os.path.join(run_dir, "probe.duckdb"))
        self.cx.execute("CREATE TABLE probe (id INTEGER, v VARCHAR)")

    def probe_commit(self, i):
        self.cx.execute("INSERT INTO probe VALUES (?, 'x')", [i])

    def duckdb_memory_limit(self):
        # the vendor's default proportion (80 percent of the memory it may use) of this cell's budget, not of the host
        return f"{int(self.mem_gb * 1024 * 0.8)}MiB"

    def version(self):
        return f"duckdb {self.duckdb.__version__}"

    def settings(self):
        return {
            "threads": self.cx.execute("SELECT current_setting('threads')").fetchone()[0],
            "memory_limit": self.cx.execute("SELECT current_setting('memory_limit')").fetchone()[0],
            "fsync": "at commit",
        }

    def query(self, sql):
        return self.cx.execute(sql).fetchall()

    def exec(self, sql, params=()):
        self.cx.execute(sql, list(params))

    def fetch(self, sql, params=()):
        return self.cx.execute(sql, list(params)).fetchall()

    def is_syntax_error(self, exc):
        n = type(exc).__name__
        return n in ("ParserException", "BinderException", "CatalogException") or "syntax error" in str(exc).lower()


# ---------------------------------------------------------------- PostgreSQL (container)


def check_store_image(store, expected):
    """Refuse a golden store that was loaded on another image than the pin (humemai/mmdbbench#636).

    A volume loaded by PostgreSQL 18 cannot be started by 19 (the data directory is per major), and a store that records no image cannot be told apart. The check runs
    before the store is cloned, and says to reload: the store is a cache of a load, never converted."""
    import json

    with open(os.path.join(store, "store.json")) as fh:
        meta = json.load(fh)
    recorded = meta.get("image")
    if recorded != expected:
        raise RuntimeError(
            f"the store {store} was loaded on {recorded or 'an image it does not record'}, the pin is {expected}: "
            "reload the store (a PostgreSQL volume is not opened by another image)"
        )
    return meta


class PostgresEngine(Engine):
    name = "postgresql"
    DBNAME = DB
    klass = "served"
    ph = "%s"
    TYPES = {"int": "INTEGER", "dec": "DECIMAL(15,2)", "text": "VARCHAR", "date": "DATE"}
    # `fsync` stays on at both classes; `bounded` turns the wait at commit off and leaves the 200 ms writer delay, which makes the window 3 x 200 ms
    DESIGN_ROW = "postgresql"
    CLASS_SETTINGS = {
        CLASS_BOUNDED: {"synchronous_commit": "off", "fsync": "on", "wal_writer_delay": "200ms"},
        CLASS_STRICT: {"synchronous_commit": "on", "fsync": "on"},
    }

    def memory_mb(self):
        # the vendor's recommended proportions of this cell's budget: shared_buffers 25 percent, effective_cache_size 75 percent
        return int(self.mem_gb * 1024 * 0.25), int(self.mem_gb * 1024 * 0.75)

    @staticmethod
    def _pg_size(mb):
        return f"{mb // 1024}GB" if mb % 1024 == 0 else f"{mb}MB"

    def memory_flags(self):
        sb, ec = self.memory_mb()
        return ("-c", f"shared_buffers={self._pg_size(sb)}", "-c", f"effective_cache_size={self._pg_size(ec)}")

    def _start(self, volume, data_dir=None, flags=()):
        cname = f"tl-pg-{uuid.uuid4().hex[:10]}"
        args = [
            "docker",
            "run",
            *JOB_LABEL,
            "-d",
            "--name",
            cname,
            "--label",
            LABEL,
            "--label",
            RUN_LABEL,
            "--cpuset-cpus",
            self.cpus,
            "--memory",
            docker_memory(self.mem_gb),
            "--shm-size",
            "1g",
            "-e",
            "POSTGRES_PASSWORD=bench",
            "-v",
            f"{volume}:/var/lib/postgresql",
            "-p",
            "127.0.0.1::5432",
        ]
        if data_dir:
            args += ["-v", f"{data_dir}:/data:ro"]
        args += [PG_IMAGE, "postgres", *self.memory_flags(), *flags]
        # the name is recorded before the container exists, so close() removes it however `docker run -d` ends
        self.cname = cname
        with term_deferred():
            r = subprocess.run(args, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError("docker run failed: " + r.stderr.strip()[:300])
        port = _sh("docker", "port", cname, "5432/tcp").stdout.split(":")[-1].strip()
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
            except Exception:
                if time.time() > deadline:
                    raise RuntimeError(
                        "postgres did not start: "
                        + _sh("docker", "logs", "--tail", "5", cname, check=False).stderr[-300:]
                    )
                time.sleep(0.5)
        self.port = int(port)
        return cx

    def load(self, data_dir, store):
        os.makedirs(store, exist_ok=True)
        vol = f"tl_pg_golden_{uuid.uuid4().hex[:8]}"
        _sh("docker", "volume", "create", "--label", RUN_LABEL, vol)
        t0 = time.time()
        cx = self._start(vol, data_dir)
        cx.execute(f"CREATE DATABASE {self.DBNAME}")
        cx.close()
        import psycopg

        cx = psycopg.connect(
            host="127.0.0.1", port=self.port, user="postgres", password="bench", dbname=self.DBNAME, autocommit=True
        )
        counts = {}
        for t in tpch.LOAD_ORDER:
            cols = tpch.TABLES[t]
            cx.execute(f"CREATE TABLE {t} ({', '.join(f'{c} {self.TYPES[k]}' for c, k in cols)})")
            cx.execute(f"COPY {t} FROM PROGRAM $$sed 's/|$//' /data/{t}.tbl$$ WITH (FORMAT text, DELIMITER '|')")
            counts[t] = cx.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        for t, cols, uniq in tpch.INDEXES:
            cx.execute(
                f"CREATE {'UNIQUE ' if uniq else ''}INDEX {tpch.index_name(t, cols, uniq)} ON {t} ({', '.join(cols)})"
            )
        cx.execute("ANALYZE")
        cx.execute("CHECKPOINT")
        cx.close()
        _sh("docker", "stop", "-t", "120", self.cname)
        _sh("docker", "rm", "-f", self.cname)
        import json

        with open(os.path.join(store, "store.json"), "w") as fh:
            json.dump({"volume": vol, "image": PG_IMAGE}, fh)
        return {
            "build_s": time.time() - t0,
            "rows": counts,
            "volume": vol,
            "ingest_path": "`COPY ... FROM PROGRAM` (PostgreSQL's documented bulk-load path), server flags as shipped for the load",
        }

    def open(self, store, run_dir, writable):
        vol = check_store_image(store, getattr(self, "IMAGE", None) or PG_IMAGE)["volume"]
        self.run_vol = f"tl_pg_run_{uuid.uuid4().hex[:10]}"
        _sh("docker", "volume", "create", "--label", RUN_LABEL, self.run_vol)
        r = subprocess.run(
            [
                "docker",
                "run",
                *JOB_LABEL,
                "--rm",
                "--label",
                LABEL,
                "--label",
                RUN_LABEL,
                "--entrypoint",
                "cp",
                "-v",
                f"{vol}:/from:ro",
                "-v",
                f"{self.run_vol}:/to",
                PG_IMAGE,
                "-a",
                "/from/.",
                "/to/",
            ],
            capture_output=True,
            text=True,
        )
        if r.returncode:
            raise RuntimeError("clone failed: " + r.stderr.strip()[:300])
        cx0 = self._start(
            self.run_vol,
            None,
            ("-c", f"synchronous_commit={self.CLASS_SETTINGS[self.durability]['synchronous_commit']}"),
        )
        cx0.close()
        self.cx = self.psycopg.connect(
            host="127.0.0.1", port=self.port, user="postgres", password="bench", dbname=self.DBNAME, autocommit=True
        )

    def run_stats(self):
        """Peak memory, CPU time and bytes moved of the server container, from its cgroup (best effort)."""
        out = {}
        try:
            cid = _sh("docker", "inspect", "-f", "{{.Id}}", self.cname).stdout.strip()
            for base in (f"/sys/fs/cgroup/system.slice/docker-{cid}.scope", f"/sys/fs/cgroup/docker/{cid}"):
                if os.path.isdir(base):
                    out["server_mem_peak_mib"] = memory_peak.container_peak_mib(cid)
                    for ln in open(base + "/cpu.stat"):
                        if ln.startswith("usage_usec"):
                            out["server_cpu_s"] = int(ln.split()[1]) / 1e6
                    rb = wb = 0
                    for ln in open(base + "/io.stat"):
                        for kv in ln.split()[1:]:
                            k, _, v = kv.partition("=")
                            rb += int(v) if k == "rbytes" else 0
                            wb += int(v) if k == "wbytes" else 0
                    out["server_io_read_mib"], out["server_io_write_mib"] = rb / 1048576, wb / 1048576
                    break
        except Exception as e:  # a missing cgroup file only costs a covariate
            out["server_stats_error"] = str(e)[:120]
        return out

    def close(self):
        try:
            if self.cx:
                self.cx.close()
        finally:
            self.cx = None
            if getattr(self, "cname", None):
                _sh("docker", "rm", "-f", self.cname, check=False)
            if getattr(self, "run_vol", None):
                _sh("docker", "volume", "rm", "-f", self.run_vol, check=False)

    def version(self):
        return (
            "postgresql "
            + self.cx.execute("SHOW server_version").fetchone()[0]
            + " image "
            + PG_IMAGE.split("@")[-1][:19]
        )

    def settings(self):
        keys = [
            "synchronous_commit",
            "fsync",
            "wal_writer_delay",
            "shared_buffers",
            "work_mem",
            "max_parallel_workers_per_gather",
            "effective_cache_size",
        ]
        return {k: self.cx.execute(f"SHOW {k}").fetchone()[0] for k in keys}

    def expected_settings(self):
        sb, ec = self.memory_mb()
        return {
            **self.CLASS_SETTINGS[self.durability],
            "shared_buffers": self._pg_size(sb),
            "effective_cache_size": self._pg_size(ec),
        }

    def query(self, sql):
        return self.cx.execute(sql).fetchall()

    def exec(self, sql, params=()):
        self.cx.execute(sql, params)

    def fetch(self, sql, params=()):
        return self.cx.execute(sql, params).fetchall()

    def many(self, sql, rows):
        with self.cx.cursor() as cur:
            cur.executemany(sql, rows)

    def is_syntax_error(self, exc):
        e = self.psycopg.errors
        return isinstance(exc, (e.SyntaxError, e.UndefinedFunction, e.FeatureNotSupported))


# ---------------------------------------------------------------- ArcadeDB embedded


class ArcadeEngine(Engine):
    name = "arcadedb_embedded"
    OWN_JOB = True  # an adapter smoke job of its own (adapter_ci.served_engines)
    EXTRA_DEPS = [
        "arcadedb-jvm==26.11.1"
    ]  # the Java engine through JPype, the wheel of the lane's other commands (table_cli.py)
    JAVA = "21"
    TYPES = {"int": "LONG", "dec": "DOUBLE", "text": "STRING", "date": "STRING"}
    # `txWalFlush` is set as a JVM argument at process start (a cell is one process), so the setting is read from the opened database and not from an
    # `ALTER DATABASE` that reads back at once and takes effect only after a reopen (design 6.6).
    DESIGN_ROW = "arcadedb"
    CLASS_SETTINGS = {CLASS_BOUNDED: {"txWalFlush": 0}, CLASS_STRICT: {"txWalFlush": 1}}

    def _lib(self):
        import _arcadedb_import
        import bench_common

        self.ai, self.bc = _arcadedb_import, bench_common
        return _arcadedb_import.load()

    def _kw(self):
        flush = self.CLASS_SETTINGS[self.durability]["txWalFlush"]
        return {
            "jvm_kwargs": {
                "heap_size": f"{max(1, int(self.mem_gb * 0.75))}g",
                "jvm_args": f"-Darcadedb.txWalFlush={flush}",
            }
        }

    def load(self, data_dir, store):
        arcadedb = self._lib()
        os.makedirs(store, exist_ok=True)
        path = os.path.join(store, "db")
        shutil.rmtree(path, ignore_errors=True)
        db = arcadedb.create_database(path, **self._kw())
        t0 = time.time()
        counts = {}
        for t in tpch.LOAD_ORDER:
            cols = tpch.TABLES[t]
            db.command("sql", f"CREATE DOCUMENT TYPE {t}")
            for c, k in cols:
                db.command("sql", f"CREATE PROPERTY {t}.{c} {self.TYPES[k]}")
            batch, n = [], 0
            for row in tpch.read_table(os.path.join(data_dir, f"{t}.tbl"), t, as_decimal=False):
                batch.append({c: v for (c, _), v in zip(cols, row)})
                n += 1
                if len(batch) >= 20000:
                    db.insert_many(t, batch, parallel=True)
                    batch = []
            if batch:
                db.insert_many(t, batch, parallel=True)
            stored = int(db.query("sql", f"SELECT count(*) AS n FROM {t}").to_list()[0]["n"])
            if stored != n:
                raise SystemExit(f"{t}: stored {stored} of {n} rows, the load lost records")
            counts[t] = stored
        for t, cols, uniq in tpch.INDEXES:
            db.command("sql", f"CREATE INDEX ON {t} ({', '.join(cols)}) {'UNIQUE' if uniq else 'NOTUNIQUE'}")
        db.close()
        return {
            "build_s": time.time() - t0,
            "rows": counts,
            "ingest_path": f"`insert_many(parallel=True)` batches of 20,000 (the engine's batch insert API), `txWalFlush={self.CLASS_SETTINGS[self.durability]['txWalFlush']}` (class `{self.durability}`) set explicitly",
        }

    def open(self, store, run_dir, writable):
        arcadedb = self._lib()
        os.makedirs(run_dir, exist_ok=True)
        dst = os.path.join(run_dir, "db")
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(os.path.join(store, "db"), dst)  # one JVM per database directory: every run has its own copy
        self.db = arcadedb.open_database(dst, **self._kw())
        self.cx = self.db

    def close(self):
        if self.cx:
            self.cx.close()
            self.cx = None

    def version(self):
        return "arcadedb " + self.ai.dist_version()

    def settings(self):
        return {"txWalFlush": self.tx_wal_flush(), "heap": f"{max(1, int(self.mem_gb * 0.75))}g"}

    def probe_open(self, run_dir):
        arcadedb = self._lib()
        os.makedirs(run_dir, exist_ok=True)
        path = os.path.join(run_dir, "probe-db")
        shutil.rmtree(path, ignore_errors=True)
        self.db = self.cx = arcadedb.create_database(path, **self._kw())
        self.db.command("sql", "CREATE DOCUMENT TYPE Probe")

    def rollback(self):
        self._tx = False
        return self.db.rollback()

    def probe_commit(self, i):
        self.db.begin()
        self.db.command("sql", "INSERT INTO Probe SET id = ?, v = 'x'", i)
        self.db.commit()

    def tx_wal_flush(self):
        """`txWalFlush` as the opened database reports it (`SELECT settings FROM schema:database`), or None when it cannot be asked: a row without it is `not run`."""
        try:
            return int(self.bc.engine_database_settings(self.db)["arcadedb.txWalFlush"])
        except Exception:
            return None

    def query(self, sql):
        return [tuple(d.values()) for d in self.db.query("sql", sql).to_list()]

    def exec(self, sql, params=()):
        """ArcadeDB runs a command inside a transaction only: outside an explicit one, each statement is its own (autocommit)."""
        word = sql.strip().upper()
        if word == "BEGIN":
            self._tx = True
            return self.db.begin()
        if word == "COMMIT":
            self._tx = False
            return self.db.commit()
        if getattr(self, "_tx", False) or word.startswith(("CREATE", "DROP", "ALTER")):
            return self.db.command("sql", sql, *params)
        self.db.begin()
        try:
            self.db.command("sql", sql, *params)
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

    def fetch(self, sql, params=()):
        return [tuple(d.values()) for d in self.db.query("sql", sql, *params).to_list()]

    def insert_sql(self, table):
        return f"INSERT INTO {table} SET " + ", ".join(f"{c} = ?" for c, _ in tpch.TABLES[table])

    def is_syntax_error(self, exc):
        m = str(exc).lower()
        return any(
            w in m
            for w in ("syntax", "parse", "encountered", "mismatched", "unexpected", "not supported", "unsupported")
        )


from table_engine_cratedb import CrateEngine  # noqa: E402  (after the base classes: the modules import this one)
from table_engine_mongodb import MongoEngine  # noqa: E402
from table_engine_arangodb import ArangoEngine  # noqa: E402
from table_engine_surrealdb import SurrealEngine, SurrealEmbeddedEngine  # noqa: E402
from table_engine_arcadedb_server import ArcadeServerEngine  # noqa: E402
from table_engine_humemdb import HumemDBEngine  # noqa: E402

ENGINES = {
    c.name: c
    for c in (
        SQLiteEngine,
        DuckDBEngine,
        PostgresEngine,
        ArcadeEngine,
        CrateEngine,
        MongoEngine,
        ArangoEngine,
        SurrealEngine,
        SurrealEmbeddedEngine,
        ArcadeServerEngine,
        HumemDBEngine,
    )
}
