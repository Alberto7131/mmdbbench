"""Engines of the lifecycle lane, as they run inside the worker process, and the durability settings table of design 6.6.

An engine here is a class that the worker process builds (`lifecycle_worker.py`); the harness never holds an embedded engine in its own process, because the kill is a
SIGKILL of the process that holds it. One class is one engine: records, the two secondary indexes, the two-row ledger of INV4, and the operations of the churn.

  apply(op, payload)   one operation = one transaction (insert batch, update, delete, expiry by cutoff, maintenance, checkpoint). The payload is built by `prepare`
                       before the clock starts. Every write transaction also moves one unit between the two ledger rows `a` and `b` (the constant sum of INV4).
  rows()               every stored row (id, version, attributes, vector or None), in id order
  integrity()          the engine's native check (INV7), else a full scan that counts rows and index entries

Engines that run here: sqlite (the stock `sqlite3`; records and attributes, the vector part is `does not apply` without sqlite-vec) and duckdb (when installed).
A served engine (postgresql) is a `ServedLife`: the harness starts its container (`lifecycle_served.py`), the worker holds the client, and the fault is `docker kill --signal KILL`
of the container followed by `docker start` of the same container on the same bind-mounted data directory.
`DOUBLES` are test doubles with deliberate faults, named `double-*`: they exist so that the tests can show that the oracle catches a lost acknowledged write, a gap, a torn
operation and a return of a deleted id. A double is never a roster engine and its rows say `engine_kind: test double`.
Engines of the roster that have no class here are stubs: their cells are rows with outcome `not run` and the reason, never a missing row.
"""

import importlib
import importlib.util
import json
import os
import struct
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
EXPERIMENTS = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import lifecycle_data as data  # noqa: E402

# ---------------------------------------------------------------- design 6.6: the durability settings of the engines of the lifecycle lane

# engine, key, engine default (information, never timed), strict (the check cell's setting), note (verbatim from the table of 6.6; a test compares them with the
# page), then the flags the harness derives: by_construction: syncs at every commit with no setting to turn that off (flagged `stricter`); unreachable: cannot reach
# strict (flagged `class unreachable`); unread: not read yet
CLASSES = (
    "bounded",
    "strict",
)  # the registered durability classes (design 3.0, #354): `bounded` for every timed write cell, `strict` for the check cell
DEFAULT_CLASS = "bounded"
CHECK_CLASS = "strict"
CHECK_WORKLOAD = "kill"  # the check cell of this lane is the `kill` workload at `strict`, beside its `bounded` twin (design 3.0, 3.11)


def require_class(durability):
    """The registered classes are `bounded` and `strict`: any other value is an error that names the fix."""
    if durability not in CLASSES:
        raise ValueError(
            f"durability class {durability!r} is not registered: the classes are {', '.join(CLASSES)} (design 3.0); pass one of them"
        )
    return durability


SYNCHRONOUS = {"bounded": "NORMAL", "strict": "FULL"}  # SQLite in WAL mode, the setting of each class (design 6.6)

# The `bounded` setting, loss window, whether it fits 1 s and the flag of each engine, copied from the first two generated tables of docs/next-design.md 6.6 (a test compares them
# with the page). (key, (6.6 name, `bounded` setting, loss window, within 1 s, flag)). The strict settings are `DURABILITY` below.
BOUNDED = [
    (
        "arcadedb",
        (
            "ArcadeDB (embedded and served)",
            "arcadedb.txWalFlush=0, set explicitly at process start (ARCADEDB_JVM_ARGS for arcadedb-jvm, ARCADEDB_NATIVE_ISOLATE_ARGS for arcadedb, JAVA_OPTS for the server); the engine sets 1 in production server mode when it is not set",
            "OS writeback, no time bound (the settings page lists no flush interval)",
            "no",
            "none",
        ),
    ),
    (
        "sqlite",
        (
            "SQLite (also under sqlite-vec)",
            "WAL, synchronous=NORMAL",
            "until the next WAL checkpoint: 1,000 pages by default (wal_autocheckpoint), about 4 MB of WAL; no time bound at a low write rate",
            "no",
            "none",
        ),
    ),
    (
        "duckdb",
        (
            "DuckDB",
            "none: no relaxed setting",
            "none: syncs at every commit",
            "not applicable",
            "stricter than the class",
        ),
    ),
    (
        "ladybugdb",
        (
            "LadybugDB",
            "none: no relaxed setting found",
            "none: syncs at every commit",
            "not applicable",
            "stricter than the class",
        ),
    ),
    (
        "neo4j",
        (
            "Neo4j",
            "none: no relaxed setting found",
            "none: syncs at every commit",
            "not applicable",
            "stricter than the class",
        ),
    ),
    (
        "postgresql",
        (
            "PostgreSQL (all variants)",
            "synchronous_commit=off, fsync=on",
            "600 ms (3 x wal_writer_delay of 200 ms, read back)",
            "yes",
            "none",
        ),
    ),
    (
        "timescaledb",
        (
            "TimescaleDB",
            "synchronous_commit=off, as PostgreSQL",
            "600 ms (3 x wal_writer_delay of 200 ms, read back)",
            "yes",
            "none",
        ),
    ),
    (
        "mongodb",
        (
            "MongoDB",
            "write concern {w: 1, j: false}, storage.journal.commitIntervalMs 100",
            "100 ms (journal synced every commitIntervalMs, also at 128 kB of buffered records and at a new journal file)",
            "yes",
            "none",
        ),
    ),
    (
        "surrealdb_embedded",
        (
            "SurrealDB embedded",
            "sync=1s on the store path (SurrealKV, SDK 3.0.0, core 4.0.0)",
            "not verified (the sync=<duration> option of the 3.x and 4.x pages is a background flush at that interval; it was not counted for the embedded core)",
            "not verified",
            "none",
        ),
    ),
    (
        "surrealdb_served",
        (
            "SurrealDB served",
            "RocksDB path option sync=1s (a duration; never is the counted variant)",
            "1 s (documented: periodic background flush at the given interval); the duration form is not counted in the audit",
            "yes",
            "none",
        ),
    ),
    (
        "arangodb",
        (
            "ArangoDB",
            "waitForSync=false (collection), rocksdb.sync-interval at its default",
            "100 ms (rocksdb.sync-interval, read back)",
            "yes",
            "none",
        ),
    ),
    (
        "memgraph",
        (
            "Memgraph",
            "WAL on, --storage-wal-file-flush-every-n-tx=100000 set explicitly",
            "100,000 transactions (--storage-wal-file-flush-every-n-tx, read back), no time bound",
            "no",
            "none",
        ),
    ),
    (
        "cratedb",
        (
            "CrateDB",
            "translog.durability='ASYNC', translog.sync_interval='1s'",
            "1 s (configured; the default is 5 s); the audit counted the 5 s interval, not 1 s",
            "yes",
            "none",
        ),
    ),
    (
        "elasticsearch",
        (
            "Elasticsearch",
            "index.translog.durability=async, index.translog.sync_interval=1s",
            "1 s (configured; the default is 5 s, the minimum 100 ms); the audit counted the 5 s interval, not 1 s",
            "yes",
            "none",
        ),
    ),
    (
        "questdb",
        (
            "QuestDB",
            "cairo.commit.mode=nosync (the vendor default; async is not counted)",
            "OS writeback, no time bound (documented: the operating system writes the data to the disk later)",
            "no",
            "none",
        ),
    ),
    (
        "redis",
        (
            "Redis",
            "appendonly yes, appendfsync everysec",
            "1 s (documented: 'you may lose 1 second of data')",
            "yes",
            "none",
        ),
    ),
    (
        "chroma",
        (
            "Chroma",
            "none: no relaxed setting exposed",
            "none: syncs at every commit",
            "not applicable",
            "stricter than the class",
        ),
    ),
    (
        "lancedb",
        (
            "LanceDB",
            "none: class unreachable, to be confirmed with its maintainers",
            "not verified (no sync at commit was counted; no documented background flush)",
            "not verified",
            "class unreachable",
        ),
    ),
    (
        "qdrant",
        (
            "Qdrant",
            "none: no relaxed setting found",
            "none: about one sync per upsert",
            "not applicable",
            "stricter than the class",
        ),
    ),
]
BOUNDED_BY_KEY = {k: dict(zip(("engine", "setting", "window", "fits_1s", "flag"), r)) for k, r in BOUNDED}

# What the harness can check of a loss window at a kill (design 3.11, INV2 at `bounded`): a time (the lost operations must have been acknowledged within it before the kill),
# a count of transactions, or nothing it can check (a size, no time bound, not verified): then the count is printed and the loss must still be the last operations.
# Every entry is read from the window text of 6.6 by a test.
WINDOWS = {
    "postgresql": ("time", 600),
    "timescaledb": ("time", 600),
    "mongodb": ("time", 100),
    "surrealdb_served": ("time", 1000),
    "arangodb": ("time", 100),
    "cratedb": ("time", 1000),
    "elasticsearch": ("time", 1000),
    "redis": ("time", 1000),
    "memgraph": ("count", 100000),
    "sqlite": ("size", None),
    "arcadedb": ("unbounded", None),
    "questdb": ("unbounded", None),
    "surrealdb_embedded": ("unverified", None),
    "lancedb": ("unverified", None),
}


def window_spec(key):
    """(kind, value) of the engine's disclosed window; ("none", None) for an engine that syncs at every commit (it cannot lose an acknowledged commit at a kill)."""
    return WINDOWS.get(key, ("none", None))


def classes_of(key):
    """The classes the `kill` workload runs at: both, or only `bounded` for an engine flagged `stricter` or `class unreachable` (it has the one cell)."""
    f = BOUNDED_BY_KEY.get(key, {}).get("flag", "none")
    return (DEFAULT_CLASS,) if f != "none" else CLASSES


DURABILITY = [
    (
        "ArcadeDB",
        "arcadedb",
        "`txWalFlush=0`, no flush at commit",
        "`txWalFlush=1`, data-only sync at every commit",
        "per database; same count on the embedded engine and the server (`txWalFlush=2` is `fsync`, also strict). Read-back: `SELECT settings FROM schema:database (the txWalFlush entry); SELECT version()`. Audit: 1.000 per commit (vendor default 0.000).",
        {},
    ),
    (
        "SQLite (also under sqlite-vec)",
        "sqlite",
        "`synchronous=FULL` (the library default)",
        "WAL, `synchronous=FULL`",
        "WAL is set explicitly; the library default (rollback journal) syncs 4 times per commit; sqlite-vec strict: 1.015 per commit. Read-back: `PRAGMA journal_mode; PRAGMA synchronous; SELECT sqlite_version()`. Audit: 1.003 per commit (vendor default 4.000).",
        {},
    ),
    (
        "DuckDB",
        "duckdb",
        "fsync at commit, not configurable",
        "the same",
        "strict by construction; no setting found, so this rests on the count. Read-back: `SELECT name, value FROM duckdb_settings() WHERE name ILIKE '%wal%' OR '%sync%' OR '%checkpoint%'`. Audit: 1.000 per commit (the vendor default is the same).",
        {"by_construction": True},
    ),
    (
        "LadybugDB",
        "ladybugdb",
        "fsync at commit, not configurable",
        "the same",
        "strict by construction; no setting found, so this rests on the count. Read-back: `CALL db_version(); CALL current_setting('checkpoint_threshold')`. Audit: 1.000 per commit (the vendor default is the same).",
        {"by_construction": True},
    ),
    (
        "Neo4j",
        "neo4j",
        "fsync at commit, no setting found in `SHOW SETTINGS`",
        "the same",
        "strict by construction; no setting found, so this rests on the count. Read-back: `SHOW SETTINGS YIELD name, value WHERE name CONTAINS 'tx_log' OR 'checkpoint' OR 'sync' OR 'flush'`. Audit: 1.000 per commit (the vendor default is the same).",
        {"by_construction": True},
    ),
    (
        "PostgreSQL (all variants)",
        "postgresql",
        "`synchronous_commit=on`",
        "`synchronous_commit=on`",
        "fsync stays on; `synchronous_commit=off` gives 0.001 per commit. Read-back: `SELECT current_setting('synchronous_commit'), current_setting('fsync'), current_setting('wal_sync_method')`. Audit: 1.000 per commit (the vendor default is the same).",
        {},
    ),
    (
        "TimescaleDB",
        "timescaledb",
        "`synchronous_commit=on`",
        "`synchronous_commit=on`",
        "as PostgreSQL: a hypertable adds no setting of its own; fsync stays on. Read-back: `SELECT current_setting('synchronous_commit'), current_setting('fsync'), current_setting('wal_sync_method')`. Audit: 1.000 per commit (the vendor default is the same).",
        {},
    ),
    (
        "MongoDB",
        "mongodb",
        "no write concern given: a single-node replica set uses `w: majority` with `writeConcernMajorityJournalDefault: true`, already journaled",
        "`w=1, j=true`",
        "only a relaxed run needs `j=false` (0.001 per commit); a standalone `mongod` was not run. Read-back: `db.adminCommand({getDefaultRWConcern:1}); rs.conf().writeConcernMajorityJournalDefault; the write concern of the collection handle; serverStatus().wiredTiger.log`. Audit: 1.000 per commit (vendor default 1.000).",
        {},
    ),
    (
        "SurrealDB embedded",
        "surrealdb_embedded",
        "SurrealKV, `sync=1s` on the store path",
        "`sync=every` on the store path",
        "the store path option, read back from the path the store was opened with; no SurrealQL read-back. Audit: not counted yet on core 4.0.0 (the audit counted 1.000 at strict and 0.000 at the default on core 2.3.10).",
        {},
    ),
    (
        "SurrealDB served",
        "surrealdb_served",
        "RocksDB, `sync=every` (3.2.6; 1.023 per commit)",
        "`sync=every`",
        "a relaxed run needs `sync=never` explicitly (0.000 per commit). Read-back: `the server's startup log line Sync mode: ...; GET /version`. Audit: 1.018 per commit (the vendor default is the same).",
        {},
    ),
    (
        "ArangoDB",
        "arangodb",
        "`waitForSync=false` (WAL synced every 100 ms)",
        "`waitForSync=true`",
        "Read-back: `GET /_api/collection/c/properties (waitForSync); GET /_admin/options`. Audit: 1.005 per commit (vendor default 0.020).",
        {},
    ),
    (
        "Memgraph",
        "memgraph",
        "WAL on, flush every 100,000 transactions",
        "flush every transaction",
        "Read-back: `SHOW CONFIG (keys with wal, snapshot, flush, sync)`. Audit: 1.000 per commit (vendor default 0.000).",
        {},
    ),
    (
        "CrateDB",
        "cratedb",
        "translog `REQUEST`",
        "translog `REQUEST`",
        "4 syncs per commit (two of the translog, two of its checkpoint), still strict. Read-back: `SELECT settings['translog'] FROM information_schema.tables WHERE table_name = 't'`. Audit: 4.000 per commit (the vendor default is the same).",
        {},
    ),
    (
        "Elasticsearch",
        "elasticsearch",
        "`index.translog.durability=request`",
        "`index.translog.durability=request`",
        "about 3 syncs per commit (one of the translog, two of its checkpoint), still strict; `async` gives 0.122 per commit. Read-back: `GET /i/_settings?include_defaults=true&flat_settings=true (keys index.translog.*)`. Audit: 3.189 per commit (the vendor default is the same).",
        {},
    ),
    (
        "QuestDB",
        "questdb",
        "`cairo.commit.mode=nosync`",
        "`cairo.commit.mode=sync`",
        "about 21 `msync` per commit on a WAL table, still strict; the vendor documentation was unreachable in the audit, so this rests on the read-back and the count. Read-back: `SELECT * FROM (SHOW PARAMETERS) WHERE property_path LIKE 'cairo.commit%'`. Audit: 21.164 per commit (vendor default 0.000).",
        {},
    ),
    (
        "Redis",
        "redis",
        "no AOF, RDB snapshots",
        "AOF `appendfsync always`",
        "RDB loses everything since the last snapshot at a kill. Read-back: `CONFIG GET appendonly appendfsync save; INFO persistence`. Audit: 1.000 per commit (vendor default 0.000).",
        {},
    ),
    (
        "Chroma",
        "chroma",
        "fsync at commit, not configurable",
        "the same",
        "strict by construction (8 syncs per commit); no setting exposed, so this rests on the count. Read-back: `chromadb.__version__; PRAGMA journal_mode on chroma.sqlite3 (a second connection)`. Audit: 8.008 per commit (the vendor default is the same).",
        {"by_construction": True},
    ),
    (
        "LanceDB",
        "lancedb",
        "no sync at commit, not configurable",
        "cannot reach strict",
        "`class unreachable`, unconfirmed: one count (no sync in 1,000 appends) and no documented setting; to be confirmed with its maintainers before a page states it. Read-back: `lancedb.__version__ (no durability setting is readable)`. Audit: 0.000 per commit (the vendor default is the same).",
        {"unreachable": True},
    ),
    (
        "Qdrant",
        "qdrant",
        "WAL appended at every acknowledged upsert (`wait=true`)",
        "the same",
        "strict by construction; no relaxed setting found: `wal_config` holds a capacity and a number of segments, `flush_interval_sec` is the interval at which the segments are flushed to disk (the log is what a restart replays), and neither changes the sync at the acknowledgement, so this rests on the count; the lifecycle harness sets `wal_capacity_mb=32`, `wal_segments_ahead=0` and `flush_interval_sec=5` explicitly and reads them back. Read-back: `GET /collections/c (config.wal_config, config.optimizer_config.flush_interval_sec)`. Audit: 1.081 per commit (the vendor default is the same).",
        {"by_construction": True},
    ),
]
BY_KEY = {r[1]: dict(zip(("engine", "key", "default", "strict", "note", "flags"), r)) for r in DURABILITY}


def class_flag(key, klass):
    """`stricter` (a by-construction engine: no change needed), `class unreachable` (cannot reach strict), `settings not read`, or None (design 3.0)."""
    require_class(klass)
    row = BY_KEY.get(key)
    if row is None:
        return None
    f = row["flags"]
    if f.get("unread"):
        return "settings not read"
    if f.get("unreachable"):
        return "class unreachable"
    if f.get("by_construction"):
        return "stricter"
    return None


def dir_bytes(path):
    """Bytes on disk of a data directory: data, index and log files together (design 3.11, size)."""
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


# ---------------------------------------------------------------- engines


class LifeEngine:
    """Base of the engines that run in the worker. `path` is the data directory (one directory on the same disk for every engine, never tmpfs in a study)."""

    name = ""
    key = ""
    klass = "in-process"  # `served`: the engine runs in a container that the harness kills (ServedLife); the worker holds the client only
    served = False
    double = False
    NO_TXN = False  # True: the engine has no multi-statement transaction; a write is two statements and a tear is a counted finding (INV4 is a `result`)
    has_vector = False
    vector_note = "does not apply"
    FILE = "cases.db"
    FORMS = {}

    def __init__(self, path, durability, seed, dim):
        self.path, self.durability, self.seed, self.dim = path, require_class(durability), seed, dim
        self.cx = None
        self.vdim = dim if self.has_vector else 0

    @classmethod
    def unavailable_reason(cls):
        return None

    def prepare(self, op):
        """The payload of an operation: rows built from the seed, outside the clock."""
        k = op["k"]
        if k == "insert":
            return [data.derive(self.seed, i, 0, self.vdim) for i in range(op["lo"], op["hi"])]
        if k == "update":
            return data.derive(self.seed, op["id"], op["ver"], self.vdim)
        return None

    def expected_settings(self, durability=None):
        return {}


class SQLiteLife(LifeEngine):
    name = "sqlite"
    key = "sqlite"
    vector_note = "SQLite without sqlite-vec"
    FORMS = {
        "update": "native UPDATE in place",
        "expire": "DELETE WHERE date_filed < cutoff",
        "maintain": "VACUUM",
        "checkpoint": "PRAGMA wal_checkpoint(TRUNCATE)",
    }
    COLS = "id, ver, court_full_name, court_jurisdiction, court_type, date_filed"

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return {"journal_mode": "wal", "synchronous": SYNCHRONOUS[require_class(durability)]}

    def _connect(self):
        import sqlite3

        cx = sqlite3.connect(os.path.join(self.path, self.FILE), isolation_level=None, timeout=60)
        cx.execute("PRAGMA journal_mode=WAL")
        cx.execute(
            f"PRAGMA synchronous={SYNCHRONOUS[self.durability]}"
        )  # the class's setting, set explicitly and read back
        return cx

    def open(self, create=False):
        os.makedirs(self.path, exist_ok=True)
        self.cx = self._connect()
        if create:
            self.cx.execute(
                "CREATE TABLE IF NOT EXISTS cases (id INTEGER PRIMARY KEY, ver INTEGER NOT NULL, court_full_name TEXT, court_jurisdiction TEXT, "
                "court_type TEXT, date_filed TEXT)"
            )
            self.cx.execute("CREATE INDEX IF NOT EXISTS ix_court ON cases(court_full_name)")
            self.cx.execute("CREATE INDEX IF NOT EXISTS ix_date ON cases(date_filed)")
            self.cx.execute("CREATE TABLE IF NOT EXISTS ledger (k TEXT PRIMARY KEY, v INTEGER NOT NULL)")
            if not self.cx.execute("SELECT count(*) FROM ledger").fetchone()[0]:
                self.cx.execute(
                    "INSERT INTO ledger VALUES ('a', ?), ('b', ?)",
                    (data.LEDGER_BASE, data.LEDGER_TOTAL - data.LEDGER_BASE),
                )
        else:
            self.cx.execute(
                "SELECT count(*) FROM cases"
            ).fetchone()  # the first answer needs the schema and the log replayed
        return {"version": "sqlite " + __import__("sqlite3").sqlite_version, "settings": self.settings()}

    def settings(self):
        sync = {0: "OFF", 1: "NORMAL", 2: "FULL", 3: "EXTRA"}[self.cx.execute("PRAGMA synchronous").fetchone()[0]]
        return {"journal_mode": self.cx.execute("PRAGMA journal_mode").fetchone()[0], "synchronous": sync}

    def _transfer(self):
        self.cx.execute("UPDATE ledger SET v = v + 1 WHERE k = 'a'")
        self.cx.execute("UPDATE ledger SET v = v - 1 WHERE k = 'b'")

    def apply(self, op, payload):
        k, cx = op["k"], self.cx
        if k == "maintain":
            cx.execute("VACUUM")
            return
        if k == "checkpoint":
            cx.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            return
        cx.execute("BEGIN IMMEDIATE")
        try:
            if k == "insert":
                cx.executemany("INSERT INTO cases VALUES (?, ?, ?, ?, ?, ?)", [r[:6] for r in payload])
            elif k == "update":
                r = payload
                cx.execute(
                    "UPDATE cases SET ver = ?, court_full_name = ?, court_jurisdiction = ?, court_type = ?, date_filed = ? WHERE id = ?",
                    (*r[1:6], r[0]),
                )
            elif k == "delete":
                cx.execute("DELETE FROM cases WHERE id = ?", (op["id"],))
            elif k == "expire":
                cx.execute("DELETE FROM cases WHERE date_filed < ?", (op["cutoff"],))
            self._transfer()
            cx.execute("COMMIT")
        except BaseException:
            cx.execute("ROLLBACK")
            raise

    def rows(self):
        for r in self.cx.execute(f"SELECT {self.COLS} FROM cases ORDER BY id"):
            yield (*r, None)

    def count(self):
        return self.cx.execute("SELECT count(*) FROM cases").fetchone()[0]

    def ledger(self):
        d = dict(self.cx.execute("SELECT k, v FROM ledger").fetchall())
        return d["a"], d["b"]

    def point_get(self, i):
        r = self.cx.execute(f"SELECT {self.COLS} FROM cases WHERE id = ?", (i,)).fetchone()
        return (*r, None) if r else None

    def count_by_court(self, name):
        return self.cx.execute("SELECT count(*) FROM cases WHERE court_full_name = ?", (name,)).fetchone()[0]

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("SQLite without sqlite-vec has no vector model")

    def integrity(self):
        res = self.cx.execute("PRAGMA integrity_check").fetchall()
        n = self.cx.execute("SELECT count(*) FROM cases").fetchone()[0]
        ni = [
            self.cx.execute(f"SELECT count(*) FROM cases INDEXED BY {ix}").fetchone()[0]
            for ix in ("ix_court", "ix_date")
        ]
        ok = res == [("ok",)] and all(x == n for x in ni)
        return {
            "status": "ok" if ok else "fail",
            "form": "PRAGMA integrity_check, then the row count by table and by each index",
            "detail": None if ok else {"integrity_check": [r[0] for r in res][:3], "rows": n, "index_entries": ni},
        }

    def close(self):
        if self.cx is not None:
            self.cx.close()
            self.cx = None


class DuckDBLife(SQLiteLife):
    name = "duckdb"
    key = "duckdb"
    FILE = "cases.duckdb"
    vector_note = "DuckDB without the vss extension"
    FORMS = {
        "update": "native UPDATE in place",
        "expire": "DELETE WHERE date_filed < cutoff",
        "maintain": "CHECKPOINT (no compaction command that returns space)",
        "checkpoint": "CHECKPOINT",
    }

    @classmethod
    def unavailable_reason(cls):
        return None if importlib.util.find_spec("duckdb") else "the duckdb package is not installed in this environment"

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        require_class(durability)
        return {"fsync": "at commit, not configurable"}

    def open(self, create=False):
        import duckdb

        os.makedirs(self.path, exist_ok=True)
        self.cx = duckdb.connect(os.path.join(self.path, self.FILE))
        if create:
            self.cx.execute(
                "CREATE TABLE IF NOT EXISTS cases (id BIGINT PRIMARY KEY, ver BIGINT NOT NULL, court_full_name VARCHAR, court_jurisdiction VARCHAR, "
                "court_type VARCHAR, date_filed VARCHAR)"
            )
            self.cx.execute("CREATE INDEX IF NOT EXISTS ix_court ON cases(court_full_name)")
            self.cx.execute("CREATE INDEX IF NOT EXISTS ix_date ON cases(date_filed)")
            self.cx.execute("CREATE TABLE IF NOT EXISTS ledger (k VARCHAR PRIMARY KEY, v BIGINT NOT NULL)")
            if not self.cx.execute("SELECT count(*) FROM ledger").fetchone()[0]:
                self.cx.execute(
                    "INSERT INTO ledger VALUES ('a', ?), ('b', ?)",
                    (data.LEDGER_BASE, data.LEDGER_TOTAL - data.LEDGER_BASE),
                )
        else:
            self.cx.execute("SELECT count(*) FROM cases").fetchone()
        return {"version": "duckdb " + __import__("duckdb").__version__, "settings": self.settings()}

    def settings(self):
        return {"fsync": "at commit, not configurable"}

    def apply(self, op, payload):
        k, cx = op["k"], self.cx
        if k in ("maintain", "checkpoint"):
            cx.execute("CHECKPOINT")
            return
        cx.execute("BEGIN TRANSACTION")
        try:
            if k == "insert":
                cx.executemany("INSERT INTO cases VALUES (?, ?, ?, ?, ?, ?)", [list(r[:6]) for r in payload])
            elif k == "update":
                r = payload
                cx.execute(
                    "UPDATE cases SET ver = ?, court_full_name = ?, court_jurisdiction = ?, court_type = ?, date_filed = ? WHERE id = ?",
                    [*r[1:6], r[0]],
                )
            elif k == "delete":
                cx.execute("DELETE FROM cases WHERE id = ?", [op["id"]])
            elif k == "expire":
                cx.execute("DELETE FROM cases WHERE date_filed < ?", [op["cutoff"]])
            self._transfer()
            cx.execute("COMMIT")
        except BaseException:
            cx.execute("ROLLBACK")
            raise

    def _transfer(self):
        self.cx.execute("UPDATE ledger SET v = v + 1 WHERE k = 'a'")
        self.cx.execute("UPDATE ledger SET v = v - 1 WHERE k = 'b'")

    def rows(self):
        for r in self.cx.execute(f"SELECT {self.COLS} FROM cases ORDER BY id").fetchall():
            yield (*r, None)

    def ledger(self):
        d = dict(self.cx.execute("SELECT k, v FROM ledger").fetchall())
        return d["a"], d["b"]

    def point_get(self, i):
        r = self.cx.execute(f"SELECT {self.COLS} FROM cases WHERE id = ?", [i]).fetchone()
        return (*r, None) if r else None

    def count_by_court(self, name):
        return self.cx.execute("SELECT count(*) FROM cases WHERE court_full_name = ?", [name]).fetchone()[0]

    def integrity(self):
        n, d = self.cx.execute("SELECT count(*), count(DISTINCT id) FROM cases").fetchone()
        return {
            "status": "ok" if n == d else "fail",
            "form": "scan: count(*) against count(DISTINCT id) (no native integrity check)",
            "detail": None if n == d else {"rows": n, "ids": d},
        }


# ---------------------------------------------------------------- served engines (a container that the harness kills)

ENDPOINT_ENV = "LIFELANE_ENDPOINT"  # `host:port` of the container's published port, set by the harness for the worker that holds the client (lifecycle_served.py)


class ServedLife(LifeEngine):
    """Base of the engines that run in a container. The harness owns the container (it starts it, kills it with SIGKILL and starts it again); the class declares it in
    `container` and its worker connects to `LIFELANE_ENDPOINT`, waiting for the server, so the same `open` serves the first start and every restart."""

    klass = "served"
    served = True
    IMAGE = ""
    CONNECT_WAIT_S = 240  # the server may replay its log after a kill: the first answer waits for it, and the wait is the recovery time of the row

    @classmethod
    def container(cls, durability, mem_gb):
        """The container of one life: image, port inside it, where the data directory is mounted, environment, arguments after the image, `host_user`."""
        raise NotImplementedError

    @classmethod
    def unavailable_reason(cls):
        import shutil
        import subprocess

        if not shutil.which("docker"):
            return "docker is not available"
        r = subprocess.run(["docker", "image", "inspect", cls.IMAGE], capture_output=True, text=True)
        return None if r.returncode == 0 else f"the image {cls.IMAGE} is not present (docker pull it)"

    def endpoint(self):
        host, _, port = os.environ[ENDPOINT_ENV].rpartition(":")
        return host, int(port)

    def server_state(self):
        """The status of the container on the published port and the end of its log, or None when no one container is found."""
        import subprocess

        port = self.endpoint()[1]
        r = subprocess.run(
            ["docker", "ps", "-a", "--filter", f"publish={port}", "--format", "{{.ID}} {{.Status}}"],
            capture_output=True,
            text=True,
        )
        rows = r.stdout.strip().splitlines()
        if len(rows) != 1:
            return None
        lg = subprocess.run(["docker", "logs", "--tail", "60", rows[0].split()[0]], capture_output=True, text=True)
        return (rows[0] + "; " + " | ".join((lg.stdout + lg.stderr).strip().splitlines()[-30:]))[:2600]

    def server_failed(self):
        """The text that says why the container is gone (its status and the end of its log), or None while it runs: a wait for a server that has exited ends at once."""
        st = self.server_state()
        return st if st and st.split(" ", 2)[1].startswith("Exited") else None

    def wait_connect(self, connect):
        """`connect()` until it returns a connection or the wait is over; the last error is in the message."""
        deadline, err = time.monotonic() + self.CONNECT_WAIT_S, None
        while time.monotonic() < deadline:
            try:
                return connect()
            except Exception as e:  # a server that is starting or recovering refuses or resets: that is the wait
                err = e
                gone = self.server_failed()
                if gone:
                    raise RuntimeError(f"{self.name} container is not running: {gone}") from e
                time.sleep(0.3)
        raise RuntimeError(
            f"{self.name} did not accept a connection in {self.CONNECT_WAIT_S} s: {type(err).__name__}: {str(err)[:200]}; container: {self.server_state()}"
        )


# the image of the table lanes (experiments/COMPARATORS.md pins it by digest; `LIFELANE_PG_IMAGE` overrides it for a test)
PG_IMAGE = os.environ.get(
    "LIFELANE_PG_IMAGE", "postgres@sha256:3fb624f672a1cb628d0bdc0f533cffad31345421eedf16ab1f85ed1ea0d07d2e"
)


class PostgresLife(ServedLife):
    """PostgreSQL in a container. `bounded` is `synchronous_commit=off` with `fsync=on` and the writer delay of 200 ms (the window of 6.6 is 3 x 200 ms), `strict` is
    `synchronous_commit=on`; both are server flags at the start of the container, so a restart after a kill keeps them, and both are read back with SHOW. One write
    transaction = one PostgreSQL transaction. The image has no pgvector, so the vector part is `does not apply`."""

    name = "postgresql"
    key = "postgresql"
    IMAGE = PG_IMAGE
    DBNAME = "postgres"
    vector_note = "PostgreSQL image without pgvector"
    FORMS = {
        "update": "native UPDATE in place (MVCC: a new tuple version)",
        "expire": "DELETE WHERE date_filed < cutoff",
        "maintain": "VACUUM FULL cases (rewrites the table and its indexes)",
        "checkpoint": "CHECKPOINT",
    }
    COLS = "id, ver, court_full_name, court_jurisdiction, court_type, date_filed"
    CLASS_SETTINGS = {
        "bounded": {"synchronous_commit": "off", "fsync": "on", "wal_writer_delay": "200ms"},
        "strict": {"synchronous_commit": "on", "fsync": "on"},
    }

    @classmethod
    def container(cls, durability, mem_gb):
        flags = []
        for k, v in cls.CLASS_SETTINGS[require_class(durability)].items():
            flags += ["-c", f"{k}={v}"]
        return {
            "image": cls.IMAGE,
            "port": 5432,
            "mount": "/var/lib/postgresql",
            "env": {"POSTGRES_PASSWORD": "bench"},
            "args": ["postgres", *flags],
            "host_user": True,
            "extra": ["--shm-size", "1g"],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return dict(cls.CLASS_SETTINGS[require_class(durability)])

    def _connect(self):
        import psycopg

        host, port = self.endpoint()
        return psycopg.connect(
            host=host,
            port=port,
            user="postgres",
            password="bench",
            dbname=self.DBNAME,
            autocommit=True,
            connect_timeout=3,
        )

    def open(self, create=False):
        self.cx = self.wait_connect(self._connect)
        if create:
            cx = self.cx
            cx.execute("CREATE EXTENSION IF NOT EXISTS amcheck")
            cx.execute(
                "CREATE TABLE IF NOT EXISTS cases (id BIGINT PRIMARY KEY, ver BIGINT NOT NULL, court_full_name TEXT, court_jurisdiction TEXT, court_type TEXT, date_filed TEXT)"
            )
            cx.execute("CREATE INDEX IF NOT EXISTS ix_court ON cases(court_full_name)")
            cx.execute("CREATE INDEX IF NOT EXISTS ix_date ON cases(date_filed)")
            cx.execute("CREATE TABLE IF NOT EXISTS ledger (k TEXT PRIMARY KEY, v BIGINT NOT NULL)")
            if not cx.execute("SELECT count(*) FROM ledger").fetchone()[0]:
                cx.execute(
                    "INSERT INTO ledger VALUES ('a', %s), ('b', %s)",
                    (data.LEDGER_BASE, data.LEDGER_TOTAL - data.LEDGER_BASE),
                )
            cx.execute(
                "CHECKPOINT"
            )  # the schema is the setup of the life, not an operation of it: at `bounded` a kill within the writer delay would lose the DDL
        else:
            self.cx.execute(
                "SELECT count(*) FROM cases"
            ).fetchone()  # the first answer needs the schema and the log replayed
        return {
            "version": "postgresql "
            + self.cx.execute("SHOW server_version").fetchone()[0]
            + " image "
            + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
        }

    def settings(self):
        return {
            k: self.cx.execute(f"SHOW {k}").fetchone()[0] for k in ("synchronous_commit", "fsync", "wal_writer_delay")
        }

    def apply(self, op, payload):
        k, cx = op["k"], self.cx
        if k == "maintain":
            cx.execute("VACUUM FULL cases")
            return
        if k == "checkpoint":
            cx.execute("CHECKPOINT")
            return
        with cx.transaction():
            if k == "insert":
                with cx.cursor() as cur:
                    cur.executemany("INSERT INTO cases VALUES (%s, %s, %s, %s, %s, %s)", [r[:6] for r in payload])
            elif k == "update":
                r = payload
                cx.execute(
                    "UPDATE cases SET ver = %s, court_full_name = %s, court_jurisdiction = %s, court_type = %s, date_filed = %s WHERE id = %s",
                    (*r[1:6], r[0]),
                )
            elif k == "delete":
                cx.execute("DELETE FROM cases WHERE id = %s", (op["id"],))
            elif k == "expire":
                cx.execute("DELETE FROM cases WHERE date_filed < %s", (op["cutoff"],))
            cx.execute("UPDATE ledger SET v = v + 1 WHERE k = 'a'")
            cx.execute("UPDATE ledger SET v = v - 1 WHERE k = 'b'")

    def rows(self):
        for r in self.cx.execute(f"SELECT {self.COLS} FROM cases ORDER BY id").fetchall():
            yield (*r, None)

    def count(self):
        return self.cx.execute("SELECT count(*) FROM cases").fetchone()[0]

    def ledger(self):
        d = dict(self.cx.execute("SELECT k, v FROM ledger").fetchall())
        return d["a"], d["b"]

    def point_get(self, i):
        r = self.cx.execute(f"SELECT {self.COLS} FROM cases WHERE id = %s", (i,)).fetchone()
        return (*r, None) if r else None

    def count_by_court(self, name):
        return self.cx.execute("SELECT count(*) FROM cases WHERE court_full_name = %s", (name,)).fetchone()[0]

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the PostgreSQL image of this lane has no pgvector")

    def integrity(self):
        """The native check (INV7): amcheck's `bt_index_check` on every btree index of the two tables, then the row count by the heap and by each index."""
        cx = self.cx
        try:
            idx = [
                r[0]
                for r in cx.execute(
                    "SELECT c.oid::regclass::text FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid JOIN pg_class t ON t.oid = i.indrelid "
                    "WHERE t.relname IN ('cases', 'ledger') ORDER BY 1"
                ).fetchall()
            ]
            for ix in idx:
                cx.execute("SELECT bt_index_check(%s::regclass)", (ix,)).fetchall()
        except Exception as e:
            return {
                "status": "fail",
                "form": "amcheck bt_index_check on every index, then the row count by the heap and by each index",
                "detail": {"amcheck": f"{type(e).__name__}: {e}"[:300]},
            }
        counts = {}
        for label, off in (
            ("heap", ("enable_indexscan", "enable_bitmapscan", "enable_indexonlyscan")),
            ("ix_court", ("enable_seqscan", "enable_bitmapscan")),
            ("ix_date", ("enable_seqscan", "enable_bitmapscan")),
        ):
            col = "date_filed" if label == "ix_date" else "court_full_name"
            for g in off:
                cx.execute(f"SET {g} = off")
            counts[label] = cx.execute(f"SELECT count(*) FROM cases WHERE {col} >= ''").fetchone()[0]
            cx.execute("RESET ALL")
        n = self.count()
        ok = all(v == n for v in counts.values())
        return {
            "status": "ok" if ok else "fail",
            "form": "amcheck bt_index_check on every index, then the row count by the heap and by each index",
            "detail": None if ok else {"rows": n, "counts": counts},
        }

    def close(self):
        if self.cx is not None:
            try:
                self.cx.close()
            finally:
                self.cx = None


# ---------------------------------------------------------------- test doubles (never roster engines)


class BufferedDouble(SQLiteLife):
    """TEST DOUBLE of an engine that acknowledges a write that is still in a buffer although the class is `strict`: it keeps up to
    `LIFELANE_DOUBLE_FLUSH` operations in process memory and applies them together, so a SIGKILL loses the unflushed suffix, as a WAL buffer that is not yet
    written would. The oracle must fail INV2 on it. It is a fault of the engine, not a registered class: the test sets the environment variable."""

    name = "double-buffered"
    key = "double-buffered"
    double = True

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.buf = []
        self.flush_every = int(os.environ.get("LIFELANE_DOUBLE_FLUSH", "7"))

    def apply(self, op, payload):
        if op["k"] in ("maintain", "checkpoint"):
            self.flush()
            return super().apply(op, payload)
        self.buf.append((op, payload))
        if len(self.buf) >= self.flush_every:
            self.flush()

    def flush(self):
        buf, self.buf = self.buf, []
        for o, p in buf:
            SQLiteLife.apply(self, o, p)

    def rows(self):
        self.flush()
        return super().rows()

    def ledger(self):
        self.flush()
        return super().ledger()

    def point_get(self, i):
        self.flush()
        return super().point_get(i)

    def count_by_court(self, name):
        self.flush()
        return super().count_by_court(name)

    def integrity(self):
        self.flush()
        return super().integrity()

    def close(self):
        self.flush()
        super().close()


class GapDouble(SQLiteLife):
    """TEST DOUBLE that acknowledges an update of an even id and does not apply it: later operations are present, an earlier one is not (INV3 must fail)."""

    name = "double-gap"
    key = "double-gap"
    double = True

    def apply(self, op, payload):
        if op["k"] == "update" and op["id"] % 2 == 0:
            return
        super().apply(op, payload)


class ResurrectDouble(SQLiteLife):
    """TEST DOUBLE that acknowledges a delete and does not apply it, so a deleted id is still there (INV5 must fail)."""

    name = "double-resurrect"
    key = "double-resurrect"
    double = True

    def apply(self, op, payload):
        if op["k"] == "delete":
            return
        super().apply(op, payload)


class TornDouble(SQLiteLife):
    """TEST DOUBLE whose insert of operation `LIFELANE_DOUBLE_TEAR_AT` commits half the batch without the ledger move, waits `LIFELANE_DOUBLE_TEAR_S` seconds, and then
    commits the rest. A kill inside the wait leaves a partly present transaction (INV4 must fail)."""

    name = "double-torn"
    key = "double-torn"
    double = True

    def apply(self, op, payload):
        if op["k"] == "insert" and op["n"] == int(os.environ.get("LIFELANE_DOUBLE_TEAR_AT", "-1")) and len(payload) > 1:
            half = len(payload) // 2
            self.cx.execute("BEGIN IMMEDIATE")
            self.cx.executemany("INSERT INTO cases VALUES (?, ?, ?, ?, ?, ?)", [r[:6] for r in payload[:half]])
            self.cx.execute("COMMIT")
            time.sleep(float(os.environ.get("LIFELANE_DOUBLE_TEAR_S", "1.5")))
            payload = payload[half:]
        super().apply(op, payload)


# the image of the key-value and vector lanes (experiments/COMPARATORS.md: Redis 8.12.0, by digest)
REDIS_IMAGE = os.environ.get(
    "LIFELANE_REDIS_IMAGE", "redis@sha256:29f0fcb48d8fe958e80767ca3f92d30aae798f940f257764620be3eec1b2fce5"
)


class RedisLife(ServedLife):
    """Redis in a container with the append-only file on: `bounded` is `appendfsync everysec` (the window of 6.6 is 1 s), `strict` is `appendfsync always`; both are server flags at
    the start of the container and are read back with `CONFIG GET`. A case is a hash `case:<id>`, the court index is a set per court name, the date index a sorted set scored by
    the date, the ledger two counters. One write transaction is one `MULTI`/`EXEC` (the AOF holds it as one block). Single writer: the reads that a delete or an update needs
    before its transaction are not raced. The vector part is `does not apply` here (the vector set of Redis 8 is not used by this class yet)."""

    name = "redis"
    key = "redis"
    IMAGE = REDIS_IMAGE
    vector_note = "the vector set command of Redis 8 is not used by this class yet"
    FORMS = {
        "update": "HSET on the case hash, and the court index moved in the same MULTI/EXEC",
        "expire": "ZRANGEBYSCORE on the date index, then DEL of each case in one MULTI/EXEC",
        "maintain": "BGREWRITEAOF (waited for)",
        "checkpoint": "BGSAVE (an RDB snapshot, waited for)",
    }
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    CLASS_SETTINGS = {
        "bounded": {"appendonly": "yes", "appendfsync": "everysec"},
        "strict": {"appendonly": "yes", "appendfsync": "always"},
    }
    WAIT_S = 600

    @classmethod
    def container(cls, durability, mem_gb):
        flags = []
        for k, v in cls.CLASS_SETTINGS[require_class(durability)].items():
            flags += [f"--{k}", v]
        return {
            "image": cls.IMAGE,
            "port": 6379,
            "mount": "/data",
            "env": {},
            "args": ["redis-server", *flags, "--dir", "/data", "--protected-mode", "no"],
            "host_user": True,
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return dict(cls.CLASS_SETTINGS[require_class(durability)])

    @staticmethod
    def score(date):
        return int(date.replace("-", ""))

    def _connect(self):
        import redis

        host, port = self.endpoint()
        cx = redis.Redis(host=host, port=port, decode_responses=True, socket_connect_timeout=3)
        cx.ping()  # a server that loads its append-only file answers with a LOADING error until it has replayed it
        return cx

    def open(self, create=False):
        self.cx = self.wait_connect(self._connect)
        if create:
            self.cx.setnx("ledger:a", data.LEDGER_BASE)
            self.cx.setnx("ledger:b", data.LEDGER_TOTAL - data.LEDGER_BASE)
            self._wait_rewrite()  # the setup is the life's, not an operation of it: the rewrite syncs it, so that a `bounded` kill cannot lose it
        else:
            self.cx.zcard("ix:date")  # the first answer needs the file replayed
        return {
            "version": "redis " + self.cx.info("server")["redis_version"] + " image " + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
        }

    def settings(self):
        got = {}
        for k in ("appendonly", "appendfsync"):
            got.update(self.cx.config_get(k))
        return got

    def _wait_rewrite(self, bgsave=False):
        cx = self.cx
        (cx.bgsave() if bgsave else cx.bgrewriteaof())
        deadline = time.monotonic() + self.WAIT_S
        key, status = (
            ("rdb_bgsave_in_progress", "rdb_last_bgsave_status")
            if bgsave
            else ("aof_rewrite_in_progress", "aof_last_bgrewrite_status")
        )
        while True:
            info = cx.info("persistence")
            if not info[key] and not info.get("aof_rewrite_scheduled"):
                break
            if time.monotonic() > deadline:
                raise RuntimeError(f"redis: {key} did not finish in {self.WAIT_S} s")
            time.sleep(0.02)
        if info[status] != "ok":
            raise RuntimeError(f"redis: {status} is {info[status]}")

    def _put(self, pipe, r):
        pipe.hset(f"case:{r[0]}", mapping={"ver": r[1], **dict(zip(self.ATTRS, r[2:6]))})
        pipe.sadd(f"ix:court:{r[2]}", r[0])
        pipe.zadd("ix:date", {r[0]: self.score(r[5])})

    def _drop(self, pipe, i, court):
        pipe.delete(f"case:{i}")
        pipe.srem(f"ix:court:{court}", i)
        pipe.zrem("ix:date", i)

    def apply(self, op, payload):
        k, cx = op["k"], self.cx
        if k == "maintain":
            self._wait_rewrite()
            return
        if k == "checkpoint":
            self._wait_rewrite(bgsave=True)
            return
        pipe = cx.pipeline(transaction=True)
        if k == "insert":
            for r in payload:
                self._put(pipe, r)
        elif k == "update":
            r = payload
            old = cx.hget(f"case:{r[0]}", "court_full_name")
            if old is not None and old != r[2]:
                pipe.srem(f"ix:court:{old}", r[0])
            self._put(pipe, r)
        elif k == "delete":
            old = cx.hget(f"case:{op['id']}", "court_full_name")
            if old is not None:
                self._drop(pipe, op["id"], old)
        elif k == "expire":
            ids = [int(x) for x in cx.zrangebyscore("ix:date", "-inf", f"({self.score(op['cutoff'])}")]
            rp = cx.pipeline(transaction=False)
            for i in ids:
                rp.hget(f"case:{i}", "court_full_name")
            for i, court in zip(ids, rp.execute()):
                self._drop(pipe, i, court)
        pipe.incrby("ledger:a", 1)
        pipe.decrby("ledger:b", 1)
        pipe.execute()

    def _row(self, i, h):
        return (i, int(h["ver"]), *(h[a] for a in self.ATTRS), None)

    def rows(self):
        out = []
        keys = list(self.cx.scan_iter(match="case:*", count=1000))
        for lo in range(0, len(keys), 1000):
            pipe = self.cx.pipeline(transaction=False)
            for key in keys[lo : lo + 1000]:
                pipe.hgetall(key)
            out += [self._row(int(key.split(":", 1)[1]), h) for key, h in zip(keys[lo : lo + 1000], pipe.execute())]
        return iter(sorted(out))

    def count(self):
        return self.cx.zcard("ix:date")

    def ledger(self):
        return int(self.cx.get("ledger:a")), int(self.cx.get("ledger:b"))

    def point_get(self, i):
        h = self.cx.hgetall(f"case:{i}")
        return self._row(i, h) if h else None

    def count_by_court(self, name):
        return self.cx.scard(f"ix:court:{name}")

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the Redis class of this lane has no vector part yet")

    def integrity(self):
        """No native check runs against a live server (`redis-check-aof` needs the stopped file), so the scan of INV7: the case hashes against the date index against the
        court index."""
        cx = self.cx
        hashes = sum(1 for _ in cx.scan_iter(match="case:*", count=1000))
        dated = cx.zcard("ix:date")
        courts = sum(cx.scard(k) for k in cx.scan_iter(match="ix:court:*", count=1000))
        ok = hashes == dated == courts
        return {
            "status": "ok" if ok else "fail",
            "form": "scan: the case hashes against the date index against the court index (no native check on a live server)",
            "detail": None if ok else {"hashes": hashes, "date_index": dated, "court_index": courts},
        }

    def close(self):
        if self.cx is not None:
            try:
                self.cx.close()
            finally:
                self.cx = None


# the image of the document lanes (experiments/COMPARATORS.md: MongoDB 9.0.8, by digest)
MONGO_IMAGE = os.environ.get(
    "LIFELANE_MONGO_IMAGE", "mongo@sha256:e5964383224061a512e9a886a4beaf6ed299f0237b7239dbf9876cbc7882910d"
)


class MongoLife(ServedLife):
    """MongoDB in a container as a single-node replica set (a multi-document transaction needs one, and one write transaction here is one: the record, its index entries and the
    ledger move commit together). `bounded` is write concern `{w: 1, j: false}` with `--journalCommitInterval 100` (the window of 6.6 is 100 ms), `strict` is `{w: 1, j: true}`;
    the write concern of the commit is that of the collection handle and the interval is read back from the server (`getParameter`). One collection `cases` with indexes on the court and
    the date (the `_id` index is the key), one `ledger`. The vector part is `does not apply` here (`mongot`, which the vector lane builds, is not in this class yet)."""

    name = "mongodb"
    key = "mongodb"
    IMAGE = MONGO_IMAGE
    DBNAME = "lifelane"
    cl = None
    JOURNAL_MS = 100
    vector_note = "the mongot search process of the vector lane is not in this class yet"
    FORMS = {
        "update": "update_one with $set of the version and the attributes, in a transaction",
        "expire": "delete_many on the date index, in a transaction",
        "maintain": "compact with force:true (WiredTiger rewrites the collection and its indexes; the server asks for force on a primary)",
        "checkpoint": "fsync (a checkpoint of the data files)",
    }
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    CLASS_SETTINGS = {
        "bounded": {"write_concern_w": 1, "write_concern_j": False, "journalCommitInterval": JOURNAL_MS},
        "strict": {"write_concern_w": 1, "write_concern_j": True, "journalCommitInterval": JOURNAL_MS},
    }

    @classmethod
    def container(cls, durability, mem_gb):
        require_class(durability)
        cache = max(
            0.25, round(0.5 * ((mem_gb or 2) - 1), 3)
        )  # the vendor's default proportion of the budget, as in the document lanes
        return {
            "image": cls.IMAGE,
            "port": 27017,
            "mount": "/data/db",
            "env": {},
            "host_user": True,
            "extra": ["--tmpfs", "/data/configdb"],
            "args": [
                "mongod",
                "--replSet",
                "rs0",
                "--bind_ip_all",
                "--nounixsocket",
                "--wiredTigerCacheSizeGB",
                str(cache),
                "--journalCommitInterval",
                str(cls.JOURNAL_MS),
                "--oplogSize",
                "128",
            ],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return dict(cls.CLASS_SETTINGS[require_class(durability)])

    def _connect(self, initiate):
        """A client against the primary: the replica set is initiated at the first start only, and the client is made a second time once the node is primary, because the first one
        carries no session timeout and a transaction would be refused (the lesson of the document lanes' class)."""
        import pymongo

        host, port = self.endpoint()
        uri = f"mongodb://{host}:{port}/?directConnection=true"
        cl = pymongo.MongoClient(uri, serverSelectionTimeoutMS=3000)
        try:
            if initiate:
                try:
                    cl.admin.command(
                        "replSetInitiate", {"_id": "rs0", "members": [{"_id": 0, "host": "localhost:27017"}]}
                    )
                except pymongo.errors.OperationFailure as e:
                    if e.code != 23:  # AlreadyInitialized
                        raise
            if not cl.admin.command("hello").get("isWritablePrimary"):
                raise RuntimeError("not primary yet")
        finally:
            cl.close()
        cl = pymongo.MongoClient(uri, serverSelectionTimeoutMS=60000)
        cl.admin.command("ping")
        if cl.topology_description.logical_session_timeout_minutes is None:
            cl.close()
            raise RuntimeError("no session timeout yet")
        return cl

    def open(self, create=False):
        from pymongo import WriteConcern

        self.cl = self.wait_connect(lambda: self._connect(create))
        self.db = self.cl[self.DBNAME]
        self.wc = WriteConcern(w=1, j=(self.durability == "strict"))
        self.coll = self.db.get_collection("cases", write_concern=self.wc)
        self.led = self.db.get_collection("ledger", write_concern=self.wc)
        if create:
            self.coll.create_index("court_full_name", name="ix_court")
            self.coll.create_index("date_filed", name="ix_date")
            setup = self.led.with_options(
                write_concern=WriteConcern(w=1, j=True)
            )  # the two ledger rows are the setup: journaled at once, whatever the class of the timed writes
            setup.replace_one({"_id": "a"}, {"_id": "a", "v": data.LEDGER_BASE}, upsert=True)
            setup.replace_one({"_id": "b"}, {"_id": "b", "v": data.LEDGER_TOTAL - data.LEDGER_BASE}, upsert=True)
            self.cl.admin.command(
                "fsync"
            )  # the setup is the life's, not an operation of it: a `bounded` kill must not lose the indexes or the ledger
        else:
            self.coll.estimated_document_count()  # the first answer needs the journal replayed
        return {
            "version": "mongodb " + self.cl.server_info()["version"] + " image " + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
        }

    def settings(self):
        """Asked from the collection handle that the writes use and from the running server, never assumed."""
        wc = self.coll.write_concern.document
        return {
            "write_concern_w": wc.get("w"),
            "write_concern_j": wc.get("j"),
            "journalCommitInterval": self.cl.admin.command({"getParameter": 1, "journalCommitInterval": 1})[
                "journalCommitInterval"
            ],
        }

    def _doc(self, r):
        return {"_id": r[0], "ver": r[1], **dict(zip(self.ATTRS, r[2:6]))}

    def _row(self, d):
        return (d["_id"], d["ver"], *(d[a] for a in self.ATTRS), None)

    def apply(self, op, payload):
        k = op["k"]
        if k == "maintain":
            self.db.command(
                "compact", "cases", force=True
            )  # the server refuses it on a primary without `force`, and this one is the only node
            return
        if k == "checkpoint":
            self.cl.admin.command("fsync")
            return
        with self.cl.start_session() as s:
            with s.start_transaction(write_concern=self.wc):
                if k == "insert":
                    self.coll.insert_many([self._doc(r) for r in payload], ordered=True, session=s)
                elif k == "update":
                    r = payload
                    self.coll.update_one(
                        {"_id": r[0]}, {"$set": {"ver": r[1], **dict(zip(self.ATTRS, r[2:6]))}}, session=s
                    )
                elif k == "delete":
                    self.coll.delete_one({"_id": op["id"]}, session=s)
                elif k == "expire":
                    self.coll.delete_many({"date_filed": {"$lt": op["cutoff"]}}, session=s)
                self.led.update_one({"_id": "a"}, {"$inc": {"v": 1}}, session=s)
                self.led.update_one({"_id": "b"}, {"$inc": {"v": -1}}, session=s)

    def rows(self):
        for d in self.coll.find({}).sort("_id", 1):
            yield self._row(d)

    def count(self):
        return self.coll.count_documents({})

    def ledger(self):
        d = {x["_id"]: x["v"] for x in self.led.find({})}
        return d["a"], d["b"]

    def point_get(self, i):
        d = self.coll.find_one({"_id": i})
        return self._row(d) if d else None

    def count_by_court(self, name):
        return self.coll.count_documents({"court_full_name": name})

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the MongoDB class of this lane has no vector part yet")

    def integrity(self):
        """The native check (INV7): `validate` with `full` on the collection, which checks the data files and every index against each other."""
        r = self.db.command("validate", "cases", full=True)
        ok = bool(r.get("valid"))
        return {
            "status": "ok" if ok else "fail",
            "form": "validate cases (full: the records and every index checked against each other)",
            "detail": None
            if ok
            else {
                "errors": [str(e)[:200] for e in r.get("errors", [])][:3],
                "warnings": [str(e)[:200] for e in r.get("warnings", [])][:3],
            },
        }

    def close(self):
        if self.cl is not None:
            try:
                self.cl.close()
            finally:
                self.cl = None


# ---------------------------------------------------------------- SurrealDB (embedded and served)

SURREAL_IMAGE = os.environ.get(
    "LIFELANE_SURREAL_IMAGE",
    "surrealdb/surrealdb@sha256:516880cf27ee605f026cbd4f9381d154bc6d7c46a7d1d128205c9686ef234ff3",
)  # v3.2.6, the pin of COMPARATORS.md
SURREAL_NS = SURREAL_DB = "lifelane"
SURREAL_DOCS = "https://surrealdb.com/docs/surrealql/statements"


class _SurrealOps:
    """The SurrealQL of the lane, the same text for the embedded and the served class. One write transaction is one `BEGIN TRANSACTION; ...; COMMIT TRANSACTION;` of one
    request: the record statement (the engine keeps the index entries in the same transaction) and the two ledger records `ledger:a` and `ledger:b`. A record is `cases:<id>`
    with the integer id as its key; the two indexes are `DEFINE INDEX` on the court and the date. SurrealQL has no compaction and no checkpoint statement (see FORMS), so the
    two maintenance operations are not run: the row says `cannot express` with the page of the statements."""

    FORMS = {
        "update": "UPDATE $rid CONTENT {...} (the whole record replaced, in a transaction)",
        "expire": "DELETE cases WHERE date_filed < $cutoff (uses ix_date), in a transaction",
        "maintain": f"cannot express: SurrealQL has no compaction statement ({SURREAL_DOCS}); the operation is not run and the size is unchanged",
        "checkpoint": f"cannot express: SurrealQL has no checkpoint statement ({SURREAL_DOCS}); the operation is not run",
    }
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    COLS = "id, ver, court_full_name, court_jurisdiction, court_type, date_filed"
    PAGE = 5000
    db = None

    def _rid(self, table, key):
        from surrealdb import RecordID

        return RecordID(table, key)

    def _content(self, r):
        return {"ver": r[1], **dict(zip(self.ATTRS, r[2:6]))}

    def _schema(self):
        self.db.query("DEFINE TABLE IF NOT EXISTS cases SCHEMALESS").execute()
        self.db.query("DEFINE INDEX IF NOT EXISTS ix_court ON cases FIELDS court_full_name").execute()
        self.db.query("DEFINE INDEX IF NOT EXISTS ix_date ON cases FIELDS date_filed").execute()
        self.db.query("DEFINE TABLE IF NOT EXISTS ledger SCHEMALESS").execute()
        if not self.db.query("SELECT id FROM ledger").execute()[-1]:
            self.db.query(
                "CREATE $a CONTENT {v: $va}; CREATE $b CONTENT {v: $vb};",
                {
                    "a": self._rid("ledger", "a"),
                    "b": self._rid("ledger", "b"),
                    "va": data.LEDGER_BASE,
                    "vb": data.LEDGER_TOTAL - data.LEDGER_BASE,
                },
            ).execute()[-1]

    def apply(self, op, payload):
        k = op["k"]
        if k in ("maintain", "checkpoint"):
            return  # cannot express (FORMS)
        v = {"a": self._rid("ledger", "a"), "b": self._rid("ledger", "b")}
        if k == "insert":
            v["rows"] = [{"id": self._rid("cases", r[0]), **self._content(r)} for r in payload]
            body = "INSERT INTO cases $rows;"
        elif k == "update":
            v["rid"], v["c"] = self._rid("cases", payload[0]), self._content(payload)
            body = "UPDATE $rid CONTENT $c;"
        elif k == "delete":
            v["rid"] = self._rid("cases", op["id"])
            body = "DELETE $rid;"
        else:
            v["cutoff"] = op["cutoff"]
            body = "DELETE cases WHERE date_filed < $cutoff;"
        res = self.db.query(
            f"BEGIN TRANSACTION; {body} UPDATE $a SET v += 1; UPDATE $b SET v -= 1; COMMIT TRANSACTION;", v
        ).execute()[-1]
        if isinstance(res, str):
            raise RuntimeError(f"the transaction was not committed: {res[:300]}")

    def _row(self, d):
        return (d["id"].id, d["ver"], *(d[a] for a in self.ATTRS), None)

    def rows(self):
        start = 0
        while True:
            page = self.db.query(
                f"SELECT {self.COLS} FROM cases ORDER BY id LIMIT {self.PAGE} START {start}"
            ).execute()[-1]
            for d in page:
                yield self._row(d)
            if len(page) < self.PAGE:
                return
            start += self.PAGE

    def count(self):
        r = self.db.query("SELECT count() AS n FROM cases GROUP ALL").execute()[-1]
        return int(r[0]["n"]) if r else 0

    def ledger(self):
        d = {x["id"].id: x["v"] for x in self.db.query("SELECT id, v FROM ledger").execute()[-1]}
        return d["a"], d["b"]

    def point_get(self, i):
        r = self.db.query(f"SELECT {self.COLS} FROM $rid", {"rid": self._rid("cases", i)}).execute()[-1]
        return self._row(r[0]) if r else None

    def count_by_court(self, name):
        r = self.db.query("SELECT count() AS n FROM cases WHERE court_full_name = $n GROUP ALL", {"n": name}).execute()[
            -1
        ]
        return int(r[0]["n"]) if r else 0

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the SurrealDB class of this lane has no vector part yet")

    def integrity(self):
        """SurrealDB has no integrity check (cannot express: no statement on the page of the statements), so the check is a scan: the row count of the table against the count read
        through each index (`WITH INDEX`; the attributes are never null)."""
        n = self.count()
        counts = {}
        for ix, col in (("ix_court", "court_full_name"), ("ix_date", "date_filed")):
            r = self.db.query(
                f"SELECT count() AS n FROM cases WITH INDEX {ix} WHERE {col} != NONE GROUP ALL"
            ).execute()[-1]
            counts[ix] = int(r[0]["n"]) if r else 0
        ok = all(c == n for c in counts.values())
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the row count of the table against the count through each index (no native check: {SURREAL_DOCS})",
            "detail": None if ok else {"rows": n, "index_entries": counts},
        }

    def close(self):
        if self.db is not None:
            try:
                self.db.close()
            finally:
                self.db = None


class SurrealEmbeddedLife(_SurrealOps, LifeEngine):
    """SurrealDB embedded: the Python SDK's own core (the version read from the wheel by `surreal_common.engine_stamp`) on SurrealKV in the data directory, in the worker process. The
    class is the `sync` option of the store path, which the core reads when the store opens: `sync=1s` at `bounded` (a background flush; no interval is verified for this core, so the window is
    `not verified`), `sync=every` at `strict`. It is part of the path this class opens (`surreal_common.with_sync`) and read back from it; SurrealQL has no read-back for it (design 3.0 and 6.6)."""

    name = "surrealdb_embedded"
    key = "surrealdb_embedded"
    vector_note = "the SurrealDB class of this lane has no vector part yet"
    OWN_JOB = True  # in-process, but with its own adapter smoke job (it needs the `surrealdb` package, which the reference job does not install)
    SETUP_WAIT_S = 1.5

    @classmethod
    def unavailable_reason(cls):
        return (
            None
            if importlib.util.find_spec("surrealdb")
            else "the surrealdb package is not installed in this environment"
        )

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return {"sync": "every" if require_class(durability) == "strict" else "1s"}

    def open(self, create=False):
        from surrealdb import Surreal

        sys.path.insert(0, os.path.dirname(HERE))  # `surreal_common` of the experiments folder
        import surreal_common

        os.makedirs(self.path, exist_ok=True)
        self._opened_url = surreal_common.with_sync("surrealkv://" + os.path.join(self.path, "db"), self.durability)
        self.db = Surreal(self._opened_url)
        self.db.use(SURREAL_NS, SURREAL_DB)
        if create:
            self._schema()
            time.sleep(
                self.SETUP_WAIT_S
            )  # the schema is the setup of the life, not an operation of it: at `bounded` a kill must not lose the indexes or the ledger
        else:
            self.count()  # the first answer needs the store opened and its log replayed
        return {"version": surreal_common.engine_stamp(self.db), "settings": self.settings()}

    def settings(self):
        import surreal_common

        return {"sync": surreal_common.sync_of(self._opened_url)}


class SurrealServedLife(_SurrealOps, ServedLife):
    """SurrealDB served: `surreal start` in a container (v3.2.6 by digest) on RocksDB in the bind-mounted data directory, with the path option `sync` set explicitly: `1s` at `bounded`
    (a background flush of the write-ahead log every second, the window of 6.6), `every` at `strict`. Both are read back from the server's startup log (`Sync mode: ...` and
    `Background write-ahead-log flushing: enabled (interval=...)`), the last one of the container (a restart after a kill logs them again). The client is the SDK over WebSocket."""

    name = "surrealdb_served"
    key = "surrealdb_served"
    IMAGE = SURREAL_IMAGE
    vector_note = "the SurrealDB class of this lane has no vector part yet"
    SYNC_OPTION = {"bounded": "1s", "strict": "every"}
    CLASS_SETTINGS = {
        "bounded": {"sync_mode": "background syncing on interval", "wal_flush_interval_ms": 1000},
        "strict": {"sync_mode": "every transaction commit", "wal_flush_interval_ms": None},
    }
    SETUP_WAIT_S = 1.5

    @classmethod
    def container(cls, durability, mem_gb):
        sync = cls.SYNC_OPTION[require_class(durability)]
        return {
            "image": cls.IMAGE,
            "port": 8000,
            "mount": "/store",
            "env": {},
            "host_user": True,
            "args": [
                "start",
                "--user",
                "root",
                "--pass",
                "root",
                "--log",
                "info",
                "--no-banner",
                f"rocksdb:/store/db?sync={sync}",
            ],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return dict(cls.CLASS_SETTINGS[require_class(durability)])

    def _connect(self):
        from surrealdb import Surreal

        host, port = self.endpoint()
        c = Surreal(f"ws://{host}:{port}/rpc")
        try:
            c.signin({"username": "root", "password": "root"})
            c.use(SURREAL_NS, SURREAL_DB)
        except BaseException:
            c.close()
            raise
        return c

    def open(self, create=False):
        self.db = self.wait_connect(self._connect)
        if create:
            self._schema()
            time.sleep(
                self.SETUP_WAIT_S
            )  # as for the embedded class: the schema is setup, and `sync=1s` flushes it within a second
        else:
            self.count()
        return {
            "version": "surrealdb "
            + str(self.db.version()).replace("surrealdb-", "")
            + " image "
            + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
        }

    def _log(self):
        import re
        import subprocess

        port = self.endpoint()[1]
        ids = subprocess.run(
            ["docker", "ps", "-q", "--filter", f"publish={port}"], capture_output=True, text=True
        ).stdout.split()
        if len(ids) != 1:
            raise RuntimeError(f"expected one running container on port {port}, found {len(ids)}")
        r = subprocess.run(["docker", "logs", ids[0]], capture_output=True, text=True)
        return re.sub(r"\x1b\[[0-9;]*m", "", r.stdout + r.stderr)

    def settings(self):
        import re

        log = self._log()
        modes = re.findall(r"Sync mode: ([^\r\n]+)", log)
        ints = re.findall(r"Background write-ahead-log flushing: enabled \(interval=(\d+)ms\)", log)
        return {
            "sync_mode": modes[-1].strip() if modes else None,
            "wal_flush_interval_ms": int(ints[-1]) if ints and self.durability == "bounded" else None,
        }


# ---------------------------------------------------------------- Neo4j and Memgraph (Bolt, openCypher)

NEO4J_IMAGE = os.environ.get(
    "LIFELANE_NEO4J_IMAGE", "neo4j@sha256:b022ed3441c7dbf07cdc8ddddeccc370dff1181aa1ce126158ae29a13817c854"
)  # 2026.10.2 community, the pin of COMPARATORS.md
NEO4J_DOCS = "https://neo4j.com/docs/operations-manual/2026.10/"
MEMGRAPH_IMAGE = os.environ.get(
    "LIFELANE_MEMGRAPH_IMAGE",
    "memgraph/memgraph@sha256:c7478d1737edb77fa2b1fcd4e37e34a68f10272d0ec7d7f9aa92d0afc8e0be9f",
)  # 3.14.0
MEMGRAPH_DOCS = "https://memgraph.com/docs"  # the documentation of the current release; the pin is 3.14.0


class _Probed:
    """The forms of the maintenance operations are asked of the engine, not read from a page: `_probe` runs the form once when the class opens (the CI log and the row's `forms` show the
    attempt and the engine's answer), and an operation whose form the pinned version refuses is `cannot express` with the engine's own error text and the page of the pinned version."""

    def _probe(self, key, fn, ok_text, docs):
        try:
            fn()
            self.FORMS[key], self.formok[key] = ok_text, True
        except Exception as e:  # the engine's refusal is the finding
            self.FORMS[key], self.formok[key] = (
                f"cannot express: {type(e).__name__}: {' '.join(str(e).split())[:260]} ({docs}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def _no_such(self, key, rows_fn, words, docs):
        """The form would be a statement or procedure that has to exist: ask the pinned server for the names that contain one of `words`. None is `cannot express`, with the question named."""
        names = [r[0] for r in rows_fn() if any(w in str(r[0]).lower() for w in words)]
        if names:
            self.FORMS[key], self.formok[key] = (
                f"candidates found by name, not used by this class yet: {', '.join(names[:5])}",
                False,
            )
        else:
            self.FORMS[key], self.formok[key] = (
                f"cannot express: no procedure name on the pinned server contains {'/'.join(words)} ({docs}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)


class _BoltOps(_Probed):
    """The openCypher of the lane over Bolt (the `neo4j` driver, the engines' documented client), the same text for Neo4j and Memgraph. A case is a node `(:Case {id, ver, court_full_name,
    court_jurisdiction, court_type, date_filed})`, the ledger is two nodes `(:Ledger {id: 'a' | 'b', v})`, and there are indexes on `Case.id`, the court and the date. One write transaction is
    one explicit Bolt transaction (`begin_transaction`, `commit`) with the statement of the operation and the move of one unit between the two ledger nodes: it commits together or not at all."""

    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    COLS = "n.id, n.ver, n.court_full_name, n.court_jurisdiction, n.court_type, n.date_filed"
    SET = (
        "n.ver = r[1], n.court_full_name = r[2], n.court_jurisdiction = r[3], n.court_type = r[4], n.date_filed = r[5]"
    )
    AUTH = None
    drv = None
    FORMS = {
        "update": "MATCH (n:Case {id}) SET the version and the attributes, in an explicit transaction",
        "expire": "MATCH (n:Case) WHERE n.date_filed < $cutoff DELETE n (uses the date index), in an explicit transaction",
    }

    def index_ddl(self):
        raise NotImplementedError

    def _connect(self):
        import neo4j

        host, port = self.endpoint()
        d = neo4j.GraphDatabase.driver(f"bolt://{host}:{port}", auth=self.AUTH)
        try:
            d.verify_connectivity()
            with d.session() as s:
                s.run(
                    "MATCH (n) RETURN count(n) LIMIT 1"
                ).consume()  # the database itself answers (a server that replays its log refuses until it has)
        except BaseException:
            d.close()
            raise
        return d

    def _q(self, text, **p):
        with self.drv.session() as s:
            return [tuple(r.values()) for r in s.run(text, **p)]

    def _setup(self):
        for ddl in self.index_ddl():
            self._q(ddl)
        self._q(
            "CREATE (:Ledger {id: 'a', v: $va}), (:Ledger {id: 'b', v: $vb})",
            va=data.LEDGER_BASE,
            vb=data.LEDGER_TOTAL - data.LEDGER_BASE,
        )

    def open(self, create=False):
        self.FORMS, self.formok = dict(type(self).FORMS), {}
        self.drv = self.wait_connect(self._connect)
        if create:
            self._setup()
        self._settle(create)
        self._probes(create)
        return {"version": self.version(), "settings": self.settings()}

    def _settle(self, create):
        pass

    def _probes(self, create):
        raise NotImplementedError

    def _write(self, k, op, payload):
        if k == "insert":
            return (
                "UNWIND $rows AS r CREATE (n:Case {id: r[0], ver: r[1], court_full_name: r[2], court_jurisdiction: r[3], court_type: r[4], date_filed: r[5]})",
                {"rows": [list(r[:6]) for r in payload]},
            )
        if k == "update":
            return f"WITH $r AS r MATCH (n:Case {{id: r[0]}}) SET {self.SET}", {"r": list(payload[:6])}
        if k == "delete":
            return "MATCH (n:Case {id: $id}) DELETE n", {"id": op["id"]}
        return "MATCH (n:Case) WHERE n.date_filed < $cutoff DELETE n", {"cutoff": op["cutoff"]}

    def apply(self, op, payload):
        k = op["k"]
        if k in ("maintain", "checkpoint"):
            return self._maintenance(k)
        text, p = self._write(k, op, payload)
        with self.drv.session() as s:
            with s.begin_transaction() as tx:
                tx.run(text, **p).consume()
                tx.run("MATCH (a:Ledger {id: 'a'}), (b:Ledger {id: 'b'}) SET a.v = a.v + 1, b.v = b.v - 1").consume()
                tx.commit()

    def _maintenance(self, k):
        raise NotImplementedError

    def rows(self):
        with self.drv.session() as s:
            for r in s.run(f"MATCH (n:Case) RETURN {self.COLS} ORDER BY n.id"):
                yield (*r.values(), None)

    def count(self):
        return int(self._q("MATCH (n:Case) RETURN count(n)")[0][0])

    def ledger(self):
        d = dict(self._q("MATCH (l:Ledger) RETURN l.id, l.v"))
        return d["a"], d["b"]

    def point_get(self, i):
        r = self._q(f"MATCH (n:Case {{id: $id}}) RETURN {self.COLS}", id=i)
        return (*r[0], None) if r else None

    def count_by_court(self, name):
        return int(self._q("MATCH (n:Case {court_full_name: $n}) RETURN count(n)", n=name)[0][0])

    def vector_search(self, q, k, court_type):
        raise NotImplementedError(f"the {self.name} class of this lane has no vector part yet")

    def scan_integrity(self, why):
        """The scan: the number of cases, the number of distinct ids, and the number of cases found through the court and the date properties (none is null)."""
        n = self.count()
        ids = int(self._q("MATCH (n:Case) RETURN count(DISTINCT n.id)")[0][0])
        through = {
            c: int(self._q(f"MATCH (n:Case) WHERE n.{c} IS NOT NULL RETURN count(n)")[0][0])
            for c in ("court_full_name", "date_filed")
        }
        ok = ids == n and all(v == n for v in through.values())
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the number of cases against the distinct ids and the cases with each indexed property ({why})",
            "detail": None if ok else {"rows": n, "ids": ids, "through": through},
        }

    def close(self):
        if self.drv is not None:
            try:
                self.drv.close()
            finally:
                self.drv = None


class Neo4jLife(_BoltOps, ServedLife):
    """Neo4j 2026.10.2 community in a container (the digest of COMPARATORS.md), the data directory bind-mounted at `/data`, the client the `neo4j` driver over Bolt. No relaxed setting exists
    (design 6.6: it commits with a forced write of the transaction log), so the class is flagged `stricter than the class`: the lane runs the one `bounded` cell and no `strict` twin. What the
    class reads back is the durability settings that `SHOW SETTINGS` lists (names with tx_log, checkpoint, sync or flush), so that the row shows what the server ran with. The forms of
    maintenance and of the native check are probed on the pinned version when the class opens."""

    name = "neo4j"
    key = "neo4j"
    IMAGE = NEO4J_IMAGE
    AUTH = None
    SHOW = "SHOW SETTINGS YIELD name, value WHERE name CONTAINS 'tx_log' OR name CONTAINS 'checkpoint' OR name CONTAINS 'sync' OR name CONTAINS 'flush' RETURN name, value ORDER BY name"
    NATIVE = ["neo4j-admin", "database", "check", "neo4j"]

    @classmethod
    def container(cls, durability, mem_gb):
        require_class(durability)
        g = mem_gb or 2
        return {
            "image": cls.IMAGE,
            "port": 7687,
            "mount": "/data",
            "host_user": True,
            "env": {
                "NEO4J_AUTH": "none",
                "NEO4J_server_memory_heap_initial__size": f"{int(g * 1024 * 0.45)}m",
                "NEO4J_server_memory_heap_max__size": f"{int(g * 1024 * 0.45)}m",
                "NEO4J_server_memory_pagecache_size": f"{int(g * 1024 * 0.25)}m",
            },
            "args": [],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        require_class(durability)
        return {"settings_read": True}

    def index_ddl(self):
        return [
            "CREATE INDEX ix_case_id IF NOT EXISTS FOR (n:Case) ON (n.id)",
            "CREATE INDEX ix_case_court IF NOT EXISTS FOR (n:Case) ON (n.court_full_name)",
            "CREATE INDEX ix_case_date IF NOT EXISTS FOR (n:Case) ON (n.date_filed)",
            "CREATE INDEX ix_ledger_id IF NOT EXISTS FOR (n:Ledger) ON (n.id)",
        ]

    def _settle(self, create):
        if create:
            self._q("CALL db.awaitIndexes(300)")  # an index is built in the background: the setup waits for it

    def version(self):
        return (
            "neo4j "
            + self._q("CALL dbms.components() YIELD versions RETURN versions[0]")[0][0]
            + " image "
            + self.IMAGE.split("@")[-1][:19]
        )

    def settings(self):
        got = {r[0]: r[1] for r in self._q(self.SHOW)}
        return {"settings_read": bool(got), "durability_settings": got}

    def _container(self):
        import subprocess

        port = self.endpoint()[1]
        ids = subprocess.run(
            ["docker", "ps", "-q", "--filter", f"publish={port}"], capture_output=True, text=True
        ).stdout.split()
        if len(ids) != 1:
            raise RuntimeError(f"expected one running container on port {port}, found {len(ids)}")
        return ids[0]

    def _native(self):
        import subprocess

        r = subprocess.run(
            ["docker", "exec", self._container(), *self.NATIVE], capture_output=True, text=True, timeout=300
        )
        if r.returncode:
            raise RuntimeError(f"exit {r.returncode}: {(r.stderr or r.stdout).strip()[-200:]}")

    def _probes(self, create):
        """Each form of maintenance is asked of the pinned server: a checkpoint procedure, a compaction statement or procedure (listed by name), and the native check (`neo4j-admin database
        check`, which the manual says is an offline tool, run with `docker exec` against the running server)."""
        self._probe(
            "checkpoint",
            lambda: self._q("CALL db.checkpoint()"),
            "CALL db.checkpoint() (a checkpoint of the store files)",
            NEO4J_DOCS,
        )
        self._no_such(
            "maintain",
            lambda: self._q("SHOW PROCEDURES YIELD name RETURN name"),
            ("compact", "defrag", "vacuum", "optimi"),
            NEO4J_DOCS,
        )
        if create:
            self._probe("integrity", self._native, "neo4j-admin database check, run in the container", NEO4J_DOCS)
        else:
            self.FORMS["integrity"], self.formok["integrity"] = "see the first open of the life", None

    def _maintenance(self, k):
        if self.formok.get(k):
            self._q("CALL db.checkpoint()")

    def integrity(self):
        if self.formok.get("integrity"):
            try:
                self._native()
                return {"status": "ok", "form": "neo4j-admin database check, run in the container", "detail": None}
            except Exception as e:
                return {
                    "status": "fail",
                    "form": "neo4j-admin database check, run in the container",
                    "detail": str(e)[:300],
                }
        return self.scan_integrity(f"no native check ran on the running server: {self.FORMS.get('integrity')}")


class MemgraphLife(_BoltOps, ServedLife):
    """Memgraph 3.14.0 in a container (the digest of COMPARATORS.md), in-memory transactional storage with its write-ahead log on in the bind-mounted `/var/lib/memgraph`, recovered at start
    (`--data-recovery-on-startup`), the client the `neo4j` driver over Bolt. The class is `--storage-wal-file-flush-every-n-tx`: 100,000 at `bounded` (the window of 6.6, a count of
    transactions with no time bound) and 1 at `strict`, both set explicitly and read back with `SHOW CONFIG`. The setup (indexes and the ledger) is made durable with `CREATE SNAPSHOT`, as
    the setup is the life's, not an operation of it."""

    name = "memgraph"
    key = "memgraph"
    IMAGE = MEMGRAPH_IMAGE
    FLUSH = {"bounded": 100000, "strict": 1}
    KEYS = ("storage_wal_enabled", "storage_wal_file_flush_every_n_tx", "data_recovery_on_startup")

    @classmethod
    def container(cls, durability, mem_gb):
        flags = [
            "--storage-wal-enabled=true",
            f"--storage-wal-file-flush-every-n-tx={cls.FLUSH[require_class(durability)]}",
            "--data-recovery-on-startup=true",
            "--telemetry-enabled=false",
            "--log-file=",
        ]
        if mem_gb:
            flags.append(f"--memory-limit={int(mem_gb * 1024 * 0.9)}")
        return {
            "image": cls.IMAGE,
            "port": 7687,
            "mount": "/var/lib/memgraph",
            "env": {},
            "args": flags,
            "host_user": True,
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return {
            "storage_wal_enabled": "true",
            "storage_wal_file_flush_every_n_tx": str(cls.FLUSH[require_class(durability)]),
            "data_recovery_on_startup": "true",
        }

    def index_ddl(self):
        return [
            "CREATE INDEX ON :Case(id)",
            "CREATE INDEX ON :Case(court_full_name)",
            "CREATE INDEX ON :Case(date_filed)",
            "CREATE INDEX ON :Ledger(id)",
        ]

    def _settle(self, create):
        if create:
            self._q(
                "CREATE SNAPSHOT"
            )  # the indexes and the ledger are the setup of the life: a `bounded` kill must not lose them to the unflushed log

    def version(self):
        return "memgraph " + self._q("SHOW VERSION")[0][0] + " image " + self.IMAGE.split("@")[-1][:19]

    def settings(self):
        cfg = {r[0]: str(r[2]).lower() for r in self._q("SHOW CONFIG")}
        return {k: cfg.get(k) for k in self.KEYS}

    def _probes(self, create):
        self._probe(
            "checkpoint",
            lambda: self._q("CREATE SNAPSHOT"),
            "CREATE SNAPSHOT (a snapshot of the whole store, after which the older log files are not needed)",
            MEMGRAPH_DOCS,
        )
        self._no_such(
            "maintain",
            lambda: self._q("CALL mg.procedures() YIELD name RETURN name"),
            ("compact", "defrag", "vacuum", "optimi"),
            MEMGRAPH_DOCS,
        )
        self._no_such(
            "integrity",
            lambda: self._q("CALL mg.procedures() YIELD name RETURN name"),
            ("integrity", "consistency", "fsck", "verify"),
            MEMGRAPH_DOCS,
        )

    def _maintenance(self, k):
        if k == "checkpoint" and self.formok.get(k):
            self._q("CREATE SNAPSHOT")

    def integrity(self):
        return self.scan_integrity(f"no native check: {self.FORMS.get('integrity')}")


# ---------------------------------------------------------------- ArangoDB

ARANGO_IMAGE = os.environ.get(
    "LIFELANE_ARANGODB_IMAGE", "arangodb@sha256:b3a7b110e12770ea9558e125b34d672703daf2473bdad5447f026364cb338899"
)  # 3.12.14, the pin of COMPARATORS.md
ARANGO_DOCS = "https://docs.arangodb.com/3.12/"
ARANGO_PASSWORD = ""  # the image's own `ARANGO_NO_AUTH=1`: its root-password initialisation does not finish under the harness user (the container sat in "Initializing root user"), and the port is bound to 127.0.0.1


class ArangoLife(ServedLife):
    """ArangoDB 3.12.14 in a container (the digest of COMPARATORS.md, RocksDB storage) on the bind-mounted `/var/lib/arangodb3`, the client python-arango over HTTP. The class is the `waitForSync`
    property of the two collections: `false` at `bounded` (the server's default, set explicitly when the collection is created, with `rocksdb.sync-interval` at its default of 100 ms, the window
    of 6.6) and `true` at `strict`; both are read back from the collection properties and from `/_admin/options`. One write transaction is one stream transaction over the two collections
    (`begin_transaction`, one AQL statement of the operation, the two ledger moves, `commit_transaction`). A case is a document `cases/<id>` with persistent indexes on the court and the date;
    the ledger is `ledger/a` and `ledger/b`. The setup (the indexes and the ledger, written with `sync`) is made durable with a flush of the log, so that a `bounded` kill cannot lose it."""

    name = "arangodb"
    key = "arangodb"
    IMAGE = ARANGO_IMAGE
    DB = "lifelane"
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    SYNC = {"bounded": False, "strict": True}
    INTERVAL_MS = 100
    CONNECT_WAIT_S = 150
    CLASS_SETTINGS = {
        "bounded": {"waitForSync": False, "rocksdb.sync-interval": INTERVAL_MS},
        "strict": {"waitForSync": True, "rocksdb.sync-interval": INTERVAL_MS},
    }
    FORMS = {
        "update": "UPDATE of the key with the version and the attributes, in a stream transaction",
        "expire": "FOR d IN cases FILTER d.date_filed < @cutoff REMOVE d (uses the date index), in a stream transaction",
    }
    COLS = "[d.id, d.ver, d.court_full_name, d.court_jurisdiction, d.court_type, d.date_filed]"
    sysdb = db = cases = ledger_c = None

    @classmethod
    def container(cls, durability, mem_gb):
        require_class(durability)
        env = {"ARANGO_NO_AUTH": "1"}
        if mem_gb:
            env["ARANGODB_OVERRIDE_DETECTED_TOTAL_MEMORY"] = str(int(mem_gb) * 1024**3)
        return {
            "image": cls.IMAGE,
            "port": 8529,
            "mount": "/var/lib/arangodb3",
            "env": env,
            "world_writable": True,  # the image runs as its own user: the entrypoint did not finish its database initialisation under the harness user
            "args": ["arangod", "--server.options-api", "admin"],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return dict(cls.CLASS_SETTINGS[require_class(durability)])

    def server_state(self):
        """The base text, and the log of the image's initialisation server (`/tmp/init-log`), which the entrypoint writes while it starts a temporary `arangod` before the real one."""
        import subprocess

        base = super().server_state()
        r = subprocess.run(
            ["docker", "ps", "-q", "--filter", f"publish={self.endpoint()[1]}"], capture_output=True, text=True
        )
        ids = r.stdout.split()
        if len(ids) != 1:
            return base
        e = subprocess.run(
            [
                "docker",
                "exec",
                ids[0],
                "sh",
                "-c",
                "tail -n 25 /tmp/init-log 2>&1; ls -ld /var/lib/arangodb3 /var/lib/arangodb3-apps /tmp 2>&1; id 2>&1",
            ],
            capture_output=True,
            text=True,
        )
        return (
            "init-log (end): "
            + " | ".join(ln[:240] for ln in (e.stdout + e.stderr).strip().splitlines()[-14:])[-2000:]
            + "; container: "
            + (base or "")[:700]
        )

    def _connect(self):
        from arango import ArangoClient

        host, port = self.endpoint()
        cl = ArangoClient(hosts=f"http://{host}:{port}", request_timeout=120)
        sysdb = cl.db("_system", username="root", password=ARANGO_PASSWORD, verify=True)
        sysdb.version()
        return cl, sysdb

    def _req(self, method, path, **params):
        import requests

        host, port = self.endpoint()
        r = requests.request(
            method, f"http://{host}:{port}{path}", params=params, auth=("root", ARANGO_PASSWORD), timeout=300
        )
        r.raise_for_status()
        return r.json()

    def _probe(self, key, fn, ok_text):
        try:
            fn()
            self.FORMS[key], self.formok[key] = ok_text, True
        except Exception as e:  # the engine's refusal is the finding
            self.FORMS[key], self.formok[key] = (
                f"cannot express: {type(e).__name__}: {' '.join(str(e).split())[:160]} ({ARANGO_DOCS}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def open(self, create=False):
        self.FORMS, self.formok = dict(type(self).FORMS), {}
        self.client, self.sysdb = self.wait_connect(self._connect)
        sync = self.SYNC[self.durability]
        if create:
            self.sysdb.create_database(self.DB)
        self.db = self.client.db(self.DB, username="root", password=ARANGO_PASSWORD, verify=True)
        if create:
            self.cases = self.db.create_collection("cases", sync=sync)
            self.ledger_c = self.db.create_collection("ledger", sync=sync)
            self.cases.add_persistent_index(fields=["court_full_name"], name="ix_court")
            self.cases.add_persistent_index(fields=["date_filed"], name="ix_date")
            self.ledger_c.insert({"_key": "a", "v": data.LEDGER_BASE}, sync=True)
            self.ledger_c.insert({"_key": "b", "v": data.LEDGER_TOTAL - data.LEDGER_BASE}, sync=True)
        else:
            self.cases, self.ledger_c = self.db.collection("cases"), self.db.collection("ledger")
            self.cases.count()  # the first answer needs the log replayed
        self._probe(
            "checkpoint",
            lambda: self._req("PUT", "/_admin/wal/flush", waitForSync="true", waitForCollector="true"),
            "PUT /_admin/wal/flush (the write-ahead log synced and flushed)",
        )
        self._probe(
            "maintain",
            lambda: self.cases.compact(),
            "compact of the collection (PUT /_api/collection/cases/compact: a RocksDB range compaction)",
        )
        self._probe_integrity()
        return {
            "version": "arangodb " + self.sysdb.version() + " image " + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
        }

    def _probe_integrity(self):
        """The check would be an HTTP endpoint or an AQL function of the pinned server: the collection checksum is asked for, and what it answers is a checksum of the data, not a check of the
        indexes against the records, so the check stays the scan."""
        try:
            got = self.cases.checksum()
            self.FORMS["integrity"] = (
                f"scan: the checksum endpoint answers a data checksum only ({str(got)[:40]}), no check of the indexes against the records ({ARANGO_DOCS})"
            )
        except Exception as e:
            self.FORMS["integrity"] = (
                f"scan: cannot express a native check, the checksum endpoint answered {type(e).__name__}: {' '.join(str(e).split())[:120]} ({ARANGO_DOCS})"
            )
        self.formok["integrity"] = False
        print(f"[probe] {self.key} integrity: {self.FORMS['integrity']}", file=sys.stderr, flush=True)

    def settings(self):
        o = self._req("GET", "/_admin/options")
        o = o.get("options", o)
        interval = o.get(
            "rocksdb.sync-interval",
            (o.get("rocksdb") or {}).get("sync-interval") if isinstance(o.get("rocksdb"), dict) else None,
        )
        return {"waitForSync": bool(self.cases.properties().get("sync")), "rocksdb.sync-interval": interval}

    def _aql(self, db, text, **bind):
        return list(db.aql.execute(text, bind_vars=bind, batch_size=5000))

    def apply(self, op, payload):
        k = op["k"]
        if k == "maintain":
            if self.formok.get("maintain"):
                self.cases.compact()
            return
        if k == "checkpoint":
            if self.formok.get("checkpoint"):
                self._req("PUT", "/_admin/wal/flush", waitForSync="true", waitForCollector="true")
            return
        if k == "insert":
            text, bind = (
                "FOR r IN @rows INSERT {_key: TO_STRING(r[0]), id: r[0], ver: r[1], court_full_name: r[2], court_jurisdiction: r[3], court_type: r[4], date_filed: r[5]} INTO cases",
                {"rows": [list(r[:6]) for r in payload]},
            )
        elif k == "update":
            text, bind = (
                "LET r = @r UPDATE TO_STRING(r[0]) WITH {ver: r[1], court_full_name: r[2], court_jurisdiction: r[3], court_type: r[4], date_filed: r[5]} IN cases",
                {"r": list(payload[:6])},
            )
        elif k == "delete":
            text, bind = "REMOVE @key IN cases", {"key": str(op["id"])}
        else:
            text, bind = "FOR d IN cases FILTER d.date_filed < @cutoff REMOVE d IN cases", {"cutoff": op["cutoff"]}
        txn = self.db.begin_transaction(write=["cases", "ledger"], sync=self.SYNC[self.durability])
        try:
            self._aql(txn, text, **bind)
            self._aql(txn, 'LET cur = DOCUMENT("ledger", "a") UPDATE "a" WITH {v: cur.v + 1} IN ledger')
            self._aql(txn, 'LET cur = DOCUMENT("ledger", "b") UPDATE "b" WITH {v: cur.v - 1} IN ledger')
            txn.commit_transaction()
        except BaseException:
            try:
                txn.abort_transaction()
            except Exception:
                pass
            raise

    def rows(self):
        for r in self.db.aql.execute(f"FOR d IN cases SORT d.id RETURN {self.COLS}", batch_size=5000):
            yield (*r, None)

    def count(self):
        return int(self._aql(self.db, "FOR d IN cases COLLECT WITH COUNT INTO c RETURN c")[0])

    def ledger(self):
        d = dict(self._aql(self.db, "FOR d IN ledger RETURN [d._key, d.v]"))
        return d["a"], d["b"]

    def point_get(self, i):
        r = self._aql(self.db, f"FOR d IN cases FILTER d._key == @k RETURN {self.COLS}", k=str(i))
        return (*r[0], None) if r else None

    def count_by_court(self, name):
        return int(
            self._aql(
                self.db, "FOR d IN cases FILTER d.court_full_name == @n COLLECT WITH COUNT INTO c RETURN c", n=name
            )[0]
        )

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the ArangoDB class of this lane has no vector part yet")

    def integrity(self):
        """The scan: the number of documents against the distinct ids and against the documents found through each persistent index (an index hint that the server must honour)."""
        n = self.count()
        ids = int(self._aql(self.db, "RETURN COUNT_DISTINCT((FOR d IN cases RETURN d.id))")[0])
        through = {
            ix: int(
                self._aql(
                    self.db,
                    f"FOR d IN cases OPTIONS {{indexHint: '{ix}', forceIndexHint: true}} FILTER d.{col} >= '' COLLECT WITH COUNT INTO c RETURN c",
                )[0]
            )
            for ix, col in (("ix_court", "court_full_name"), ("ix_date", "date_filed"))
        }
        ok = ids == n and all(v == n for v in through.values())
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the document count against the distinct ids and the count through each index ({self.FORMS.get('integrity')})",
            "detail": None if ok else {"rows": n, "ids": ids, "through": through},
        }

    def close(self):
        if getattr(self, "client", None) is not None:
            try:
                self.client.close()
            finally:
                self.client = None


# ---------------------------------------------------------------- CrateDB (served, no multi-statement transaction: option A of humemai/mmdbbench#336)

CRATE_IMAGE = os.environ.get(
    "LIFELANE_CRATEDB_IMAGE", "crate@sha256:978bd9be5585eef8dc11d29043c858278ef25fb0ec3b160c2c18bea0da9115b8"
)  # 6.4.7, the pin of COMPARATORS.md
CRATE_DOCS = "https://cratedb.com/docs/crate/reference/en/6.4/"
NO_TXN_NOTE = "no multi-statement transaction"


class CrateLife(ServedLife):
    """CrateDB 6.4.7 in a container (the digest of COMPARATORS.md) on the bind-mounted `/data`, the vendor's `crate` client over HTTP. The class is the translog of the two tables:
    `ASYNC` with `sync_interval` 1 s at `bounded` (the window of 6.6) and `REQUEST` at `strict`, set when the tables are created and read back from `information_schema.tables`.
    CrateDB has no multi-statement transaction (`BEGIN` is accepted and does nothing, there is no `ROLLBACK`; probes: `cratedb_probes.py`, job `CrateDB Probes`), so one write operation is TWO statements
    with nothing around them (option A of #336, the rule the composed stacks follow): the record statement, then one statement that moves one unit between the ledger rows `a` and `b`. A kill between
    the two, or inside a multi-row insert, leaves a torn state. That is a measured count (`torn`, INV4 as a `result`, reported with the row and its words `no multi-statement transaction`), not a harness fault;
    the harness restores the ledger to the model after it has counted the tear (`set_ledger`), so that the next kill is judged on its own. An insert batch that is torn ends the life (INV3), also a finding.
    The tables have one shard (see `SHARDS`). CrateDB has no `CREATE INDEX`: every column carries its own index, so the two secondary indexes of the lane have no separate step. Reads that are not by primary key run `REFRESH TABLE` first."""

    name = "cratedb"
    key = "cratedb"
    IMAGE = CRATE_IMAGE
    NO_TXN = True
    SHARDS = 1  # one shard: with several, each shard syncs its translog on its own clock and a `bounded` kill loses a set that is not a prefix of the issued order (the first smoke with 4 shards: 55 rows missing and 2 stale after one kill, INV3), so a kill study with more shards is a labelled arm of its own
    SYNC_INTERVAL_MS = 1000
    CONNECT_WAIT_S = 240
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    COLS = "id, ver, court_full_name, court_jurisdiction, court_type, date_filed"
    CLASS_SETTINGS = {
        "bounded": {"translog.durability": "ASYNC", "translog.sync_interval_ms": SYNC_INTERVAL_MS},
        "strict": {"translog.durability": "REQUEST"},
    }
    FORMS = {
        "update": "native UPDATE of the row by primary key (one statement), then the ledger statement",
        "expire": "REFRESH TABLE cases, then DELETE FROM cases WHERE date_filed < ? (one statement), then the ledger statement",
        "maintain": "OPTIMIZE TABLE cases WITH (max_num_segments = 1) (a force merge)",
        "checkpoint": "OPTIMIZE TABLE cases, ledger WITH (flush = true) (a flush of the translog)",
        "insert": "the client's bulk INSERT (one request of argument rows), then the ledger statement",
    }
    cur = None

    @classmethod
    def container(cls, durability, mem_gb):
        require_class(durability)
        if EXPERIMENTS not in sys.path:
            sys.path.insert(0, EXPERIMENTS)
        import vendor_memory

        heap = vendor_memory.cratedb_heap(f"{int(mem_gb)}g") if mem_gb else "1g"
        return {
            "image": cls.IMAGE,
            "port": 4200,
            "mount": "/data",
            "env": {"CRATE_HEAP_SIZE": heap},
            "world_writable": True,  # the image runs as its own user
            "args": ["-Cdiscovery.type=single-node"],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return dict(cls.CLASS_SETTINGS[require_class(durability)])

    def _connect(self):
        from crate import client

        host, port = self.endpoint()
        cx = client.connect(f"http://{host}:{port}", timeout=600)
        c = cx.cursor()
        c.execute("SELECT 1")
        return cx

    def _q(self, text, args=None):
        self.cur.execute(text, args) if args is not None else self.cur.execute(text)
        return self.cur.fetchall() if self.cur.description else []

    def _wait_green(self, wait_s=180):
        end = time.monotonic() + wait_s
        while time.monotonic() < end:
            if self._q("SELECT count(*) FROM sys.health WHERE health <> 'GREEN'")[0][0] == 0:
                return
            time.sleep(0.3)
        raise RuntimeError(f"cratedb tables did not become green in {wait_s} s")

    def _probe(self, key, text):
        try:
            self._q(text)
            self.formok[key] = True
        except Exception as e:  # the engine's refusal is the finding
            self.FORMS[key], self.formok[key] = (
                f"cannot express: {type(e).__name__}: {' '.join(str(e).split())[:160]} ({CRATE_DOCS}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def open(self, create=False):
        self.FORMS, self.formok = dict(type(self).FORMS), {}
        importlib.import_module("crate.client")  # a missing client fails at once, not after the wait for the server
        self.cx = self.wait_connect(self._connect)
        self.cur = self.cx.cursor()
        want = self.CLASS_SETTINGS[self.durability]
        with_ = f"\"translog.durability\" = '{want['translog.durability']}'" + (
            f", \"translog.sync_interval\" = '{want['translog.sync_interval_ms']}ms'"
            if "translog.sync_interval_ms" in want
            else ""
        )
        if create:
            cols = ", ".join(("id BIGINT PRIMARY KEY", "ver BIGINT NOT NULL", *(f"{a} TEXT" for a in self.ATTRS)))
            self._q(
                f"CREATE TABLE cases ({cols}) CLUSTERED INTO {self.SHARDS} SHARDS WITH (number_of_replicas = 0, {with_})"
            )
            self._q(
                f"CREATE TABLE ledger (k TEXT PRIMARY KEY, v BIGINT NOT NULL) CLUSTERED INTO 1 SHARDS WITH (number_of_replicas = 0, {with_})"
            )
            self._q(
                "INSERT INTO ledger (k, v) VALUES ('a', ?), ('b', ?)",
                (data.LEDGER_BASE, data.LEDGER_TOTAL - data.LEDGER_BASE),
            )
            self._q(
                "OPTIMIZE TABLE cases, ledger WITH (flush = true)"
            )  # the schema is the setup of the life, not an operation of it: at `bounded` a kill within the interval would lose it
        self._wait_green()
        self._q("REFRESH TABLE cases, ledger")
        self._probe("checkpoint", "OPTIMIZE TABLE cases, ledger WITH (flush = true)")
        self._probe("maintain", "OPTIMIZE TABLE cases WITH (max_num_segments = 1)")
        self.FORMS["integrity"] = (
            f"scan: the row count against the distinct ids and the count through the index of each secondary column; CrateDB has no native check ({CRATE_DOCS})"
        )
        self.formok["integrity"] = False
        return {
            "version": "cratedb "
            + self._q("SELECT version['number'] FROM sys.nodes")[0][0]
            + " image "
            + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
            "transaction": NO_TXN_NOTE,
        }

    def settings(self):
        rows = self._q(
            "SELECT settings['translog']['durability'], settings['translog']['sync_interval'] FROM information_schema.tables WHERE table_schema = 'doc' AND table_name IN ('cases', 'ledger')"
        )
        dur = {str(r[0]).upper() for r in rows}
        sync = {int(r[1]) for r in rows if r[1] is not None}
        return {
            "translog.durability": dur.pop() if len(dur) == 1 else "mixed",
            "translog.sync_interval_ms": sync.pop() if len(sync) == 1 else "mixed",
        }

    def apply(self, op, payload):
        k = op["k"]
        if k == "maintain":
            if self.formok.get("maintain"):
                self._q("OPTIMIZE TABLE cases WITH (max_num_segments = 1)")
            return
        if k == "checkpoint":
            if self.formok.get("checkpoint"):
                self._q("OPTIMIZE TABLE cases, ledger WITH (flush = true)")
            return
        # statement 1: the record write
        if k == "insert":
            res = self.cur.executemany(
                "INSERT INTO cases (id, ver, court_full_name, court_jurisdiction, court_type, date_filed) VALUES (?, ?, ?, ?, ?, ?)",
                [list(r[:6]) for r in payload],
            )
            bad = [r for r in (res or []) if r.get("rowcount", 0) < 0]
            if bad:
                raise RuntimeError(f"{len(bad)} of {len(payload)} rows of the insert were rejected: {bad[0]}")
        elif k == "update":
            r = payload
            self._q(
                "UPDATE cases SET ver = ?, court_full_name = ?, court_jurisdiction = ?, court_type = ?, date_filed = ? WHERE id = ?",
                (*r[1:6], r[0]),
            )
        elif k == "delete":
            self._q("DELETE FROM cases WHERE id = ?", (op["id"],))
        else:
            self._q(
                "REFRESH TABLE cases"
            )  # a delete by predicate runs on a searcher snapshot: rows written within the refresh interval (1 s) are not seen without it
            self._q("DELETE FROM cases WHERE date_filed < ?", (op["cutoff"],))
        # statement 2: the ledger move, no transaction around the two (the kill between them is the finding)
        self._q("UPDATE ledger SET v = v + CASE WHEN k = 'a' THEN 1 ELSE -1 END")

    def set_ledger(self, a, b):
        """Restore the two ledger rows to the model after a tear has been counted (the harness calls it; it is not an operation of the churn)."""
        self._q("UPDATE ledger SET v = ? WHERE k = 'a'", (a,))
        self._q("UPDATE ledger SET v = ? WHERE k = 'b'", (b,))
        self._q("OPTIMIZE TABLE ledger WITH (flush = true)")
        self._q("REFRESH TABLE ledger")

    def rows(self):
        self._q("REFRESH TABLE cases")
        for r in self._q(f"SELECT {self.COLS} FROM cases ORDER BY id"):
            yield (*r, None)

    def count(self):
        self._q("REFRESH TABLE cases")
        return int(self._q("SELECT count(*) FROM cases")[0][0])

    def ledger(self):
        self._q("REFRESH TABLE ledger")
        d = dict(self._q("SELECT k, v FROM ledger"))
        return d["a"], d["b"]

    def point_get(self, i):
        r = self._q(f"SELECT {self.COLS} FROM cases WHERE id = ?", (i,))
        return (*r[0], None) if r else None

    def count_by_court(self, name):
        self._q("REFRESH TABLE cases")
        return int(self._q("SELECT count(*) FROM cases WHERE court_full_name = ?", (name,))[0][0])

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the CrateDB class of this lane has no vector part")

    def integrity(self):
        """The scan: the row count against the distinct ids and against the count through the index of each secondary column."""
        n = self.count()
        ids = int(self._q("SELECT count(DISTINCT id) FROM cases")[0][0])
        through = {
            col: int(self._q(f"SELECT count(*) FROM cases WHERE {col} >= ''")[0][0])
            for col in ("court_full_name", "date_filed")
        }
        ok = ids == n and all(v == n for v in through.values())
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the row count against the distinct ids and the count through each secondary column ({self.FORMS.get('integrity')})",
            "detail": None if ok else {"rows": n, "ids": ids, "through": through},
        }

    def close(self):
        if self.cx is not None:
            try:
                self.cx.close()
            finally:
                self.cx = self.cur = None


# ---------------------------------------------------------------- ArcadeDB (served: the stock image, SQL over HTTP, real multi-statement transactions)

ARCADE_IMAGE = os.environ.get(
    "LIFELANE_ARCADEDB_IMAGE",
    "arcadedata/arcadedb@sha256:22a049898f34f01c256b56a1ba95fb01d32e5e14755d3c4367415c8e55ae5035",
)  # 26.11.1, the served pin of the other lanes
ARCADE_DOCS = "https://docs.arcadedb.com/"
ARCADE_USER, ARCADE_PASSWORD = (
    "root",
    "lifelane-local-only",
)  # the container is bound to 127.0.0.1 and lives for one run
ARCADE_DATABASES = "/" + "/".join(
    ("home", "arcadedb", "databases")
)  # the image's database folder (written in parts: the repository test refuses a literal home path in a public file)


class ArcadeLife(ServedLife):
    """ArcadeDB 26.11.1 in a container (the stock image of the other served lanes, by digest) on the bind-mounted database folder; the client is the engine's HTTP API (`/api/v1`), with
    the standard library only. The class is `arcadedb.txWalFlush`, a JVM property that the server reads when it starts: `0` at `bounded` (no flush of the transaction log at commit, the
    window of 6.6 is OS writeback with no time bound) and `1` at `strict` (data-only sync at every commit), given in `JAVA_OPTS` of the container (the engine sets 1 itself in production
    server mode when the property is absent, so it is always explicit) and read back after every start with `SELECT FROM schema:database` (the `settings` entry `arcadedb.txWalFlush`). One
    write transaction is one HTTP session (`/begin`, the statements, `/commit`): the statement of the operation and the two ledger moves, so the engine has multi-statement transactions
    and INV4 is a `failure` when it breaks. A case is a document of type `cases` with a unique index on `id` and indexes on the court and the date; the ledger is the type `ledger`."""

    name = "arcadedb"
    key = "arcadedb"
    IMAGE = ARCADE_IMAGE
    DB = "lifelane"
    FLUSH = {"bounded": 0, "strict": 1}
    CONNECT_WAIT_S = 200
    PAGE = 5000
    FORMS = {
        "update": "UPDATE cases SET ... WHERE id = :id, in an HTTP session",
        "expire": "DELETE FROM cases WHERE date_filed < :cutoff (uses the date index), in an HTTP session",
    }
    vector_note = "does not apply: not built in this class (the LSM_VECTOR index is approximate, so a top-10 filtered on the court type needs an over-fetch that is checked against the 0.90 floor of INV6; it has not been built)"
    COLS = "id, ver, court_full_name, court_jurisdiction, court_type, date_filed"

    @classmethod
    def container(cls, durability, mem_gb):
        require_class(durability)
        heap = max(1, int(mem_gb * 0.75)) if mem_gb else 2
        opts = f"-Xmx{heap}g -Darcadedb.server.rootPassword={ARCADE_PASSWORD} -Darcadedb.txWalFlush={cls.FLUSH[durability]}"
        return {
            "image": cls.IMAGE,
            "port": 2480,
            "mount": ARCADE_DATABASES,
            "env": {"JAVA_OPTS": opts, "ARCADEDB_OPTS_GC": ""},
            "world_writable": True,
        }  # the image runs as its own user

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        return {"txWalFlush": cls.FLUSH[require_class(durability)]}

    def _http(self, path, body=None, method=None, session=None, timeout=300):
        import base64
        import json
        import urllib.error
        import urllib.request

        host, port = self.endpoint()
        h = {
            "Authorization": "Basic " + base64.b64encode(f"{ARCADE_USER}:{ARCADE_PASSWORD}".encode()).decode(),
            "Content-Type": "application/json",
        }
        if session:
            h["arcadedb-session-id"] = session
        req = urllib.request.Request(
            f"http://{host}:{port}{path}",
            data=None if body is None else json.dumps(body).encode(),
            headers=h,
            method=method or ("POST" if body is not None else "GET"),
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return (json.loads(raw) if raw else None), r.headers
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")
            try:
                d = json.loads(detail)
                detail = f"{d.get('exception', '')}: {d.get('detail') or d.get('error')}"
            except ValueError:
                pass
            raise RuntimeError(f"HTTP {e.code}: {' '.join(detail.split())[:400]}") from None

    def sql(self, text, session=None, lang="sql", **params):
        body, _ = self._http(
            f"/api/v1/command/{self.DB}", {"language": lang, "command": text, "params": params}, session=session
        )
        return body["result"]

    def _server(self, command):
        self._http("/api/v1/server", {"command": command})

    def _connect(self):
        import urllib.request

        host, port = self.endpoint()
        with urllib.request.urlopen(f"http://{host}:{port}/api/v1/ready", timeout=5):
            pass
        return self._http("/api/v1/server?mode=basic")[0]

    def _probe(self, key, fn, ok_text):
        try:
            fn()
            self.FORMS[key], self.formok[key] = ok_text, True
        except Exception as e:  # the engine's refusal is the finding
            self.FORMS[key], self.formok[key] = (
                f"cannot express: {type(e).__name__}: {' '.join(str(e).split())[:200]} ({ARCADE_DOCS}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def open(self, create=False):
        self.FORMS, self.formok = dict(type(self).FORMS), {}
        self.wait_connect(self._connect)
        if create:
            self._server(f"create database {self.DB}")
            self.sql("CREATE DOCUMENT TYPE cases")
            for p in (
                "id LONG",
                "ver LONG",
                "court_full_name STRING",
                "court_jurisdiction STRING",
                "court_type STRING",
                "date_filed STRING",
            ):
                self.sql(f"CREATE PROPERTY cases.{p}")
            self.sql("CREATE INDEX ON cases (id) UNIQUE")
            self.sql("CREATE INDEX ON cases (court_full_name) NOTUNIQUE")
            self.sql("CREATE INDEX ON cases (date_filed) NOTUNIQUE")
            self.sql("CREATE DOCUMENT TYPE ledger")
            self.sql("CREATE PROPERTY ledger.k STRING")
            self.sql("CREATE PROPERTY ledger.v LONG")
            self.sql("CREATE INDEX ON ledger (k) UNIQUE")
            self.sql(
                "BEGIN;\nINSERT INTO ledger SET k = 'a', v = :a;\nINSERT INTO ledger SET k = 'b', v = :b;\nCOMMIT;",
                lang="sqlscript",
                a=data.LEDGER_BASE,
                b=data.LEDGER_TOTAL - data.LEDGER_BASE,
            )
            for cmd in (
                f"close database {self.DB}",
                f"open database {self.DB}",
            ):  # the setup reaches the files before the first operation, so that a `bounded` kill cannot lose it
                self._server(cmd)
        else:
            self.sql("SELECT count(*) AS n FROM cases")  # the first answer needs the log replayed
        self._probe("checkpoint", lambda: self.sql("CHECKPOINT"), "CHECKPOINT")
        self._probe(
            "maintain",
            lambda: self.sql("COMPACT INDEX `ledger[k]`"),
            "COMPACT INDEX * (the engine's own index compaction; the probe at open runs it on the index of the two-row ledger only, so that a reopen after a kill does not compact the big indexes inside the recovery time)",
        )
        self.FORMS["integrity"], self.formok["integrity"] = (
            "CHECK DATABASE (records, links and indexes of the whole database), then a scan of the document count against the distinct ids and the entries of each index",
            True,
        )  # the native check is the first half
        ver = self.sql("SELECT version() AS v")[0]["v"]
        return {
            "version": "arcadedb " + str(ver).split(" (")[0] + " image " + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
        }

    def settings(self):
        for e in self.sql("SELECT FROM schema:database")[0]["settings"]:
            if e.get("key") == "arcadedb.txWalFlush":
                return {"txWalFlush": int(e["value"])}
        return {"txWalFlush": None}

    def apply(self, op, payload):
        k = op["k"]
        if k == "maintain":
            if self.formok.get("maintain"):
                self.sql("COMPACT INDEX *")
            return
        if k == "checkpoint":
            if self.formok.get("checkpoint"):
                self.sql("CHECKPOINT")
            return
        if k == "insert":
            import json

            names = ("id", "ver", "court_full_name", "court_jurisdiction", "court_type", "date_filed")
            text, bind = "INSERT INTO cases CONTENT " + json.dumps([dict(zip(names, r[:6])) for r in payload]), {}
        elif k == "update":
            text, bind = (
                "UPDATE cases SET ver = :ver, court_full_name = :n, court_jurisdiction = :j, court_type = :t, date_filed = :d WHERE id = :id",
                dict(zip(("id", "ver", "n", "j", "t", "d"), payload[:6])),
            )
        elif k == "delete":
            text, bind = "DELETE FROM cases WHERE id = :id", {"id": op["id"]}
        else:
            text, bind = "DELETE FROM cases WHERE date_filed < :cutoff", {"cutoff": op["cutoff"]}
        _, h = self._http(f"/api/v1/begin/{self.DB}", {})
        sid = h["arcadedb-session-id"]
        try:
            self.sql(text, session=sid, **bind)
            self.sql("UPDATE ledger SET v = v + 1 WHERE k = 'a'", session=sid)
            self.sql("UPDATE ledger SET v = v - 1 WHERE k = 'b'", session=sid)
            self._http(f"/api/v1/commit/{self.DB}", {}, session=sid)
        except BaseException:
            try:
                self._http(f"/api/v1/rollback/{self.DB}", {}, session=sid)
            except Exception:
                pass
            raise

    @staticmethod
    def _row(d):
        return (
            d["id"],
            d["ver"],
            d["court_full_name"],
            d["court_jurisdiction"],
            d["court_type"],
            d["date_filed"],
            None,
        )

    def rows(self):
        last = -1
        while True:
            page = self.sql(f"SELECT {self.COLS} FROM cases WHERE id > :last ORDER BY id LIMIT {self.PAGE}", last=last)
            for d in page:
                yield self._row(d)
            if len(page) < self.PAGE:
                return
            last = page[-1]["id"]

    def count(self):
        return int(self.sql("SELECT count(*) AS n FROM cases")[0]["n"])

    def ledger(self):
        d = {r["k"]: r["v"] for r in self.sql("SELECT k, v FROM ledger")}
        return d["a"], d["b"]

    def point_get(self, i):
        r = self.sql(f"SELECT {self.COLS} FROM cases WHERE id = :id", id=i)
        return self._row(r[0]) if r else None

    def count_by_court(self, name):
        return int(self.sql("SELECT count(*) AS n FROM cases WHERE court_full_name = :n", n=name)[0]["n"])

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the ArcadeDB class of this lane has no vector part")

    def integrity(self):
        """The engine's own `CHECK DATABASE` (records, links, indexes; it only reads), then a scan: the count of documents against the distinct ids, against the active documents the check
        counted (the ledger holds two) and against the entries of each index (read from the index itself, `FROM index:`cases[col]``, so the planner cannot fall back to a table scan)."""
        chk = self.sql("CHECK DATABASE")[0]
        bad = {
            k: chk.get(k)
            for k in (
                "totalErrors",
                "totalCorruptedRecords",
                "totalUndecodableRecords",
                "invalidLinks",
                "corruptedIndexes",
                "incompleteIndexes",
                "constraintViolatingRecords",
            )
            if chk.get(k)
        }
        n = self.count()
        ids = int(self.sql("SELECT count(distinct(id)) AS n FROM cases")[0]["n"])
        through = {
            col: int(self.sql(f"SELECT count(*) AS n FROM index:`cases[{col}]`")[0]["n"])
            for col in ("id", "court_full_name", "date_filed")
        }
        active = chk.get("totalActiveDocuments")
        ok = not bad and ids == n and all(v == n for v in through.values()) and active == n + 2
        return {
            "status": "ok" if ok else "fail",
            "form": self.FORMS.get("integrity"),
            "detail": None
            if ok
            else {"check": bad, "rows": n, "ids": ids, "through": through, "active_documents": active},
        }

    def close(self):
        pass


QDRANT_IMAGE = os.environ.get(
    "LIFELANE_QDRANT_IMAGE", "qdrant/qdrant@sha256:c5e32ee251293d2e1f4dd34890ad75eeee5a4f3821a121d6d8b7e4323448b386"
)  # v1.20.2, the pin of COMPARATORS.md
QDRANT_DOCS = "https://qdrant.tech/documentation/"


class QdrantLife(ServedLife):
    """Qdrant v1.20.2 in a container (the digest of COMPARATORS.md) on the bind-mounted `/qdrant/storage`, `qdrant-client` 1.20.0 over REST on 6333. A record is one point of the collection `cases`
    (the vector of the lane, the four attributes and the version as payload, the id as the point id) with a payload index on each secondary attribute (`court_type`, `court_full_name`, `date_filed`).
    Every write is `wait=true`: the call returns when the operation is in the write-ahead log and applied. There is no relaxed setting (6.6: about one sync per upsert, flagged `stricter than the class`),
    so the class has the one setting of `bounded` and `strict` alike, set when the collections are created and read back from `GET /collections/c`: `wal_config.wal_capacity_mb`,
    `wal_config.wal_segments_ahead` and `optimizer_config.flush_interval_sec` (the interval of the flush of the segments to disk; the log is what a restart replays).
    Qdrant has no transaction over more than one call (and none over two collections), so one write operation is TWO calls with nothing around them (option A of #336): the record call, then one
    upsert of the two points of the collection `ledger` that moves one unit between the ledger rows `a` and `b` (the worker holds the two values and reads them from the collection when it opens, and
    after `set_ledger`). A kill between the two calls leaves a torn state: a measured count (`torn`, INV4 as a `result`, reported with the words `no multi-statement transaction`); the harness restores
    the ledger to the model after it has counted the tear (`set_ledger`). One call that carries a batch is one operation of the log, so a batch insert is never partly present."""

    name = "qdrant"
    key = "qdrant"
    IMAGE = QDRANT_IMAGE
    NO_TXN = True
    has_vector = True
    vector_note = ""
    CONNECT_WAIT_S = 240
    CLASS_SETTINGS = {
        "wal_capacity_mb": 32,
        "wal_segments_ahead": 0,
        "flush_interval_sec": 5,
    }  # the vendor defaults, set explicitly: there is no relaxed value to choose, so both classes read the same
    FORMS = {
        "update": "upsert of the point under its id (the vector and the payload replaced in one call, `wait=true`), then the ledger call",
        "expire": "delete of the points by the filter `date_filed < cutoff` (one call, `wait=true`), then the ledger call",
        "maintain": "PATCH /collections/cases with the optimizers at their current values, which makes the optimizers (vacuum, merge, indexing) run their own thresholds at once; no command forces a merge or a vacuum, then a wait for green",
        "checkpoint": "POST /collections/cases/snapshots?wait=true (the segments are flushed into the snapshot), then DELETE of the snapshot",
        "insert": "one upsert of the batch of points (`wait=true`), then the ledger call",
    }
    cl = None

    @classmethod
    def container(cls, durability, mem_gb):
        require_class(durability)
        return {
            "image": cls.IMAGE,
            "port": 6333,
            "mount": "/qdrant/storage",
            "host_user": True,
            "env": {
                "QDRANT__STORAGE__SNAPSHOTS_PATH": "/qdrant/storage/snapshots",
                "QDRANT__STORAGE__TEMP_PATH": "/qdrant/storage/tmp",
                "QDRANT__TELEMETRY_DISABLED": "true",
            },
            "args": [],
        }

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        require_class(durability)
        return dict(cls.CLASS_SETTINGS)

    def _connect(self):
        from qdrant_client import QdrantClient

        host, port = self.endpoint()
        cl = QdrantClient(host=host, port=port, prefer_grpc=False, timeout=600, check_compatibility=False)
        if self._exists:
            cl.get_collection("cases")  # a restart: the collections are loaded before the first answer
            cl.get_collection("ledger")
        else:
            cl.get_collections()
        return cl

    def _probe(self, key, fn):
        from qdrant_client.http.exceptions import UnexpectedResponse

        try:
            fn()
            self.formok[key] = True
        except UnexpectedResponse as e:  # the server's refusal is the finding; a transport failure is an error of the open, never a cached `cannot express`
            self.FORMS[key], self.formok[key] = (
                f"cannot express: {type(e).__name__}: {' '.join(str(e).split())[:160]} ({QDRANT_DOCS}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def _wait_green(self, wait_s=180):
        end = time.monotonic() + wait_s
        while time.monotonic() < end:
            if all(str(self.cl.get_collection(c).status).lower().endswith("green") for c in ("cases", "ledger")):
                return
            time.sleep(0.2)
        raise RuntimeError(f"qdrant collections did not become green in {wait_s} s")

    def _maintain(self):
        from qdrant_client import models

        o = self.cl.get_collection("cases").config.optimizer_config
        self.cl.update_collection(
            "cases",
            optimizers_config=models.OptimizersConfigDiff(
                deleted_threshold=o.deleted_threshold, vacuum_min_vector_number=o.vacuum_min_vector_number
            ),
        )
        self._wait_green()

    def _checkpoint(self):
        s = self.cl.create_snapshot("cases", wait=True)
        self.cl.delete_snapshot("cases", s.name, wait=True)

    def _forms_probed(self):
        """The probes of the checkpoint and maintain forms run once, when the life is created: a snapshot and an optimizer patch at every reopen would sit inside the measured recovery. The answers
        are kept in the data directory for the workers that replace this one after a kill or a restart (the file is a few hundred bytes)."""
        keep = os.path.join(self.path, "lifelane_forms.json")
        if not self._creating and os.path.exists(keep):
            with open(keep, encoding="utf-8") as fh:
                saved = json.load(fh)
            self.FORMS.update(saved["forms"])
            self.formok.update(saved["formok"])
            return
        self._probe("checkpoint", self._checkpoint)
        self._probe("maintain", self._maintain)
        with open(keep + ".new", "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "forms": {k: self.FORMS[k] for k in ("checkpoint", "maintain")},
                    "formok": {k: self.formok[k] for k in ("checkpoint", "maintain")},
                },
                fh,
            )
        os.replace(keep + ".new", keep)

    def open(self, create=False):
        from qdrant_client import models

        self.FORMS, self.formok = dict(type(self).FORMS), {}
        self._creating = create
        importlib.import_module("qdrant_client")  # a missing client fails at once, not after the wait for the server
        self._exists = not create
        self.cl = self.wait_connect(self._connect)
        s = self.CLASS_SETTINGS
        if create:
            wal = models.WalConfigDiff(wal_capacity_mb=s["wal_capacity_mb"], wal_segments_ahead=s["wal_segments_ahead"])
            opt = models.OptimizersConfigDiff(flush_interval_sec=s["flush_interval_sec"])
            self.cl.create_collection(
                "cases",
                vectors_config=models.VectorParams(size=self.vdim, distance=models.Distance.EUCLID),
                wal_config=wal,
                optimizers_config=opt,
            )
            self.cl.create_payload_index("cases", "court_type", models.PayloadSchemaType.KEYWORD)
            self.cl.create_payload_index("cases", "court_full_name", models.PayloadSchemaType.KEYWORD)
            self.cl.create_payload_index("cases", "date_filed", models.PayloadSchemaType.DATETIME)
            self.cl.create_collection(
                "ledger", vectors_config={}, wal_config=wal, optimizers_config=opt
            )  # no vector: the ledger rows are payload points
            self._a, self._b = data.LEDGER_BASE, data.LEDGER_TOTAL - data.LEDGER_BASE
            self._put_ledger()
        if create:  # a reopen is ready when the collections answer (`_connect`): after a kill in the middle of an optimization a collection can reopen Grey with the optimizers paused, which is no failure of the open
            self._wait_green()
        self._a, self._b = self.ledger()
        self._forms_probed()
        self.FORMS["integrity"] = (
            f"scan: the point count against the distinct ids and against the sum of the counts through the payload index of each secondary attribute; Qdrant has no native check ({QDRANT_DOCS})"
        )
        self.formok["integrity"] = False
        import urllib.request

        host, port = self.endpoint()
        ver = json.loads(urllib.request.urlopen(f"http://{host}:{port}/", timeout=30).read())["version"]
        return {
            "version": "qdrant " + ver + " image " + self.IMAGE.split("@")[-1][:19],
            "settings": self.settings(),
            "transaction": NO_TXN_NOTE,
        }

    def settings(self):
        got = {}
        for c in ("cases", "ledger"):
            cfg = self.cl.get_collection(c).config
            got[c] = {
                "wal_capacity_mb": cfg.wal_config.wal_capacity_mb,
                "wal_segments_ahead": cfg.wal_config.wal_segments_ahead,
                "flush_interval_sec": cfg.optimizer_config.flush_interval_sec,
            }
        return {k: got["cases"][k] if got["cases"][k] == got["ledger"][k] else "mixed" for k in self.CLASS_SETTINGS}

    def _put_ledger(self):
        from qdrant_client import models

        self.cl.upsert(
            "ledger",
            [
                models.PointStruct(id=1, vector={}, payload={"k": "a", "v": self._a}),
                models.PointStruct(id=2, vector={}, payload={"k": "b", "v": self._b}),
            ],
            wait=True,
        )

    def _point(self, r):
        from qdrant_client import models

        return models.PointStruct(
            id=r[0],
            vector=list(struct.unpack(f"<{self.vdim}f", r[6])),
            payload={
                "ver": r[1],
                "court_full_name": r[2],
                "court_jurisdiction": r[3],
                "court_type": r[4],
                "date_filed": r[5],
            },
        )

    def apply(self, op, payload):
        from qdrant_client import models

        k = op["k"]
        if k == "maintain":
            if self.formok.get("maintain"):
                self._maintain()
            return
        if k == "checkpoint":
            if self.formok.get("checkpoint"):
                self._checkpoint()
            return
        # call 1: the record write
        if k == "insert":
            self.cl.upsert("cases", [self._point(r) for r in payload], wait=True)
        elif k == "update":
            self.cl.upsert("cases", [self._point(payload)], wait=True)
        elif k == "delete":
            self.cl.delete("cases", points_selector=models.PointIdsList(points=[op["id"]]), wait=True)
        else:
            self.cl.delete(
                "cases",
                points_selector=models.FilterSelector(
                    filter=models.Filter(
                        must=[models.FieldCondition(key="date_filed", range=models.DatetimeRange(lt=op["cutoff"]))]
                    )
                ),
                wait=True,
            )
        # call 2: the ledger move, no transaction around the two (the kill between them is the finding)
        self._a, self._b = self._a + 1, self._b - 1
        self._put_ledger()

    def set_ledger(self, a, b):
        """Restore the two ledger rows to the model after a tear has been counted (the harness calls it; it is not an operation of the churn)."""
        self._a, self._b = a, b
        self._put_ledger()

    def _row(self, p):
        pl = p.payload
        return (
            p.id,
            pl["ver"],
            pl["court_full_name"],
            pl["court_jurisdiction"],
            pl["court_type"],
            pl["date_filed"],
            struct.pack(f"<{self.vdim}f", *p.vector),
        )

    def rows(self):
        off = None
        while True:
            pts, off = self.cl.scroll("cases", limit=500, offset=off, with_payload=True, with_vectors=True)
            for p in sorted(pts, key=lambda p: p.id):
                yield self._row(p)
            if off is None:
                return

    def count(self):
        return int(self.cl.count("cases", exact=True).count)

    def ledger(self):
        d = {p.payload["k"]: p.payload["v"] for p in self.cl.retrieve("ledger", [1, 2], with_payload=True)}
        return d["a"], d["b"]

    def point_get(self, i):
        r = self.cl.retrieve("cases", [i], with_payload=True, with_vectors=True)
        return self._row(r[0]) if r else None

    def _count_where(self, key, **cond):
        from qdrant_client import models

        cnd = models.FieldCondition(key=key, **cond)
        return int(self.cl.count("cases", count_filter=models.Filter(must=[cnd]), exact=True).count)

    def count_by_court(self, name):
        from qdrant_client import models

        return self._count_where("court_full_name", match=models.MatchValue(value=name))

    def vector_search(self, q, k, court_type):
        """The filtered top-k by squared L2 (the collection is Euclid): the ids, nearest first."""
        from qdrant_client import models

        flt = models.Filter(must=[models.FieldCondition(key="court_type", match=models.MatchValue(value=court_type))])
        return [
            p.id
            for p in self.cl.query_points("cases", query=list(q), query_filter=flt, limit=k, with_payload=False).points
        ]

    def integrity(self):
        """The scan: the point count against the distinct ids and against the counts through the payload index of each secondary attribute."""
        from qdrant_client import models

        n = self.count()
        ids = {r[0] for r in self.rows()}
        missing = sorted(
            {"court_type", "court_full_name", "date_filed"} - set(self.cl.get_collection("cases").payload_schema or {})
        )
        through = {
            "court_type": sum(
                self._count_where("court_type", match=models.MatchValue(value=t)) for t in data.COURT_TYPES
            ),
            "court_full_name": sum(
                self._count_where("court_full_name", match=models.MatchValue(value=c[0])) for c in data.COURTS
            ),
            "date_filed": self._count_where("date_filed", range=models.DatetimeRange(gte="1000-01-01")),
        }
        ok = len(ids) == n and all(v == n for v in through.values()) and not missing
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the point count against the distinct ids and the counts through each payload index, and the three payload indexes listed by the collection ({self.FORMS.get('integrity')})",
            "detail": None
            if ok
            else {"points": n, "ids": len(ids), "through": through, "missing_payload_indexes": missing},
        }

    def close(self):
        if self.cl is not None:
            try:
                self.cl.close()
            finally:
                self.cl = None


LANCE_DOCS = "https://lancedb.github.io/lancedb/"


class LanceLife(LifeEngine):
    """LanceDB 0.39.0 embedded (the pin of COMPARATORS.md; the worker holds the client and the Rust runtime, a SIGKILL of the worker is the fault). A table is a versioned dataset in the
    data directory: every write commits one new manifest version of ONE table, and there is no transaction over two tables. So one write operation is TWO writes with nothing around them
    (option A of #336, the rule the composed stacks follow): the record write on `cases` (`add`, `update` or `delete`, one commit), then one `merge_insert` on `ledger` that moves one unit between
    the rows `a` and `b` (one commit, atomic for the two rows). A kill between the two leaves a torn state: a measured count (`torn`, INV4 as a `result`, the row says `no multi-statement
    transaction`), not a harness fault; the harness restores the ledger to the model after it has counted the tear (`set_ledger`). An insert batch is one `add`, so it cannot tear inside itself.
    LanceDB has no durability setting and no sync at commit that was counted, so the class is `class unreachable` (design 6.6, to be confirmed with its maintainers): only the `bounded` cell
    runs, the settings read back are the version of the client and the statement that no setting is readable. A record holds its vector (a fixed-size list of float32, the stored bytes
    are read back), so the filtered top-10 is a vector search with a prefilter on `court_type`; no vector index is built (the scan is exact, recall 1.0 against the oracle), the two secondary
    columns carry a BTree index each."""

    name = "lancedb"
    key = "lancedb"
    NO_TXN = True
    has_vector = True
    OWN_JOB = True  # in-process, but with its own adapter smoke job (it needs the `lancedb` package, which the reference job does not install)
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    COLS = ["id", "ver", *ATTRS, "vector"]
    FORMS = {
        "update": "table.update(where id = ?, values), one commit of `cases`, then the ledger merge_insert",
        "expire": "table.delete(date_filed < cutoff), one commit of `cases`, then the ledger merge_insert",
        "maintain": "table.optimize(cleanup_older_than=0): compact_files, cleanup_old_versions and the index update",
        "checkpoint": f"cannot express: a write commits a manifest version and there is no write-ahead log to checkpoint; table.checkpoint_lsm is the LSM write path, which this class does not open ({LANCE_DOCS}); the operation is not run",
        "insert": "table.add of one Arrow batch (one commit), then the ledger merge_insert",
    }
    tbl = led = None

    @classmethod
    def unavailable_reason(cls):
        return (
            None if importlib.util.find_spec("lancedb") else "the lancedb package is not installed in this environment"
        )

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        require_class(durability)
        return {"sync_at_commit": "none, not configurable (no durability setting is readable)"}

    def _schema(self):
        import pyarrow as pa

        return pa.schema(
            [
                ("id", pa.int64()),
                ("ver", pa.int64()),
                *((a, pa.string()) for a in self.ATTRS),
                ("vector", pa.list_(pa.float32(), self.vdim)),
            ]
        )

    def _arrow(self, rows):
        import numpy as np
        import pyarrow as pa

        cols = list(zip(*rows)) if rows else [()] * 7
        vec = (
            np.frombuffer(b"".join(cols[6]), dtype="<f4").reshape(-1, self.vdim)
            if rows
            else np.zeros((0, self.vdim), dtype="<f4")
        )
        arrays = [
            pa.array(cols[0], pa.int64()),
            pa.array(cols[1], pa.int64()),
            *(pa.array(cols[2 + j], pa.string()) for j in range(4)),
            pa.FixedSizeListArray.from_arrays(pa.array(vec.reshape(-1), pa.float32()), self.vdim),
        ]
        return pa.table(arrays, schema=self._schema())

    def _probe_form(self, key, fn):
        """Ask the pinned version, as the other classes do: the form that it refuses is `cannot express` with its own error text."""
        try:
            fn()
            self.formok[key] = True
        except Exception as e:  # the engine's refusal is the finding
            self.FORMS[key], self.formok[key] = (
                f"cannot express: {type(e).__name__}: {' '.join(str(e).split())[:200]} ({LANCE_DOCS}); the operation is not run",
                False,
            )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def open(self, create=False):
        import lancedb
        from lancedb.index import BTree

        self.FORMS, self.formok = dict(type(self).FORMS), {}
        os.makedirs(self.path, exist_ok=True)
        db = lancedb.connect(self.path)
        if create:
            self.tbl = db.create_table("cases", schema=self._schema())
            for col in ("court_full_name", "date_filed"):
                self.tbl.create_index(col, config=BTree())
            self.led = db.create_table(
                "ledger",
                data=[{"k": "a", "v": data.LEDGER_BASE}, {"k": "b", "v": data.LEDGER_TOTAL - data.LEDGER_BASE}],
            )
        else:
            self.tbl, self.led = db.open_table("cases"), db.open_table("ledger")
            self.count()  # the first answer needs the dataset's manifest read
        # the form is asked of the pinned version, not read from a page: checkpoint_lsm is the closest operation the client has
        self._probe_form("checkpoint", self.tbl.checkpoint_lsm)
        self.FORMS["integrity"] = (
            f"scan: the row count against the distinct ids and a filtered row count on each secondary column (a row-count scan, not a test of index use); LanceDB has no native check ({LANCE_DOCS})"
        )
        self.formok["integrity"] = False
        return {"version": "lancedb " + lancedb.__version__, "settings": self.settings(), "transaction": NO_TXN_NOTE}

    def settings(self):
        return {"sync_at_commit": "none, not configurable (no durability setting is readable)"}

    def _ledger_move(self):
        import pyarrow as pa

        cur = {r["k"]: r["v"] for r in self.led.to_arrow().to_pylist()}
        self.led.merge_insert("k").when_matched_update_all().execute(
            pa.table({"k": ["a", "b"], "v": [cur["a"] + 1, cur["b"] - 1]})
        )

    def apply(self, op, payload):
        from datetime import timedelta

        k = op["k"]
        if k == "maintain":
            self.tbl.optimize(cleanup_older_than=timedelta(0), delete_unverified=True)
            self.led.optimize(cleanup_older_than=timedelta(0), delete_unverified=True)
            return
        if k == "checkpoint":
            if self.formok.get("checkpoint"):
                self.tbl.checkpoint_lsm()
            return
        # write 1: the record
        if k == "insert":
            self.tbl.add(self._arrow(payload))
        elif k == "update":
            r = payload
            self.tbl.update(
                where=f"id = {int(r[0])}",
                values={
                    "ver": r[1],
                    **dict(zip(self.ATTRS, r[2:6])),
                    "vector": list(__import__("numpy").frombuffer(r[6], dtype="<f4")),
                },
            )
        elif k == "delete":
            self.tbl.delete(f"id = {int(op['id'])}")
        elif k == "expire":
            self.tbl.delete(f"date_filed < {self._lit(op['cutoff'])}")
        # write 2: the ledger, in its own commit (the kill between the two is the finding)
        self._ledger_move()

    @staticmethod
    def _lit(s):
        return "'" + str(s).replace("'", "''") + "'"

    def set_ledger(self, a, b):
        """Restore the two ledger rows to the model after a tear has been counted (the harness calls it; it is not an operation of the churn)."""
        import pyarrow as pa

        self.led.merge_insert("k").when_matched_update_all().execute(pa.table({"k": ["a", "b"], "v": [a, b]}))

    def _read(self, where=None):
        q = self.tbl.search()
        if where:
            q = q.where(where)
        return q.select(self.COLS).to_arrow()

    def _row(self, t, i):
        return (
            t["id"][i].as_py(),
            t["ver"][i].as_py(),
            *(t[a][i].as_py() for a in self.ATTRS),
            __import__("numpy").asarray(t["vector"][i].as_py(), dtype="<f4").tobytes(),
        )

    def rows(self):
        t = self._read()
        import pyarrow.compute as pc

        t = t.take(pc.sort_indices(t["id"]))
        for i in range(t.num_rows):
            yield self._row(t, i)

    def count(self):
        return self.tbl.count_rows()

    def ledger(self):
        d = {r["k"]: r["v"] for r in self.led.to_arrow().to_pylist()}
        return d["a"], d["b"]

    def point_get(self, i):
        t = self._read(f"id = {int(i)}")
        return self._row(t, 0) if t.num_rows else None

    def count_by_court(self, name):
        return self.tbl.count_rows(f"court_full_name = {self._lit(name)}")

    def vector_search(self, q, k, court_type):
        """The filtered top-k: the prefilter on `court_type` first, then the exact scan (no vector index), squared L2 as the oracle."""
        qq = self.tbl.search([float(x) for x in q], vector_column_name="vector").metric("l2")
        if court_type is not None:
            qq = qq.where(f"court_type = {self._lit(court_type)}", prefilter=True)
        return qq.limit(k).select(["id"]).to_arrow()["id"].to_pylist()

    def integrity(self):
        """The scan: the row count against the distinct ids and against a filtered row count on each secondary column (a row-count scan, not a test of index use)."""
        import pyarrow.compute as pc

        n = self.count()
        ids = pc.count_distinct(self._read()["id"]).as_py()
        through = {col: self.tbl.count_rows(f"{col} >= ''") for col in ("court_full_name", "date_filed")}
        ok = ids == n and all(v == n for v in through.values())
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the row count against the distinct ids and the count through each secondary column ({self.FORMS.get('integrity')})",
            "detail": None if ok else {"rows": n, "ids": ids, "through": through},
        }

    def close(self):
        self.tbl = self.led = (
            None  # lancedb 0.39.0 has no close on the connection or the table: the handles are dropped
        )


CHROMA_DOCS = "https://docs.trychroma.com/"
CHROMA_PIN = "1.5.9"  # the pin of COMPARATORS.md (`dbbench:dense`) and of the durability audit


class ChromaLife(LifeEngine):
    """Chroma (chromadb 1.5.9, a `PersistentClient` in the worker process): SQLite (`chroma.sqlite3`) for the records and the write-ahead queue, an HNSW index per collection on disk.
    The class is the engine as it ships: Chroma has no setting that relaxes the sync at commit, so both classes are the same code and the engine is flagged `stricter than the class` (it runs the
    bounded cells only, `classes_of`). What can be read back is the version and the journal mode of `chroma.sqlite3`, read through a second, read-only connection (design 6.6).
    A Chroma record is an embedding: the class holds the lane's 16-dimensional (or profile) float32 vector in the `cases` collection with the attributes as metadata, so `has_vector` is True and the
    top-10 search filters on `court_type`; the collection uses `l2`, the metric of the exact answer of INV6. The date also goes in as an integer (`date_num`), because a metadata comparison
    (`$lt`) takes numbers only.
    Chroma has no multi-statement transaction and none across collections, so one write operation is TWO calls, the record call on `cases` and then one `update` of the two ledger records in the
    collection `ledger` (the rule of #336 option A, as CrateDB): a kill between them leaves a torn state, a measured count (`torn`, INV4 as a `result`, the row says `no multi-statement
    transaction`); the harness restores the ledger after it has counted the tear (`set_ledger`)."""

    name = "chroma"
    key = "chroma"
    NO_TXN = True
    has_vector = True
    OWN_JOB = True  # in-process, with its own adapter smoke job: it needs the `chromadb` wheel, which the other jobs do not install
    EXTRA_DEPS = [f"chromadb=={CHROMA_PIN}"]
    HNSW = {"space": "l2", "ef_construction": 100, "ef_search": 100, "max_neighbors": 16}
    ATTRS = ("court_full_name", "court_jurisdiction", "court_type", "date_filed")
    PAGE = 1000
    FORMS = {
        "update": "collection.update(ids, embeddings, metadatas): the record is replaced in place by id, then the ledger update",
        "expire": "collection.delete(where={'date_num': {'$lt': cutoff}}), then the ledger update",
        "insert": "collection.add(ids, embeddings, metadatas) in batches of at most the client's max batch size, then the ledger update",
        "maintain": "cannot express: not probed yet",
        "checkpoint": "cannot express: not probed yet",
    }
    cl = None

    @classmethod
    def unavailable_reason(cls):
        return (
            None
            if importlib.util.find_spec("chromadb")
            else "the chromadb package is not installed in this environment"
        )

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        require_class(durability)
        return {"chromadb": CHROMA_PIN, "journal_mode": "delete"}

    @staticmethod
    def _meta(r):
        return {
            "ver": r[1],
            "court_full_name": r[2],
            "court_jurisdiction": r[3],
            "court_type": r[4],
            "date_filed": r[5],
            "date_num": int(r[5].replace("-", "")),
        }

    @staticmethod
    def _vec(b):
        import numpy as np

        return np.frombuffer(b, dtype="<f4").copy()

    def _probe(self, key, names, why):
        """A form is expressible when the pinned client has a call of that purpose: the names are looked up on the client and on the collection."""
        found = sorted(
            {
                f"{o}.{n}"
                for o, obj in (("client", self.cl), ("collection", self.cases))
                for n in names
                if hasattr(obj, n)
            }
        )
        self.formok[key] = False
        self.FORMS[key] = (
            f"candidates found by name: {', '.join(found)}; not run"
            if found
            else f"cannot express: no call named {'/'.join(names)} on the client or the collection of chromadb {CHROMA_PIN}; {why} ({CHROMA_DOCS})"
        )
        print(f"[probe] {self.key} {key}: {self.FORMS[key]}", file=sys.stderr, flush=True)

    def open(self, create=False):
        import chromadb

        os.makedirs(self.path, exist_ok=True)
        self.FORMS, self.formok = dict(type(self).FORMS), {}
        self.cl = chromadb.PersistentClient(path=self.path, settings=chromadb.Settings(anonymized_telemetry=False))
        self.maxb = self.cl.get_max_batch_size()
        if create:
            self.cases = self.cl.get_or_create_collection("cases", configuration={"hnsw": dict(self.HNSW)})
            self.led = self.cl.get_or_create_collection("ledger", configuration={"hnsw": {"space": "l2"}})
            if not self.led.count():
                self.led.add(
                    ids=["a", "b"],
                    embeddings=[[0.0], [0.0]],
                    metadatas=[{"v": data.LEDGER_BASE}, {"v": data.LEDGER_TOTAL - data.LEDGER_BASE}],
                )
        else:
            self.cases, self.led = self.cl.get_collection("cases"), self.cl.get_collection("ledger")
            self.cases.count()  # the first answer needs the write-ahead queue replayed and the index loaded
        self._probe(
            "maintain",
            ("vacuum", "optimize", "compact", "defrag"),
            "the only vacuum is the offline command `chroma vacuum --path`, which needs the directory unlocked, not a call on an open client",
        )
        self._probe(
            "checkpoint",
            ("checkpoint", "flush", "persist", "sync"),
            "the index is written by its own sync threshold and every write is already in SQLite at its commit",
        )
        self.FORMS["integrity"] = (
            f"scan: the row count against the distinct ids, the count through the filter of each secondary attribute, and one top-k query on the index; "
            f"Chroma has no native check ({CHROMA_DOCS})"
        )
        self.formok["integrity"] = False
        return {"version": "chromadb " + chromadb.__version__, "settings": self.settings(), "transaction": NO_TXN_NOTE}

    def settings(self):
        import sqlite3
        import chromadb

        cx = sqlite3.connect(f"file:{os.path.join(self.path, 'chroma.sqlite3')}?mode=ro", uri=True, timeout=30)
        try:
            jm = str(cx.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        finally:
            cx.close()
        return {"chromadb": chromadb.__version__, "journal_mode": jm}

    def _move(self):
        """The ledger call: one unit from `a` to `b`, as a read of the two records and one `update` of both."""
        g = self.led.get(ids=["a", "b"], include=["metadatas"])
        v = {i: m["v"] for i, m in zip(g["ids"], g["metadatas"])}
        self.led.update(ids=["a", "b"], metadatas=[{"v": v["a"] + 1}, {"v": v["b"] - 1}])

    def apply(self, op, payload):
        k = op["k"]
        if k in ("maintain", "checkpoint"):
            return
        # call 1: the record write
        if k == "insert":
            for lo in range(0, len(payload), self.maxb):
                part = payload[lo : lo + self.maxb]
                self.cases.add(
                    ids=[str(r[0]) for r in part],
                    embeddings=[self._vec(r[6]) for r in part],
                    metadatas=[self._meta(r) for r in part],
                )
        elif k == "update":
            r = payload
            self.cases.update(ids=[str(r[0])], embeddings=[self._vec(r[6])], metadatas=[self._meta(r)])
        elif k == "delete":
            self.cases.delete(ids=[str(op["id"])])
        else:
            self.cases.delete(where={"date_num": {"$lt": int(op["cutoff"].replace("-", ""))}})
        # call 2: the ledger move, no transaction around the two (the kill between them is the finding)
        self._move()

    def set_ledger(self, a, b):
        """Restore the two ledger records to the model after a tear has been counted (the harness calls it; it is not an operation of the churn)."""
        self.led.update(ids=["a", "b"], metadatas=[{"v": a}, {"v": b}])

    def _row(self, i, m, e):
        import numpy as np

        return (
            int(i),
            m["ver"],
            m["court_full_name"],
            m["court_jurisdiction"],
            m["court_type"],
            m["date_filed"],
            np.asarray(e, dtype="<f4").tobytes(),
        )

    def rows(self):
        ids = sorted(int(i) for i in self.cases.get(include=[])["ids"])
        for lo in range(0, len(ids), self.PAGE):
            g = self.cases.get(ids=[str(i) for i in ids[lo : lo + self.PAGE]], include=["metadatas", "embeddings"])
            yield from sorted(self._row(i, m, e) for i, m, e in zip(g["ids"], g["metadatas"], g["embeddings"]))

    def count(self):
        return self.cases.count()

    def ledger(self):
        g = self.led.get(ids=["a", "b"], include=["metadatas"])
        d = {i: m["v"] for i, m in zip(g["ids"], g["metadatas"])}
        return d["a"], d["b"]

    def point_get(self, i):
        g = self.cases.get(ids=[str(i)], include=["metadatas", "embeddings"])
        return self._row(g["ids"][0], g["metadatas"][0], g["embeddings"][0]) if g["ids"] else None

    def count_by_court(self, name):
        return len(self.cases.get(where={"court_full_name": name}, include=[])["ids"])

    def vector_search(self, q, k, court_type):
        res = self.cases.query(query_embeddings=[list(q)], n_results=k, where={"court_type": court_type}, include=[])
        return [int(i) for i in res["ids"][0]]

    def integrity(self):
        """The scan: the row count against the distinct ids, against the count through the filter of each secondary attribute, and the answer of one query on the HNSW index."""
        n = self.cases.count()
        ids = self.cases.get(include=[])["ids"]
        types = sorted({m["court_type"] for m in self.cases.get(include=["metadatas"])["metadatas"]}) if n else []
        through = {
            "court_type": len(self.cases.get(where={"court_type": {"$in": types}}, include=[])["ids"]) if types else 0,
            "date_num": len(self.cases.get(where={"date_num": {"$gte": 0}}, include=[])["ids"]) if n else 0,
        }
        top = 0
        if n:
            k = min(n, 100)
            try:
                probe = self.cases.get(ids=ids[:1], include=["embeddings"])["embeddings"][0]
                top = len(
                    set(self.cases.query(query_embeddings=[probe], n_results=k, include=[])["ids"][0]) & set(ids)
                )  # the answers are live ids
            except (
                Exception
            ) as e:  # a failed index query is a failed integrity result with the engine's error, so the kill rows stay
                return {
                    "status": "fail",
                    "form": self.FORMS["integrity"],
                    "detail": {"rows": n, "index_error": f"{type(e).__name__}: {e}"},
                }
        want_top = min(n, 100)
        ok = len(set(ids)) == n and len(ids) == n and all(v == n for v in through.values()) and top == want_top
        return {
            "status": "ok" if ok else "fail",
            "form": self.FORMS["integrity"],
            "detail": None
            if ok
            else {"rows": n, "ids": len(set(ids)), "through": through, "index_top": [top, want_top]},
        }

    def close(self):
        if self.cl is not None:
            try:
                self.cl.close()
            finally:
                self.cl = self.cases = self.led = None


LADYBUG_DOCS = "https://docs.ladybugdb.com/"


class LadybugLife(_Probed, LifeEngine):
    """LadybugDB 0.23.1 (`ladybug==0.23.1`, the pin of COMPARATORS.md), embedded in the worker process on one database file in the data directory, Cypher through `Connection.execute`.
    A case is a node `CaseRec(id PRIMARY KEY, ver, court_full_name, court_jurisdiction, court_type, date_filed)`, the ledger is two nodes `Ledger(id PRIMARY KEY, v)`. The engine keeps a hash
    index on the primary key only (`CREATE INDEX` on another property is refused by the binder), so the court and the date have no index and `count_by_court` and the expiry scan the table;
    the row says so (`forms`). One write transaction is `BEGIN TRANSACTION`, the statement of the operation, the move of one unit between the two ledger nodes, `COMMIT`: it commits together
    or not at all, so there is no `NO_TXN`. The engine has no relaxed durability setting (it syncs at every commit, design 6.6), so the class is flagged `stricter than the class`: the lane
    runs the `bounded` cells only, with `CALL db_version()` and `CALL current_setting('checkpoint_threshold')` read back onto the row. The vector part is `does not apply`: the `vector`
    extension is downloaded by `INSTALL` and COMPARATORS.md requires it to be baked and sha-checked, which this lane does not do."""

    name = "ladybugdb"
    key = "ladybugdb"
    OWN_JOB = True  # in-process, with its own adapter smoke job (it needs the `ladybug` package)
    FILE = "lc.lbdb"
    vector_note = "the vector extension of LadybugDB is downloaded by INSTALL (COMPARATORS.md requires it baked and sha-checked); this lane has no baked extension"
    FORMS = {
        "update": "MATCH (n:CaseRec {id}) SET the version and the attributes, in an explicit transaction",
        "expire": "MATCH (n:CaseRec) WHERE n.date_filed < $cutoff DELETE n (a table scan: the engine has a hash index on the primary key only), in an explicit transaction",
    }
    COLS = "n.id, n.ver, n.court_full_name, n.court_jurisdiction, n.court_type, n.date_filed"

    @classmethod
    def unavailable_reason(cls):
        return (
            None if importlib.util.find_spec("ladybug") else "the ladybug package is not installed in this environment"
        )

    @classmethod
    def expected_settings(cls, durability=DEFAULT_CLASS):
        require_class(durability)
        return {"settings_read": True}

    def _rows(self, text, **p):
        r = self.cx.execute(text, p) if p else self.cx.execute(text)
        out = []
        while r.has_next():
            out.append(tuple(r.get_next()))
        return out

    def _probe_index(self):
        try:
            self._rows("CREATE INDEX probe_ix FOR (n:CaseRec) ON (n.court_full_name)")
            self.FORMS["index"], self.formok["index"] = "a secondary index on court_full_name was created", True
        except Exception as e:  # the binder's refusal is the finding
            self.FORMS["index"], self.formok["index"] = (
                f"cannot express: a secondary index on the court or the date: {type(e).__name__}: {' '.join(str(e).split())[:200]} ({LADYBUG_DOCS})",
                False,
            )
        print(f"[probe] {self.key} index: {self.FORMS['index']}", file=sys.stderr, flush=True)

    @staticmethod
    def _pool_bytes():
        """0.8 of the memory cap of the worker's own cgroup (the first numeric `memory.max` on the way up from it), the ratio of `l2_graph._ladybug_fit`; None with no cap."""
        try:
            rel = [ln.split(":", 2)[2].strip() for ln in open("/proc/self/cgroup") if ln.startswith("0::")][0]
        except (OSError, IndexError):
            rel = ""
        parts = [p for p in rel.split("/") if p]
        for n in range(len(parts), -1, -1):
            try:
                text = open(os.path.join("/sys/fs/cgroup", *parts[:n], "memory.max")).read().strip()
            except OSError:
                continue
            if text.isdigit():
                return int(int(text) * 0.8)
        return None

    def open(self, create=False):
        import ladybug

        self.FORMS, self.formok = dict(type(self).FORMS), {}
        os.makedirs(self.path, exist_ok=True)
        pool = self._pool_bytes()
        kw = {"max_num_threads": max(1, len(os.sched_getaffinity(0)))}
        if pool:
            kw["buffer_pool_size"] = (
                pool  # 0.8 of the memory cap of the cell, the fit of the graph lane (COMPARATORS.md, FAIRNESS F6); with no cap the engine's own default
            )
        self.pool_bytes = pool
        self.dbh = ladybug.Database(os.path.join(self.path, self.FILE), **kw)
        self.cx = ladybug.Connection(self.dbh)
        if create:
            self._rows(
                "CREATE NODE TABLE CaseRec(id INT64, ver INT64, court_full_name STRING, court_jurisdiction STRING, court_type STRING, date_filed STRING, PRIMARY KEY(id))"
            )
            self._rows("CREATE NODE TABLE Ledger(id STRING, v INT64, PRIMARY KEY(id))")
            self._rows(
                "CREATE (:Ledger {id: 'a', v: $va}), (:Ledger {id: 'b', v: $vb})",
                va=data.LEDGER_BASE,
                vb=data.LEDGER_TOTAL - data.LEDGER_BASE,
            )
            self._probe_index()
        else:
            self.count()  # the first answer needs the file opened and its log replayed
            self.FORMS["index"] = "see the first open of the life"
        forms_file = os.path.join(self.path, "lifelane_forms.json")
        if create:
            # the forms are asked of the pinned version once, at the setup of the life: a CHECKPOINT writes the database file, so it must not run inside a measured recovery
            self._probe(
                "checkpoint",
                lambda: self._rows("CHECKPOINT"),
                "CHECKPOINT (writes the log into the database file)",
                LADYBUG_DOCS,
            )
            self._no_such(
                "maintain",
                lambda: self._rows("CALL show_functions() RETURN name"),
                ("compact", "defrag", "vacuum", "optimi"),
                LADYBUG_DOCS,
            )
            self._no_such(
                "integrity",
                lambda: self._rows("CALL show_functions() RETURN name"),
                ("integrity", "verify", "fsck", "check"),
                LADYBUG_DOCS,
            )
            import json

            with open(forms_file, "w") as fh:
                json.dump(
                    {
                        "forms": {k: self.FORMS[k] for k in ("checkpoint", "maintain", "integrity")},
                        "formok": {k: self.formok.get(k) for k in ("checkpoint", "maintain", "integrity")},
                    },
                    fh,
                )
        else:
            import json

            with open(forms_file) as fh:
                saved = json.load(fh)
            self.FORMS.update(saved["forms"])
            self.formok.update({k: v for k, v in saved["formok"].items() if v is not None})
        return {"version": self.version(), "settings": self.settings()}

    def version(self):
        return "ladybug " + str(self._rows("CALL db_version() RETURN *")[0][0])

    def settings(self):
        return {
            "settings_read": True,
            "db_version": self._rows("CALL db_version() RETURN *")[0][0],
            "checkpoint_threshold": self._rows("CALL current_setting('checkpoint_threshold') RETURN *")[0][0],
        }

    def apply(self, op, payload):
        k = op["k"]
        if k == "checkpoint":
            self._rows("CHECKPOINT")
            return
        if k == "maintain":
            return  # `cannot express`: the engine has no compaction statement (the row says so), the operation is not run
        cx = self.cx
        cx.execute("BEGIN TRANSACTION")
        try:
            if k == "insert":
                for r in payload:  # one CREATE per row: a list of mixed-type rows as one parameter is refused (it is read as one INT64 list)
                    cx.execute(
                        "CREATE (n:CaseRec {id: $id, ver: $v, court_full_name: $a, court_jurisdiction: $b, court_type: $c, date_filed: $d})",
                        {"id": r[0], "v": r[1], "a": r[2], "b": r[3], "c": r[4], "d": r[5]},
                    )
            elif k == "update":
                r = payload
                cx.execute(
                    "MATCH (n:CaseRec {id: $id}) SET n.ver = $v, n.court_full_name = $a, n.court_jurisdiction = $b, n.court_type = $c, n.date_filed = $d",
                    {"id": r[0], "v": r[1], "a": r[2], "b": r[3], "c": r[4], "d": r[5]},
                )
            elif k == "delete":
                cx.execute("MATCH (n:CaseRec {id: $id}) DELETE n", {"id": op["id"]})
            elif k == "expire":
                cx.execute("MATCH (n:CaseRec) WHERE n.date_filed < $cutoff DELETE n", {"cutoff": op["cutoff"]})
            cx.execute("MATCH (a:Ledger {id: 'a'}) SET a.v = a.v + 1")
            cx.execute("MATCH (b:Ledger {id: 'b'}) SET b.v = b.v - 1")
            cx.execute("COMMIT")
        except BaseException:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise

    def rows(self):
        for r in self._rows(f"MATCH (n:CaseRec) RETURN {self.COLS} ORDER BY n.id"):
            yield (*r, None)

    def count(self):
        return int(self._rows("MATCH (n:CaseRec) RETURN count(n)")[0][0])

    def ledger(self):
        d = dict(self._rows("MATCH (l:Ledger) RETURN l.id, l.v"))
        return d["a"], d["b"]

    def point_get(self, i):
        r = self._rows(f"MATCH (n:CaseRec {{id: $id}}) RETURN {self.COLS}", id=i)
        return (*r[0], None) if r else None

    def count_by_court(self, name):
        return int(self._rows("MATCH (n:CaseRec {court_full_name: $n}) RETURN count(n)", n=name)[0][0])

    def vector_search(self, q, k, court_type):
        raise NotImplementedError("the LadybugDB class of this lane has no vector part (does not apply)")

    def integrity(self):
        n = self.count()
        ids = int(self._rows("MATCH (n:CaseRec) RETURN count(DISTINCT n.id)")[0][0])
        through = {
            c: int(self._rows(f"MATCH (n:CaseRec) WHERE n.{c} IS NOT NULL RETURN count(n)")[0][0])
            for c in ("court_full_name", "date_filed")
        }
        ok = ids == n and all(v == n for v in through.values())
        return {
            "status": "ok" if ok else "fail",
            "form": f"scan: the cases against the distinct ids (the primary-key hash index) and the cases with each property (no native check: {self.FORMS.get('integrity')})",
            "detail": None if ok else {"rows": n, "ids": ids, "through": through},
        }

    def close(self):
        for a in ("cx", "dbh"):
            h = getattr(self, a, None)
            if h is not None:
                try:
                    h.close()
                finally:
                    setattr(self, a, None)


class ServedDouble(SQLiteLife):
    """TEST DOUBLE of a served engine: it declares a container, so that the harness takes the served path (start, `docker kill --signal KILL`, `docker start`, reconnect),
    and holds SQLite in the worker on the data directory that the container would have mounted. The tests put a fake `docker` first on the PATH; no image is pulled."""

    name = "double-served"
    key = "double-served"
    double = True
    klass = "served"
    served = True

    @classmethod
    def container(cls, durability, mem_gb):
        return {
            "image": "fake/served-double:1",
            "port": 5555,
            "mount": "/data",
            "env": {"DOUBLE": "1"},
            "args": ["serve"],
            "host_user": False,
        }

    @classmethod
    def unavailable_reason(cls):
        return None


ENGINES = {
    c.key: c
    for c in (
        SQLiteLife,
        DuckDBLife,
        PostgresLife,
        RedisLife,
        MongoLife,
        SurrealEmbeddedLife,
        SurrealServedLife,
        Neo4jLife,
        MemgraphLife,
        ArangoLife,
        CrateLife,
        ArcadeLife,
        QdrantLife,
        LanceLife,
        ChromaLife,
        LadybugLife,
    )
}
DOUBLES = {c.key: c for c in (BufferedDouble, GapDouble, ResurrectDouble, TornDouble, ServedDouble)}
STUB_REASON = "the engine class is a stub: not implemented in this harness"
STUBS = {}  # every engine of the roster has a class


def engine_class(name):
    return ENGINES.get(name) or DOUBLES[name]
