"""vector_lane: engine registry, the pins, and one cell run end to end on a fake engine (humemai/mmdbbench#265). No engine, no docker."""

import dataclasses
import json
import os
import re
import shutil
import struct
import sys

import numpy as np
import pytest

from vector_lane import __main__ as cli
from vector_lane import cell, containers, covariates, datasets, engines, scoring, vec1_ext


@pytest.fixture(autouse=True)
def _no_container_sweep(monkeypatch):
    """The cell sweeps containers at its start and end (containers.py); these tests touch no docker."""
    monkeypatch.setattr(containers, "sweep_dead_owners", lambda *a, **k: [])


HERE = os.path.dirname(os.path.abspath(__file__))


def test_sqlite_close_refuses_a_checkpoint_that_did_not_land_and_leaves_no_wal(tmp_path):
    import sqlite3

    class Fake(engines.SqliteVec):
        pass

    e = Fake(engines.Config(4, "l2", 1, workdir=str(tmp_path)))
    e.path = str(tmp_path / "s.db")
    e.cx = sqlite3.connect(e.path)
    e.cx.execute("PRAGMA journal_mode=WAL")
    e.cx.execute("CREATE TABLE t(x)")
    e.cx.executemany("INSERT INTO t VALUES (?)", [(i,) for i in range(100)])
    e.cx.commit()
    e.close()  # a clean checkpoint: the file alone holds the rows and no -wal is left
    assert not os.path.exists(e.path + "-wal") or os.path.getsize(e.path + "-wal") == 0
    assert sqlite3.connect(e.path).execute("SELECT count(*) FROM t").fetchone()[0] == 100

    # a reader that holds a snapshot keeps the checkpoint from finishing: busy or short, and the close raises
    e.cx = sqlite3.connect(e.path)
    e.cx.execute("PRAGMA journal_mode=WAL")
    e.cx.execute("INSERT INTO t VALUES (1)")
    e.cx.commit()
    reader = sqlite3.connect(e.path, isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT count(*) FROM t").fetchone()
    e.cx.execute("INSERT INTO t VALUES (2)")
    e.cx.commit()
    try:
        with pytest.raises(RuntimeError, match="did not complete"):
            e.close()
    finally:
        reader.close()


def test_sqlite_close_closes_the_connection_when_the_checkpoint_raises():
    class Cx:
        closed = False

        def execute(self, sql):
            raise OSError("disk I/O error")

        def close(self):
            self.closed = True

    e = engines.SqliteVec(engines.Config(4, "l2", 1, workdir="unused"))
    e.path, e.cx = "unused.db", Cx()
    with pytest.raises(OSError, match="disk I/O error"):  # the checkpoint's own error still refuses the store
        e.close()
    assert e.cx.closed


def test_sqlite_vec1_cannot_express_inner_product_and_says_why():
    with pytest.raises(engines.CannotExpress, match="dot product"):
        engines.SqliteVec1.check_metric("ip")
    engines.SqliteVec1.check_metric("l2")
    engines.SqliteVec1.check_metric("cosine")
    assert engines.SqliteVec1.breadth_kind is None and engines.SqliteVec1.DISTANCE == {"l2": "l2", "cosine": "cos"}
    assert cli.ARM_DEPS["sqlite_vec1"] == ["numpy", f"apsw=={vec1_ext.APSW_VERSION}"]


def test_vec1_pins_are_the_pinned_release_and_a_changed_archive_is_refused(tmp_path, monkeypatch):
    assert vec1_ext.RELEASE == "3540100" and vec1_ext.SQLITE_VERSION == "3.54.1"
    assert vec1_ext.APSW_VERSION.startswith(vec1_ext.SQLITE_VERSION + ".")
    assert all(len(h) == 64 for h in (vec1_ext.SRC_SHA256, vec1_ext.VEC1_SHA256, vec1_ext.AMALGAMATION_SHA256))
    assert vec1_ext.SRC_URL.endswith(f"sqlite-src-{vec1_ext.RELEASE}.zip") and vec1_ext.SRC_URL.startswith(
        "https://sqlite.org/"
    )

    class Resp:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return b"not the archive"

    monkeypatch.setattr(vec1_ext.urllib.request, "urlopen", lambda url, timeout=0: Resp())
    with pytest.raises(RuntimeError, match="the pin says"):
        vec1_ext.ensure(str(tmp_path))
    assert not os.path.exists(vec1_ext.library_path(str(tmp_path)))


def test_sqlite_vec1_refuses_a_library_of_another_release(tmp_path, monkeypatch):
    import types

    monkeypatch.setitem(sys.modules, "apsw", types.SimpleNamespace(sqlite_lib_version=lambda: "3.46.1"))
    with pytest.raises(RuntimeError, match="its own release"):
        engines.SqliteVec1(engines.Config(8, "l2", 1, workdir=str(tmp_path))).open()


@pytest.mark.parametrize("metric", ("l2", "cosine"))
def test_real_sqlite_vec1_is_exact_commits_and_reads_the_class_back(tmp_path, metric):
    """vec1 compiled from the pinned archives into apsw (needs apsw, network and a C compiler: `--with apsw==3.54.1.0`)."""
    pytest.importorskip("apsw")
    if shutil.which(os.environ.get("CC", "cc")) is None:
        pytest.skip("no C compiler")
    rng = np.random.default_rng(5)
    base, q = rng.normal(size=(300, 12)).astype("f4"), rng.normal(size=(7, 12)).astype("f4")
    e = engines.SqliteVec1(engines.Config(12, metric, 1, workdir=str(tmp_path)))
    try:
        e.open()
    except OSError as exc:  # the archives come from sqlite.org
        pytest.skip(f"vec1 could not be fetched here: {exc}")
    try:
        assert e.durability_readback() == {"journal_mode": "WAL", "synchronous": "NORMAL"}
        e.load(base)
        e.build_index()
        assert (
            e.row_count() == 300 and e.index_s > 0 and "SQLite 3.54.1" in e.version and "vec1 version 0.8" in e.version
        )
        b = base / np.linalg.norm(base, axis=1, keepdims=True) if metric == "cosine" else base
        for x in q:
            d = ((b - x) ** 2).sum(1) if metric == "l2" else 1 - b @ (x / np.linalg.norm(x))
            assert e.search(x, 10) == [int(i) for i in np.argsort(d, kind="stable")[:10]]
        f = e.row_fields()
        assert f["durability_class_engine"] == "bounded" and f["durability_readback"]["synchronous"] == "NORMAL"
    finally:
        e.close()


def test_sqlite_vec_cannot_express_inner_product_and_tiervec_is_an_extension_point():
    with pytest.raises(engines.CannotExpress):
        engines.SqliteVec.check_metric("ip")
    engines.SqliteVec.check_metric("l2")
    with pytest.raises(engines.NotInstalled):
        engines.Tiervec(engines.Config(8, "l2", 1)).open()
    assert "tiervec" not in engines.SCHEDULED and set(engines.SCHEDULED) <= set(engines.ENGINES)
    assert set(engines.SCHEDULED) == set(cli.ARM_DEPS) and len(engines.SCHEDULED) == 11


def test_pgvector_image_is_the_pinned_digest_of_the_repository_pin():
    with open(os.path.join(HERE, "pin_sources.json"), encoding="utf-8") as f:
        pins = json.load(f)

    def find(node):
        if isinstance(node, dict):
            if "pgvector/pgvector" in node:
                return node["pgvector/pgvector"]["digest"]
            for v in node.values():
                got = find(v)
                if got:
                    return got
        return None

    pin = find(pins)
    assert pin
    assert engines.PG_IMAGE.endswith("@sha256:" + pin)
    args = engines.PgVector(engines.Config(8, "l2", 6, mem_gib=24, cpuset="0-5", run_id="t")).docker_args()
    assert args[args.index("--cpuset-cpus") + 1] == "0-5" and args[args.index("--memory") + 1] == "24g"
    assert "shared_buffers=6GB" in args and "maintenance_work_mem=12GB" in args and "effective_cache_size=18GB" in args
    assert (
        args.count("-c") == 6 + 2 and engines.PG_IMAGE in args
    )  # six resource settings, and the two settings of the class (`synchronous_commit`, `fsync`), set explicitly (#354)
    assert "synchronous_commit=off" in args and "fsync=on" in args


@pytest.mark.parametrize("gib", [6, 24, 48])
def test_pgvector_shared_memory_holds_the_maintenance_work_mem_the_parallel_build_asks_for(gib):
    """The parallel HNSW build takes a shared memory segment of maintenance_work_mem in /dev/shm (64 MB by default in a container)."""
    args = engines.PgVector(engines.Config(768, "ip", 6, mem_gib=gib, cpuset="0-5", run_id="t")).docker_args()
    mwm = int(next(a for a in args if a.startswith("maintenance_work_mem=")).split("=")[1].removesuffix("GB"))
    assert args[args.index("--shm-size") + 1] == f"{mwm + 1}g" and mwm + 1 < gib


def test_every_arm_offers_the_metric_of_the_datasets_it_runs_or_says_cannot():
    for arm in engines.SCHEDULED:
        assert engines.ENGINES[arm].metrics <= {"ip", "l2", "cosine"}
    assert (
        {"ip", "l2"} <= engines.ArcadeNative.metrics
        and "ip" in engines.PgVector.metrics
        and "ip" in engines.DuckVSS.metrics
    )


def test_duckdb_is_pinned_and_the_arcadedb_arms_name_their_builds():
    assert engines.DUCKDB_VERSION == "2.0.1" and "duckdb==2.0.1" in cli.ARM_DEPS["duckdb_vss"]
    assert (engines.ArcadeNative.want_backend, engines.ArcadeJvm.want_backend) == ("native", "jvm")


def test_cell_argv_runs_the_package_with_the_arm_dependencies():
    argv = cli.cell_argv("arcadedb_jvm", "wiki768", ["--rep", "1"], "==26.12.1")
    assert (
        "arcadedb-jvm==26.12.1" in argv and argv[argv.index("-m") + 1] == "vector_lane" and argv[-2:] == ["--rep", "1"]
    )


class FakeEngine(engines.Engine):
    arm = "fake_exact"
    metrics = frozenset({"l2"})
    breadth_kind = "ef"

    def open(self):
        self.version = "fake 1"

    def load(self, base):
        self.base = np.asarray(base)
        self.ingest_s = 0.01

    def build_index(self):
        self.index_s = 0.02

    def set_breadth(self, value):
        self.b = value

    def search(self, q, k):
        s = scoring.exact_scores_matrix("l2sq", self.base, q)
        order = np.argsort(s, kind="stable")
        if self.b < 40:  # a low breadth misses the nearest: recall rises with the breadth
            order = order[3:]
        return list(order[:k])


@pytest.fixture
def toy(tmp_path, monkeypatch):
    rng = np.random.default_rng(7)
    base, q = rng.normal(size=(300, 8)).astype("f4"), rng.normal(size=(20, 8)).astype("f4")
    for name, rows, hdr in (("b.bin", base, 99_999_999), ("q.bin", q, None)):
        with open(tmp_path / name, "wb") as f:
            f.write(struct.pack("<II", hdr or len(rows), 8))
            f.write(rows.tobytes())
    spec = dataclasses.replace(
        datasets.SPECS["caselaw1536"], id="toy3", dim=8, queries="q.bin", n_base=300, n_queries=20
    )
    monkeypatch.setitem(datasets.SPECS, "toy3", spec)
    monkeypatch.setitem(engines.ENGINES, "fake_exact", FakeEngine)
    monkeypatch.setattr(cell, "ENGINES", engines.ENGINES)
    return tmp_path, str(tmp_path / "b.bin")


def run(toy, **kw):
    tmp, b = toy
    args = dict(
        data_root=str(tmp),
        workdir=str(tmp / "w"),
        cpus=None,
        smoke_base=b,
        n_base=300,
        n_queries=20,
        oppoints_path=str(tmp / "op.json"),
    )
    args.update(kw)
    return cell.run_cell("fake_exact", "toy3", 1, "solo", **args)


def test_calibration_finds_the_smallest_breadth_and_later_reps_reuse_it(toy):
    r1 = run(toy, calibrate=True)
    assert r1["outcome"] == "reached" and r1["operating_breadth"] == 40 and r1["recall10"] == 1.0
    assert r1["gt_source"] == "bruteforce-smoke" and r1["scale"] == "smoke" and r1["lane"] == "vector"
    assert [t[0] for t in r1["calibration_tried"]][-1] == 40 and r1["p50_ms"] > 0 and r1["qps"] > 0
    r2 = run(toy)
    assert r2["operating_breadth"] == 40 and r2["outcome"] == "reached" and not r2.get("calibrated")
    assert r2["engine_version"] == "fake 1" and r2["error"] is None and r2["ended_at"] >= r2["started_at"]


def test_a_rep_without_a_stored_operating_point_is_an_error_row_not_a_guess(toy):
    r = run(toy)
    assert r["outcome"] == "error" and "no operating point" in r["error"]


def test_not_reached_keeps_the_best_recall(toy, monkeypatch):
    monkeypatch.setattr(scoring.select_operating_point, "__defaults__", ((10, 12), scoring.TARGET))
    r = run(toy, calibrate=True)
    assert (
        r["outcome"] == "not reached" and r["best_recall10"] < 0.95 and r["operating_breadth"] == 10
    )  # a tie in recall takes the smaller breadth


def test_cannot_express_is_a_row_with_the_reason(toy, monkeypatch):
    monkeypatch.setitem(datasets.SPECS, "toy3", dataclasses.replace(datasets.SPECS["toy3"], engine_metric="ip"))
    r = run(toy, calibrate=True)
    assert r["outcome"] == "cannot express" and "ip" in r["reason"]


def test_rows_append_as_json_lines(tmp_path):
    p = str(tmp_path / "rows.jsonl")
    cell.append_row(p, {"a": 1})
    cell.append_row(p, {"a": 2, "x": np.float32(1.5)})
    assert [json.loads(x)["a"] for x in open(p)] == [1, 2]


def test_covariate_parsers():
    assert covariates.parse_meminfo_available_mib("MemTotal: 1 kB\nMemAvailable:    2048 kB\n") == 2.0
    assert covariates.parse_proc_io("rchar: 5\nread_bytes: 4096\nwrite_bytes: 8\n")["read_bytes"] == 4096
    a = covariates.parse_cpu_busy("cpu 1 1 1 1\ncpu0 10 0 0 90 0 0 0\ncpu1 0 0 0 100 0\n")
    b = covariates.parse_cpu_busy("cpu 1 1 1 1\ncpu0 60 0 0 140 0 0 0\ncpu1 0 0 0 200 0\n")
    assert covariates.busy_cores(a, b, [0, 1]) == pytest.approx(0.5)


def test_temperature_gate_waits_then_gives_up():
    reads = iter([80, 75, 69])
    assert covariates.temperature_gate(read=lambda: next(reads), sleep=lambda s: None) == (True, 69)
    t = [0.0]
    ok = covariates.temperature_gate(
        wait_s=10, read=lambda: 90, sleep=lambda s: t.__setitem__(0, t[0] + 6), now=lambda: t[0]
    )
    assert ok == (False, 90)


def test_parse_cpus():
    assert cell.parse_cpus("0-5,8") == {0, 1, 2, 3, 4, 5, 8}
    assert re.fullmatch(r"\d+-\d+", "6-11")


def test_exact_scan_subset_is_fixed_by_the_seed_and_the_dataset_not_by_the_arm():
    a = cell.exact_scan_subset(5000, "caselaw1536")
    assert len(a) == len(set(a)) == 200 and a == sorted(a) and 0 <= a[0] and a[-1] < 5000
    assert a == cell.exact_scan_subset(5000, "caselaw1536") and a != cell.exact_scan_subset(5000, "wiki768")
    assert a != cell.exact_scan_subset(5000, "caselaw1536", seed=1)
    assert cell.exact_scan_subset(150, "sift1m") == list(range(150))


def test_an_exact_scan_arm_times_a_fixed_subset_of_200_queries_with_a_warm_pass_of_20(tmp_path, monkeypatch):
    rng = np.random.default_rng(3)
    base, q = rng.normal(size=(300, 8)).astype("f4"), rng.normal(size=(1000, 8)).astype("f4")
    gt = np.stack([np.sort(scoring.exact_scores_matrix("l2sq", base, x))[:100] for x in q]).astype("f4")
    spec = dataclasses.replace(datasets.SPECS["caselaw1536"], id="toy4", dim=8, n_base=300, n_queries=1000)
    ds = datasets.Dataset(spec, base, q, np.zeros((1000, 100), "u4"), gt, 300, "published", [])
    monkeypatch.setitem(datasets.SPECS, "toy4", spec)
    monkeypatch.setattr(datasets, "load_dataset", lambda *a, **k: ds)
    calls = []

    class Exact(FakeEngine):
        arm = "fake_scan"
        breadth_kind = None

        def search(self, q, k):
            calls.append(q.tobytes())
            return list(np.argsort(scoring.exact_scores_matrix("l2sq", self.base, q), kind="stable")[:k])

    monkeypatch.setitem(engines.ENGINES, "fake_scan", Exact)
    monkeypatch.setattr(cell, "ENGINES", engines.ENGINES)
    r = cell.run_cell("fake_scan", "toy4", 1, "solo", str(tmp_path), str(tmp_path / "w"), None)
    idx = cell.exact_scan_subset(1000, "toy4")
    assert (
        r["outcome"] == "reached" and r["n_queries"] == 200 and r["recall10"] == 1.0 and r["operating_breadth"] is None
    )
    assert r["query_subset"] == {"of": 1000, "count": 200, "warm": 20, "seed": 20261203}
    assert len(calls) == 20 + 200 and calls[20:] == [q[i].tobytes() for i in idx] and calls[:20] == calls[20:40]


# ---------------------------------------------------------------- the class `bounded` and the `strict` setting (design 3.0 and 6.6, #354)

import bounded_class as bc  # noqa: E402


def test_bounded_is_the_default_class_and_only_the_two_classes_are_registered():
    assert (
        engines.Config(8, "l2", 1).durability == "bounded"
        and engines.Config(8, "l2", 1, durability="strict").durability == "strict"
    )
    for bad in ("loose", "none", ""):
        with pytest.raises(ValueError, match="bounded"):
            engines.Config(8, "l2", 1, durability=bad)
    assert engines.SqliteVec(engines.Config(8, "l2", 1)).durability == "bounded"


def test_every_scheduled_arm_names_its_row_in_design_6_6():
    assert {a: engines.ENGINES[a].DESIGN_ROW for a in engines.SCHEDULED} == {
        "arcadedb_native": "arcadedb",
        "arcadedb_jvm": "arcadedb",
        "duckdb_vss": "duckdb",
        "sqlite_vec": "sqlite",
        "sqlite_vec1": "sqlite",
        "pgvector": "postgresql",
        "qdrant": "qdrant",
        "redis": "redis",
        "mongodb": "mongodb",
        "arangodb": "arangodb",
        "ladybugdb": "ladybugdb",
    }
    assert (
        all(engines.ENGINES[a].DESIGN_ROW in bc.ROWS for a in engines.SCHEDULED) and engines.Tiervec.DESIGN_ROW is None
    )
    assert bc.flag_of(engines.DuckVSS.DESIGN_ROW) == "stricter" and {
        a for a in engines.SCHEDULED if bc.flag_of(engines.ENGINES[a].DESIGN_ROW) == "stricter"
    } == {"duckdb_vss", "qdrant", "ladybugdb"}


def _fake_sqlite_vec(monkeypatch):
    import importlib.metadata
    import sys
    import types

    monkeypatch.setitem(sys.modules, "sqlite_vec", types.SimpleNamespace(load=lambda cx: None))
    monkeypatch.setattr(importlib.metadata, "version", lambda name: "0.test")


@pytest.mark.parametrize("cls,sync", (("bounded", "NORMAL"), ("strict", "FULL")))
def test_sqlite_vec_sets_the_class_explicitly_and_reads_it_back(tmp_path, monkeypatch, cls, sync):
    _fake_sqlite_vec(monkeypatch)
    e = engines.SqliteVec(engines.Config(8, "l2", 1, workdir=str(tmp_path), durability=cls))
    try:
        e.open()
    except AttributeError:
        pytest.skip("this Python's sqlite3 has no load-extension support")
    try:
        assert e.durability_readback() == {"journal_mode": "WAL", "synchronous": sync}
        f = e.row_fields()
        assert (
            f["durability_class_engine"] == cls
            and f["durability_readback"]["synchronous"] == sync
            and f["durability_setting"] == f"WAL, `synchronous={sync}`"
        )
        assert (f["loss_window"], f["loss_window_fits_1s"]) == bc.window_of("sqlite", cls) and f[
            "durability_flag"
        ] is None
        e.cx.execute(
            "PRAGMA synchronous=FULL" if cls == "bounded" else "PRAGMA synchronous=NORMAL"
        )  # a setting that changed after the open is caught
        with pytest.raises(RuntimeError, match="not the class"):
            e.verify_durability()
    finally:
        e.close()


@pytest.mark.parametrize("cls,flag", (("bounded", "off"), ("strict", "on")))
def test_pgvector_starts_the_server_with_the_class_set_explicitly_and_checks_the_read_back(cls, flag):
    e = engines.PgVector(engines.Config(8, "l2", 4, durability=cls))
    argv = e.docker_args()
    i = argv.index(f"synchronous_commit={flag}")
    assert argv[i - 1] == "-c" and "fsync=on" in argv and ("synchronous_commit=on" in argv) == (cls == "strict")

    class Cur:
        def __init__(self, row):
            self.row = row

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql):
            assert "current_setting('synchronous_commit')" in sql and "wal_writer_delay" in sql

        def fetchone(self):
            return self.row

    e.cx = type("Cx", (), {"cursor": lambda self: Cur((flag, "on", "200ms"))})()
    assert e.verify_durability() == {"synchronous_commit": flag, "fsync": "on", "wal_writer_delay": "200ms"}
    other = "on" if flag == "off" else "off"
    e.cx = type(
        "Cx", (), {"cursor": lambda self: Cur((other, "on", "200ms"))}
    )()  # the server answers another setting: no row is timed
    with pytest.raises(RuntimeError, match="not the class"):
        e.verify_durability()


@pytest.mark.parametrize("cls,flush", (("bounded", 0), ("strict", 1)))
def test_arcadedb_passes_txwalflush_at_process_start_and_reads_it_back(tmp_path, monkeypatch, cls, flush):
    import types
    import _arcadedb_import
    import bench_common

    seen = {}

    class FakeDb:
        def close(self):
            pass

    def create_database(path, jvm_kwargs=None):
        seen["kwargs"] = jvm_kwargs
        return FakeDb()

    monkeypatch.setattr(_arcadedb_import, "load", lambda: types.SimpleNamespace(create_database=create_database))
    monkeypatch.setattr(_arcadedb_import, "backend", lambda: "jvm")
    monkeypatch.setattr(_arcadedb_import, "dist_version", lambda: "0.test")
    monkeypatch.setattr(
        bench_common, "engine_database_settings", lambda db: {"arcadedb.txWalFlush": str(seen["answer"])}
    )
    e = engines.ArcadeJvm(engines.Config(8, "l2", 1, workdir=str(tmp_path), durability=cls))
    seen["answer"] = flush
    e.open()
    assert (
        seen["kwargs"]["jvm_args"] == f"-Darcadedb.txWalFlush={flush}"
        and e.durability_readback()["txWalFlush"] == flush
    )
    f = e.durability_fields()
    assert (
        f["durability_setting"]
        == ("`txWalFlush=1`, data-only sync at every commit" if cls == "strict" else f["durability_setting"])
        and f["durability_flag"] is None
    )
    assert (f["loss_window"], f["loss_window_fits_1s"]) == bc.window_of("arcadedb", cls)
    seen["answer"] = (
        1 - flush
    )  # the engine answers the other setting (for example a JVM that was already running): the cell is an error, nothing is timed
    e2 = engines.ArcadeJvm(engines.Config(8, "l2", 1, workdir=str(tmp_path / "b"), durability=cls))
    with pytest.raises(RuntimeError, match="not the class"):
        e2.open()


def test_a_cell_row_says_the_class_the_engine_ran_in(toy):
    r = run(toy, calibrate=True)
    assert r["durability_class"] == "-"  # the cell is a search: it commits nothing
    assert (
        r["durability_class_engine"] == "bounded"
        and r["durability_setting"] == "no row in design 6.6"
        and r["loss_window"] == "not verified"
    )
    assert (
        r["durability_flag"] is None and "error" in r["durability_readback"]
    )  # a test engine has no read-back: the row says so, it does not invent one
    assert run(toy, durability="strict", calibrate=True)["durability_class_engine"] == "strict"


def test_qdrant_is_pinned_by_digest_flagged_stricter_and_reads_its_settings_back():
    assert (
        engines.QDRANT_IMAGE.startswith("qdrant/qdrant@sha256:")
        and engines.Qdrant.container_image == engines.QDRANT_IMAGE
    )
    with open(os.path.join(HERE, "COMPARATORS.md"), encoding="utf-8") as f:
        text = f.read()
    assert (
        f"`{engines.QDRANT_IMAGE.split('sha256:')[1][:12]}" in text
        or engines.QDRANT_IMAGE.split("sha256:")[1][:8] in text
    )
    assert "qdrant" in engines.SCHEDULED
    assert (
        engines.Qdrant.DESIGN_ROW == "qdrant" and bc.flag_of("qdrant") == "stricter" and not bc.has_check_cell("qdrant")
    )
    assert {m: engines.Qdrant.DISTANCE[m] for m in ("ip", "l2", "cosine")} == {
        "ip": "Dot",
        "l2": "Euclid",
        "cosine": "Cosine",
    }
    e = engines.Qdrant(engines.Config(8, "l2", 1, durability="strict"))
    assert (
        e.expected_readback() == {}
    )  # nothing to set: the one cell runs at the only setting, and the row carries what the collection reports


def test_make_smoke_data_writes_the_parts_that_smoke_reads(tmp_path):
    assert cli.main(["make-smoke-data", "--data-root", str(tmp_path), "--datasets", "wiki768"]) == 0
    spec = datasets.SPECS["wiki768"]
    base = tmp_path / os.path.dirname(spec.base) / "parts_base" / "part000"
    query = tmp_path / os.path.dirname(spec.queries) / "parts_query" / "part000"
    ds = datasets.load_dataset(
        "wiki768", str(tmp_path), n_base=10_000, n_queries=100, smoke_base_file=str(base), smoke_query_file=str(query)
    )
    assert ds.gt_source == "bruteforce-smoke" and ds.base.shape == (10_000, 768) and ds.queries.shape == (100, 768)


def test_redis_index_build_wait_has_no_cap_below_the_run_cap(monkeypatch):
    """The build wait must not end a run before the registered run cap does (#574: a 600 s cap made 768 and 1,536 dim cells error)."""
    import types
    from vector_lane.schedule import RUN_CAP_S

    pytest.importorskip("redis")
    waits = []
    monkeypatch.setattr(engines, "wait_until", lambda fn, what, seconds=120: waits.append((what, seconds)))
    e = engines.Redis.__new__(engines.Redis)
    e.cfg = types.SimpleNamespace(dim=8, metric="cosine")
    e.cl = types.SimpleNamespace(ft=lambda name: types.SimpleNamespace(create_index=lambda *a, **k: None))
    e.build_index()
    assert [w for w in waits if "index build" in w[0]] and all(sec == RUN_CAP_S for _, sec in waits)


def test_qdrant_index_build_wait_has_no_cap_below_the_run_cap(monkeypatch):
    """The build wait must not end a run before the registered run cap does (#576)."""
    import sys
    import types
    from vector_lane.schedule import RUN_CAP_S

    monkeypatch.setitem(sys.modules, "qdrant_client", types.SimpleNamespace(models=types.SimpleNamespace()))
    waits = []
    monkeypatch.setattr(engines, "wait_until", lambda fn, what, seconds=120: waits.append((what, seconds)))
    engines.Qdrant.__new__(engines.Qdrant).build_index()
    assert [w for w in waits if "green" in w[0]] and all(sec == RUN_CAP_S for _, sec in waits)


def test_mongodb_index_build_wait_has_no_cap_below_the_run_cap(monkeypatch):
    """The build wait must not end a run before the registered run cap does (#576)."""
    import types
    from vector_lane.schedule import RUN_CAP_S

    operations = pytest.importorskip("pymongo.operations")
    monkeypatch.setattr(operations, "SearchIndexModel", lambda **k: None, raising=False)
    waits = []
    monkeypatch.setattr(engines, "wait_until", lambda fn, what, seconds=120: waits.append((what, seconds)))
    e = engines.MongoDB.__new__(engines.MongoDB)
    e.cfg = types.SimpleNamespace(dim=8, metric="cosine")
    e.coll = types.SimpleNamespace(create_search_index=lambda *a, **k: None)
    e.build_index()
    assert [w for w in waits if "mongot" in w[0]] and all(sec == RUN_CAP_S for _, sec in waits)


def test_redis_is_the_pinned_digest_and_passes_the_class_on_the_command_line_and_reads_it_back():
    with open(os.path.join(HERE, "COMPARATORS.md"), encoding="utf-8") as f:
        assert engines.REDIS_IMAGE.split("sha256:")[1][:8] in f.read()
    assert engines.REDIS_IMAGE.startswith("redis@sha256:") and "redis" in engines.SCHEDULED
    for cls, fsync in (("bounded", "everysec"), ("strict", "always")):
        e = engines.Redis(engines.Config(8, "l2", 1, durability=cls))
        assert e.command() == ["redis-server", "--appendonly", "yes", "--appendfsync", fsync]
        assert e.expected_readback() == {"appendonly": "yes", "appendfsync": fsync}
    assert engines.Redis.DESIGN_ROW == "redis" and bc.flag_of("redis") is None and bc.has_check_cell("redis")


def test_mongodb_sets_the_journal_interval_and_the_write_concern_of_the_class_and_reads_both_back():
    for cls, j in (("bounded", False), ("strict", True)):
        e = engines.MongoDB(engines.Config(8, "l2", 1, durability=cls))
        assert e.command() == ["--journalCommitInterval", "100"]
        assert e.expected_readback() == {"commitIntervalMs": 100, "w": 1, "j": j}
    assert engines.MongoDB.DESIGN_ROW == "mongodb" and engines.MongoDB.SIMILARITY == {
        "ip": "dotProduct",
        "l2": "euclidean",
        "cosine": "cosine",
    }
    with open(os.path.join(HERE, "Dockerfile.mongosearch"), encoding="utf-8") as f:
        text = f.read()
    assert (
        "FROM mongo@sha256:e5964383224061a512e9a886a4beaf6ed299f0237b7239dbf9876cbc7882910d" in text
        and "mongodb-community-search@sha256:" in text
    )
    assert "mongodb" in engines.SCHEDULED


def test_arangodb_is_pinned_expresses_every_metric_and_sets_waitforsync_by_class():
    with open(os.path.join(HERE, "COMPARATORS.md"), encoding="utf-8") as f:
        assert engines.ARANGO_IMAGE.split("sha256:")[1][:8] in f.read()
    assert {m: engines.ArangoDB.FORMS[m][:2] for m in ("ip", "l2", "cosine")} == {
        "ip": ("innerProduct", "APPROX_NEAR_INNER_PRODUCT"),
        "l2": ("l2", "APPROX_NEAR_L2"),
        "cosine": ("cosine", "APPROX_NEAR_COSINE"),
    }
    assert engines.ArangoDB.metrics == {"ip", "l2", "cosine"} and "arangodb" in engines.SCHEDULED
    assert [
        engines.ArangoDB(engines.Config(8, "l2", 1, durability=c)).expected_readback() for c in ("bounded", "strict")
    ] == [
        {"waitForSync": False},
        {"waitForSync": True},
    ]
    assert (
        engines.find_key({"a": {"rocksdb.sync-interval": 100}}, "sync-interval") == 100
        and engines.find_key({"a": 1}, "x") is None
    )


def test_ladybugdb_declares_the_inner_product_as_not_expressible_with_a_reason_and_reads_its_settings_back():
    assert engines.LadybugDB.metrics == frozenset({"l2", "cosine"}) and "ladybugdb" in engines.SCHEDULED
    with pytest.raises(engines.CannotExpress, match="dotproduct"):
        engines.LadybugDB.check_metric("ip")
    engines.LadybugDB.check_metric("l2")
    with pytest.raises(
        engines.CannotExpress, match="offers no"
    ):  # an engine without its own reason keeps the default sentence
        engines.SqliteVec.check_metric("ip")
    assert (
        engines.LadybugDB.DESIGN_ROW == "ladybugdb"
        and bc.flag_of("ladybugdb") == "stricter"
        and not bc.has_check_cell("ladybugdb")
    )
