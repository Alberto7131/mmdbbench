"""vector_lane: build once, measure on a copy (humemai/mmdbbench#326). No docker, no server; the stand-in engine keeps its vectors in a real SQLite file, so the copy,
the two SHA-256 and the reopen are the real code paths, and `sqlite_vec` runs the same checks when it is installed."""

import dataclasses
import json
import os
import sqlite3
import struct

import numpy as np
import pytest

from vector_lane import cell, containers, datasets, engines, scoring, store
from vector_lane import __main__ as cli


@pytest.fixture(autouse=True)
def _no_container_sweep(monkeypatch):
    monkeypatch.setattr(containers, "sweep_dead_owners", lambda *a, **k: [])


class FileEngine(engines.Engine):
    """Exact search over vectors kept in one SQLite file: the whole of `Engine` an in-process engine needs for a store copy."""

    arm = "fake_file"
    metrics = frozenset({"l2"})
    breadth_kind = "ef"
    COPY_KIND = "file"
    COPY_NOTE = "the database file"
    loads = 0

    def open(self, existing=False):
        self.version = "fake-file 1"
        self.path = self.cfg.path or os.path.join(self.cfg.workdir, f"fake-{self.cfg.run_id}.db")
        os.makedirs(os.path.dirname(os.path.abspath(self.path)) or ".", exist_ok=True)
        self.cx = sqlite3.connect(self.path)
        if existing:
            self.base = np.stack(
                [np.frombuffer(b, dtype="<f4") for (b,) in self.cx.execute("SELECT v FROM t ORDER BY id")]
            )

    def load(self, base):
        FileEngine.loads += 1
        self.cx.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
        self.cx.executemany(
            "INSERT INTO t VALUES (?, ?)", [(i, np.asarray(r, dtype="<f4").tobytes()) for i, r in enumerate(base)]
        )
        self.cx.commit()
        self.base = np.asarray(base)
        self.ingest_s = 0.25

    def build_index(self):
        self.index_s = 0.5

    def row_count(self):
        return int(self.cx.execute("SELECT count(*) FROM t").fetchone()[0])

    def set_breadth(self, value):
        self.b = value

    def search(self, q, k):
        order = np.argsort(scoring.exact_scores_matrix("l2sq", self.base, q), kind="stable")
        if self.b < 40:
            order = order[3:]
        return list(order[:k])

    def close(self):
        self.cx.close()


class NoCopyEngine(FileEngine):
    arm = "fake_served"
    COPY_KIND = None
    COPY_NOTE = "served: no copy of the built state"


@pytest.fixture
def toy(tmp_path, monkeypatch):
    rng = np.random.default_rng(7)
    base, q = rng.normal(size=(300, 8)).astype("f4"), rng.normal(size=(20, 8)).astype("f4")
    for name, rows, hdr in (("b.bin", base, 99_999_999), ("q.bin", q, None)):
        with open(tmp_path / name, "wb") as f:
            f.write(struct.pack("<II", hdr or len(rows), 8))
            f.write(rows.tobytes())
    spec = dataclasses.replace(
        datasets.SPECS["caselaw1536"], id="toy5", dim=8, queries="q.bin", n_base=300, n_queries=20
    )
    monkeypatch.setitem(datasets.SPECS, "toy5", spec)
    monkeypatch.setitem(engines.ENGINES, "fake_file", FileEngine)
    monkeypatch.setitem(engines.ENGINES, "fake_served", NoCopyEngine)
    monkeypatch.setattr(cell, "ENGINES", engines.ENGINES)
    FileEngine.loads = 0
    return tmp_path, str(tmp_path / "b.bin")


def args(toy, **kw):
    tmp, b = toy
    a = dict(data_root=str(tmp), workdir=str(tmp / "w"), cpus=None, smoke_base=b, n_base=300, n_queries=20)
    a.update(kw)
    return a


def build(toy, arm="fake_file", **kw):
    a = args(toy, **kw)
    return cell.build_cell(
        arm,
        "toy5",
        str(toy[0] / "stores"),
        a["data_root"],
        a["workdir"],
        None,
        smoke_base=a["smoke_base"],
        n_base=300,
        n_queries=20,
    )


def measure(toy, rep=1, **kw):
    tmp = toy[0]
    a = args(toy, oppoints_path=str(tmp / "op.json"), calibrate=(rep == 1), **kw)
    return cell.run_cell("fake_file", "toy5", rep, "solo", **a)


def test_a_measure_run_on_a_copy_gives_the_answers_of_a_monolithic_run(toy):
    mono = measure(toy)
    assert mono["store_phase"] == "single" and FileEngine.loads == 1
    meta = build(toy)
    assert FileEngine.loads == 2
    row = measure(toy, store_root=str(toy[0] / "stores"))
    assert FileEngine.loads == 2, "a measure run loads nothing"
    assert row["store_phase"] == "measure" and row["outcome"] == mono["outcome"] == "reached"
    assert row["answers_sha256"] == mono["answers_sha256"] and row["recall10"] == mono["recall10"] == 1.0
    assert row["operating_breadth"] == mono["operating_breadth"] == 40
    assert row["n"] == mono["n"] == meta["n"] == 300 and row["error"] is None


def test_the_row_records_the_build_apart_from_the_measured_time(toy):
    meta = build(toy)
    row = measure(toy, store_root=str(toy[0] / "stores"))
    assert (row["ingest_s"], row["index_s"], row["build_s"]) == (0.25, 0.5, meta["build_s"]) and meta["build_s"] > 0
    assert (
        row["store_sha256"] == meta["store_sha256"]
        and row["store_logical_sha256"] == meta["logical_sha256"]
        and row["store_copy_kind"] == "file"
    )
    assert row["store_copy_s"] >= 0 and row["p50_ms"] > 0 and row["store_built_at"] == meta["built_at"]
    assert row["store_engine_version"] == "fake-file 1"


def test_store_json_names_what_was_built_and_both_hashes(toy):
    meta = build(toy)
    rec = json.load(open(os.path.join(toy[0], "stores", "fake_file", "toy5", store.META)))
    assert rec == json.loads(json.dumps(meta)) and rec["format"] == store.STORE_FORMAT
    assert (
        rec["arm"] == "fake_file"
        and rec["dataset"] == "toy5"
        and rec["metric"] == "l2"
        and rec["dim"] == 8
        and rec["copy_kind"] == "file"
    )
    assert len(rec["logical_sha256"]) == len(rec["store_sha256"]) == 64 and rec["logical_sha256"] != rec["store_sha256"]
    base = np.fromfile(toy[1], dtype="<f4", offset=8).reshape(-1, 8)
    assert rec["logical_sha256"] == store.logical_sha256(base, "l2")
    assert (
        store.logical_sha256(base[:-1], "l2") != rec["logical_sha256"]
        and store.logical_sha256(base, "ip") != rec["logical_sha256"]
    )


def test_the_measure_run_works_on_its_own_copy_and_leaves_the_store_as_built(toy):
    meta = build(toy)
    root = toy[0] / "stores"
    measure(toy, store_root=str(root))
    measure(toy, rep=2, store_root=str(root))
    assert store.tree_sha256(str(root / "fake_file" / "toy5" / store.DB)) == meta["store_sha256"]
    assert not [d for d in os.listdir(toy[0] / "w") if d.startswith("measure-")], (
        "the copy of a run is removed with the run"
    )


def test_a_store_changed_after_the_build_is_an_error_row_not_a_measurement(toy):
    build(toy)
    root = toy[0] / "stores"
    db = root / "fake_file" / "toy5" / store.DB
    with open(db, "r+b") as f:
        f.seek(-1, os.SEEK_END)
        f.write(b"\xff")
    row = measure(toy, store_root=str(root))
    assert row["outcome"] == "error" and "stored bytes changed since the build" in row["error"] and "p50_ms" not in row


def test_a_store_built_from_other_data_is_refused(toy):
    build(toy)
    tmp, b = toy
    rng = np.random.default_rng(99)
    other = rng.normal(size=(300, 8)).astype("f4")
    with open(b, "wb") as f:
        f.write(struct.pack("<II", 300, 8))
        f.write(other.tobytes())
    row = measure(toy, store_root=str(tmp / "stores"))
    assert row["outcome"] == "error" and "logical state differs from the data in hand" in row["error"]


def test_a_missing_store_is_an_error_row_that_names_the_build_phase_and_never_a_silent_build(toy):
    row = measure(toy, store_root=str(toy[0] / "stores"))
    assert row["outcome"] == "error" and "run the build phase" in row["error"] and FileEngine.loads == 0


def test_a_store_is_not_rebuilt_in_place_and_a_half_built_one_is_replaced(toy):
    build(toy)
    with pytest.raises(FileExistsError, match="not rebuilt in place"):
        build(toy)
    sdir = toy[0] / "stores" / "fake_file" / "toy5"
    os.remove(sdir / store.META)  # a build that stopped before its record
    assert build(toy)["n"] == 300


def test_an_engine_with_no_copy_stays_one_claim_and_says_why(toy):
    rec = build(toy, arm="fake_served")
    assert rec == {"arm": "fake_served", "dataset": "toy5", "skipped": "served: no copy of the built state"}
    assert not os.path.exists(toy[0] / "stores" / "fake_served")
    a = args(toy, oppoints_path=str(toy[0] / "op.json"), calibrate=True, store_root=str(toy[0] / "stores"))
    row = cell.run_cell("fake_served", "toy5", 1, "solo", **a)
    assert row["outcome"] == "error" and "one claim: served: no copy" in row["error"]


def test_the_command_line_passes_the_store_only_to_arms_that_have_a_copy():
    ns = type("A", (), {"store_root": "/s"})()
    assert cli.store_args(ns, "sqlite_vec") == ["--store-root", "/s"] and cli.store_args(ns, "duckdb_vss") == [
        "--store-root",
        "/s",
    ]
    assert cli.store_args(ns, "arcadedb_native") == ["--store-root", "/s"] and cli.store_args(ns, "arcadedb_jvm") == [
        "--store-root",
        "/s",
    ]
    assert cli.store_args(ns, "pgvector") == []
    assert cli.store_args(type("A", (), {"store_root": None})(), "sqlite_vec") == []


def test_every_scheduled_engine_declares_its_copy_or_why_it_has_none():
    for arm in engines.SCHEDULED:
        cls = engines.ENGINES[arm]
        assert cls.COPY_KIND in ("file", "directory", None) and cls.COPY_NOTE
    assert {a: engines.ENGINES[a].COPY_KIND for a in engines.SCHEDULED} == {
        "arcadedb_native": "directory",
        "arcadedb_jvm": "directory",
        "duckdb_vss": "file",
        "sqlite_vec": "file",
        "sqlite_vec1": "file",
        "pgvector": None,
        "qdrant": None,
        "redis": None,
        "mongodb": None,
        "arangodb": None,
        "ladybugdb": None,
    }
    assert "volume" in engines.PgVector.COPY_NOTE and "one claim" in engines.PgVector.COPY_NOTE


def test_build_argv_is_the_cell_command_of_the_arm_with_the_build_verb():
    argv = cli.build_argv("sqlite_vec", "wiki768", ["--one"])
    assert (
        argv[argv.index("-m") + 1] == "vector_lane"
        and argv[argv.index("-m") + 2] == "build"
        and "sqlite-vec" in argv
        and argv[-1] == "--one"
    )


@pytest.mark.parametrize("arm,module", (("sqlite_vec", "sqlite_vec"), ("sqlite_vec1", "apsw")))
def test_real_sqlite_vec_builds_once_and_measures_on_a_copy(tmp_path, arm, module):
    """The same checks on the real engine, when `sqlite-vec` is installed (`uv run --with sqlite-vec --with pytest --with numpy`), or `apsw` for `vec1` (built from the pinned archives: needs network and a C compiler)."""
    pytest.importorskip(module)
    rng = np.random.default_rng(11)
    base, q = rng.normal(size=(400, 16)).astype("f4"), rng.normal(size=(25, 16)).astype("f4")
    for name, rows in (("b.bin", base), ("q.bin", q)):
        with open(tmp_path / name, "wb") as f:
            f.write(struct.pack("<II", len(rows), 16))
            f.write(rows.tobytes())
    spec = dataclasses.replace(
        datasets.SPECS["caselaw1536"], id="toy6", dim=16, queries="q.bin", n_base=400, n_queries=25
    )
    datasets.SPECS["toy6"] = spec
    try:
        kw = dict(
            data_root=str(tmp_path),
            workdir=str(tmp_path / "w"),
            cpus=None,
            smoke_base=str(tmp_path / "b.bin"),
            n_base=400,
            n_queries=25,
        )
        try:
            mono = cell.run_cell(arm, "toy6", 1, "solo", calibrate=True, oppoints_path=str(tmp_path / "op.json"), **kw)
        except AttributeError:
            pytest.skip("this Python's sqlite3 has no load-extension support")
        assert mono["outcome"] == "reached", mono
        meta = cell.build_cell(
            arm,
            "toy6",
            str(tmp_path / "stores"),
            kw["data_root"],
            kw["workdir"],
            None,
            smoke_base=kw["smoke_base"],
            n_base=400,
            n_queries=25,
        )
        row = cell.run_cell(
            arm,
            "toy6",
            1,
            "solo",
            calibrate=True,
            oppoints_path=str(tmp_path / "op2.json"),
            store_root=str(tmp_path / "stores"),
            **kw,
        )
        assert (
            row["store_phase"] == "measure"
            and row["answers_sha256"] == mono["answers_sha256"]
            and row["recall10"] == mono["recall10"]
        )
        assert row["store_sha256"] == meta["store_sha256"] and row["index_s"] == meta["index_s"]
        assert (meta["index_s"] == 0.0) == (
            arm == "sqlite_vec"
        )  # vec0 has no index build; vec1 rebuilds into the flat index
    finally:
        datasets.SPECS.pop("toy6", None)
