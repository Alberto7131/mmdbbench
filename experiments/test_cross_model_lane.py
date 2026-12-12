"""The cross-model lane harness (experiments/cross_model_lane): the cells against the design page, the stand-in generator and the oracle, the grading of answers (a wrong
answer, a torn write and a missing edge are caught), the SQLite reference engine end to end on stand-in data, the registration against the code and the registry of the
adapter smoke.

No docker and no server here. DuckDB runs in `cross_model_cli.py smoke` and in the adapter smoke job, not in this file.
"""

import argparse
import json
import os
import re
import sys
import time

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
CM = os.path.join(HERE, "cross_model_lane")
TL = os.path.join(HERE, "table_lanes")
for p_ in (CM, TL, HERE):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import adapter_ci as ci  # noqa: E402
import bounded_class as bc  # noqa: E402
import cross_model_cells as cc  # noqa: E402
import cross_model_cli  # noqa: E402
import cross_model_data as data  # noqa: E402
import cross_model_engines as ce  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402

DESIGN = open(os.path.join(HERE, "..", "docs", "next-design.md"), encoding="utf-8").read()
PREREG = open(os.path.join(CM, "PREREG-cross-model-lane.md"), encoding="utf-8").read()


@pytest.fixture
def lanes():
    """The cross-model lane's settings for one test, then the previous ones again (the module state of the table lanes is shared between test files)."""
    old = (core.HARNESS, list(core.LANES), list(core.OLTP_LANES), driver.CLI)
    cross_model_cli.setup()
    yield
    core.HARNESS = old[0]
    core.use_lanes(old[1], old[2])
    driver.CLI = old[3]


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    r = str(tmp_path_factory.mktemp("cmroot"))
    data.generate(r, "micro")
    return r


@pytest.fixture(scope="module")
def prepared(root):
    params, golden = data.draw_params(root, "micro")
    return params, golden, cc.Grader(root, params, golden)


# ---------------------------------------------------------------- the cells against the design


def test_every_operation_of_the_design_is_a_cell_or_declared():
    for op in cc.READS + cc.WRITES + [cc.TRIAL, *cc.PARKED]:
        assert re.search(rf"\b{op}\b", DESIGN), op
    assert cc.OPS == ["CM01", "CM02", "CM03", "CM04", "CM06", "CM07", "CM08", "CM09"]
    assert set(cc.LOGICAL) == set(cc.OPS) | {cc.TRIAL} and set(cc.EVIDENCE) == set(cc.LOGICAL)
    for op in cc.OPS + [cc.TRIAL, *cc.PARKED]:
        assert op in PREREG, op


def test_the_third_step_is_named_a_record_update_and_every_class_declares_its_models():
    assert "record update" in open(os.path.join(CM, "cross_model_cells.py")).read()
    for name, cls in ce.ENGINES.items():
        decl = cls.MODELS
        assert sorted(decl) == ["graph", "record", "vector"], name
        for k in ("vector", "graph"):
            assert decl[k] == "built in" or decl[k].startswith(ce.HOW[1:]), (name, k, decl[k])
        assert decl["record"] in ce.RECORD, name
        assert set(cls.KIND) >= set(cc.OPS) | {cc.TRIAL} and set(cls.KIND.values()) <= {"one", "txn", "glue", "cannot"}


def test_cells_classes_and_the_check_cell():
    s = cc.scale_name("smoke")
    sqlite_cells = cc.cell_list(["sqlite"], s)
    assert [(c["workload"], c["durability_class"]) for c in sqlite_cells] == [(w, "-") for w in cc.READS] + [
        (w, "bounded") for w in cc.WRITES
    ] + [("CM06", "strict")]
    assert cc.WRITE_CLASS == bc.BOUNDED
    duck = cc.cell_list(["duckdb"], s)
    assert not [c for c in duck if cc.is_check_cell(c)], "DuckDB is flagged `stricter`: only the bounded cells"
    assert not [c for c in cc.cell_list(["sqlite"], cc.scale_name("large")) if cc.is_check_cell(c)]
    for c in sqlite_cells:
        assert c["lane"] == (cc.LANE_WRITE if cc.is_write(c) else cc.LANE_READ)


def test_the_prereg_names_every_engine_of_the_registry_and_the_design_roster():
    for e in (
        "SQLite",
        "DuckDB",
        "PostgreSQL",
        "ArangoDB",
        "SurrealDB",
        "MongoDB",
        "Neo4j",
        "Memgraph",
        "ArcadeDB",
        "LadybugDB",
        "Qdrant",
        "Lance",
    ):
        assert e in PREREG, e
    for name in ce.STUBS:
        assert ce.STUBS[name].STUB and name not in ce.ENGINES


# ---------------------------------------------------------------- data and oracle


def test_the_generator_is_deterministic_and_the_manifest_checks(tmp_path):
    a, b = str(tmp_path / "a"), str(tmp_path / "b")
    ma, mb = data.generate(a, "micro"), data.generate(b, "micro")
    assert ma == mb and ma["generator"]["kind"] == "standin"
    assert not core.verify_inputs(a, ma)
    got = data.table_digests(data.files_of(a))
    assert got == ma["tables"]
    with open(data.files_of(a)["records"], "ab") as fh:
        fh.write(b"x")
    assert core.verify_inputs(a, ma)


def test_the_real_profile_is_refused_until_the_join_is_built(tmp_path):
    with pytest.raises(SystemExit) as e:
        data.generate(str(tmp_path / "x"), "small")
    assert "not built" in str(e.value)
    m = json.load(open(os.path.join(HERE, "..", "datasets", "manifest.json")))
    join = next(d for d in m["datasets"] if d["id"] == "caselaw-courtlistener-join")
    # the join files are pinned (humemai/mmdbbench#342); this harness cannot read them yet (PREREG section 11, item 2), so the real profile stays refused
    assert [f["path"] for f in join["files"]] and all(f["sha256"] for f in join["files"])


def test_the_oracle_is_exact_and_the_graph_points_to_older_records(root, prepared):
    params, golden, grader = prepared
    c = grader.corpus
    assert all(d < s for s, ds in c.out.items() for d in ds)
    for i, b in enumerate(params["CM01"]):
        want = sorted(c.vec, key=lambda j: (-data.ip(b["q"], c.vec[j]), j))[: data.K]
        assert golden["CM01"][i]["exact"] == want
    b = params["CM02"][0]
    assert all(b["year"][0] <= c.rec[i][1] <= b["year"][1] for i in golden["CM02"][0]["exact"])
    assert params["answers_sha256"] == data.draw_params(root, "micro")[0]["answers_sha256"]
    ids = [b["id"] for op in ("CM06", "CM09") for b in params[op]]
    assert len(ids) == len(set(ids)), "the write operations touch distinct records"


# ---------------------------------------------------------------- grading catches wrong answers


class Wrong(ce.CmSQLite):
    """A SQLite that answers wrongly in one way per subclass attribute."""

    DROP_HOP = False
    SKIP_EDGES = False
    TORN = False

    def cm03(self, b):
        r = super().cm03(b)
        if self.DROP_HOP and r["rows"]:
            r["rows"] = r["rows"][1:]
        return r

    def cm08(self, b):
        if not self.SKIP_EDGES:
            return super().cm08(b)

        def body():
            self.exec("INSERT INTO records VALUES (?, ?, ?, ?, ?, ?, ?)", [b["id"], *b["record"]])
            self.exec("INSERT INTO vectors VALUES (?, ?)", [b["id"], self.vv(b["vector"])])
            return {}

        return self.txn(body)

    def rollback(self):
        if self.TORN:
            self.commit()  # a failure that does not roll the record write back
        else:
            super().rollback()


def _store(tmp_path, root, cls):
    e = cls(cpus="0", mem_gb=1, durability=bc.BOUNDED)
    e.load(root, str(tmp_path / "store"))
    return e


def _qualify(tmp_path, root, prepared, cls, op):
    params, golden, grader = prepared
    _store(tmp_path, root, cls)
    e = cls(cpus="0", mem_gb=1, durability=bc.BOUNDED)
    e.open(str(tmp_path / "store"), str(tmp_path / "run"), False)
    n = [0]

    def writable():
        n[0] += 1
        w = cls(cpus="0", mem_gb=1, durability=bc.BOUNDED)
        w.open(str(tmp_path / "store"), str(tmp_path / f"w{n[0]}"), True)
        return w

    try:
        return cc.qualify_op(e, op, params, grader, lambda ex: "error", writable)
    finally:
        e.close()


def test_the_reference_engine_answers_every_operation(tmp_path, root, prepared):
    for op in cc.OPS:
        f = _qualify(tmp_path / op, root, prepared, ce.CmSQLite, op)
        assert f["outcome"] == "answered", (op, f)
        assert f["form"] == ce.CmSQLite.KIND[op]


def test_a_dropped_hop_row_is_wrong(tmp_path, root, prepared):
    class Bad(Wrong):
        DROP_HOP = True

    f = _qualify(tmp_path, root, prepared, Bad, "CM03")
    assert f["outcome"] == "wrong" and "rows differ" in f["tried"][0]["note"]


def test_an_insert_that_forgets_the_edges_fails_the_post_state(tmp_path, root, prepared):
    class Bad(Wrong):
        SKIP_EDGES = True

    f = _qualify(tmp_path, root, prepared, Bad, "CM08")
    assert f["outcome"] == "wrong" and "state of" in f["tried"][0]["note"]


def test_the_atomicity_trial_counts_a_torn_state_and_a_control_guards_a_silent_zero(tmp_path, root, prepared):
    params = prepared[0]
    _store(tmp_path / "ok", root, ce.CmSQLite)
    ok = cc.qualify_trial(lambda: _open_w(tmp_path / "ok", ce.CmSQLite), params)
    assert ok["outcome"] == "answered" and ok["torn"] == 0 and ok["trials"] == 40

    class Torn(Wrong):
        TORN = True

    _store(tmp_path / "bad", root, Torn)
    bad = cc.qualify_trial(lambda: _open_w(tmp_path / "bad", Torn), params)
    assert bad["torn"] == 40 and bad["torn_state"] == "record without vector"


def _open_w(tmp_path, cls):
    w = cls(cpus="0", mem_gb=1, durability=bc.BOUNDED)
    w.open(str(tmp_path / "store"), str(tmp_path / "trialrun"), True)
    return w


def test_a_seed_set_under_the_recall_floor_is_wrong(prepared):
    params, golden, grader = prepared
    exact = golden["CM01"][0]["exact"]
    ok, recall, _ = grader.seeds_ok("CM01", 0, exact)
    assert ok and recall == 1.0
    bad = [i for i in grader.corpus.rec if i not in exact][: len(exact) // 2] + exact[len(exact) // 2 :]
    ok, recall, note = grader.seeds_ok("CM01", 0, bad)
    assert not ok and recall < data.RECALL_FLOOR and "recall" in note
    assert not grader.seeds_ok("CM01", 0, exact[:1] * 2)[0]


# ---------------------------------------------------------------- the cli steps end to end on SQLite


def test_smoke_runs_every_step_on_sqlite(tmp_path, lanes):
    work = str(tmp_path / "smoke")
    a = argparse.Namespace(
        work=work,
        backends="sqlite",
        profile="micro",
        cpus="0-1",
        workers=None,
        budget_gb=None,
        margin_mb=None,
        mem_gb=2,
        only="",
        parallel=False,
        no_cgroup=True,
    )
    assert cross_model_cli.cmd_smoke(a) == 0
    study = os.path.join(work, "study")
    forms = json.load(open(os.path.join(study, "forms_sqlite.json")))
    assert {op: forms[op]["outcome"] for op in cc.OPS} == {op: "answered" for op in cc.OPS}
    assert forms[cc.TRIAL]["torn"] == 0
    assert json.load(open(os.path.join(study, "load_sqlite.json")))["equal_to_manifest"]
    dur = json.load(open(os.path.join(study, "durability_sqlite.json")))
    assert set(dur) == {"bounded", "strict"} and all(d["settings_ok"] for d in dur.values())
    rows = core.read_rows(os.path.join(study, "rows.jsonl"))
    assert {r["workload"] for r in rows} == set(cc.OPS) and all(
        r["outcome"] == "answered" and r["answer_ok"] for r in rows
    )
    assert all(r["harness"] == cc.HARNESS for r in rows)
    strict = [r for r in rows if r["durability_class"] == "strict"]
    assert len(strict) == cc.CHECK_REPS and {r["workload"] for r in strict} == {"CM06"}
    w = next(r for r in rows if r["workload"] == "CM07")
    assert w["committed"] == w["bindings"] and w["txn_errors"] == 0 and w["models"]["record"] == "table row"


# ---------------------------------------------------------------- the registry of the adapter smoke


def test_the_lane_is_registered_in_the_adapter_smoke():
    assert (
        ci.LANES["cross_model"]["cli"] == "cross_model_cli.py" and ci.LANES["cross_model"]["dir"] == "cross_model_lane"
    )
    jobs, _ = ci.build_matrix(only_lanes={"cross_model"})
    assert [(j["name"], j["backends"]) for j in jobs] == [
        ("postgresql", "postgresql"),
        ("arangodb", "arangodb"),
        ("surrealdb_server", "surrealdb_server"),
        ("surrealdb_embedded", "surrealdb_embedded"),
        ("arcadedb_embedded", "arcadedb_embedded"),
        ("arcadedb_server", "arcadedb_server"),
        ("neo4j", "neo4j"),
        ("memgraph", "memgraph"),
        ("ladybugdb", "ladybugdb"),
        ("composed_qdrant_neo4j_sqlite", "composed_qdrant_neo4j_sqlite"),
        ("composed_sqlite_lance_ladybug", "composed_sqlite_lance_ladybug"),
        ("mongodb", "mongodb"),
        ("reference", "sqlite,duckdb"),
    ]
    assert all(
        "@sha256:" in j["pull_image"] and "latest" not in j["pull_image"] for j in jobs[:3]
    )  # the embedded job has no image
    jobs, _ = ci.build_matrix(["experiments/cross_model_lane/cross_model_cells.py"])
    assert {j["lane"] for j in jobs} == {"cross_model"}
    steps, _ = ci.lane_steps("cross_model", "w", "0-1", 2)
    assert [s[0] for s in steps] == ["generate", "check-data", "prepare"] and "--standin" in steps[0]
    assert [s for s, _ in ci.engine_steps("cross_model", "sqlite")] == ["load", "qualify"]


def test_run_ab_names_every_phase_and_parses():
    import subprocess

    sh = os.path.join(CM, "run_ab.sh")
    assert subprocess.run(["bash", "-n", sh]).returncode == 0
    text = open(sh).read()
    for phase in ("inputs", "check", "load", "qualify", "solo", "plan", "parallel", "analyze", "par"):
        assert re.search(rf"^\s+{phase}\)", text, re.M), phase
    assert os.access(sh, os.X_OK)


# ---------------------------------------------------------------- PostgreSQL with pgvector (the text and the pin; the container runs in the adapter smoke)


def test_the_cross_model_postgres_opener_refuses_a_store_of_another_image(tmp_path, monkeypatch):
    """A golden store loaded on the PostgreSQL 18 pgvector image is not started on the 19 pin (humemai/mmdbbench#636): reload, before any clone."""
    (tmp_path / "store").mkdir()
    (tmp_path / "store" / "store.json").write_text(
        json.dumps({"volume": "v", "image": "pgvector/pgvector@sha256:" + "2" * 64})
    )
    calls = []
    monkeypatch.setattr(ce.tl, "_sh", lambda *a, **k: calls.append(a))
    e = ce.CmPostgres(cpus="0", mem_gb=1, durability=bc.BOUNDED)
    with pytest.raises(RuntimeError, match="reload the store"):
        e.open(str(tmp_path / "store"), str(tmp_path / "run"), True)
    assert calls == []


def test_postgres_statements_have_one_parameter_per_placeholder_in_the_order_of_the_text():
    e = ce.CmPostgres(cpus="0", mem_gb=1, durability=bc.BOUNDED)
    e.dim = 3
    b = {"q": [0.5, -0.25, 1.0], "year": [1960, 1990]}
    for filt in (False, True):
        sql = e._p(e.top_sql(filt))
        params = e.top_params(b, filt)
        assert sql.count("%s") == len(params) and "?" not in sql
        assert params[0] == params[-1] == "[0.5,-0.25,1.0]"
        assert ("BETWEEN" in sql) == filt and (params[1:3] == [1960, 1990]) == filt
        assert "ORDER BY v.v <#>" in sql and "LIMIT 10" in sql, (
            "the documented index form: order by the distance operator, nothing else"
        )
    assert "vector(3)" in " ".join(e.schema_ddl()) and "USING hnsw (v vector_ip_ops)" in " ".join(e.index_ddl())
    assert ce.CmPostgres.MODELS == {
        "vector": "extension (pgvector)",
        "graph": "none (the hop is a join on the edge table)",
        "record": "table row",
    }


def test_the_postgres_image_is_the_vector_lanes_digest_and_is_stated_in_comparators():
    assert ce.PGVECTOR_IMAGE.split("@")[-1] in open(os.path.join(HERE, "COMPARATORS.md")).read()
    assert f'PG_IMAGE = "{ce.PGVECTOR_IMAGE}"' in open(os.path.join(HERE, "vector_lane", "engines.py")).read()


def test_the_arangodb_class_keeps_the_record_and_its_vector_in_one_document_and_names_its_forms():
    assert ce.CmArango.MODELS == {"vector": "built in", "graph": "built in", "record": "document"}
    assert (
        ce.CmArango.FORMS["CM07"] == ["cm07", "cm07_update_only"] and ce.CmArango.KIND_OF["cm07_update_only"] == "glue"
    )
    assert ce.CmArango.IMAGE.split("@")[-1] in open(os.path.join(HERE, "COMPARATORS.md")).read()
    for m in (
        "cm01",
        "cm02",
        "cm03",
        "cm04",
        "cm06",
        "cm07",
        "cm07_update_only",
        "cm08",
        "cm09",
        "state_of",
        "totals",
        "state_digests",
        "trial_atomicity",
        "load",
        "open",
    ):
        assert callable(getattr(ce.CmArango, m)), m


def test_the_arcadedb_classes_keep_the_corpus_as_papers_and_citations_and_print_cm04_as_glue():
    emb, srv = ce.ENGINES["arcadedb_embedded"], ce.ENGINES["arcadedb_server"]
    assert (
        emb.KIND_OF == {"cm04": "glue"}
        and emb.MODELS["record"] == "node properties"
        and srv.klass == "served"
        and "@sha256:" in srv.IMAGE
    )
    assert emb.EXTRA_DEPS[0].startswith("arcadedb-jvm==") and emb.JAVA == "21" and "numpy" in emb.EXTRA_DEPS
    assert "LSM_VECTOR" in open(os.path.join(CM, "cross_model_engines.py")).read()


def test_the_neo4j_class_keeps_papers_and_citations_and_is_flagged_stricter():
    neo = ce.ENGINES["neo4j"]
    assert (
        neo.klass == "served"
        and "@sha256:" in neo.IMAGE
        and neo.MODELS == {"vector": "built in", "graph": "built in", "record": "node properties"}
    )
    assert (
        "db.index.vector.queryNodes" in neo.TOP
        and bc.flag_of(neo.DESIGN_ROW) == "stricter"
        and not bc.has_check_cell(neo.DESIGN_ROW)
    )
    for m_ in (
        "cm01",
        "cm02",
        "cm03",
        "cm04",
        "cm06",
        "cm07",
        "cm08",
        "cm09",
        "state_of",
        "totals",
        "state_digests",
        "trial_atomicity",
        "load",
        "open",
    ):
        assert callable(getattr(neo, m_)), m_


def test_the_memgraph_class_sets_the_wal_flush_in_both_classes_and_reads_it_back():
    mem = ce.ENGINES["memgraph"]
    assert (
        mem.klass == "served"
        and "@sha256:" in mem.IMAGE
        and "vector_search.search" in mem.TOP
        and bc.flag_of(mem.DESIGN_ROW) is None
    )
    assert (
        mem.CLASS_SETTINGS[bc.BOUNDED]["storage_wal_file_flush_every_n_tx"] == "100000"
        and mem.CLASS_SETTINGS[bc.STRICT]["storage_wal_file_flush_every_n_tx"] == "1"
    )
    assert "--storage-wal-file-flush-every-n-tx=100000" in mem(cpus="0", mem_gb=1, durability=bc.BOUNDED).server_flags()
    assert "--storage-wal-file-flush-every-n-tx=1" in mem(cpus="0", mem_gb=1, durability=bc.STRICT).server_flags()
    assert mem(cpus="0", mem_gb=1, durability=bc.BOUNDED).expected_settings()["storage_wal_enabled"] == "true"


def test_mongodb_is_a_real_class_with_the_search_process_and_a_glue_form_for_cm07():
    cls = ce.ENGINES["mongodb"]
    assert (
        "mongodb" not in ce.STUBS
        and cls.klass == "served"
        and cls.DESIGN_ROW == "mongodb"
        and cls.BUILD == ("dbbench:mongo-search", "experiments/Dockerfile.mongosearch")
    )
    assert (
        cls.FORMS["CM07"] == ["cm07", "cm07_update_only"]
        and cls.KIND_OF["cm07_update_only"] == "glue"
        and cls.MODELS["vector"].startswith("separate process (")
    )
    assert (
        cls.CLASS_SETTINGS["bounded"]["write_concern_j"] is False
        and cls.CLASS_SETTINGS["strict"]["write_concern_j"] is True
    )
    e = cls()
    st = e._vs({"q": [1, 2], "year": [1990, 2000]}, exact=True, filt=True)["$vectorSearch"]
    assert (
        st["exact"] is True
        and "numCandidates" not in st
        and st["filter"] == {"year": {"$gte": 1990, "$lte": 2000}}
        and st["limit"] == 10
    )
    assert e._vs({"q": [1.0]})["$vectorSearch"]["numCandidates"] == 400


def test_the_ladybugdb_class_is_real_embedded_and_stricter_than_the_class():
    import cross_model_engines as cm

    cls = cm.ENGINES["ladybugdb"]
    assert "ladybugdb" not in cm.STUBS and cls.klass == "in-process" and cls.OWN_JOB and cls.DESIGN_ROW == "ladybugdb"
    import bounded_class as bc

    assert bc.flag_of("ladybugdb") == "stricter" and not cls.has_check_cell()
    assert cls.KIND_OF["cm04"] == "glue" and cls.FORMS == {"CM07": ["cm07", "cm07_outside"]}


def test_the_composed_stacks_share_one_glue_and_print_their_glue_share():
    import cross_model_composed as cmp_
    import cross_model_engines as cm

    assert not ({"composed_qdrant_neo4j_sqlite", "composed_sqlite_lance_ladybug"} & set(cm.STUBS))
    served, emb = cm.ENGINES["composed_qdrant_neo4j_sqlite"], cm.ENGINES["composed_sqlite_lance_ladybug"]
    assert (
        served.BUILD == ("dbbench:composed", "experiments/Dockerfile.composed")
        and not hasattr(served, "IMAGE")
        and emb.OWN_JOB
        and served.OWN_JOB
    )
    assert (
        set(served.KIND.values()) == {"glue"}
        and served.KIND == emb.KIND
        and served.cm01 is emb.cm01
        and served.trial_atomicity is emb.trial_atomicity
    )
    e = emb.__new__(emb)
    e.clock = cmp_.Clock()

    class Vec:
        PUBLIC = ("top",)

        def top(self, q, k, years=None):
            time.sleep(0.02)
            return [2, 1]

    class Rec:
        def get(self, ids, cols=None):
            time.sleep(0.02)
            return {i: [i, "t", 2000, "c", 0] for i in ids}

    e.vec, e.rec = Vec(), Rec()
    e.clock.wrap(e.vec, Vec.PUBLIC)
    e.clock.wrap(e.rec, ("get",))
    t0 = time.perf_counter()
    e.clock.depth = 1
    out = e.cm01({"q": [0.0]})
    time.sleep(0.04)
    e.clock.depth = 0
    e.clock.total += time.perf_counter() - t0
    e.vec.top([0.0], 1)  # a call outside an operation (a check, the state read) is not counted
    assert out["seeds"] == [2, 1] and [r[0] for r in out["rows"]] == [2, 1]
    st = e.run_stats()
    assert (
        st["op_s"] >= 0.08
        and 0.4 < st["glue_share"] < 0.6
        and st["glue_s"] == pytest.approx(st["op_s"] - e.clock.inside)
    )


def test_the_validation_reads_after_cm08_and_cm09_are_not_in_the_operation_time_or_the_glue_share():
    import cross_model_composed as cmp_
    import cross_model_engines as cm

    emb = cm.ENGINES["composed_sqlite_lance_ladybug"]
    e = emb.__new__(emb)
    e.clock = cmp_.Clock()

    def slow(*a, **kw):
        time.sleep(0.02)

    class Rec:
        PUBLIC = cmp_.Records.PUBLIC

        def get(self, ids, cols=None):
            time.sleep(0.02)
            return {i: [i, "t", 2000, "c", 0] for i in ids}

    class Vec:
        PUBLIC = ("top",)

        def top(self, q, k, years=None):
            time.sleep(0.02)
            return [2, 1]

    class Graph:
        pass

    for n in cmp_.Records.PUBLIC:
        if not hasattr(Rec, n):
            setattr(Rec, n, slow)
    e.rec, e.vec, e.graph = Rec(), Vec(), Graph()
    for n in cmp_.CypherGraph.PUBLIC:
        setattr(Graph, n, slow)
    e._wire()
    e.cm01({"q": [0.0]})
    once = (e.clock.total, e.clock.inside)
    with e.unclocked():
        e.cm01({"q": [0.0]})
    assert once[0] >= 0.04 and (e.clock.total, e.clock.inside) == once and e.clock.muted == 0
    e.cm01({"q": [0.0]})
    assert e.clock.total > once[0]
    import cross_model_cells as cc

    src = open(cc.__file__, encoding="utf-8").read()
    assert src.count("with quiet():") == 2


def test_both_composed_stacks_get_the_strict_cm06_check_cell_and_the_stack_footprint_is_never_sqlite_only(tmp_path):
    import cross_model_cells as cc
    import cross_model_composed as cmp_

    scale = sorted(cc.CHECK_SCALES)[0]
    assert all(cc.check_cell_applies(b, scale) for b in cc.COMPOSED) and not cc.check_cell_applies("neo4j", "nope")
    f = tmp_path / "r.sqlite"
    f.write_bytes(b"x" * 10)
    e = cmp_.CmComposedServed.__new__(cmp_.CmComposedServed)
    e.volume_bytes = lambda v: {"a": 100, "b": 1000}.get(v)
    assert e.stack_bytes(str(f), ["a", "b"]) == 1110 and e.stack_bytes(str(f), ["a", "missing"]) is None
