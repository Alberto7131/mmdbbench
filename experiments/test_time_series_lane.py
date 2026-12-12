"""The time-series lane harness (experiments/time_series_lane): cells against the design page, the stand-in generator and the call of the real one, the oracle and the
comparison rules, one real engine (the SQLite of the Python build) end to end on stand-in data, the shared passes reused from the table lanes, and the
registration against the code.

No docker, no JVM, no DuckDB and no server here: DuckDB is exercised by `time_series_cli.py smoke`, not by CI (its pure logic is tested with a fake connection).
"""

import argparse
import json
import os
import re
import stat
import sys
import types

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
TS = os.path.join(HERE, "time_series_lane")
TL = os.path.join(HERE, "table_lanes")
for p_ in (TS, TL, HERE):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import bounded_class as bc  # noqa: E402
import table_analyze as analyze  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402
import time_series_cells as tc  # noqa: E402
import time_series_cli  # noqa: E402
import time_series_data as data  # noqa: E402
import time_series_engines as te  # noqa: E402

DESIGN = open(os.path.join(HERE, "..", "docs", "next-design.md"), encoding="utf-8").read()
PREREG = open(os.path.join(TS, "PREREG-time-series-lane.md"), encoding="utf-8").read()
SMALL_IDS = [
    "single-groupby-1-1-1",
    "single-groupby-1-1-12",
    "single-groupby-1-8-1",
    "single-groupby-5-1-1",
    "single-groupby-5-1-12",
    "single-groupby-5-8-1",
    "cpu-max-all-1",
    "cpu-max-all-8",
    "double-groupby-1",
    "double-groupby-5",
    "double-groupby-all",
    "high-cpu-all",
    "high-cpu-1",
    "lastpoint",
    "groupby-orderby-limit",
]


@pytest.fixture
def lanes():
    """The time-series lane's settings for one test, then the table lanes' again (the module state is shared with test_table_lanes.py)."""
    old = (core.HARNESS, list(core.LANES), list(core.OLTP_LANES), driver.CLI)
    time_series_cli.setup()
    yield
    core.HARNESS = old[0]
    core.use_lanes(old[1], old[2])
    driver.CLI = old[3]


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    r = str(tmp_path_factory.mktemp("tsroot"))
    p = data.PROFILES["smoke"]
    data.generate(r, p["scale"], interval=p["interval"], standin=True)
    return r


@pytest.fixture(scope="module")
def prepared(root):
    params, golden = data.draw_params(
        data.files_of(root), "smoke", data.PROFILES["smoke"]["interval"], log=lambda *_: None
    )
    man = json.load(open(os.path.join(root, "inputs.json")))
    params["tables"] = man["tables"]
    params["generator"] = {"kind": man["generator"]["kind"]}
    return params, golden


# ---------------------------------------------------------------- the cells are the design page's


def test_the_15_query_types_are_the_design_pages_in_its_order():
    m = re.search(r"All 15 `devops` query types[^:]*: (`[^.]+`)\.", DESIGN)
    assert m
    assert re.findall(r"`([^`]+)`", m.group(1)) == SMALL_IDS == data.QUERY_IDS == tc.QUERIES
    for q in SMALL_IDS:
        assert q in tc.BY_ID and tc.BY_ID[q]["lane"] == tc.LANE_QUERY and q in tc.LOGICAL


def test_every_type_is_in_a_row_of_the_designs_table():
    rows = re.findall(
        r"^\| (\d) \| ([^|]+) \| ([^|]+) \|",
        DESIGN.split("### 3.8 Time series lane")[1].split("### 3.9")[0],
        flags=re.M,
    )
    by_group = {int(n): ids for n, _, ids in rows}
    assert sorted(by_group) == [1, 2, 3, 4, 5, 6]
    for q, spec in data.QUERIES.items():
        ids = by_group[spec["group"]]
        assert q in ids or re.sub(r"-[\d]+(-[\d]+)*$", "-*", q) in ids, (q, spec["group"], ids)


def test_cell_list_classes():
    cells = tc.cell_list(["sqlite"], "devops_small")
    assert len({core.cell_id(c) for c in cells}) == len(cells) == 17
    assert sum(1 for c in cells if c["durability_class"] == "-") == 15
    assert [c["durability_class"] for c in cells if c["workload"] == tc.BULK] == [
        "bounded",
        "strict",
    ]  # the ingest, and its check cell
    assert not hasattr(tc, "TXN") and {c["durability_class"] for c in cells} <= {"bounded", "strict", "-"}
    assert {c["lane"] for c in cells if c["workload"] in tc.WRITES} == {tc.LANE_INGEST}


def test_small_size_is_the_designs_and_point_counts_follow():
    small = data.PROFILES["small"]
    assert (
        small["scale"] == 100
        and small["interval"] == "10s"
        and data.START == "2026-01-01T00:00:00Z"
        and data.END == "2026-01-02T00:00:00Z"
    )
    assert data.GEN_SEED == 123
    intervals = (data.parse_iso(data.END) - data.parse_iso(data.START)) // data.parse_interval(small["interval"])
    assert intervals * small["scale"] == 864_000 and intervals * small["scale"] * len(data.MEASUREMENTS) == 7_776_000
    for needle in ("7,776,000 points", "864,000 of them `cpu` points"):
        assert needle in DESIGN


# ---------------------------------------------------------------- the generator: the stand-in, and the real binary when it is there


def test_standin_has_the_shape_of_the_devops_data(root):
    man = json.load(open(os.path.join(root, "inputs.json")))
    p = data.PROFILES["smoke"]
    n = (86400 // data.parse_interval(p["interval"])) * p["scale"]
    assert sorted(man["tables"]) == sorted(data.MEASUREMENTS) and len(man["tables"]) == 9
    assert all(t["rows"] == n for t in man["tables"].values())
    assert man["generator"]["kind"] == "standin" and "NOT the TSBS generator" in man["generator"]["note"]
    assert (
        man["schema"]["cpu"]["tags"] == data.HOST_TAGS
        and [f for f, _ in man["schema"]["cpu"]["fields"]] == data.CPU_FIELDS
    )
    assert len(man["schema"]["cpu"]["tags"]) == 10 and len(man["schema"]["cpu"]["fields"]) == 10
    first = next(data.iter_lines(data.files_of(root)))
    assert first.startswith("cpu,hostname=host_0,region=") and first.rstrip().endswith(
        " " + str(data.parse_iso(data.START) * 1_000_000_000)
    )
    assert data.shape_report(data.files_of(root))["differences"] == []


def test_standin_is_deterministic_and_a_larger_scale_only_adds_hosts(tmp_path):
    def lines(scale, seed=123):
        return list(data.standin_lines(scale, seed, "2026-01-01T00:00:00Z", "2026-01-01T01:00:00Z", "600s", "cpu-only"))

    a, b = lines(4), lines(4)
    assert a == b and a != lines(4, seed=124)
    big = [ln for ln in lines(6) if any(ln.startswith(f"cpu,hostname=host_{i},") for i in range(4))]
    assert big == a
    r1, r2 = str(tmp_path / "a"), str(tmp_path / "b")
    m1 = data.generate(r1, 3, interval="3600s", standin=True)
    m2 = data.generate(r2, 3, interval="3600s", standin=True)
    assert m1 == m2  # the files, their hashes and the row hashes: the same for the same seed


def _fake_binary(tmp_path):
    exe = tmp_path / "tsbs_generate_data"
    exe.write_text(
        '#!/usr/bin/env bash\necho "$@" > "$(dirname "$0")/args.txt"\n'
        'for i in 0 1; do echo "cpu,hostname=host_$i,region=eu usage_user=5${i}i,usage_system=1.5 1767225600000000000"; done\n'
    )
    exe.chmod(exe.stat().st_mode | stat.S_IEXEC)
    return str(exe)


def test_the_real_binary_is_called_when_it_is_on_path_and_its_command_is_recorded(tmp_path, monkeypatch):
    exe = _fake_binary(tmp_path)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    monkeypatch.delenv("TSBS_GEN", raising=False)
    assert data.tsbs_binary() == exe
    with pytest.raises(SystemExit, match="--tsbs-commit"):
        data.generate(str(tmp_path / "r0"), 2)
    man = data.generate(str(tmp_path / "r1"), 2, tsbs_commit="abc123")
    g = man["generator"]
    assert g["kind"] == "tsbs" and g["commit"] == "abc123" and g["seed"] == 123 and man["tables"]["cpu"]["rows"] == 2
    for flag in (
        "--use-case=devops",
        "--seed=123",
        "--scale=2",
        "--timestamp-start=2026-01-01T00:00:00Z",
        "--timestamp-end=2026-01-02T00:00:00Z",
        "--log-interval=10s",
        "--format=influx",
    ):
        assert flag in g["command"], flag
    assert open(tmp_path / "args.txt").read().split() == g["command"].split()[1:]
    assert (
        data.generate(str(tmp_path / "r2"), 2, standin=True)["generator"]["kind"] == "standin"
    )  # the stand-in on request, even with the binary there
    monkeypatch.setenv("PATH", "/nonexistent")
    assert (
        data.tsbs_binary() is None
        and data.generate(str(tmp_path / "r3"), 2, interval="3600s")["generator"]["kind"] == "standin"
    )


def test_a_real_output_with_another_shape_is_reported_not_coerced(tmp_path):
    f = str(tmp_path / "x.lp.gz")
    data.write_gz_lines(
        f,
        [
            "cpu,hostname=h1,region=eu usage_user=1i 1767225600000000000",
            "cpu,hostname=h2,region=eu,extra=1 usage_user=1i 1767225600000000000",
        ],
    )
    with pytest.raises(ValueError, match="other tags or fields"):
        data.shape_report([f])
    g = str(tmp_path / "y.lp.gz")
    data.write_gz_lines(g, ["cpu,hostname=h1 usage_user=1i,zzz=2.5 1767225600000000000"])
    d = data.shape_report([g])["differences"]
    assert (
        any("cpu: tags differ" in x for x in d)
        and any("fields differ" in x for x in d)
        and any("diskio: in the stand-in only" in x for x in d)
    )


def test_line_protocol_parser_rules():
    assert data.parse_line("cpu,hostname=h1,region=eu usage_user=58i,usage_idle=2.5 1767225610000000000\n") == (
        "cpu",
        [("hostname", "h1"), ("region", "eu")],
        [("usage_user", 58), ("usage_idle", 2.5)],
        1767225610,
    )
    with pytest.raises(ValueError, match="whole second"):
        data.parse_line("cpu,hostname=h1 usage_user=1i 1767225610000000001")
    with pytest.raises(ValueError, match="escapes or string fields"):
        data.parse_line('cpu,hostname=h1 note="x" 1767225610000000000')


def test_manifest_verifies_and_detects_change(root, tmp_path):
    man = json.load(open(os.path.join(root, "inputs.json")))
    assert core.verify_inputs(root, man) == []
    assert data.table_digests(data.files_of(root)) == man["tables"]
    f = os.path.join(root, "load", os.listdir(os.path.join(root, "load"))[0])
    bad = str(tmp_path / "bad")
    os.makedirs(os.path.join(bad, "load"))
    with open(f, "rb") as src, open(os.path.join(bad, "load", os.path.basename(f)), "wb") as dst:
        dst.write(src.read() + b"x")
    assert core.verify_inputs(bad, man)


def test_row_hash_is_independent_of_row_order():
    rows = [("h1", 1, 5, 2.5), ("h2", 2, 6, 3.0), ("h3", 3, 7, 0.1)]
    assert data.rows_digest(rows) == data.rows_digest(list(reversed(rows)))
    assert data.rows_digest(rows) != data.rows_digest(rows[:2] + [("h3", 3, 7, 0.2)])
    assert data.canon(("a", 3.0, 3)) == data.canon(("a", 3, 3))  # a whole float and an integer are one spelling


# ---------------------------------------------------------------- bindings and the oracle


def test_bindings_are_seeded_inside_the_data_and_of_the_stated_shape(prepared):
    params, golden = prepared
    t0, t1, step = params["t0"], params["t1"], params["step"]
    for q, spec in data.QUERIES.items():
        bs = params[q]
        assert len(bs) == (1 if q == "lastpoint" else data.PROFILES["smoke"]["K"]), q
        for b in bs:
            if q == "lastpoint":
                assert b == {}
                continue
            assert len(b["metrics"]) == (len(data.CPU_FIELDS) if spec["metrics"] == "all" else spec["metrics"])
            assert set(b["metrics"]) <= set(data.CPU_FIELDS) and b["metrics"] == sorted(
                b["metrics"], key=data.CPU_FIELDS.index
            )
            assert len(b["hosts"]) == (params["scale"] if spec["hosts"] == "all" else spec["hosts"])
            if spec["kind"] == "toplimit":
                assert t0 <= b["end"] <= t1 + step
            else:
                assert (
                    b["end"] - b["start"] == spec["hours"] * 3600
                    and b["start"] >= t0
                    and b["end"] <= t1 + step
                    and (b["start"] - t0) % step == 0
                )


def test_params_are_reproducible(root):
    a = data.draw_params(data.files_of(root), "smoke", "600s", log=lambda *_: None)
    b = data.draw_params(data.files_of(root), "smoke", "600s", log=lambda *_: None)
    assert json.dumps(a[0], sort_keys=True) == json.dumps(b[0], sort_keys=True) and a[0][
        "answers_sha256"
    ] == data.answers_sha256(a[1])


def test_oracle_matches_a_brute_force_reading(root, prepared):
    params, golden = prepared
    rows = {}
    for m, r in data.read_points(data.files_of(root)):
        if m == "cpu":
            rows.setdefault(r[0], []).append(r)
    cols = {f: 11 + i for i, f in enumerate(data.CPU_FIELDS)}  # 10 tags, then time at index 10
    b = params["single-groupby-1-1-1"][0]
    pts = [r for r in rows[b["hosts"][0]] if b["start"] <= r[10] < b["end"]]
    want = {}
    for r in pts:
        k = r[10] - r[10] % 60
        want[k] = max(want.get(k, -1), r[cols[b["metrics"][0]]])
    assert golden["single-groupby-1-1-1"][0] == [[k, want[k]] for k in sorted(want)]
    b = params["double-groupby-1"][0]
    acc = {}
    for h, rs in rows.items():
        for r in rs:
            if b["start"] <= r[10] < b["end"]:
                acc.setdefault((r[10] - r[10] % 3600, h), []).append(r[cols[b["metrics"][0]]])
    exp = {tuple(x[:2]): x[2] for x in golden["double-groupby-1"][0]}
    assert set(exp) == set(acc) and all(abs(exp[k] - sum(v) / len(v)) < 1e-9 for k, v in acc.items())
    last = {x[0]: x for x in golden["lastpoint"][0]}
    assert set(last) == set(rows) and all(last[h][1] == rows[h][-1][10] for h in rows)
    hi = golden["high-cpu-all"][0]
    b = params["high-cpu-all"][0]
    assert len(hi) == sum(
        1 for rs in rows.values() for r in rs if b["start"] <= r[10] < b["end"] and r[cols["usage_user"]] > 90
    )
    top = golden["groupby-orderby-limit"][0]
    assert len(top) == 5 and [x[0] for x in top] == sorted((x[0] for x in top), reverse=True)


# ---------------------------------------------------------------- comparison rules (design 3.8)


def test_numbers():
    assert data.same(3, 3.0) and data.same(1.0000000001, 1.0) and data.same(5, 5)
    assert (
        not data.same(3, 4)
        and not data.same(1.001, 1.0)
        and not data.same(True, 1)
        and not data.same("1", 1)
        and not data.same(float("nan"), float("nan"))
    )
    assert data.REL_TOL == 1e-8


def test_ordered_and_set_comparison():
    a = [(1, 2.0), (2, 3.0)]
    assert data.equal(a, [[1, 2], [2, 3]], "ordered") and not data.equal(a, list(reversed(a)), "ordered")
    assert data.equal(a, list(reversed(a)), "set", 1) and not data.equal(a, [(1, 2.0)], "set", 1)
    assert not data.equal(a, [(1, 2.0), (2, 3.1)], "set", 1) and data.equal(
        [("h", 1, 0.5)], [("h", 1, 0.5 + 1e-10)], "set", 2
    )
    assert not data.equal([(1, 2, 3)], [(1, 2)], "ordered")


# ---------------------------------------------------------------- an engine end to end (SQLite of the Python build)


def _engine(durability="bounded"):
    return te.TsSQLite(cpus="0", mem_gb=1, durability=durability)


def _load(root, tmp_path):
    eng = _engine()
    store = str(tmp_path / "store")
    info = eng.load(root, store)
    return store, info


def test_sqlite_qualifies_and_runs_every_cell(root, prepared, tmp_path, lanes):
    params, golden = prepared
    store, info = _load(root, tmp_path)
    assert info["rows"] == {m: t["rows"] for m, t in params["tables"].items()} and "executemany" in info["bulk_path"]
    eng = _engine()
    eng.open(store, str(tmp_path / "q"), False)
    eng.fields = params["cpu_fields"]
    forms = {q: tc.qualify_query(eng, q, params, golden, lambda e: "error") for q in tc.QUERIES}
    eng.close()
    assert {q: f["outcome"] for q, f in forms.items()} == {q: "answered" for q in tc.QUERIES}
    rows = []
    for c in tc.cell_list(["sqlite"], "devops_smoke"):
        e = _engine(bc.class_of_cell(c["durability_class"]))
        tc.execute(
            c,
            e,
            store,
            str(tmp_path / ("r" + c["workload"] + c["durability_class"])),
            forms,
            params,
            golden,
            data.files_of(root),
            "smoke",
            "0",
            lambda row, hard: rows.append(row),
        )
    assert len(rows) == 17 and all(r["outcome"] == "answered" for r in rows), [
        (r["workload"], r["outcome"], r.get("error"), r.get("answer_note")) for r in rows if r["outcome"] != "answered"
    ]
    assert all(r["harness"] == "time_series_lane/1" and r["metrics"] and r["generator_kind"] == "standin" for r in rows)
    q = [r for r in rows if r["lane"] == tc.LANE_QUERY]
    assert all(
        set(r["metrics"]) == {"median_ms"} and r["load_path"] == "bulk" and r["bindings"] == len(params[r["workload"]])
        for r in q
    )
    ing = {(r["workload"], r["durability_class"]): r for r in rows if r["lane"] == tc.LANE_INGEST}
    assert set(ing) == {(tc.BULK, "bounded"), (tc.BULK, "strict")}
    for cls, sync in (("bounded", "NORMAL"), ("strict", "FULL")):
        r = ing[(tc.BULK, cls)]
        assert set(r["metrics"]) == {"ingest_s"} and r["points"] == sum(t["rows"] for t in params["tables"].values())
        # the class is read back from the engine onto the row, not the one asked for
        assert (
            r["durability_readback"]["synchronous"] == sync
            and f"`{cls}`" in r["durability_note"]
            and "ingest_mode" not in r
        )
        assert r["durability_setting"] == f"WAL, `synchronous={sync}`" and r["durability_class_engine"] == cls
        assert (r["loss_window"], r["loss_window_fits_1s"]) == bc.window_of("sqlite", cls)
        assert r["index_build_s"] > 0 and "executemany" in r["ingest_path"]
        assert r["durability_flag"] is None  # SQLite can loosen the commit, nothing to flag


def test_the_bulk_load_gives_the_manifests_state(root, prepared, tmp_path):
    params, _ = prepared
    m = tc.qualify_load(lambda d: _engine(d), data.files_of(root), "smoke", params["tables"], str(tmp_path))
    assert m["equal_to_manifest"]


def test_a_state_that_differs_is_wrong_not_answered(root, prepared, tmp_path, lanes, monkeypatch):
    params, golden = prepared
    store, _ = _load(root, tmp_path)
    monkeypatch.setattr(te.TsSQLite, "sql", lambda self, qid, b: [], raising=False)
    rows = []
    cell = [c for c in tc.cell_list(["sqlite"], "s") if c["workload"] == "lastpoint"][0]
    tc.execute(
        cell,
        _engine(),
        store,
        str(tmp_path / "w1"),
        {"lastpoint": {"form": "sql", "outcome": "answered"}},
        params,
        golden,
        data.files_of(root),
        "smoke",
        "0",
        lambda row, hard: rows.append(row),
    )
    assert rows[0]["outcome"] == "wrong" and rows[0]["answer_ok"] is False
    e = _engine()
    e.open(store, str(tmp_path / "w2"), False)
    assert tc.qualify_query(e, "lastpoint", params, golden, lambda x: "error")["outcome"] == "wrong"
    e.close()
    monkeypatch.undo()
    # a load whose table counts differ from the manifest's
    monkeypatch.setattr(te.TsSQLite, "counts", lambda self: {"cpu": 1})
    rows = []
    cell = [c for c in tc.cell_list(["sqlite"], "s") if c["workload"] == tc.BULK][0]
    tc.execute(
        cell,
        _engine(),
        store,
        str(tmp_path / "w3"),
        {},
        params,
        golden,
        data.files_of(root),
        "smoke",
        "0",
        lambda row, hard: rows.append(row),
    )
    assert rows[0]["outcome"] == "wrong" and "differ from the manifest" in rows[0]["answer_note"]


def test_a_form_that_does_not_parse_is_cannot_express_and_a_second_form_is_a_rewrite(
    root, prepared, tmp_path, monkeypatch
):
    params, golden = prepared
    store, _ = _load(root, tmp_path)
    eng = _engine()
    eng.open(store, str(tmp_path / "q"), False)
    eng.fields = params["cpu_fields"]

    def classify(e):
        return "syntax" if eng.is_syntax_error(e) else "error"

    monkeypatch.setattr(
        te.TsSQLite, "sql_bad", lambda self, qid, b: self.cx.execute("SELEC 1").fetchall(), raising=False
    )
    monkeypatch.setitem(te.TsSQLite.FORMS, "lastpoint", ["sql_bad"])
    f = tc.qualify_query(eng, "lastpoint", params, golden, classify)
    assert f["outcome"] == "cannot express" and "syntax error" in f["error"] and f["tried"][0]["form"] == "sql_bad"
    monkeypatch.setitem(te.TsSQLite.FORMS, "lastpoint", ["sql_bad", "sql"])
    f = tc.qualify_query(eng, "lastpoint", params, golden, classify)
    assert f["outcome"] == "rewrite" and f["form"] == "sql"
    eng.close()


def test_sql_names_are_checked_before_they_reach_a_statement():
    with pytest.raises(ValueError, match="unsafe"):
        te.sql_text(
            "single-groupby-1-1-1",
            {"hosts": ["h'; DROP TABLE cpu; --"], "metrics": ["usage_user"], "start": 0, "end": 60},
            data.CPU_FIELDS,
        )
    with pytest.raises(ValueError, match="unsafe"):
        te.sql_text(
            "single-groupby-1-1-1",
            {"hosts": ["host_1"], "metrics": ["usage_user) FROM x --"], "start": 0, "end": 60},
            data.CPU_FIELDS,
        )


def test_cli_steps_on_a_data_root(root, tmp_path):
    a = argparse.Namespace(
        data_root=root,
        work=str(tmp_path / "w"),
        cpus="",
        mem_gb=1,
        profile="smoke",
        backend="sqlite",
        deep=True,
        durability="bounded",
    )  # cpus empty: no taskset in the tracer
    assert (
        time_series_cli.cmd_check_data(a) == 0
        and time_series_cli.cmd_prepare(a) == 0
        and time_series_cli.cmd_load(a) == 0
        and time_series_cli.cmd_qualify(a) == 0
    )
    w = a.work
    forms = json.load(open(os.path.join(w, "forms_sqlite.json")))
    assert set(forms) == set(tc.QUERIES) and all(f["outcome"] == "answered" for f in forms.values())
    load = json.load(open(os.path.join(w, "load_sqlite.json")))
    assert load["equal_to_manifest"] and "executemany" in load["bulk_path"]
    dur = json.load(open(os.path.join(w, "durability_sqlite.json")))
    assert (
        set(dur) == {"bounded", "strict"}
        and dur["bounded"]["readback"]["synchronous"] == "NORMAL"
        and dur["strict"]["readback"]["synchronous"] == "FULL"
    )
    assert all(
        d["settings_ok"] and d["sync_check"]["status"] in ("ok", "not run") for d in dur.values()
    )  # `not run` where no tracer can run, never a pass
    params = json.load(open(os.path.join(w, "params.json")))
    assert params["generator"]["kind"] == "standin" and params["inputs_sha256"] == core.sha256_file(
        os.path.join(root, "inputs.json")
    )
    out = str(tmp_path / "q.md")
    assert time_series_cli.cmd_print_queries(argparse.Namespace(work=w, out=out)) == 0
    text = open(out).read()
    assert (
        all(f"## {q}" in text for q in SMALL_IDS)
        and "```sql" in text
        and "time_bucket" not in text.replace("`time_bucket`", "")
    )


def test_check_data_stops_on_a_difference(root, tmp_path):
    import shutil

    r = str(tmp_path / "r")
    shutil.copytree(root, r)
    f = os.path.join(r, "load", os.listdir(os.path.join(r, "load"))[0])
    open(f, "ab").write(b"x")
    a = argparse.Namespace(data_root=r, work=str(tmp_path / "w"), profile="smoke", deep=False)
    assert time_series_cli.cmd_check_data(a) == 1 and time_series_cli.cmd_prepare(a) == 1


# ---------------------------------------------------------------- DuckDB: the logic that does not need the package


def test_duckdb_class_flag_without_the_package():
    assert te.TsDuckDB(cpus="0", mem_gb=1, durability="bounded").class_flag() == "stricter"
    assert te.TsSQLite(cpus="0", mem_gb=1, durability="bounded").class_flag() is None


# ---------------------------------------------------------------- stubs are rows, never gaps


def test_stub_cells_are_not_run_rows_and_cratedb_cannot_three(tmp_path, lanes, monkeypatch):
    # every engine of the roster has a class now, so the stub path is checked on a stub made for the test
    monkeypatch.setitem(time_series_cli.ENGINES, "arcadedb_server", te._stub("arcadedb_server", "served"))
    a = type(
        "measured", (), {"backends": "arcadedb_server,sqlite", "only": "", "work": str(tmp_path), "profile": "small"}
    )()
    cs = time_series_cli.study_cells(a)
    mongo = [(c, f) for c, f in cs if c["backend"] == "arcadedb_server"]
    assert len(mongo) == 17 and all(f["outcome"] == "not run" and "stub" in f["error"] for _, f in mongo)
    # CrateDB is a real class now: its three `cannot express` types are written by `qualify` as forms, and a cell with such a form is a static row
    forms = {q: time_series_cli.stub_form(te.TsCrateDB, q) for q in te.TsCrateDB.CANNOT}
    assert set(forms) == {"cpu-max-all-1", "cpu-max-all-8", "high-cpu-all"} and all(
        f["outcome"] == "cannot express" and "design 3.8" in f["error"] for f in forms.values()
    )
    with open(os.path.join(str(tmp_path), "forms_cratedb.json"), "w") as fh:
        json.dump(forms, fh)
    b = type("measured", (), {"backends": "cratedb", "only": "", "work": str(tmp_path), "profile": "small"})()
    crate = {c["workload"]: f for c, f in time_series_cli.study_cells(b)}
    assert {w for w, f in crate.items() if f.get("outcome") == "cannot express"} == set(forms)
    ctx = {"work": str(tmp_path), "run_name": "t"}
    driver.static_rows(ctx, mongo)
    rows = core.read_rows(os.path.join(str(tmp_path), "rows.jsonl"))
    assert len(rows) == 17 and all(r["harness"] == "time_series_lane/1" for r in rows)
    for name, cls in te.STUBS.items():
        assert cls.STUB and name in time_series_cli.BACKENDS
    assert "postgresql" in te.ENGINES and "postgresql" not in te.STUBS


# ---------------------------------------------------------------- the passes are the table lanes' own


def test_no_pass_logic_is_copied():
    names = (
        "def build_schedule",
        "def schedule_check",
        "def parallel_pass",
        "def solo_pass",
        "def run_unit",
        "def verdicts",
        "def aa_control",
        "def welch",
        "def verdict(",
        "def verdict_oltp",
        "def class_verdict",
        "def anchor_drift",
        "def filler_gap_gate",
    )
    for f in os.listdir(TS):
        if f.endswith(".py"):
            src = open(os.path.join(TS, f), encoding="utf-8").read()
            assert not any(n in src for n in names), f
    assert time_series_cli.driver is driver and time_series_cli.analyze is analyze and time_series_cli.core is core


def _fake_rows(cells, anchors=6):
    rows = []
    t = 0.0
    for c in cells:
        key = "ingest_s" if c["lane"] == tc.LANE_INGEST else "median_ms"
        for mode, n in (("solo", 5), ("anchor", anchors), ("parallel", 5)):
            for i in range(n):
                t += 1
                rows.append(
                    dict(
                        c,
                        mode=mode,
                        role="data",
                        valid=True,
                        outcome="answered",
                        metrics={key: 10.0 + 0.01 * i},
                        t0=t,
                        t1=t + 0.5,
                        wall_s=1.0,
                        engine_version="v",
                        exec_t0=t,
                        exec_t1=t + 0.5,
                    )
                )
    return rows


def test_schedule_and_verdicts_over_time_series_cells(lanes):
    cells = tc.cell_list(["sqlite", "duckdb"], "s")
    stats = [
        {
            "id": core.cell_id(c),
            "rss": 1.0 + i % 7,
            "io_rate": float(i % 5),
            "cores": float(i % 3),
            "heat": float(i % 4),
            "wall": 1.0 + i % 5,
        }
        for i, c in enumerate(cells)
    ]
    sched = core.build_schedule(stats)
    assert core.schedule_check(sched) == []
    rounds = {
        c: set(range(n)) for c, n in sched["needed"].items()
    }  # the runs each cell needs from the shared queue (#378)
    assert len(rounds) == len(cells) + 1 and all(
        len(r) == 5 for r in rounds.values()
    )  # n=5 per side for every cell, loads included
    assert not any(core.is_oltp(core.cell_id(c)) for c in cells) and all(
        core.runs_per_side(core.cell_id(c)) == core.N_RUNS for c in cells
    )
    fake = _fake_rows(cells)
    v = analyze.verdicts(
        fake + [dict(r, aa_copy=True) for r in fake if core.cell_id(r) == sched["aa"]["cell"]], sched["classes"]
    )  # the A/A copy is the control cell run again
    assert (
        v["aa"] is not None
        and v["aa"]["verdict"] in ("PASS", "FAIL", "UNDECIDED", "NOT-DECIDABLE")
        and v["aa"]["copy"].endswith(core.AA_SUFFIX)
    )
    assert len(v["cells"]) == len(cells) and all(c["n_valid"] >= 1 and "index_mean" in c for c in v["cells"].values())
    assert "time_series_load" in analyze.table(v)


def test_table_lanes_are_unchanged_without_setup():
    assert (
        core.LANES == ["table_olap", "table_oltp"]
        and core.is_oltp("x/table_oltp/s/point_read@-")
        and not core.is_oltp("x/time_series_load/s/bulk-load@-")
    )


# ---------------------------------------------------------------- the class `bounded` and the `strict` check cell (design 3.0 and 6.6, #354)


def test_bounded_is_the_default_class_and_only_the_two_classes_are_registered():
    assert (
        te.TsSQLite().durability == "bounded"
        and te.TsDuckDB().durability == "bounded"
        and te.TsQuestDB().durability == "bounded"
    )
    assert te.TsSQLite(durability="strict").durability == "strict"
    for bad in ("loose", "none", ""):
        with pytest.raises(ValueError, match="bounded"):
            te.TsSQLite(durability=bad)
    with pytest.raises(SystemExit, match="bounded"):
        time_series_cli.make_engine("sqlite", argparse.Namespace(cpus="0", mem_gb=1), "loose")
    assert time_series_cli.make_engine("sqlite", argparse.Namespace(cpus="0", mem_gb=1)).durability == "bounded"


@pytest.mark.parametrize("cls,sync", (("bounded", "NORMAL"), ("strict", "FULL")))
def test_sqlite_sets_the_class_explicitly_in_a_store_and_a_fresh_database(root, prepared, tmp_path, cls, sync):
    store, _ = _load(root, tmp_path)
    for fresh in (False, True):
        e = _engine(cls)
        e.fresh = fresh
        e.open(None if fresh else store, str(tmp_path / f"o{fresh}"), True)
        try:
            assert (
                e.settings()["synchronous"] == sync
                and e.settings()["journal_mode"] == "WAL"
                and e.settings_ok() == (True, {})
            )
            assert e.durability_readback()["synchronous"] == sync
        finally:
            e.close()
    e = _engine("bounded")
    e.open(store, str(tmp_path / "x"), True)
    e.cx.execute("PRAGMA synchronous=FULL")  # a setting that did not take is not the class
    ok, bad = e.settings_ok()
    e.close()
    assert not ok and bad["synchronous"] == ("FULL", "NORMAL")


def test_the_cell_list_has_the_bounded_ingest_and_one_strict_check_cell_per_engine_with_a_bounded_setting():
    cells = tc.cell_list(["sqlite", "duckdb", "questdb", "timescaledb", "redis"], "devops_small")
    checks = {c["backend"] for c in cells if c["durability_class"] == "strict"}
    assert checks == {
        "sqlite",
        "questdb",
        "timescaledb",
        "redis",
    }  # DuckDB syncs at every commit: its one cell is flagged `stricter`
    assert {c["durability_class"] for c in cells if c["backend"] == "duckdb" and c["workload"] == tc.BULK} == {
        "bounded"
    }
    assert all(
        c["workload"] == tc.BULK and c["lane"] == tc.LANE_INGEST for c in cells if c["durability_class"] == "strict"
    )
    assert not [
        c for c in tc.cell_list(["sqlite"], "devops_large") if c["durability_class"] == "strict"
    ]  # the small size only
    assert bc.flag_of("duckdb") == "stricter" and all(
        bc.flag_of(data.ENGINE_DESIGN_ROW[b]) is None for b in ("sqlite", "questdb", "timescaledb", "redis", "cratedb")
    )


def test_every_backend_has_its_row_in_design_6_6():
    assert set(data.ENGINE_DESIGN_ROW) == set(te.ENGINES) | set(te.STUBS)
    for name, key in data.ENGINE_DESIGN_ROW.items():
        cls = {**te.ENGINES, **te.STUBS}[name]
        assert cls.DESIGN_ROW == key and key in bc.ROWS
    for name in ("questdb", "cratedb", "timescaledb", "postgresql"):  # the settings of the brief, as 6.6 words them
        assert {
            "questdb": "cairo.commit.mode=nosync",
            "cratedb": "translog.sync_interval='1s'",
            "timescaledb": "synchronous_commit=off",
            "postgresql": "synchronous_commit=off",
        }[name] in bc.ROWS[data.ENGINE_DESIGN_ROW[name]]["bounded"]


def test_a_cell_runs_only_in_an_engine_opened_in_its_class(root, prepared, tmp_path, lanes):
    params, golden = prepared
    store, _ = _load(root, tmp_path)
    cell = [c for c in tc.cell_list(["sqlite"], "devops_smoke") if c["durability_class"] == "bounded"][0]
    with pytest.raises(ValueError, match="opened in 'strict'"):
        tc.execute(
            cell,
            _engine("strict"),
            store,
            str(tmp_path / "r"),
            {},
            params,
            golden,
            data.files_of(root),
            "smoke",
            "0",
            lambda row, hard: None,
        )


def test_the_check_cell_is_solo_only_with_three_repetitions(root, tmp_path, lanes, monkeypatch):
    seen = []
    monkeypatch.setattr(time_series_cli.driver, "static_rows", lambda ctx, cells: None)
    monkeypatch.setattr(
        time_series_cli.driver,
        "solo_pass",
        lambda ctx, cells, reps=None, **k: seen.append((reps, sorted({c["durability_class"] for c, ok in cells}))),
    )
    a = argparse.Namespace(
        work=str(tmp_path),
        backends="sqlite",
        only="",
        profile="smoke",
        reps=5,
        data_root=root,
        nice=None,
        solo_cpus="0",
        workers=None,
        budget_gb=None,
        margin_mb=None,
        run_name="t",
        allow_foreign=True,
        gate_wait_s=1,
        mem_gb=1,
    )
    monkeypatch.setattr(
        time_series_cli,
        "study_cells",
        lambda a: [(c, {"form": "sql", "outcome": "answered"}) for c in tc.cell_list(["sqlite"], "devops_smoke")],
    )
    time_series_cli.cmd_solo(a)
    assert seen == [(5, ["-", "bounded"]), (3, ["strict"])]
    got, rows = (
        {},
        [
            dict(c, mode="solo", role="data", valid=True, outcome="answered", metrics={"median_ms": 1.0})
            for c in tc.cell_list(["sqlite"], "devops_smoke")
        ],
    )
    os.makedirs(tmp_path / "w")
    with open(tmp_path / "w" / "rows.jsonl", "w") as fh:
        fh.write("".join(json.dumps(r) + "\n" for r in rows))
    monkeypatch.setattr(
        time_series_cli.analyze,
        "solo_stats",
        lambda rs: got.setdefault("plan", {r["durability_class"] for r in rs}) and [],
    )
    monkeypatch.setattr(time_series_cli.core, "build_schedule", lambda st: {"needed": {}, "cells": {}})
    monkeypatch.setattr(time_series_cli.core, "schedule_check", lambda sched: [])
    time_series_cli.cmd_plan(argparse.Namespace(work=str(tmp_path / "w"), allow_problems=True))
    assert "strict" not in got["plan"] and "bounded" in got["plan"]
    monkeypatch.setattr(
        time_series_cli.analyze,
        "verdicts",
        lambda rs, classes: (
            got.setdefault("verdicts", {r["durability_class"] for r in rs})
            and {"cells": {}, "aa": None, "engine_versions": {}}
        ),
    )
    monkeypatch.setattr(time_series_cli.analyze, "table", lambda v: "")
    time_series_cli.cmd_analyze(argparse.Namespace(work=str(tmp_path / "w")))
    assert "strict" not in got["verdicts"]


def test_the_durability_step_counts_syncs_at_both_classes(root, tmp_path):
    import shutil as sh

    if sh.which("strace") is None:
        pytest.skip("no strace on this host")
    a = argparse.Namespace(
        data_root=root, work=str(tmp_path / "w"), cpus="", mem_gb=1, profile="smoke", backend="sqlite"
    )  # no taskset in a test
    rec, ok = time_series_cli.durability_record(a, commits=60)
    if rec["bounded"]["sync_count"].get("status") == "not run":
        pytest.skip("the tracer cannot run here: " + rec["bounded"]["sync_count"]["reason"])
    assert ok and rec["bounded"]["sync_check"]["status"] == rec["strict"]["sync_check"]["status"] == "ok"
    assert (
        rec["bounded"]["sync_check"]["calls_per_commit"]
        < 0.25
        <= 1.0
        <= rec["strict"]["sync_check"]["calls_per_commit"]
    )


def test_the_registration_has_the_generated_durability_table_and_no_strict_only_note():
    keys = sorted(
        [
            "sqlite",
            "duckdb",
            "postgresql",
            "timescaledb",
            "questdb",
            "cratedb",
            "arangodb",
            "arcadedb",
            "mongodb",
            "redis",
            "surrealdb_embedded",
            "surrealdb_served",
        ],
        key=lambda k: bc.ROWS[k]["label"],
    )
    assert bc.generated_block(keys) in PREREG
    assert "until the kit follows" not in PREREG and "still name the `strict`" not in PREREG
    assert (
        "`bulk-load@strict`" in PREREG
        and "fsync_count_check: not run" not in PREREG
        and "does not have it" not in PREREG
    )
    assert "configured `strict` and the setting read back" not in PREREG


# ---------------------------------------------------------------- the registration and the code agree


def test_prereg_states_the_profile_and_constants():
    p = data.PROFILES["small"]
    assert p == {"scale": 100, "interval": "10s", "K": 5, "batch_points": 10_000}
    assert (
        "batches of 10,000 points" in PREREG
        and "5 bindings" in PREREG
        and "seed 123" in PREREG
        and "--scale=100" in PREREG
        and "--log-interval=10s" in PREREG
    )
    assert "relative 1e-8" in PREREG and data.REL_TOL == 1e-8 and data.SEED == core.SEED == 20261203
    assert "cap of 3600 s" in PREREG and tc.INGEST_CAP_S == 3600
    for needle in (
        "`W=3`",
        "cap 300 s",
        "`K_BOUND` 3.2",
        "bound floor 0.03",
        "NOT-DECIDABLE limit 0.10",
        "`AA_BAND` 0.03",
        "10000 bootstrap",
        "filler gap gate of 15 ms",
        "n=5 per side",
    ):
        assert needle in PREREG, needle
    assert (
        core.W_TIMED,
        core.CAP_S,
        core.K_BOUND,
        core.BOUND_MIN,
        core.BOUND_MAX,
        core.AA_BAND,
        core.BOOT,
        core.FILLER_GAP_MAX_S,
    ) == (
        3,
        300,
        3.2,
        0.03,
        0.10,
        0.03,
        10000,
        0.015,
    )
    assert core.N_RUNS == 5


def test_prereg_names_every_cell_class_and_says_what_is_a_stand_in():
    for q in SMALL_IDS + ["bulk-load"]:
        assert f"`{q}`" in PREREG, q
    for needle in (
        "STAND-IN",
        "It is not the TSBS generator",
        "`kind: standin`",
        "`strict`",
        "`bounded`",
        "`stricter`",
        "`class unreachable`",
        "`durability_readback`",
        "`ingest_path`",
        "`bulk-load@strict`",
        "`generator_kind`",
        "`--tsbs-commit`",
        "gob files",
        "SQLite and DuckDB",
    ):
        assert needle in PREREG, needle


def test_prereg_has_no_results_and_neutral_wording():
    # the generated durability table holds the loss windows of design 6.6 (settings such as 100 ms), which are not results
    own = re.sub(re.escape(bc.BLOCK_BEGIN) + ".*?" + re.escape(bc.BLOCK_END), "", PREREG, flags=re.S)
    assert own != PREREG
    assert not re.search(
        r"\d+(\.\d+)? ?(ms|percent faster|x faster)\b", own.replace("15 ms", "").replace("10 percent of", "")
    )
    assert "—" not in PREREG and "pip install" not in PREREG
    assert "ArcadeDB's gaps" not in PREREG and "fastest" not in PREREG.lower() and "best engine" not in PREREG.lower()


def test_every_engine_of_the_registration_exists():
    for name in ("sqlite", "duckdb"):
        assert name in te.ENGINES and not getattr(te.ENGINES[name], "STUB", False)
    for name in (
        "PostgreSQL",
        "ArangoDB",
        "ArcadeDB",
        "CrateDB",
        "MongoDB",
        "QuestDB",
        "Redis",
        "SurrealDB",
        "TimescaleDB",
    ):
        assert name in PREREG and any(n.startswith(name.lower()) for n in [*te.STUBS, *te.ENGINES]), name


def test_postgresql_class_follows_the_class_and_is_served():
    b, s = te.TsPostgres(durability="bounded"), te.TsPostgres(durability="strict")
    assert (
        b.klass == "served"
        and b.DESIGN_ROW == "postgresql"
        and b.class_flag() is None
        and b.IMAGE.startswith("postgres@sha256:")
    )
    assert b._flags() == ("-c", "synchronous_commit=off") and s._flags() == ("-c", "synchronous_commit=on")
    assert (
        b.TYPES["f"] == "DOUBLE PRECISION"
        and "DOUBLE PRECISION" in b.ddl(types.SimpleNamespace(m={"cpu": (["hostname"], [("usage_user", "f")])}))[0]
    )
    assert "COPY" in b.BULK_PATH
    with pytest.raises(ValueError):
        te.TsPostgres(durability="relaxed")


def test_timescaledb_class_is_postgresql_on_hypertables():
    b, s = te.TsTimescale(durability="bounded"), te.TsTimescale(durability="strict")
    assert (
        b.klass == "served"
        and b.DESIGN_ROW == "timescaledb"
        and b.class_flag() is None
        and b.IMAGE.startswith("timescale/timescaledb@sha256:")
    )
    assert (
        b._flags() == ("-c", "synchronous_commit=off")
        and s._flags() == ("-c", "synchronous_commit=on")
        and "timescaledb" not in te.STUBS
        and "timescaledb" in te.ENGINES
    )
    ddl = b.ddl(
        types.SimpleNamespace(m={"cpu": (["hostname"], [("usage_user", "f")]), "mem": (["hostname"], [("used", "i")])})
    )
    assert ddl[0] == "CREATE EXTENSION IF NOT EXISTS timescaledb" and len(ddl) == 5
    assert (
        ddl[2] == "SELECT create_hypertable('cpu', by_range('time', 43200), create_default_indexes => false)"
        and ddl[1].startswith("CREATE TABLE cpu")
        and ddl[3].startswith("CREATE TABLE mem")
    )
    assert b.index_plan()[0].startswith("every measurement is a hypertable")
    with pytest.raises(ValueError):
        te.TsTimescale(durability="relaxed")


def test_timescaledb_image_is_the_pin_of_comparators():
    comp = open(os.path.join(HERE, "COMPARATORS.md")).read()
    assert te.TIMESCALE_IMAGE.split("@")[-1][:19] in comp


def test_questdb_class_uses_its_own_sql_and_commit_mode_as_the_class():
    b, s = te.TsQuestDB(durability="bounded"), te.TsQuestDB(durability="strict")
    assert (
        b.klass == "served"
        and b.DESIGN_ROW == "questdb"
        and b.class_flag() is None
        and b.IMAGE.startswith("questdb/questdb@sha256:")
        and "questdb" not in te.STUBS
        and "questdb" in te.ENGINES
    )
    assert b.expected_settings() == {"cairo.commit.mode": "nosync"} and s.expected_settings() == {
        "cairo.commit.mode": "sync"
    }
    ddl = b.ddl(types.SimpleNamespace(m={"cpu": (["hostname", "region"], [("usage_user", "f"), ("n", "i")])}))
    assert ddl == [
        "CREATE TABLE cpu (hostname SYMBOL INDEX, region SYMBOL, time_s LONG, usage_user DOUBLE, n LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL"
    ]
    bind = {"hosts": ["host_1"], "metrics": ["usage_user"], "start": 1767225600, "end": 1767229200}
    assert "SAMPLE BY 60s ALIGN TO CALENDAR" in b.sql_text("single-groupby-1-1-1", bind, ["usage_user"])
    assert "LATEST ON ts PARTITION BY hostname" in b.sql_text("lastpoint", {}, ["usage_user"])
    assert b.sql_text("groupby-orderby-limit", {"metrics": ["usage_user"], "end": 1767229200}, []).endswith(
        "ORDER BY ts DESC LIMIT 5"
    )
    sch = types.SimpleNamespace(m={"cpu": (["hostname"], [("usage_user", "f"), ("n", "i")])})
    assert (
        b._lines(sch, "cpu", [("h 1", 100, 2.0, 3)])
        == "cpu,hostname=h\\ 1 time_s=100i,usage_user=2.0,n=3i 100000000000\n"
    )
    with pytest.raises(ValueError):
        te.TsQuestDB(durability="relaxed")


def test_questdb_image_is_the_pin_of_comparators():
    comp = open(os.path.join(HERE, "COMPARATORS.md")).read()
    assert te.QUESTDB_IMAGE.split("@")[-1][:19] in comp


def test_adopt_takes_the_data_kit_output_and_refuses_a_wrong_commit_command_or_file(tmp_path):
    kit = tmp_path / "kit"
    root = tmp_path / "root"
    data.write_gz_lines(
        str(kit / "load" / "devops_s8.lp.gz"),
        data.standin_lines(8, 123, data.START, "2026-01-01T01:00:00Z", "3600s", "devops"),
    )
    gz = str(kit / "load" / "devops_s8.lp.gz")
    cmd = (
        " ".join(data.tsbs_command("tsbs_generate_data", 8, 123, data.START, "2026-01-01T01:00:00Z", "3600s", "devops"))
        + " | gzip -n -6"
    )
    rec = {
        "build": {"tsbs_commit": "c" * 40},
        "data": {"command": cmd, "file": "devops_s8.lp.gz", "gz_sha256": data.sha256_file(gz)},
    }
    rp = tmp_path / "tsbs_result.json"
    json.dump(rec, open(rp, "w"))
    args = (str(root), 8, str(kit), str(rp), "c" * 40, 123, data.START, "2026-01-01T01:00:00Z", "3600s")
    man = data.adopt(*args)
    g = man["generator"]
    assert (
        g["kind"] == "tsbs"
        and g["commit"] == "c" * 40
        and g["command"] == cmd
        and os.path.islink(root / "load" / "devops_s8.lp.gz")
        and man["tables"]
    )
    for bad in (
        (str(root), 8, str(kit), str(rp), "d" * 40),
        (str(root), 8, str(kit), str(rp), None),
        (str(root), 8, str(kit), str(rp), "c" * 40, 124),
    ):
        with pytest.raises(SystemExit):
            data.adopt(*bad, *args[len(bad) :])
    rec["data"]["gz_sha256"] = "0" * 64
    json.dump(rec, open(rp, "w"))
    with pytest.raises(SystemExit):
        data.adopt(*args)


def test_cratedb_class_runs_the_common_sql_with_the_translog_as_the_class():
    b, s = te.TsCrateDB(durability="bounded"), te.TsCrateDB(durability="strict")
    assert b.klass == "served" and b.DESIGN_ROW == "cratedb" and not getattr(b, "STUB", False)
    assert "cratedb" not in te.STUBS and "cratedb" in te.ENGINES and b.IMAGE.startswith("crate@sha256:")
    assert (
        b.expected_settings()["translog.durability"] == "ASYNC"
        and b.expected_settings()["translog.sync_interval_ms"] == 1000
        and s.expected_settings()["translog.durability"] == "REQUEST"
    )
    sch = types.SimpleNamespace(m={"cpu": (["hostname", "region"], [("usage_user", "f"), ("n", "i")])})
    ddl = b.ddl(sch)
    assert len(ddl) == 1 and ddl[0].startswith(
        'CREATE TABLE cpu (hostname TEXT, region TEXT, "time" BIGINT, usage_user DOUBLE PRECISION, n BIGINT) CLUSTERED INTO 6 SHARDS WITH (number_of_replicas = 0'
    )
    assert (
        "'ASYNC'" in ddl[0]
        and "'1000ms'" in ddl[0]
        and "'REQUEST'" in s.ddl(sch)[0]
        and "sync_interval" not in s.ddl(sch)[0]
    )
    assert set(te.CRATE_CANNOT) == set(b.CANNOT) == {"cpu-max-all-1", "cpu-max-all-8", "high-cpu-all"}
    with pytest.raises(ValueError):
        te.TsCrateDB(durability="relaxed")


def test_cratedb_image_is_the_pin_of_comparators():
    comp = open(os.path.join(HERE, "COMPARATORS.md")).read()
    assert te.TsCrateDB.IMAGE.split("@")[-1][:19] in comp


def test_surrealdb_classes_run_surrealql_with_their_own_class_settings():
    e, sv = te.TsSurrealEmbedded(durability="bounded"), te.TsSurrealServer(durability="strict")
    assert (
        e.klass == "in-process"
        and e.OWN_JOB
        and sv.klass == "served"
        and e.DESIGN_ROW == "surrealdb_embedded"
        and sv.DESIGN_ROW == "surrealdb_served"
    )
    assert not {"surrealdb_embedded", "surrealdb_server"} & set(te.STUBS) and {
        "surrealdb_embedded",
        "surrealdb_server",
    } <= set(te.ENGINES)
    assert e.expected_settings() == {"sync": "1s"} and te.TsSurrealEmbedded(
        durability="strict"
    ).expected_settings() == {"sync": "every"}
    assert (
        te.TsSurrealServer(durability="bounded").SYNC_OPTION["bounded"] == "1s"
        and sv.SYNC_OPTION["strict"] == "every"
        and sv.IMAGE.startswith("surrealdb/surrealdb@sha256:")
    )
    sch = types.SimpleNamespace(m={"cpu": (["hostname"], [("usage_user", "f")])})
    assert e.ddl(sch) == ["DEFINE TABLE cpu SCHEMALESS"] and "ON cpu FIELDS hostname, time" in e.index_ddl(sch)[0]
    assert e.INDEX_BEFORE_LOAD and not sv.INDEX_BEFORE_LOAD
    with pytest.raises(ValueError):
        te.TsSurrealServer(durability="relaxed")


def test_surrealql_text_of_the_query_kinds_and_lastpoint_is_a_named_rewrite():
    b = {"hosts": ["host_1"], "metrics": ["usage_user"], "start": 0, "end": 3600}
    text, cols = te.surql_text("single-groupby-1-1-1", b, ["usage_user"])
    assert (
        text
        == "SELECT math::floor(time / 60) * 60 AS bucket, math::max(usage_user) AS a0 FROM cpu WHERE hostname IN ['host_1'] AND time >= 0 AND time < 3600 GROUP BY bucket ORDER BY bucket"
    )
    assert cols == ["bucket", "a0"]
    text, _ = te.surql_text("groupby-orderby-limit", {"metrics": ["usage_user"], "end": 3600}, ["usage_user"])
    assert text.startswith("SELECT * FROM (SELECT ") and text.endswith("ORDER BY bucket DESC LIMIT 5")
    with pytest.raises(NotImplementedError):
        te.surql_text("lastpoint", {}, ["usage_user"])
    assert (
        te.TsSurrealEmbedded.FORMS["lastpoint"] == ["sql", "lastpoint_per_host"]
        and te.TsSurrealServer.FORMS == te.TsSurrealEmbedded.FORMS
    )


def test_surrealdb_server_image_is_the_pin_of_comparators():
    comp = open(os.path.join(HERE, "COMPARATORS.md")).read()
    assert te.TsSurrealServer.IMAGE.split("@")[-1][:19] in comp


def test_arangodb_class_runs_aql_with_waitforsync_as_the_class():
    b, s = te.TsArangoDB(durability="bounded"), te.TsArangoDB(durability="strict")
    assert (
        b.klass == "served" and b.DESIGN_ROW == "arangodb" and b.class_flag() is None and not getattr(b, "STUB", False)
    )
    assert "arangodb" not in te.STUBS and "arangodb" in te.ENGINES and b.IMAGE.startswith("arangodb@sha256:")
    assert b.expected_settings() == {"waitForSync": False, "rocksdb.sync-interval": 100} and s.expected_settings() == {
        "waitForSync": True,
        "rocksdb.sync-interval": 100,
    }
    assert b._sync() is False and s._sync() is True and te.TsArangoDB.FORMS == {} and not te.TsArangoDB.CANNOT
    with pytest.raises(ValueError):
        te.TsArangoDB(durability="relaxed")


def test_aql_text_of_the_query_kinds_is_one_statement_each():
    b = {"hosts": ["host_1"], "metrics": ["usage_user"], "start": 0, "end": 3600}
    text, bind = te.aql_text("single-groupby-1-1-1", b, ["usage_user"])
    assert text == (
        "FOR d IN cpu FILTER d.hostname IN @hosts AND d.`time` >= @start AND d.`time` < @end COLLECT bucket = d.`time` - (d.`time` % 60) "
        "AGGREGATE a0 = MAX(d.`usage_user`) SORT bucket RETURN [bucket, a0]"
    )
    assert bind == {"hosts": ["host_1"], "start": 0, "end": 3600}
    text, bind = te.aql_text("double-groupby-1", {"metrics": ["usage_user"], "start": 0, "end": 3600}, ["usage_user"])
    assert (
        "hosts" not in bind
        and "AVERAGE(d.`usage_user`)" in text
        and "COLLECT bucket = d.`time` - (d.`time` % 3600), host = d.hostname" in text
    )
    text, bind = te.aql_text(
        "high-cpu-1",
        {"hosts": ["host_1"], "metrics": ["usage_user"], "start": 0, "end": 3600},
        ["usage_user", "usage_idle"],
    )
    assert "d.`usage_user` > 90.0" in text and text.endswith(
        "RETURN [d.`hostname`, d.`time`, d.`usage_user`, d.`usage_idle`]"
    )
    text, bind = te.aql_text("lastpoint", {}, ["usage_user"])
    assert "RETURN FIRST(FOR x IN cpu FILTER x.hostname == h SORT x.`time` DESC LIMIT 1 RETURN [" in text and bind == {}
    text, bind = te.aql_text("groupby-orderby-limit", {"metrics": ["usage_user"], "end": 3600}, ["usage_user"])
    assert text.endswith("SORT bucket DESC LIMIT 5 RETURN [bucket, a0]") and bind == {"end": 3600}
    with pytest.raises(ValueError):
        te.aql_text(
            "single-groupby-1-1-1", {"hosts": ["x'; DROP"], "metrics": ["usage_user"], "start": 0, "end": 1}, []
        )


class _FakeCol:
    def __init__(self, sync):
        self.sync, self.docs, self.indexes = sync, [], []

    def import_bulk(self, docs, halt_on_error, details, sync):
        assert sync == self.sync
        self.docs += docs
        return {"created": len(docs), "errors": 0}

    def add_persistent_index(self, fields, name):
        self.indexes.append((tuple(fields), name))

    def properties(self):
        return {"sync": self.sync}


class _FakeDb:
    def __init__(self):
        self.cols = {}

    def collections(self):
        return [{"name": n, "system": False} for n in self.cols]

    def delete_collection(self, n):
        del self.cols[n]

    def create_collection(self, n, sync):
        self.cols[n] = _FakeCol(sync)

    def collection(self, n):
        return self.cols[n]


def test_arangodb_class_bulk_load_indexes_and_class_read_back_with_a_fake(monkeypatch):
    e = te.TsArangoDB(durability="strict")
    e.db = _FakeDb()
    e.db.create_collection(e.PROBE, sync=True)
    sch = types.SimpleNamespace(
        m={"cpu": (["hostname"], [("usage_user", "f")])}, columns=lambda m: ["hostname", "time", "usage_user"]
    )
    e.create_schema(sch, with_indexes=False)
    assert list(e.db.cols) == ["cpu"] and e.db.cols["cpu"].sync is True
    monkeypatch.setattr(e, "_options", lambda: {"rocksdb.sync-interval": 100})
    assert e.settings() == {"waitForSync": True, "rocksdb.sync-interval": 100} and e.settings_ok() == (True, {})
    info = e.ingest_bulk(sch, [{"cpu": [("host_0", 0, 1.5), ("host_0", 10, 2.5)]}], None)
    assert e.db.cols["cpu"].docs[0] == {"hostname": "host_0", "time": 0, "usage_user": 1.5}
    assert [i[0] for i in e.db.cols["cpu"].indexes] == [
        ("hostname", "time"),
        ("time",),
    ] and "persistent indexes" in info["path"]
    e.db.cols["cpu"].sync = False
    assert e.settings_ok()[0] is False


def test_arangodb_class_refuses_a_partial_import():
    import arango_common as ac

    with pytest.raises(RuntimeError):
        ac.imported({"created": 1, "errors": 1}, 2)


def test_arangodb_image_is_the_pin_of_comparators():
    comp = open(os.path.join(HERE, "COMPARATORS.md")).read()
    assert te.TsArangoDB.IMAGE.split("@")[-1][:19] in comp


# ---------------------------------------------------------------- MongoDB and Redis TimeSeries classes (the engines run in CI, `adapter_ci.py`; here the text they send)


def test_mongodb_and_redis_are_real_classes_with_their_design_rows():
    for name, klass in (("mongodb", "TsMongoDB"), ("redis", "TsRedis")):
        assert name in te.ENGINES and name not in te.STUBS and te.ENGINES[name].__name__ == klass
        assert te.ENGINES[name].klass == "served" and te.ENGINES[name].DESIGN_ROW == data.ENGINE_DESIGN_ROW[name]
    assert te.ENGINES["redis"].FORMS["lastpoint"] == ["sql", "mget_pivot"] and te.ENGINES["redis"].FORMS[
        "high-cpu-1"
    ] == ["sql", "mrange_then_fetch"]
    assert (
        te.ENGINES["redis"].CLASS_SETTINGS["strict"]["appendfsync"] == "always"
        and te.ENGINES["mongodb"].CLASS_SETTINGS["strict"]["write_concern_j"] is True
    )


def test_mongodb_pipelines_use_the_bucket_arithmetic_and_the_window_of_the_binding():
    import time_series_engine_mongodb as tm

    b = {"hosts": ["host_1", "host_2"], "metrics": ["usage_user", "usage_system"], "start": 0, "end": 3600}
    pipe = tm.pipeline("single-groupby-5-8-1", b, ["usage_user"])
    assert pipe[0]["$match"]["tags.hostname"] == {"$in": ["host_1", "host_2"]} and set(pipe[0]["$match"]["ts"]) == {
        "$gte",
        "$lt",
    }
    assert pipe[1]["$group"]["a1"] == {"$max": "$usage_system"} and pipe[2] == {"$sort": {"_id": 1}}
    rows = tm.rows_of("single-groupby-5-8-1", b, [], [{"_id": 120000, "a0": 3, "a1": 4}])
    assert rows == [(120, 3, 4)]
    last = tm.pipeline("lastpoint", {}, ["usage_user", "usage_system"])
    assert last[0]["$group"]["p"]["$top"]["output"] == ["$ts", "$usage_user", "$usage_system"]
    top = tm.pipeline("groupby-orderby-limit", {"metrics": ["usage_user"], "end": 7200}, [])
    assert top[2] == {"$sort": {"_id": -1}} and top[3] == {"$limit": 5}


def test_redis_series_keys_round_trip_and_filters_name_every_value():
    import time_series_engine_redis as tr

    k = tr.key_of("diskio", ["host_3", "123456"], "reads")
    assert k == "diskio:host_3|123456:reads" and tr.split_key(k.encode()) == ("diskio", ["host_3", "123456"], "reads")
    assert tr._eq("field", ["a"]) == "field=a" and tr._eq("hostname", ["h1", "h2"]) == "hostname=(h1,h2)"


def test_arcadedb_classes_replace_the_two_stubs_and_write_native_timeseries_sql():
    for name, klass in (("arcadedb_embedded", "in-process"), ("arcadedb_server", "served")):
        assert (
            name in te.ENGINES
            and name not in te.STUBS
            and te.ENGINES[name].klass == klass
            and te.ENGINES[name].DESIGN_ROW == "arcadedb"
        )
    b, s = te.TsArcadeEmbedded(durability="bounded"), te.TsArcadeServer(durability="strict")
    assert b.expected_settings() == {"txWalFlush": 0} and s.expected_settings() == {"txWalFlush": 1}
    assert (
        te.TsArcadeEmbedded.JAVA == "21"
        and any(d.startswith("arcadedb-jvm==") for d in te.TsArcadeEmbedded.EXTRA_DEPS)
        and te.TsArcadeEmbedded.OWN_JOB
    )
    sch = types.SimpleNamespace(
        m={"cpu": (["hostname", "region"], [("usage_user", "f"), ("n", "i")]), "kernel": ([], [("boot_time", "i")])}
    )
    assert b.ddl(sch) == [
        "CREATE TIMESERIES TYPE cpu TIMESTAMP ts TAGS (hostname STRING, region STRING) FIELDS (usage_user DOUBLE, n LONG)",
        "CREATE TIMESERIES TYPE kernel TIMESTAMP ts FIELDS (boot_time LONG)",
    ]
    fields = ["usage_user", "usage_system"]
    bind = {"metrics": ["usage_user"], "hosts": ["host_1", "host_2"], "start": 100, "end": 200}
    stmt, tcols = b.arcade_sql("single-groupby-1-8-1", bind, fields)
    assert stmt == (
        "SELECT ts.timeBucket('60s', ts) AS c0, max(usage_user) AS c1 FROM cpu WHERE hostname IN ['host_1', 'host_2'] AND ts >= 100000 AND ts < 200000 GROUP BY c0 ORDER BY c0"
    )
    assert tcols == (0,)
    last, _ = b.arcade_sql("lastpoint", {}, fields)
    assert "ts.last(usage_user, ts)" in last and "JOIN" not in last
    assert not any(q in te.TsArcadeEmbedded.CANNOT for q in data.QUERY_IDS) and not te.TsArcadeEmbedded.FORMS
    for q in data.QUERY_IDS:
        b.arcade_sql(
            q,
            {"metrics": ["usage_user"] * (5 if "5" in q else 1), "hosts": ["host_1"], "start": 0, "end": 3600},
            fields,
        )


def test_arcadedb_timestamps_and_mutable_samples_are_read_from_either_arm():
    import datetime

    assert (
        te._arcade_epoch(datetime.datetime(1970, 1, 1, 0, 1)) == 60
        and te._arcade_epoch("1970-01-01T00:01:00Z") == 60
        and te._arcade_epoch(60000) == 60
    )
    assert (
        te._arcade_mutable("{'mutableSamples': 3} and \"mutableSamples\": 4") == 7
        and te._arcade_mutable("no shards") == -1
    )


def test_arcadedb_server_image_is_the_pin_of_the_key_value_lane():
    kv = open(os.path.join(HERE, "key_value_lane", "key_value_engines.py")).read()
    assert te.TsArcadeServer.IMAGE.split("@")[-1] in kv
    line = te.TsArcadeServer.line("cpu", ["hostname", "region"], [("u", "f"), ("n", "i")], ("h1", "r1", 1700, 1.5, 7))
    assert line == "cpu,hostname=h1,region=r1 u=1.5,n=7i 1700"
