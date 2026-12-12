"""mixed_pass: one plan and one shared queue over the cells of several lanes (humemai/mmdbbench#588). Fake children on a virtual clock; nothing timed."""

import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(HERE, "table_lanes")
for _d in (HERE, TL, os.path.join(HERE, "lifecycle_lane")):
    if _d not in sys.path:
        sys.path.insert(0, _d)

import mixed_pass as mp  # noqa: E402
import shared_queue as sq  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402
from test_shared_queue import Clock, FakeProc  # noqa: E402
from test_table_lanes import _FakeClock, _fake_children  # noqa: E402


def make_lane(tmp_path, name, backend, prefix, n_cells, rss, setup=None):
    def mk(q):
        return {
            "backend": backend,
            "lane": "table_olap",
            "scale": "tpch_small",
            "workload": q,
            "query": q,
            "durability_class": "-",
        }

    cs = [mk(f"{prefix}{i:02d}") for i in range(n_cells)]
    st = [
        {"id": core.cell_id(c), "rss": rss, "io_rate": float(i), "cores": 1.0, "heat": 1.0, "wall": 0.5}
        for i, c in enumerate(cs)
    ]
    work = tmp_path / name
    work.mkdir()
    ctx = {
        "work": str(work),
        "data_root": str(tmp_path),
        "mem_gb": 1,
        "solo_cpus": "0-11",
        "claim_cpus": "0-11",
        "nice": None,
        "run_name": "t",
        "queue": {},
        "no_cgroup": True,
    }
    return mp.Lane(name, ctx, core.build_schedule(st), cs, setup), cs


def cfg(n=3, budget_gb=56, margin=100):
    return sq.QueueConfig([f"{2 * i}-{2 * i + 1}" for i in range(n)], int(budget_gb * 1024), margin)


def test_every_cell_of_every_lane_is_planned_the_same_number_of_times_with_a_copy_per_modality(tmp_path):
    a, _ = make_lane(tmp_path, "document", "duckdb", "a", 8, 200.0)
    b, _ = make_lane(tmp_path, "table", "sqlite", "b", 6, 300.0)
    queue, solo = mp.merge([a, b], cfg())
    assert solo == {} and sq.check_queue(queue) == []
    per = {}
    for j in queue["jobs"]:
        per.setdefault(j["cell"], []).append(j["rep"])
    for ln in (a, b):
        queued = [c for c in ln.schedule["needed"]]
        assert ln.schedule["aa"]["copy"] in queued  # an A/A copy in every modality
        for c in queued:
            k = mp.key(ln.name, c)
            need = ln.schedule["needed"][c]
            assert sorted(per[k])[:need] == list(range(1, need + 1))  # the lane's own number of runs
            assert len(per[k]) == need + sq.spares_for(need)  # plus the spares, as one lane's queue
            assert queue["modalities"][k] == ln.name
    assert set(per) == {mp.key(ln.name, c) for ln in (a, b) for c in ln.schedule["needed"]}
    # the two lanes' cell ids stay apart, and both modalities are in the one permutation
    assert {mp.split_key(j["cell"])[0] for j in queue["jobs"][:12]} == {"document", "table"}


def test_the_same_cell_id_in_two_lanes_is_two_cells(tmp_path):
    a, _ = make_lane(tmp_path, "document", "duckdb", "q", 6, 200.0)
    b, _ = make_lane(tmp_path, "table", "duckdb", "q", 6, 200.0)
    queue, _ = mp.merge([a, b], cfg())
    assert len(queue["needed"]) == 2 * len(a.schedule["needed"])


def test_modality_is_one_more_balance_term_of_the_neighbour_score():
    cells = [f"a{i}" for i in range(3)] + [f"b{i}" for i in range(3)]
    mods = {c: c[0] for c in cells}
    segregated = [(c, 1) for c in cells]  # three workers: a0 a1 a2 together, then b0 b1 b2 together
    mixed = [(c, 1) for c in ("a0", "b0", "a1", "b1", "a2", "b2")]
    dur = dict.fromkeys(cells, 1.0)

    def term(order):  # what the modality term adds to the imbalance of this order
        return sq.neighbour_score(order, 3, dur, modalities=mods)[1] - sq.neighbour_score(order, 3, dur)[1]

    assert term(mixed) < term(segregated)  # 16 against 24: the interleaved order meets both modalities
    assert sq.neighbour_score(mixed, 3, dur, modalities=None) == sq.neighbour_score(mixed, 3, dur)  # no map, no term
    q = sq.build_queue(cells, 3, seed=3, tries=60, durations=dur, modalities=mods)
    assert q["modalities"] == mods and sq.check_queue(q) == []


def test_memory_is_admitted_across_modalities_against_one_budget(tmp_path):
    a, _ = make_lane(tmp_path, "vector", "duckdb", "a", 6, 5000.0)  # heavy
    b, _ = make_lane(tmp_path, "table", "sqlite", "b", 6, 1000.0)  # light
    c = cfg(
        n=4, budget_gb=11, margin=0
    )  # 11264 MiB: two heavy (10000) never fit beside each other with a light one, one heavy plus lights do
    queue, solo = mp.merge([a, b], c)
    assert solo == {}
    clk, running, peak_used, kinds = Clock(), [], [0], set()
    needs = queue["peaks_mb"]

    def start(job, cpus, need):
        assert need == needs[job["cell"]]
        running.append(job["cell"])
        kinds.add(mp.split_key(job["cell"])[0])
        return FakeProc(clk, 1.0)

    # the concurrent need at every start is read from the run records
    res = sq.run_queue(
        c, queue, needs, start, lambda *_: None, clock=clk.now, sleep=clk.sleep, poll_s=0.01, log=lambda *_: None
    )
    assert not res["short"] and kinds == {"vector", "table"}
    recs = res["records"]
    for r in recs:
        used = sum(o["need_mb"] for o in recs if o["t0"] <= r["t0"] < o["t1"])
        assert used <= c.budget_mb
        peak_used[0] = max(peak_used[0], used)
    assert peak_used[0] > 5000  # heavy and light cells really ran side by side


def test_a_cell_above_the_one_budget_stays_solo_in_its_lane(tmp_path):
    a, _ = make_lane(tmp_path, "document", "duckdb", "a", 6, 200.0)
    b, _ = make_lane(tmp_path, "table", "sqlite", "b", 6, 70000.0)
    queue, solo = mp.merge([a, b], cfg(budget_gb=56))
    assert {mp.split_key(k)[0] for k in solo} == {"table"} and len(solo) == len(b.schedule["needed"])
    assert {mp.split_key(k)[0] for k in queue["needed"]} == {"document"}


def test_two_lanes_with_different_seeds_need_an_explicit_seed(tmp_path):
    a, _ = make_lane(tmp_path, "document", "duckdb", "a", 6, 200.0)
    b, _ = make_lane(tmp_path, "table", "sqlite", "b", 6, 200.0)
    b.schedule["seed"] += 1
    with pytest.raises(sq.QueueError, match="seed"):
        mp.merge([a, b], cfg())
    assert mp.merge([a, b], cfg(), seed=5)[0]["seed"] == 5


def test_a_mixed_pass_with_stub_children_scores_rows_in_every_modality(tmp_path, monkeypatch):
    setups = []
    a, ca = make_lane(tmp_path, "document", "duckdb", "a", 8, 200.0, setup=lambda: setups.append("document"))
    b, cb = make_lane(tmp_path, "table", "sqlite", "b", 6, 300.0, setup=lambda: setups.append("table"))
    clock = _FakeClock()
    _fake_children(monkeypatch, clock, {c["query"]: 0.4 + 0.1 * i for i, c in enumerate(ca + cb)})
    work = tmp_path / "mixed"
    res = mp.mixed_pass([a, b], cfg(), str(work), log=lambda *_: None)
    assert not res["short"] and not res["broken"]
    q = json.load(open(work / "queue_mixed.json"))
    assert q["problems"] == [] and q["lanes"] == ["document", "table"] and q["config"]["budget_mb"] == 56 * 1024
    assert {"document", "table"} <= set(setups)  # each lane's harness globals were put in place for its own runs
    for ln in (a, b):
        rows = core.read_rows(os.path.join(ln.ctx["work"], "rows.jsonl"))  # each modality's own rows file
        par = [r for r in rows if r["mode"] == "parallel"]
        assert len(par) > 0  # scored rows in this modality
        assert {r["modality"] for r in par} == {ln.name} and all(r["mixed_pass"] and r["valid"] for r in par), [
            (r.get("mixed_pass"), r["valid"], r.get("invalid_reason"))
            for r in par
            if not (r.get("mixed_pass") and r["valid"])
        ][:3]
        valid = {}
        for r in par:
            valid[core.row_key(r)] = valid.get(core.row_key(r), 0) + 1
        assert all(valid.get(c, 0) >= 5 for c in ln.schedule["needed"]) and valid.get(ln.schedule["aa"]["copy"], 0) >= 5
        assert any(r.get("aa_copy") for r in par)
        assert all({"overlaps", "busy_fraction", "worker", "need_mb", "n_workers"} <= set(r) for r in par)
    # the neighbours of a run are named with their lane, so a document run recorded table neighbours
    docs = core.read_rows(os.path.join(a.ctx["work"], "rows.jsonl"))
    assert any(o["cell"].startswith("table|") for r in docs for o in r["overlaps"])
    # never two runs of one cell at once
    for ln in (a, b):
        par = [r for r in core.read_rows(os.path.join(ln.ctx["work"], "rows.jsonl")) if r["mode"] == "parallel"]
        for x in par:
            for y in par:
                if x is not y and core.row_key(x) == core.row_key(y):
                    assert x["t1"] <= y["t0"] or y["t1"] <= x["t0"]


def test_a_lane_without_parallel_lane_is_refused(tmp_path):
    p = tmp_path / "x_cli.py"
    p.write_text("def parser():\n    raise SystemExit\n")
    with pytest.raises(sq.QueueError, match="parallel_lane"):
        mp.load_lane(f"x={p} parallel")


def test_the_table_lane_puts_its_own_registration_back_after_another_lane_family_changed_it():
    import table_cli

    saved = (core.HARNESS, list(core.LANES), list(core.OLTP_LANES), driver.CLI)
    try:
        core.HARNESS = "other_lane/1"
        core.use_lanes(("other",), ("other",))
        table_cli.setup()
        assert (core.HARNESS, tuple(core.LANES), tuple(core.OLTP_LANES)) == core.DEFAULTS
        assert driver.CLI == os.path.abspath(table_cli.__file__)
    finally:
        core.HARNESS = saved[0]
        core.use_lanes(saved[1], saved[2])
        driver.CLI = saved[3]


def _par_row(cid, i, mixed=None, run="t"):
    r = {
        "mode": "parallel",
        "role": "data",
        "valid": True,
        "outcome": "answered",
        "run": run,
        "backend": cid.split("/")[0],
        "lane": cid.split("/")[1],
        "scale": cid.split("/")[2],
        "workload": cid.split("/")[3].split("@")[0],
        "durability_class": "-",
        "t0": float(i),
        "t1": i + 0.5,
        "metrics": {"median_ms": 1.0 + i},
    }
    if mixed:
        r["mixed_pass"] = mixed
    return r


def test_resume_and_analysis_count_only_the_rows_of_their_own_pass(tmp_path):
    import table_analyze as analyze

    cid = "duckdb/table_olap/tpch_small/a00@-"
    rows_path = tmp_path / "rows.jsonl"
    for i in range(3):  # three per-lane rows and two of the mixed pass, one run name
        core.append_row(str(rows_path), _par_row(cid, i))
    for i in range(3, 5):
        core.append_row(str(rows_path), _par_row(cid, i, mixed="mixed-document+table-t"))
    core.append_row(str(rows_path), _par_row(cid, 5, mixed="mixed-other-t"))  # another mixed pass
    ctx = {"work": str(tmp_path), "run_name": "t"}
    assert driver.have_valid(ctx, {cid}) == {cid: 3}
    assert driver.have_valid(ctx, {cid}, mixed_pass="mixed-document+table-t") == {cid: 2}
    assert driver.have_valid(ctx, {cid}, mixed_pass="mixed-none") == {}
    rows = core.read_rows(str(rows_path))
    try:
        analyze.PASS_ID = None
        assert analyze.verdicts(rows)["cells"][cid]["n_valid"] == 3
        analyze.PASS_ID = "mixed-document+table-t"
        assert analyze.verdicts(rows)["cells"][cid]["n_valid"] == 2
    finally:
        analyze.PASS_ID = None


def test_a_restart_of_the_mixed_pass_resumes_from_its_own_rows_and_not_from_the_lane_pass(tmp_path, monkeypatch):
    a, ca = make_lane(tmp_path, "document", "duckdb", "a", 6, 200.0)
    b, cb = make_lane(tmp_path, "table", "sqlite", "b", 6, 300.0)
    for c in ca[:1]:  # five valid per-lane rows of the same run name: they must not shorten the mixed pass
        for i in range(5):
            core.append_row(os.path.join(a.ctx["work"], "rows.jsonl"), _par_row(core.cell_id(c), i))
    clock = _FakeClock()
    _fake_children(monkeypatch, clock, {c["query"]: 0.4 + 0.1 * i for i, c in enumerate(ca + cb)})
    mp.mixed_pass([a, b], cfg(), str(tmp_path / "m"), log=lambda *_: None)
    rows = core.read_rows(os.path.join(a.ctx["work"], "rows.jsonl"))
    mixed = [r for r in rows if r.get("mixed_pass") == mp.default_pass_id([a, b])]
    first = core.cell_id(ca[0])
    assert sum(1 for r in mixed if core.row_key(r) == first and r["valid"]) >= 5  # all five were run again
    n = len(rows)
    mp.mixed_pass([a, b], cfg(), str(tmp_path / "m"), log=lambda *_: None)  # a restart: nothing short, nothing repeated
    assert len(core.read_rows(os.path.join(a.ctx["work"], "rows.jsonl"))) == n


def test_every_lane_labels_its_containers_with_the_one_label_the_driver_recognizes():
    import re

    import lifecycle_served

    assert lifecycle_served.LABEL == tl_label()
    seen = {}
    for root, _, files in os.walk(HERE):
        if "results" in root.split(os.sep) or "fixtures" in root.split(os.sep):
            continue
        for f in files:
            if f.endswith(".py") and not f.startswith("test_"):
                for m in re.finditer(r"mmdb\.[a-z_]+=1", open(os.path.join(root, f), encoding="utf-8").read()):
                    seen.setdefault(m.group(0), []).append(f)
    assert set(seen) == {tl_label()}, (
        seen
    )  # no lane (document, time series, text, key-value, cross model, lifecycle) has a label of its own


def tl_label():
    import table_engines

    return table_engines.LABEL


def test_the_driver_does_not_call_a_lifecycle_container_foreign(monkeypatch):
    import lifecycle_served

    ours = ["abc"]

    def fake_docker(*a):
        if "label=" + lifecycle_served.LABEL in a:
            return ours
        return ["abc", "other"]

    monkeypatch.setattr(driver, "_docker", fake_docker)
    assert driver.foreign_containers() == ["other"]


def test_the_environment_is_derived_from_the_lane_wrappers_and_checked_before_the_pass(tmp_path):
    import shared_queue

    doc = mp.wrapper_deps(os.path.join(HERE, "document_lanes", "document_cli.py"))
    kv = mp.wrapper_deps(os.path.join(HERE, "key_value_lane", "key_value_cli.py"))
    assert (
        "duckdb==2.0.1" in doc and "psycopg[binary]==3.3.9" in doc and "arcadedb==26.11.1.post4" in kv
    )  # the ${VAR:-default} form
    assert mp.wrapper_deps(str(tmp_path / "x_cli.py")) == []
    assert mp.union_deps({"d": ["duckdb==2.0.1", "numpy"], "t": ["duckdb==2.0.1"]}) == ["duckdb==2.0.1", "numpy"]
    with pytest.raises(
        shared_queue.QueueError, match=r"arcadedb-jvm==26\.11\.1 \(d\).*arcadedb-jvm==26\.11\.1\.post4 \(c\)"
    ):
        mp.union_deps({"d": ["arcadedb-jvm==26.11.1"], "c": ["arcadedb-jvm==26.11.1.post4"]})
    lane = mp.Lane(
        "x",
        {"work": str(tmp_path), "run_name": "t"},
        {"seed": 1, "needed": {}, "cells": {}},
        [],
        deps=["no-such-pkg-588==1"],
    )
    with pytest.raises(shared_queue.QueueError, match="no-such-pkg-588"):
        mp.check_env([lane])
    mp.check_env(
        [
            mp.Lane(
                "y",
                {"work": str(tmp_path), "run_name": "t"},
                {"seed": 1, "needed": {}, "cells": {}},
                [],
                deps=["pytest"],
            )
        ]
    )


@pytest.fixture(autouse=True)
def _no_host_throttle_counter(monkeypatch):
    """The fake clock has no relation to the host's real throttle counter: a few real milliseconds over a fake 0.4 s run would void it."""
    monkeypatch.setattr(sq, "sysfs_throttle_ms", lambda *a, **k: None)
