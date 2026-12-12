"""mixed_pass: one plan and one shared queue over the cells of several lanes (humemai/mmdbbench#588). Fake children on a virtual clock; nothing timed."""

import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(HERE, "table_lanes")
for _d in (HERE, TL):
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
        assert {r["modality"] for r in par} == {ln.name} and all(r["mixed_pass"] and r["valid"] for r in par)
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
