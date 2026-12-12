"""The table-lane harness (experiments/table_lanes): its rules against PREREG-pass-1.md, its statistics, its schedule, its rewrites and its OLTP state checks.

No docker, no JVM and no DuckDB here: the engine tests use the SQLite of the Python build on a few rows written by the test itself.
"""

import json
import math
import os
import random
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(HERE, "table_lanes")
if TL not in sys.path:
    sys.path.insert(0, TL)

import bounded_class as bc  # noqa: E402
import table_analyze as analyze  # noqa: E402
import table_cells as cells  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402
import table_engines as engines  # noqa: E402
import table_tpch as tpch  # noqa: E402

PREREG = open(os.path.join(TL, "PREREG-pass-1.md"), encoding="utf-8").read()


# ---------------------------------------------------------------- the registration and the code agree


def test_constants_are_the_registered_ones():
    assert (core.CAP_S, core.COLD_REDUCE_S, core.W_TIMED) == (300, 60, 3)
    assert (core.BOUND_MIN, core.BOUND_MAX, core.K_BOUND, core.AA_BAND) == (0.03, 0.10, 3.2, 0.03)
    assert (core.BOOT, core.BOOT_SEED, core.N_RUNS, core.MAX_TOPUP) == (10000, 1, 5, 2)
    assert core.SEED == 20261203 and core.FOREIGN_CORES == 0.5 and core.OVERLAP_MIN == 0.9 and core.START_GAP_S == 5.0
    for text in (
        "W=3",
        "cap of 300 s",
        "60 s",
        "exp(3.2 s) - 1",
        "10000 resamples",
        "20261203",
        "0.5 core",
        "90 percent",
        "0.97 to 1.03",
        "0.0051",
        "at most twice",
    ):
        assert text in PREREG, text
    assert core.OPS == {"point_read": 1000, "insert": 1000, "update": 1000, "delete": 1000, "read_modify_write": 500}
    assert list(core.CLASSES) == ["memory", "disk", "compute", "heat", "light"]


def test_every_rule_named_in_the_registration_exists_and_no_other():
    named = set(re.findall(r"`([a-z]+-[a-z-]+)`", PREREG.split("## 4.")[1].split("## 5.")[0]))
    assert named == set(tpch.RULES)
    for engine, rules in engines.RULES.items():
        assert set(rules) <= set(tpch.RULES), engine
    assert engines.RULES["arcadedb_embedded"] == ["interval-precision", "fold-date-arith", "fold-literal-arith"]


def test_the_registered_cells_are_the_cells_of_the_code():
    for w in cells.OLTP_READ + cells.OLTP_WRITE:
        assert f"`{w}`" in PREREG, w
    assert len(cells.OLAP) == 22 and cells.OLAP[0] == "q01"
    allc = cells.cell_list(["sqlite"], "tpch_small")
    assert len(allc) == 22 + 1 + 6 + 1  # the check cell is the seventh write cell's twin
    assert {c["durability_class"] for c in allc if c["lane"] == cells.LANE_OLAP} == {"-"}
    assert {c["durability_class"] for c in allc if c["workload"] == "update"} == {"bounded"}


def test_the_input_manifest_lists_the_kit_files_and_nothing_else():
    m = json.load(open(os.path.join(TL, "inputs_small.json")))
    files = m["files"]
    assert len(files) == 52
    assert (
        sum(k.startswith("data/") for k in files) == 8
        and sum(k.startswith("queries-validation/") for k in files) == 22
        and sum(k.startswith("answers/") for k in files) == 22
    )
    assert all(re.fullmatch(r"[0-9a-f]{64}", v["sha256"]) for v in files.values())
    assert m["kit_zip_sha256"] == "97ccb34cd122d78c2e06e2419e50957f934256868b37c02d0b88aefd9d13a84a"


def test_no_private_path_and_no_em_dash_in_public_files():
    for name in os.listdir(TL):
        if name.endswith((".md", ".py", ".sh", ".json")):
            text = open(os.path.join(TL, name), encoding="utf-8").read()
            assert "—" not in text, name
            assert "/home/" not in text and ".notes" not in text, name


# ---------------------------------------------------------------- inputs, answers


def test_verify_inputs_finds_a_changed_missing_and_resized_file(tmp_path):
    (tmp_path / "a.tbl").write_text("1|x|\n")
    (tmp_path / "b.tbl").write_text("2|y|\n")
    m = core.make_manifest(str(tmp_path), ["a.tbl", "b.tbl"])
    assert core.verify_inputs(str(tmp_path), m) == []
    (tmp_path / "a.tbl").write_text("1|z|\n")
    (tmp_path / "b.tbl").write_text("22|y|\n")
    m["files"]["c.tbl"] = {"bytes": 1, "sha256": "0" * 64}
    probs = core.verify_inputs(str(tmp_path), m)
    assert (
        any("a.tbl" in p and "SHA-256" in p for p in probs)
        and any("b.tbl" in p and "bytes" in p for p in probs)
        and any("missing c.tbl" in p for p in probs)
    )


def test_answer_file_and_tolerance_rules():
    text = "l|l|sum_qty|count_order\nA|F|37734107.00|  1478493\nN|O|74476040.00|3004998\n"
    ref = core.parse_answer_file(text)
    assert ref == [["A", "F", "37734107.00", "1478493"], ["N", "O", "74476040.00", "3004998"]]
    ok = [("A", "F", 37734107.004, 1478493), ("N", "O", 74476040.0, 3004998)]
    assert core.rows_equal(ok, ref) == (True, "")
    assert core.rows_equal([("A", "F", 37734107.06, 1478493), ("N", "O", 74476040.0, 3004998)], ref)[0] is False
    assert core.rows_equal([("A", "F", 37734107.0, 1478494), ("N", "O", 74476040.0, 3004998)], ref)[0] is False
    assert core.rows_equal(list(reversed(ok)), ref) == (True, "order_tied")
    assert core.rows_equal(ok[:1], ref)[0] is False
    assert (
        core.cell_equal(3.0, "3")
        and core.cell_equal("13", 13)
        and core.cell_equal("1996-01-01", __import__("datetime").date(1996, 1, 1))
    )
    assert not core.cell_equal(None, "0") and core.cell_equal(None, None)


def test_q17_takes_the_specification_value_while_the_kit_file_is_off(tmp_path):
    for n in range(1, 23):
        (tmp_path / f"q{n}.out").write_text("c\n1\n")
    (tmp_path / "q17.out").write_text("avg_yearly                               \n348406.02\n")
    ans = tpch.answers(str(tmp_path))
    assert ans[17] == [["348406.05"]] and ans[1] == [["1"]]
    exact = 2438842.38 / 7  # the exact result on the SF1 data: 348406.0542857...
    assert core.rows_equal([(exact,)], ans[17])[0] is True
    assert (
        core.rows_equal([(exact,)], [["348406.02"]])[0] is False
    )  # the old comparison: the three engines were all `wrong`
    (tmp_path / "q17.out").write_text("avg_yearly\n348406.05\n")
    assert tpch.answers(str(tmp_path))[17] == [["348406.05"]]
    (tmp_path / "q17.out").write_text("avg_yearly\n1.00\n")
    with pytest.raises(ValueError):
        tpch.answers(str(tmp_path))


def test_the_reference_of_a_cell_takes_the_q17_override_from_the_kit_file_as_shipped(tmp_path):
    """#300: `cells.reference()` read the kit file directly, so q17 was compared with 348406.02 and ended `wrong` on three engines."""
    (tmp_path / "q17.out").write_text("avg_yearly                               \n348406.02\n")
    (tmp_path / "q6.out").write_text("revenue\n123141078.2283\n")
    ref, src = cells.reference(17, str(tmp_path), None)
    assert ref == [["348406.05"]] and src == "kit"
    assert core.rows_equal([(2438842.38 / 7,)], ref)[0] is True
    assert cells.reference(6, str(tmp_path), None)[0] == tpch.parse_answer_file("revenue\n123141078.2283\n")
    (tmp_path / "q17.out").write_text("avg_yearly\n1.00\n")
    with pytest.raises(ValueError):
        cells.reference(17, str(tmp_path), None)


# ---------------------------------------------------------------- statistics and verdicts


def test_bootstrap_is_seeded_and_stable():
    a = core.bootstrap_median([10, 11, 12, 13, 14, 15, 16])
    assert a == core.bootstrap_median([10, 11, 12, 13, 14, 15, 16]) and a[0] == 13 and a[1] <= 13 <= a[2]
    assert core.bootstrap_median([])[0] is None


def test_t_quantile_matches_tables():
    assert core.t_quantile(0.975, 4) == pytest.approx(2.7764, abs=1e-3)
    assert core.t_quantile(0.95, 10) == pytest.approx(1.8125, abs=1e-3)
    assert core.t_quantile(0.975, 1000) == pytest.approx(1.9623, abs=1e-3)


def _runs(values, metric="median_ms"):
    return [{"metrics": {metric: v}} for v in values]


def test_verdicts_follow_the_registered_order():
    rng = random.Random(5)
    solo = [100 * math.exp(rng.gauss(0, 0.005)) for _ in range(5)]
    cellmap = {"c": {"family": "f", "solo": _runs(solo)}}
    b = core.bounds(cellmap)["c"]
    assert b["index"] == core.BOUND_MIN  # a quiet cell sits on the 3 percent floor
    s_idx = [core.run_index(r["metrics"]) for r in _runs(solo)]
    same = [core.run_index(r["metrics"]) for r in _runs([x * 1.0 for x in solo])]
    assert core.verdict(same, s_idx, b["index"], 0, {})[0] == "PASS"
    slow = [core.run_index(r["metrics"]) for r in _runs([x * 1.2 for x in solo])]
    assert core.verdict(slow, s_idx, b["index"], 0, {})[0] == "FAIL"
    assert core.verdict(same, s_idx, 0.2, 0, {})[0] == "NOT-DECIDABLE"
    assert core.verdict(same[:3], s_idx, b["index"], 0, {})[0] == "UNDECIDED"
    assert core.verdict(same, s_idx, b["index"], 2, {})[0] == "FAIL"
    assert core.verdict(same, s_idx, b["index"], 1, {})[0] == "UNDECIDED"
    assert core.verdict(same, s_idx[:1], b["index"], 0, {})[0] == "UNDECIDED"


def test_a_throughput_index_has_its_sign_turned():
    assert core.run_index({"ops_per_s": 100.0}) == pytest.approx(-math.log(100.0))
    assert core.run_index({"median_ms": 5.0, "ops_per_s": 200.0}) == pytest.approx(
        (math.log(5.0) - math.log(200.0)) / 2
    )
    assert core.run_index({"median_ms": 0.0}) is None


def test_class_verdict_and_the_a_a_control():
    assert core.class_verdict(["PASS"] * 8 + ["UNDECIDED"] * 2) == "PASS"
    assert core.class_verdict(["PASS"] * 7 + ["FAIL"] * 3) == "FAIL"
    assert core.class_verdict(["PASS"] * 7 + ["UNDECIDED"] * 3) == "UNDECIDED"
    assert core.aa_control([1.0, 1.01, 0.99, 1.0, 1.005])["clean"]
    assert not core.aa_control([1.2, 1.25, 1.22, 1.3, 1.21])["clean"]
    assert not core.aa_control([1.0])["clean"]


# ---------------------------------------------------------------- the schedule


def _stats(n, seed=1, oltp_every=3):
    r = random.Random(seed)

    def cid(i):
        e = ("sqlite", "duckdb")[i % 2]
        return (
            f"{e}/table_oltp/tpch_small/w{i:02d}@bounded"
            if i % oltp_every == 0
            else f"{e}/table_olap/tpch_small/q{i:02d}@-"
        )

    return [
        {
            "id": cid(i),
            "rss": 100.0 + r.random(),
            "io_rate": r.random(),
            "cores": r.random(),
            "heat": r.random(),
            "wall": 0.2 + i * 0.1,
        }
        for i in range(n)
    ]


@pytest.mark.parametrize("n,seed", [(87, 1), (87, core.SEED), (50, 3), (25, 4)])
def test_schedule_holds_what_the_shared_queue_is_built_from(n, seed):
    s = core.build_schedule(_stats(n), seed)
    assert core.schedule_check(s) == []
    assert s == core.build_schedule(_stats(n), seed)  # the same seed gives the same schedule
    assert (
        "units" not in s and "drift_cells" not in s
    )  # no anchors, no drift checks: the pass is the queue (PREREG-vector-lane.md section 12)
    aa = s["aa"]
    assert aa["copy"] == aa["cell"] + core.AA_SUFFIX and aa["cell"] in s["needed"] and aa["copy"] in s["needed"]
    assert (
        set(s["needed"].values()) == {5} and len(s["needed"]) == n + 1
    )  # every cell needs 5 valid runs, the control cell is queued twice
    assert s["cells"][aa["cell"]]["wall"] == min(
        c["wall"] for k, c in s["cells"].items() if not k.endswith(core.AA_SUFFIX)
    )  # the cheapest cell


def _mixed(shift_copy=1.0, n=5, trend=1.0):
    rng = random.Random(4)
    rows = []
    t = 0.0
    for i in range(6):
        w = f"q{i:02d}"
        for j in range(n + 1):
            t += 1.0
            rows.append(
                _row(
                    w,
                    "parallel",
                    50.0 * (1 + i) * math.exp(rng.gauss(0, 0.004)) * trend**j,
                    t0=t,
                    engine_version="sqlite 3",
                )
            )
    for j in range(n):
        t += 1.0
        rows.append(
            dict(
                _row(
                    "q00",
                    "parallel",
                    50.0 * shift_copy * math.exp(rng.gauss(0, 0.004)),
                    t0=t,
                    engine_version="sqlite 3",
                ),
                aa_copy=True,
            )
        )
    return rows


def test_a_cell_is_read_by_its_first_five_valid_runs_and_has_no_verdict():
    v = analyze.verdicts(_mixed())
    assert set(v["cells"]) == {f"sqlite/table_olap/tpch_small/q{i:02d}@-" for i in range(6)}  # the copy is not a cell
    c = v["cells"]["sqlite/table_olap/tpch_small/q00@-"]
    assert (
        c["n"] == 5
        and c["n_valid"] == 6
        and not c["short"]
        and "verdict" not in c
        and c["median_ms"]["geomean"] == pytest.approx(50.0, rel=0.02)
    )
    few = [r for r in _mixed() if r["workload"] != "q03" or r["t0"] < 23.0]  # q03 keeps 4 of its 6 runs
    assert analyze.verdicts(few)["cells"]["sqlite/table_olap/tpch_small/q03@-"]["short"]


def test_the_a_a_control_passes_for_equal_copies_and_fails_for_a_shifted_copy():
    v = analyze.verdicts(_mixed())
    assert (
        v["aa"]["cell"] == "sqlite/table_olap/tpch_small/q00@-"
        and v["aa"]["copy"].endswith(core.AA_SUFFIX)
        and v["aa"]["verdict"] == "PASS"
    )
    assert "A/A control of the pass" in analyze.table(v) and "PASS" in analyze.table(v)
    v = analyze.verdicts(_mixed(shift_copy=1.4))
    assert v["aa"]["verdict"] == "FAIL" and v["aa"]["ratio"] == pytest.approx(1.4, rel=0.05)
    assert analyze.verdicts([r for r in _mixed() if not r.get("aa_copy")])["aa"] is None


def test_invalid_filler_and_solo_runs_are_not_read():
    rows = _mixed()
    rows.append(_row("q00", "parallel", 9999.0, valid=False))
    rows.append(_row("q00", "parallel", 9999.0, role="filler"))
    rows.append(_row("q00", "solo", 9999.0))
    v = analyze.verdicts(rows)
    assert v["cells"]["sqlite/table_olap/tpch_small/q00@-"]["median_ms"]["geomean"] == pytest.approx(50.0, rel=0.02)


def test_a_cell_without_a_measured_peak_stays_solo():
    st = _stats(10)
    st[4]["rss"] = 0.0
    s = core.build_schedule(st, 7)
    assert (
        list(s["solo_only"]) == [st[4]["id"]] and st[4]["id"] not in s["needed"] and len(s["needed"]) == 10
    )  # nine cells and the A/A copy
    assert core.schedule_check(s) == []


def test_a_fallback_cap_queues_cells_without_a_peak_and_says_so():
    st = _stats(6)
    st[2]["rss"] = 0.0
    ids = [x["id"] for x in st] + ["x/lane/s/w@bounded", "y/lane/s/w@strict"]
    plain = core.plan_stats(st, ids, None)
    assert {x["id"] for x in plain} == {x["id"] for x in st} and all(x["peak_source"] == "solo" for x in plain)
    s0 = core.build_schedule(plain, 7)
    assert list(s0["solo_only"]) == [st[2]["id"]]
    capped = core.plan_stats(st, ids, 24)
    s = core.build_schedule(capped, 7)
    assert (
        s["solo_only"] == {}
        and s["peaks_mb"][st[2]["id"]] == 24 * 1024
        and s["peaks_mb"]["x/lane/s/w@bounded"] == 24 * 1024
    )
    assert "y/lane/s/w@strict" not in s["needed"]
    assert (
        s["peak_source"][st[2]["id"]] == "cap"
        and s["peak_source"]["x/lane/s/w@bounded"] == "cap"
        and s["peak_source"][st[0]["id"]] == "solo"
    )
    assert s["aa"]["copy"] in s["needed"] and s["aa"]["cell"] not in (
        "x/lane/s/w@bounded",
    )  # a cell with no solo wall time is never the control
    assert core.schedule_check(s) == []


def test_solo_stats_peak_is_the_largest_run_not_the_median():
    rows = [
        {
            "mode": "solo",
            "role": "data",
            "valid": True,
            "backend": "b",
            "lane": "table_olap",
            "scale": "s",
            "workload": "w",
            "durability_class": None,
            "outcome": "answered",
            "metrics": {"median_ms": 1.0},
            "wall_s": 1.0,
            "maxrss_mib": m,
            "server_mem_peak_mib": sv,
            "cpu_s": 1.0,
        }
        for m, sv in ((100.0, 50.0), (110.0, 40.0), (90.0, 300.0))
    ]
    assert analyze.solo_stats(rows)[0]["rss"] == 390.0


def test_classes_take_the_top_fifth_in_the_registered_order():
    st = [{"id": f"c{i}", "rss": 100 - i, "io_rate": i, "cores": 0.0, "heat": 0.0, "wall": 1.0} for i in range(10)]
    cls = core.assign_classes(st)
    assert cls["c0"] == "memory" and cls["c1"] == "memory" and cls["c9"] == "disk" and cls["c8"] == "disk"


# ---------------------------------------------------------------- query texts

Q1 = "select l_returnflag from lineitem where l_shipdate <= date '1998-12-01' - interval '90' day (3);\n"
Q10 = "select 1 from orders where o_orderdate >= date '1993-10-01' and o_orderdate < date '1993-10-01' + interval '3' month;"
Q6 = "select 1 from lineitem where l_discount between .06 - 0.01 and .06 + 0.01 and l_quantity < 24;"


def test_rewrites_are_mechanical_and_named():
    one = tpch.apply_form([Q1], "interval-precision")[0]
    assert "(3)" not in one and "interval '90' day" in one
    folded = tpch.apply_form([Q1], "interval-precision+fold-date-arith")[0]
    assert "'1998-09-02'" in folded and "interval" not in folded and "date '" not in folded
    assert "o_orderdate < '1994-01-01'" in tpch.apply_form([Q10], "fold-date-arith")[0]
    lit = tpch.apply_form([Q6], "fold-literal-arith")[0]
    assert "between 0.05 and 0.07" in lit
    assert tpch.apply_form([Q6], "suite") == [Q6]
    assert tpch.chain(["a", "b"]) == ["suite", "a", "a+b"]
    sub = tpch.apply_form(
        ["select substring(c_phone from 1 for 2), extract(year from o_orderdate) from t"], "extract-substring"
    )[0]
    assert "substr(c_phone, 1, 2)" in sub and "strftime('%Y', o_orderdate)" in sub


def test_add_interval_clamps_nothing_and_crosses_years():
    import datetime

    assert tpch._add_interval(datetime.date(1993, 10, 1), 3, "month", 1) == datetime.date(1994, 1, 1)
    assert tpch._add_interval(datetime.date(1998, 12, 1), 90, "day", -1) == datetime.date(1998, 9, 2)
    assert tpch._add_interval(datetime.date(1994, 1, 1), 1, "year", 1) == datetime.date(1995, 1, 1)


def test_qgen_files_become_statements_with_the_limit_step(tmp_path):
    for n in range(1, 23):
        body = "-- using default substitutions\n\nselect 1\nfrom t\norder by 1;\n"
        tail = "where rownum <= 100;\n" if n == 2 else "where rownum <= -1;\n"
        if n == 15:
            body = "create view v as select 1;\nselect * from v;\ndrop view v;\n"
        (tmp_path / f"q{n}.sql").write_text(body + tail)
    qs = tpch.load_queries(str(tmp_path))
    assert qs[2]["stmts"][-1].endswith("limit 100") and qs[2]["limit"] == 100
    assert qs[1]["limit"] is None and "rownum" not in qs[1]["stmts"][0]
    assert len(qs[15]["stmts"]) == 3 and qs[15]["stmts"][0].startswith("create view")


def test_tables_have_the_standard_column_counts_and_indexes_name_real_columns():
    assert {t: len(c) for t, c in tpch.TABLES.items()} == {
        "region": 3,
        "nation": 4,
        "supplier": 7,
        "customer": 8,
        "part": 9,
        "partsupp": 5,
        "orders": 9,
        "lineitem": 16,
    }
    for t, cols, _ in tpch.INDEXES:
        names = {c for c, _ in tpch.TABLES[t]}
        assert set(cols) <= names
    assert len({tpch.index_name(*i) for i in tpch.INDEXES}) == len(tpch.INDEXES)


# ---------------------------------------------------------------- driver judgement


def test_overlap_and_validity_rules():
    ctx = {}
    base = {
        "outcome": "answered",
        "settings_ok": True,
        "foreign_cores_mean": 0.1,
        "foreign_containers": 0,
        "t0": 100.0,
        "t1": 200.0,
    }
    assert driver.judge(dict(base), ctx) is None
    assert "foreign CPU" in driver.judge(dict(base, foreign_cores_mean=0.7), ctx)
    assert driver.judge(dict(base, foreign_containers=1), ctx) == "foreign container"
    assert driver.judge(dict(base, settings_ok=False), ctx) == "settings differ"
    assert driver.judge(dict(base, outcome="error"), ctx) == "errored"
    assert driver.judge(dict(base, invalid_reason="no row"), ctx) == "no row"
    assert driver.judge(dict(base, outcome="over cap"), ctx) is None  # a run at the cap is a result


# ---------------------------------------------------------------- analysis


def _row(cell, mode, value, role="data", **kw):
    r = {
        "backend": "sqlite",
        "lane": "table_olap",
        "scale": "tpch_small",
        "workload": cell,
        "durability_class": "-",
        "mode": mode,
        "role": role,
        "valid": True,
        "outcome": "answered",
        "metrics": {"median_ms": value},
    }
    r.update(kw)
    return r


def test_an_oltp_cell_is_decided_by_the_interval_of_its_ratio():
    rng = random.Random(2)

    def idx(mu, sd, n):
        return [mu + rng.gauss(0, sd) for _ in range(n)]

    assert (
        core.verdict_oltp(idx(0.0, 0.05, 20), idx(0.0, 0.05, 20), 0)[0] == "PASS"
    )  # noisy, but 20 runs narrow the interval
    assert (
        core.verdict_oltp(idx(0.0, 0.05, 5), idx(0.0, 0.05, 5), 0)[0] == "NOT-DECIDABLE"
    )  # the same noise at n=5 does not
    assert core.verdict_oltp(idx(0.3, 0.05, 20), idx(0.0, 0.05, 20), 0)[0] == "FAIL"
    assert (
        core.verdict_oltp(idx(0.3, 0.05, 5), idx(0.0, 0.05, 5), 0)[0] == "FAIL"
    )  # wholly outside decides even a wide interval
    assert core.verdict_oltp(idx(0.0, 0.05, 20), idx(0.0, 0.05, 20), 2)[0] == "FAIL"
    assert core.verdict_oltp(idx(0.0, 0.05, 3), idx(0.0, 0.05, 20), 0)[0] == "UNDECIDED"


def test_foreign_top_names_the_processes_outside_the_claim_only():
    before = {1: ("dockerd", 100, 15), 2: ("python", 100, 3), 3: ("sshd", 10, 14)}
    after = {1: ("dockerd", 180, 15), 2: ("python", 900, 3), 3: ("sshd", 40, 14), 4: ("docker", 20, 16)}
    top = cells.top_foreign(before, after, {0, 1, 2, 3, 4, 5}, 100, 1.0)
    assert top == [
        ["dockerd", 0.8],
        ["sshd", 0.3],
        ["docker", 0.2],
    ]  # python ran on a claimed cpu: not foreign; a new process counts from zero
    assert cells.top_foreign(before, before, {0}, 100, 1.0) == []
    got = cells._proc_busy()
    assert os.getpid() in got and got[os.getpid()][1] >= 0


# ---------------------------------------------------------------- SQLite end to end (tiny data, no docker)


def _tiny_data(root):
    os.makedirs(root, exist_ok=True)
    gen = {
        "region": [(0, "AFRICA", "c")],
        "nation": [(0, "ALGERIA", 0, "c")],
        "supplier": [(1, "S1", "a", 0, "p", "10.00", "c")],
        "customer": [(c, f"C{c}", "a", 0, "p", "100.00", "BUILDING", "c") for c in range(1, 6)],
        "part": [(1, "n", "m", "b", "t", 1, "c", "1.00", "c")],
        "partsupp": [(1, 1, 5, "1.00", "c")],
        "orders": [
            (o, (o % 5) + 1, "O", "10.00", "1996-01-01", "1-URGENT", "k", 0, "c")
            for o in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
        ],
        "lineitem": [
            (
                o,
                1,
                1,
                1,
                "1.00",
                "10.00",
                "0.05",
                "0.01",
                "N",
                "O",
                "1996-01-02",
                "1996-01-03",
                "1996-01-04",
                "x",
                "AIR",
                "c",
            )
            for o in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
        ],
    }
    for t, rows in gen.items():
        with open(os.path.join(root, f"{t}.tbl"), "w") as fh:
            for r in rows:
                fh.write("|".join(str(x) for x in r) + "|\n")


def _ws():
    def ordr(k):
        return [str(k), "1", "O", "10.00", "1997-01-01", "1-URGENT", "k", "0", "c"]

    def line(k, n=1):
        return [
            str(k),
            "1",
            "1",
            str(n),
            "1.00",
            "10.00",
            "0.05",
            "0.01",
            "N",
            "O",
            "1997-01-02",
            "1997-01-03",
            "1997-01-04",
            "x",
            "AIR",
            "c",
        ]

    return {
        "point_read": ([1], [2, 3, 4]),
        "update": ([1], [2, 3]),
        "read_modify_write": ([5], [6, 7]),
        "insert": ([ordr(100)], [ordr(101), ordr(102)]),
        "delete": ([8], [9, 10]),
        "tpch_rf1": [(ordr(200), [line(200), line(200, 2)]), (ordr(201), [line(201)])],
        "tpch_rf2": [1, 2],
    }


@pytest.fixture()
def sqlite_engine(tmp_path):
    _tiny_data(str(tmp_path / "d"))
    eng = engines.SQLiteEngine()
    info = eng.load(str(tmp_path / "d"), str(tmp_path / "store"))
    assert info["rows"]["lineitem"] == 10 and info["rows"]["customer"] == 5
    assert "executemany" in info["ingest_path"]
    return eng, str(tmp_path / "store"), str(tmp_path / "run")


@pytest.mark.parametrize(
    "workload", ["point_read", "insert", "update", "delete", "read_modify_write", "tpch_rf1", "tpch_rf2"]
)
def test_every_oltp_cell_checks_its_own_state_on_sqlite(sqlite_engine, workload):
    eng, store, run = sqlite_engine
    cell = {
        "backend": "sqlite",
        "lane": cells.LANE_OLTP,
        "scale": "t",
        "workload": workload,
        "durability_class": "bounded",
    }
    eng.open(store, run, cells.is_write(cell))
    row = cells.run_oltp(eng, cell, _ws(), dict(cell))
    eng.close()
    assert row["answer_ok"] is True, row
    assert row["metrics"]
    if workload not in ("tpch_rf1", "tpch_rf2"):
        assert row["ops_per_s"] > 0 and row["ops"] == len(_ws()[workload][1])


def test_a_failure_in_the_middle_of_read_modify_write_leaves_no_partial_write_on_sqlite(sqlite_engine):
    """#547: the check the adapter jobs run (`table_cli.py txncheck`) on an engine whose transaction is known to work. The first write has been sent when the second fails."""
    eng, store, run = sqlite_engine
    eng.open(store, run, True)
    got = cells.rollback_check(eng, _ws())
    eng.close()
    assert got["status"] == "ok" and got["writes_sent"] == 2 and got["before"] == got["after"], got


def test_the_rollback_check_sees_a_class_that_does_not_roll_back(sqlite_engine):
    """The control of the check: the same engine with a rollback that does nothing leaves the first write behind, and the check says so."""
    eng, store, run = sqlite_engine
    eng.open(store, run, True)
    eng.rollback = lambda: eng.commit()  # a class that keeps what was written
    got = cells.rollback_check(eng, _ws())
    eng.close()
    assert got["status"] == "error" and "partial write" in got["error"], got


def test_the_rollback_check_fails_when_the_rollback_request_fails(sqlite_engine):
    """A rollback that raises must not pass the check: the state reads after it may not see the open transaction's write (#547 review)."""
    eng, store, run = sqlite_engine
    eng.open(store, run, True)
    real = eng.rollback

    def broken():
        real()
        raise RuntimeError("abort request failed")

    eng.rollback = broken
    got = cells.rollback_check(eng, _ws())
    eng.close()
    assert (
        got["status"] == "error"
        and "rollback request failed" in got["error"]
        and "abort request failed" in got["error"]
    ), got


def test_a_class_without_a_transaction_is_not_rolled_back():
    """CrateDB and Elasticsearch say `has_txn = False`: a failure goes on as it is, and `rollback` is not called on an engine that has none."""
    calls = []

    class NoTxn(engines.Engine):
        name = "notxn"
        has_txn = False

        def begin(self):
            calls.append("begin")

        def commit(self):
            calls.append("commit")

        def rollback(self):
            calls.append("rollback")

    with pytest.raises(RuntimeError):
        with cells.transaction(NoTxn()):
            raise RuntimeError("boom")
    assert calls == ["begin"]


def test_a_wrong_state_is_reported_wrong(sqlite_engine):
    eng, store, run = sqlite_engine
    cell = {
        "backend": "sqlite",
        "lane": cells.LANE_OLTP,
        "scale": "t",
        "workload": "update",
        "durability_class": "bounded",
    }
    eng.open(store, run, True)
    real = eng.exec
    eng.exec = lambda sql, params=(): (
        None if sql.startswith("UPDATE customer") else real(sql, params)
    )  # a write that does nothing
    row = cells.run_oltp(eng, cell, _ws(), dict(cell))
    eng.close()
    assert row["answer_ok"] is False


def test_read_runs_leave_the_store_untouched_and_write_runs_work_on_a_copy(sqlite_engine, tmp_path):
    eng, store, run = sqlite_engine
    before = core.sha256_file(os.path.join(store, "tpch.sqlite"))
    cell = {
        "backend": "sqlite",
        "lane": cells.LANE_OLTP,
        "scale": "t",
        "workload": "delete",
        "durability_class": "bounded",
    }
    eng2 = engines.SQLiteEngine(durability="bounded")
    eng2.open(store, run, True)
    assert eng2.settings()["synchronous"] == "NORMAL" and eng2.settings_ok()[0]
    cells.run_oltp(eng2, cell, _ws(), dict(cell))
    eng2.close()
    assert core.sha256_file(os.path.join(store, "tpch.sqlite")) == before


def test_execute_writes_one_row_with_the_covariates(sqlite_engine):
    eng, store, run = sqlite_engine
    cell = {"backend": "sqlite", "lane": cells.LANE_OLAP, "scale": "t", "workload": "q06", "durability_class": "-"}
    queries = {
        6: {
            "stmts": [
                "select sum(l_extendedprice * l_discount) as revenue from lineitem where l_shipdate >= date '1994-01-01' and l_discount between .06 - 0.01 and .06 + 0.01"
            ],
            "limit": None,
        }
    }
    forms = {"q06": {"form": "interval-precision+fold-date-arith+fold-literal-arith", "outcome": "rewrite"}}
    got = []
    cells.execute(cell, eng, store, run, forms, queries, {}, None, None, "0", lambda row, hard: got.append(row))
    row = got[0]
    assert row["outcome"] == "rewrite" or row["outcome"] == "wrong"  # no reference at all here: answer_ok is None
    assert (
        row["engine_version"].startswith("sqlite ") and row["iters"] == core.W_TIMED and row["metrics"]["median_ms"] > 0
    )
    assert {"wall_s", "cpu_s", "maxrss_mib", "foreign_cores_mean", "claim_cpus", "harness", "cold_ms"} <= set(row)


def test_a_form_that_errors_is_a_result_with_its_error_text(sqlite_engine):
    eng, store, run = sqlite_engine
    cell = {"backend": "sqlite", "lane": cells.LANE_OLAP, "scale": "t", "workload": "q01", "durability_class": "-"}
    queries = {1: {"stmts": ["select from from lineitem"], "limit": None}}
    got = []
    cells.execute(
        cell,
        eng,
        store,
        run,
        {"q01": {"form": "suite", "outcome": "answered"}},
        queries,
        {},
        None,
        None,
        "0",
        lambda row, hard: got.append(row),
    )
    assert got[0]["outcome"] == "cannot express" and "syntax" in got[0]["error"].lower() and got[0]["metrics"] == {}


def test_a_cell_without_a_form_is_a_row_with_what_was_tried(sqlite_engine):
    eng, store, run = sqlite_engine
    cell = {"backend": "sqlite", "lane": cells.LANE_OLAP, "scale": "t", "workload": "q02", "durability_class": "-"}
    got = []
    forms = {"q02": {"outcome": "cannot express", "error": "no JOIN", "tried": [{"form": "suite", "status": "error"}]}}
    cells.execute(cell, eng, store, run, forms, {}, {}, None, None, "0", lambda row, hard: got.append(row))
    assert got[0]["outcome"] == "cannot express" and got[0]["tried"] and got[0]["error"] == "no JOIN"


def test_workset_is_seeded_and_shaped(tmp_path):
    d, u = tmp_path / "data", tmp_path / "updates"
    d.mkdir()
    u.mkdir()
    (d / "orders.tbl").write_text("".join(f"{k}|1|O|1.00|1996-01-01|x|y|0|c|\n" for k in range(1, 3001, 2)))
    (d / "customer.tbl").write_text("".join(f"{k}|n|a|0|p|1.00|b|c|\n" for k in range(1, 1501)))
    for n in (1, 2):
        (u / f"orders.tbl.u{n}").write_text(
            "".join(f"{100000 + n * 10 + k}|1|O|1.00|1997-01-01|x|y|0|c|\n" for k in range(30))
        )
        (u / f"lineitem.tbl.u{n}").write_text(
            "".join(
                f"{100000 + n * 10 + k}|1|1|1|1.00|1.00|0.05|0.01|N|O|1997-01-01|1997-01-01|1997-01-01|x|AIR|c|\n"
                for k in range(30)
            )
        )
        (u / f"delete.{n}").write_text("".join(f"{k}|\n" for k in range(1, 41, 2)))
    a, b = tpch.workset(str(d), str(u)), tpch.workset(str(d), str(u))
    assert a == b
    for k in ("point_read", "update", "read_modify_write", "insert", "delete"):
        warm, timed = a[k]
        assert warm and timed and not set(map(str, warm)) & set(map(str, timed))
    assert len(a["point_read"][1]) == 1000 and len(a["point_read"][0]) == 100
    assert len(a["tpch_rf1"]) == 30 and a["tpch_rf1"][0][1] and len(a["tpch_rf2"]) == 20


# ---------------------------------------------------------------- the guide's commands parse


def _cli():
    import importlib.util

    spec = importlib.util.spec_from_file_location("tl_cli", os.path.join(TL, "table_cli.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_every_command_of_the_guide_section_parses_with_the_real_parser():
    import shlex

    guide = open(os.path.join(HERE, "..", "docs", "reproduce.md"), encoding="utf-8").read()
    sec = guide.split("### table_lanes: the table lanes")[1].split("\n### ")[0]
    study = re.search(r'^STUDY="([^"]+)"', sec, re.M).group(1)
    cmds = [ln for ln in sec.splitlines() if "$TL " in ln]
    assert len(cmds) >= 6
    cli = _cli()
    seen = set()
    for ln in cmds:
        for part in re.findall(r"\$TL (.+?)(?:;|\s+#|$)", ln):
            text = part.replace("$ARGS", "--data-root /d --work /w").replace("$STUDY", study).replace("$b", "sqlite")
            a = cli.parser().parse_args(shlex.split(text))
            seen.add(a.cmd)
    assert {"check-data", "prepare", "load", "qualify", "solo", "plan", "parallel", "analyze"} <= seen
    assert "smoke.sh" in sec and os.path.isfile(os.path.join(TL, "smoke.sh"))


def test_smoke_script_parses_and_stays_on_the_cpus_it_is_given():
    import subprocess

    path = os.path.join(TL, "smoke.sh")
    assert subprocess.run(["bash", "-n", path]).returncode == 0
    text = open(path).read()
    assert 'taskset -c "$CPUS"' in text and "nice -n 19" in text and "--allow-foreign" in text


def test_arcadedb_runs_a_bare_statement_in_its_own_transaction():
    class Db:
        def __init__(self):
            self.calls = []

        def begin(self):
            self.calls.append("begin")

        def commit(self):
            self.calls.append("commit")

        def rollback(self):
            self.calls.append("rollback")

        def command(self, lang, sql, *p):
            self.calls.append(sql)
            if sql == "BOOM":
                raise RuntimeError("x")

    e = engines.ArcadeEngine()
    e.db = Db()
    e.exec("UPDATE t SET a = 1")
    assert e.db.calls == ["begin", "UPDATE t SET a = 1", "commit"]
    e.db.calls.clear()
    e.exec("BEGIN")
    e.exec("UPDATE t SET a = 2")
    e.exec("COMMIT")
    assert e.db.calls == ["begin", "UPDATE t SET a = 2", "commit"]
    e.db.calls.clear()
    with pytest.raises(RuntimeError):
        e.exec("BOOM")
    assert e.db.calls == ["begin", "BOOM", "rollback"]


def test_the_claim_script_has_the_phases_the_guide_and_the_queue_use():
    import subprocess

    path = os.path.join(TL, "run_ab.sh")
    assert subprocess.run(["bash", "-n", path]).returncode == 0 and os.access(path, os.X_OK)
    text = open(path).read()
    for phase in ("check)", "load)", "qualify)", "solo)", "reuse)", "par)"):
        assert phase in text, phase
    assert "psycopg[binary]==" in text and "HUMEM_HOST_CPUS" in text and "--run-name" in text


# ---------------------------------------------------------------- the parallel pass is one shared queue (#378)


class _FakeClock:
    def __init__(self):
        self.now = 1000.0
        self.procs = []

    def time(self):
        return self.now

    def sleep(self, dt):
        self.now += dt


def _fake_children(monkeypatch, clock, durations):
    class FakeProc:
        def __init__(self, cmd, stdout=None, stderr=None, env=None):
            cell = json.loads(cmd[cmd.index("--cell-json") + 1])
            self.cmd, self.cpus = cmd, cmd[cmd.index("--cpus") + 1]
            self.start, self.end, self.returncode = clock.now, None, None
            self.dur = durations[cell["query"]]
            stdout.write("ROW " + json.dumps(dict(cell, outcome="answered", metrics={"median_ms": 1.0})) + "\n")
            stdout.flush()
            clock.procs.append(self)

        def poll(self):
            if self.end is None and clock.now >= self.start + self.dur:
                self.end, self.returncode = self.start + self.dur, 0
            return self.returncode

        def terminate(self):
            if self.end is None:
                self.end, self.returncode = clock.now, -15

        def wait(self, timeout=None):
            return self.returncode

        kill = terminate

    monkeypatch.setattr(driver, "time", clock)
    monkeypatch.setattr(driver.subprocess, "Popen", FakeProc)
    monkeypatch.setattr(driver, "_docker", lambda *a: [])
    monkeypatch.setattr(driver, "_docker_lines", lambda *a: [])
    monkeypatch.setattr(driver, "temp_gate", lambda *a, **k: (True, None))


def _queue_study(tmp_path, n_cells=8):
    def mk(q):
        return {
            "backend": "duckdb",
            "lane": "table_olap",
            "scale": "tpch_small",
            "workload": q,
            "query": q,
            "durability_class": "-",
        }

    cs = [mk(f"q{i:02d}") for i in range(n_cells)]
    st = [
        {"id": core.cell_id(c), "rss": 200.0, "io_rate": float(i), "cores": 1.0, "heat": 1.0, "wall": 0.5}
        for i, c in enumerate(cs)
    ]
    sched = core.build_schedule(st)
    ctx = {
        "work": str(tmp_path),
        "data_root": str(tmp_path),
        "mem_gb": 1,
        "solo_cpus": "0-11",
        "claim_cpus": "0-11",
        "nice": None,
        "run_name": "t",
        "queue": {"workers": "0-1/2-3/4-5", "budget_gb": 56, "margin_mb": 100},
        "no_cgroup": True,
    }
    return ctx, sched, cs


def test_parallel_pass_without_the_workers_config_refuses_to_start(tmp_path, monkeypatch):
    ctx, sched, cs = _queue_study(tmp_path)
    ctx["queue"] = {"workers": None, "budget_gb": 56, "margin_mb": 100}
    with pytest.raises(SystemExit, match="no default"):
        driver.parallel_pass(ctx, sched, cs, log=lambda *_: None)
    assert not os.path.exists(tmp_path / "rows.jsonl")


def test_parallel_pass_runs_the_shared_queue_on_equal_workers(tmp_path, monkeypatch):
    clock = _FakeClock()
    ctx, sched, cs = _queue_study(tmp_path)
    _fake_children(monkeypatch, clock, {c["query"]: 0.4 + 0.1 * i for i, c in enumerate(cs)})
    driver.parallel_pass(ctx, sched, cs, log=lambda *_: None)
    rows = core.read_rows(str(tmp_path / "rows.jsonl"))
    par = [r for r in rows if r["mode"] == "parallel"]
    q = json.load(open(tmp_path / "queue.json"))
    assert len(q["jobs"]) == 9 * 6 and q["config"]["workers"] == ["0-1", "2-3", "4-5"] and q["problems"] == []
    assert {r["cpus"] for r in par} == {"0-1", "2-3", "4-5"} and all(r["role"] == "data" for r in par)
    valid = {}
    for r in par:
        assert {"overlaps", "busy_fraction", "worker", "need_mb", "queue_job", "n_workers"} <= set(r) and r[
            "need_mb"
        ] == 300
        assert r["valid"]  # the load of a run is recorded, never a validity rule (#378)
        valid[core.row_key(r)] = valid.get(core.row_key(r), 0) + 1
    assert all(valid.get(core.cell_id(c), 0) >= 5 for c in cs) and valid.get(sched["aa"]["copy"], 0) >= 5
    # never two runs of one cell at once, and no filler rows any more
    for a in par:
        for b in par:
            if a is not b and core.row_key(a) == core.row_key(b):
                assert a["t1"] <= b["t0"] or b["t1"] <= a["t0"]
    assert not [r for r in rows if r.get("role") == "filler"]
    # no anchors, no drift checks: only queue runs, and the copy of the control cell is among them
    assert (
        {r["mode"] for r in rows} == {"parallel"}
        and any(r.get("aa_copy") for r in par)
        and not any(r.get("aa_copy") for r in par if core.cell_id(r) != sched["aa"]["cell"])
    )


def test_cells_with_only_the_cap_are_calibrated_first_and_then_queued_at_1_2_times_their_peak(tmp_path, monkeypatch):
    clock = _FakeClock()
    ctx, _, cs = _queue_study(tmp_path)
    ids = [core.cell_id(c) for c in cs]
    st = [
        {"id": i, "rss": 0.0 if k % 2 else 200.0, "io_rate": float(k), "cores": 1.0, "heat": 1.0, "wall": 1.0 + k}
        for k, i in enumerate(ids)
    ]
    sched = core.build_schedule(core.plan_stats(st, ids, 24))
    capped = sorted(c for c, v in sched["peak_source"].items() if v == "cap" and not c.endswith(core.AA_SUFFIX))
    assert len(capped) == 4 and all(sched["peaks_mb"][c] == 24 * 1024 for c in capped)
    _fake_children(monkeypatch, clock, {c["query"]: 0.4 + 0.1 * i for i, c in enumerate(cs)})
    monkeypatch.setattr(driver, "run_peak_mib", lambda row: 1000.0 + int(row["workload"][1:]))
    ctx = dict(ctx, queue={"workers": "0-1/2-3/4-5", "budget_gb": 56, "margin_mb": 100})
    res = driver.parallel_pass(ctx, sched, cs, log=lambda *_: None)
    rows = core.read_rows(str(tmp_path / "rows.jsonl"))
    cal = [r for r in rows if r["mode"] == "calibration"]
    assert sorted(core.cell_id(r) for r in cal) == capped and all(
        r["role"] == "calibration" for r in cal
    )  # once each, never data
    peaks = json.load(open(tmp_path / "peaks.json"))
    assert peaks == {c: 1000.0 + int(c.split("/")[-1][1:3]) for c in capped}
    q = json.load(open(tmp_path / "queue.json"))
    assert not [j for j in q["jobs"] if j["job"].startswith("c")] and q["config"]["budget_mb"] == 56 * 1024
    needs = {r["cell"] if "cell" in r else core.row_key(r): r["need_mb"] for r in rows if r["mode"] == "parallel"}
    for c in capped:
        assert needs[c] == math.ceil(1.2 * peaks[c]) + 100 and needs[c] < 24 * 1024
    assert needs[ids[0]] == 200 + 100  # a measured cell keeps its own peak
    assert not res["short"] and not res.get("broken")
    # a restart does not calibrate again
    n = len([r for r in core.read_rows(str(tmp_path / "rows.jsonl")) if r["mode"] == "calibration"])
    assert (
        driver.calibrate(ctx, driver.queue_config(ctx), sched, {core.cell_id(c): c for c in cs}, log=lambda *_: None)
        == peaks
    )
    assert len([r for r in core.read_rows(str(tmp_path / "rows.jsonl")) if r["mode"] == "calibration"]) == n


def test_a_served_engine_gets_the_runs_need_as_its_docker_memory_never_above_the_cap():
    import table_engines

    assert table_engines.docker_memory(24, {}) == "24g"
    assert table_engines.docker_memory(24, {"TABLELANES_MEM_LIMIT_MB": "1300"}) == "1300m"
    assert table_engines.docker_memory(24, {"TABLELANES_MEM_LIMIT_MB": "99999"}) == f"{24 * 1024}m"


def test_the_second_registration_links_the_first_and_keeps_its_constants():
    v2 = open(os.path.join(TL, "PREREG-pass-2.md"), encoding="utf-8").read()
    assert "`PREREG-pass-1.md`" in v2 and "evidence-pass-2.md" in v2 and "#280" in v2 and "#281" in v2
    for text in (
        "`W=3`",
        "cap of 300 s",
        "`K_BOUND` 3.2",
        "floor 0.03",
        "limit 0.10",
        "`AA_BAND` 0.03",
        "10000 bootstrap",
        "20261203",
        "two top-ups",
        "348406.05",
        "0.97 to 1.03",
    ):
        assert text in v2, text
    assert (
        core.W_TIMED,
        core.CAP_S,
        core.K_BOUND,
        core.BOUND_MIN,
        core.BOUND_MAX,
        core.AA_BAND,
        core.BOOT,
        core.SEED,
        core.MAX_TOPUP,
    ) == (
        3,
        300,
        3.2,
        0.03,
        0.10,
        0.03,
        10000,
        20261203,
        2,
    )
    assert "—" not in v2
    __import__("table_evidence_pass_2")  # the evidence script parses and imports; it is run by hand on the result rows


def test_import_solo_checks_the_hash_and_copies_each_valid_solo_run_once(tmp_path):
    import argparse
    import table_cli as cli

    src, work = tmp_path / "old.jsonl", tmp_path / "work"
    work.mkdir()
    rows = [
        _row("q01", "solo", 10.0, run_id="a"),
        _row("q01", "solo", 11.0, run_id="b", valid=False),
        _row("q01", "anchor", 12.0, run_id="c"),
        _row("q01", "solo", 10.5, run_id="d", role="filler"),
    ]
    for r in rows:
        core.append_row(str(src), r)
    sha = core.sha256_file(str(src))
    ns = argparse.Namespace(source=str(src), source_sha256=sha, work=str(work))
    assert cli.cmd_import_solo(ns) == 0 and [r["run_id"] for r in core.read_rows(str(work / "rows.jsonl"))] == ["a"]
    assert (
        cli.cmd_import_solo(ns) == 0 and len(core.read_rows(str(work / "rows.jsonl"))) == 1
    )  # a second import adds nothing
    assert cli.cmd_import_solo(argparse.Namespace(source=str(src), source_sha256="0" * 64, work=str(work))) == 2


def test_the_kit_of_the_second_pass_builds_verifies_and_knows_its_claims(tmp_path):
    import subprocess

    kit = os.path.join(TL, "kit-pass-2")
    for f in ("build.sh", "run_ab.sh"):
        assert subprocess.run(["bash", "-n", os.path.join(kit, f)]).returncode == 0
    out = str(tmp_path / "kit")
    r = subprocess.run(["bash", os.path.join(kit, "build.sh"), "HEAD", out, "0" * 64], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert subprocess.run(["sha256sum", "--quiet", "-c", "SHA256SUMS"], cwd=out).returncode == 0
    assert (
        "TL_SOLO_SHA256=" + "0" * 64 in open(os.path.join(out, "config.env")).read()
        and "@" not in open(os.path.join(out, "README.txt")).read().split("Harness commit")[1][:50]
    )
    wrapper = open(os.path.join(out, "run_ab.sh")).read()
    harness = open(os.path.join(out, "repo", "experiments", "table_lanes", "run_ab.sh")).read()
    for ph in ("check", "load", "qualify", "reuse", "plan", "parallel", "analyze"):
        assert f"  {ph})" in harness, ph  # every phase the wrapper hands over exists in the harness
    for claim in (
        "check",
        "load",
        "qualify",
        "reuse",
        "plan",
        "par-r1",
        "par-r2-5",
        "par-r6-10",
        "par-r11-15",
        "par-r16-20",
        "analyze",
    ):
        assert re.search(rf"(^|[|\s]){claim}[|)]", wrapper, re.M), claim
    assert "ROUNDS=16-20" in wrapper and "ONLY=q17" in wrapper
    assert (
        subprocess.run(
            ["bash", os.path.join(out, "run_ab.sh")], capture_output=True, env=dict(os.environ, OUT="nonsense"), cwd=out
        ).returncode
        == 2
    )


# ---------------------------------------------------------------- durability: the class `bounded` and the `strict` check cell (design 3.0 and 6.6, #354)

DESIGN = open(os.path.join(HERE, "..", "docs", "next-design.md"), encoding="utf-8").read()
DESIGN_NAME = {
    "humemdb": "HumemDB",
    "sqlite": "SQLite (also under sqlite-vec)",
    "duckdb": "DuckDB",
    "postgresql": "PostgreSQL (all variants)",
    "arcadedb_embedded": "ArcadeDB (embedded and served)",
    "cratedb": "CrateDB",
    "mongodb": "MongoDB",
    "arangodb": "ArangoDB",
    "surrealdb": "SurrealDB served",
    "surrealdb_embedded": "SurrealDB embedded",
    "arcadedb_server": "ArcadeDB (embedded and served)",
}


def _design_rows(header_word):
    """Rows {engine label: [cells]} of the generated table of 6.6 whose header holds `header_word` (the settings table or the loss window table)."""
    block = DESIGN.split("<!-- BEGIN GENERATED: bounded tables -->")[1].split("<!-- END GENERATED: bounded tables -->")[
        0
    ]
    out = {}
    for table in block.strip().split("\n\n"):
        lines = table.splitlines()
        if header_word in lines[0]:
            for ln in lines[2:]:
                cols = [c.strip() for c in ln.strip().strip("|").split("|")]
                out[cols[0]] = cols
    assert out, header_word
    return out


def _fake_engine(cls, **settings):
    """An engine whose read-back is the given dict, for the row fields (no engine runs)."""
    eng = cls()
    eng.settings = lambda: dict(settings)
    return eng


def test_the_default_class_is_bounded_and_strict_is_the_check_class():
    assert bc.CLASSES == ("bounded", "strict") and bc.DEFAULT_CLASS == "bounded"
    for name, cls in engines.ENGINES.items():
        assert cls().durability == "bounded", name
        assert cls(durability="strict").durability == "strict", name
        for bad in ("relaxed", "off", ""):
            with pytest.raises(ValueError, match="bounded"):
                cls(durability=bad)
    assert engines.SQLiteEngine().expected_settings() == {
        "synchronous": "NORMAL"
    } and engines.SQLiteEngine.CLASS_SETTINGS["bounded"] == {
        "journal_mode": "WAL",
        "synchronous": "NORMAL",
    }
    assert engines.SQLiteEngine(durability="strict").expected_settings() == {
        "synchronous": "FULL"
    } and engines.SQLiteEngine.CLASS_SETTINGS["strict"] == {
        "journal_mode": "WAL",
        "synchronous": "FULL",
    }
    pg, pg_strict = engines.PostgresEngine(), engines.PostgresEngine(durability="strict")
    assert {k: pg.expected_settings()[k] for k in ("synchronous_commit", "fsync", "wal_writer_delay")} == {
        "synchronous_commit": "off",
        "fsync": "on",
        "wal_writer_delay": "200ms",
    }
    assert (pg_strict.expected_settings()["synchronous_commit"], pg_strict.expected_settings()["fsync"]) == ("on", "on")
    assert engines.ArcadeEngine().expected_settings() == {"txWalFlush": 0} and engines.ArcadeEngine(
        durability="strict"
    ).expected_settings() == {"txWalFlush": 1}


def test_every_engine_class_takes_its_words_from_its_row_of_6_6_and_the_shared_module_matches_the_page():
    """The words of 6.6 live in `bounded_class` (whose own test parses the page); the engine classes name their row and add only what they read back."""
    settings, windows = _design_rows("setting (timed)"), _design_rows("Loss window")
    for name, cls in engines.ENGINES.items():
        label = DESIGN_NAME[name]
        assert bc.ROWS[cls.DESIGN_ROW]["label"] == label, name
        assert (
            bc.ROWS[cls.DESIGN_ROW]["window"] == windows[label][1]
            and bc.ROWS[cls.DESIGN_ROW]["fits_1s"] == windows[label][2]
        ), name
        assert cls.has_check_cell() == (bc.flag_of(cls.DESIGN_ROW) is None), name
    for token in ("synchronous=NORMAL", "synchronous_commit=off", "txWalFlush=0"):
        assert any(token in row[1] for row in settings.values()), token
    assert {n: c.has_check_cell() for n, c in engines.ENGINES.items()} == {
        "sqlite": True,
        "duckdb": False,
        "postgresql": True,
        "arcadedb_embedded": True,
        "cratedb": True,
        "mongodb": True,
        "arangodb": True,
        "surrealdb": True,
        "surrealdb_embedded": True,
        "arcadedb_server": True,
        "humemdb": True,
    }


def test_a_write_row_says_the_class_the_setting_as_read_back_the_window_and_the_flag(sqlite_engine):
    eng, store, run = sqlite_engine
    rows = {}
    for klass in ("bounded", "strict"):
        e = engines.SQLiteEngine(durability=klass)
        cell = {
            "backend": "sqlite",
            "lane": cells.LANE_OLTP,
            "scale": "t",
            "workload": "update",
            "durability_class": klass,
        }
        got = []
        cells.execute(cell, e, store, run + klass, {}, None, _ws(), None, None, "0", lambda row, hard: got.append(row))
        rows[klass] = got[0]
    b, st = rows["bounded"], rows["strict"]
    assert (b["durability_class"], b["durability_readback"]) == (
        "bounded",
        {"journal_mode": "WAL", "synchronous": "NORMAL"},
    ) and st["durability_readback"] == {
        "journal_mode": "WAL",
        "synchronous": "FULL",
    }
    assert (
        b["loss_window"].startswith("until the next WAL checkpoint")
        and b["loss_window_fits_1s"] == "no"
        and b["durability_flag"] is None
    )
    assert (
        st["loss_window"].startswith("none")
        and st["loss_window_fits_1s"] == "yes"
        and b["durability_design_row"] == "SQLite (also under sqlite-vec)"
    )
    assert (
        b["durability_setting"] == "WAL, `synchronous=NORMAL`" and st["durability_setting"] == "WAL, `synchronous=FULL`"
    )
    assert b["settings_ok"] and st["settings_ok"] and b["outcome"] == st["outcome"] == "answered"


def test_a_read_row_has_no_class_and_no_durability_fields(sqlite_engine):
    eng, store, run = sqlite_engine
    cell = {
        "backend": "sqlite",
        "lane": cells.LANE_OLTP,
        "scale": "t",
        "workload": "point_read",
        "durability_class": "-",
    }
    got = []
    cells.execute(cell, eng, store, run, {}, None, _ws(), None, None, "0", lambda row, hard: got.append(row))
    assert got[0]["durability_class"] == "-" and "durability_setting" not in got[0] and "loss_window" not in got[0]
    assert got[0]["settings"]["synchronous"] == "NORMAL"  # a read runs in the one class of the study


def test_a_setting_that_did_not_take_makes_the_cell_not_run(sqlite_engine, monkeypatch):
    eng, store, run = sqlite_engine
    e = engines.SQLiteEngine(durability="bounded")
    real = e.settings
    e.settings = lambda: dict(
        real(), synchronous="FULL"
    )  # the PRAGMA did not take: the engine answers the strict setting
    cell = {
        "backend": "sqlite",
        "lane": cells.LANE_OLTP,
        "scale": "t",
        "workload": "update",
        "durability_class": "bounded",
    }
    got = []
    cells.execute(cell, e, store, run, {}, None, _ws(), None, None, "0", lambda row, hard: got.append(row))
    assert got[0]["outcome"] == "not run" and got[0]["settings_ok"] is False and "synchronous" in got[0]["error"]
    assert got[0]["durability_readback"]["synchronous"] == "FULL"  # the row keeps what the engine answered


def test_an_engine_with_no_relaxed_setting_is_flagged_stricter_and_has_one_cell():
    duck = _fake_engine(engines.DuckDBEngine, fsync="at commit")
    f = duck.durability_fields()
    assert (
        f["durability_flag"] == "stricter"
        and f["durability_class"] == "bounded"
        and f["loss_window"] == "none: syncs at every commit"
    )
    assert (
        f["durability_setting"] == "none: no relaxed setting"
        and f["durability_readback"] == {}
        and f["loss_window_fits_1s"] == "not applicable"
    )
    assert not engines.DuckDBEngine.has_check_cell()
    cs = cells.cell_list(["duckdb"], "tpch_small")
    assert {c["durability_class"] for c in cs if c["workload"] == "read_modify_write"} == {"bounded"} and len(
        cs
    ) == 22 + 1 + 6


def test_a_class_that_cannot_be_reached_is_flagged_and_has_one_cell():
    class Unreachable(engines.Engine):
        name = "unreachable"
        DESIGN_ROW = "lancedb"  # design 6.6: class unreachable

    e = Unreachable()
    e.settings = lambda: {}
    f = e.durability_fields()
    assert (
        f["durability_flag"] == "class unreachable"
        and f["loss_window"].startswith("not verified")
        and not Unreachable.has_check_cell()
    )


def test_the_probe_and_the_sync_count_run_for_the_in_process_engines_and_not_for_a_served_one(tmp_path, monkeypatch):
    """`durability_check`: the read-back from the opened engine at each class (real SQLite), the count against the rule of the class (a fake tracer here)."""
    seen = []

    def fake_count(code, commits, workdir, cpus="14,15"):
        seen.append(("strict" if "durability='strict'" in code or "durability='strict'" in code else "bounded"))
        return {"calls": 0 if seen[-1] == "bounded" else commits, "commits": commits, "tracer": "fake"}

    monkeypatch.setattr(bc, "count_sync_calls", fake_count)
    out = cells.durability_check("sqlite", "0", str(tmp_path), 50, log=lambda *_: None)
    assert list(out) == ["bounded", "strict"] and seen == ["bounded", "strict"]
    assert (
        out["bounded"]["row_fields"]["durability_readback"] == {"journal_mode": "WAL", "synchronous": "NORMAL"}
        and out["strict"]["row_fields"]["durability_readback"]["synchronous"] == "FULL"
    )
    assert (
        out["bounded"]["settings_ok"]
        and out["strict"]["settings_ok"]
        and out["bounded"]["sync_check"]["status"] == out["strict"]["sync_check"]["status"] == "ok"
    )
    # a bounded setting that did not take (one call per commit) fails the check, and a strict one with no calls and no group commit fails too
    monkeypatch.setattr(
        bc,
        "count_sync_calls",
        lambda code, commits, workdir, cpus="14,15": {
            "calls": commits if "'bounded'" in code else 0,
            "commits": commits,
        },
    )
    bad = cells.durability_check("sqlite", "0", str(tmp_path), 50, log=lambda *_: None)
    assert bad["bounded"]["sync_check"]["status"] == "failed" and bad["strict"]["sync_check"]["status"] == "failed"
    assert (
        not engines.ENGINES["duckdb"].has_check_cell()
    )  # stricter: one class, held to the strict rule (the child needs the duckdb package, which CI does not install)
    assert cells.durability_check("postgresql", "0", str(tmp_path), 50, log=lambda *_: None)["status"] == "not run"


def test_the_durability_command_exists_in_both_kits():
    import table_cli

    assert table_cli.parser().parse_args(["durability", "--work", "/w", "--backend", "sqlite"]).cmd == "durability"


def test_the_check_cell_is_read_modify_write_at_strict_for_engines_with_a_relaxed_setting_at_the_small_size_only():
    for b in ("sqlite", "postgresql", "arcadedb_embedded"):
        cs = cells.cell_list([b], "tpch_small")
        assert [c["durability_class"] for c in cs if c["workload"] == "read_modify_write"] == ["bounded", "strict"], b
        assert [c["workload"] for c in cs if c["durability_class"] == "strict"] == ["read_modify_write"], b
        assert core.is_check_cell(core.cell_id([c for c in cs if c["durability_class"] == "strict"][0]))
        assert len({core.cell_id(c) for c in cs}) == len(cs)
    assert [c["durability_class"] for c in cells.cell_list(["sqlite"], "tpch_sf0.01")] == [
        c["durability_class"] for c in cells.cell_list(["sqlite"], "tpch_small")
    ]  # the smoke scale has the cell
    assert not [c for c in cells.cell_list(["sqlite"], "tpch_large") if c["durability_class"] == "strict"]


def _solo_row(cid, i):
    backend, lane, scale, rest = cid.split("/")
    workload, klass = rest.split("@")
    return {
        "backend": backend,
        "lane": lane,
        "scale": scale,
        "workload": workload,
        "durability_class": klass,
        "mode": "solo",
        "role": "data",
        "valid": True,
        "outcome": "answered",
        "metrics": {"median_ms": 10.0 + i, "ops_per_s": 100.0 - i},
        "wall_s": 1.0 + i,
        "maxrss_mib": 10.0 + i,
        "cpu_s": 1.0,
        "io_blocks": 1,
    }


def test_the_check_cell_is_never_scheduled_in_the_parallel_pass(tmp_path):
    import argparse
    import table_cli

    ids = [f"{e}/table_oltp/tpch_small/w{i:02d}@bounded" for i, e in enumerate(("sqlite", "duckdb") * 8)] + [
        f"{e}/table_olap/tpch_small/q{i:02d}@-" for i, e in enumerate(("sqlite", "duckdb") * 10)
    ]
    ids.append("sqlite/table_oltp/tpch_small/read_modify_write@strict")
    for i, cid in enumerate(ids):
        core.append_row(str(tmp_path / "rows.jsonl"), _solo_row(cid, i))
    assert table_cli.cmd_plan(argparse.Namespace(work=str(tmp_path), allow_problems=True)) in (0, 1)
    sched = json.load(open(tmp_path / "schedule.json"))
    assert len(sched["classes"]) == len(ids) and "read_modify_write@strict" not in json.dumps(sched)
    assert [s["id"] for s in core.schedulable([{"id": i} for i in ids])] == ids[:-1]


def test_the_check_cell_runs_solo_three_times_and_the_other_cells_five(tmp_path, monkeypatch):
    runs = []

    class FakeRun:
        def __init__(self, cell, *a, **k):
            self.cell = cell

        def poll(self):
            return True

        def finish(self, ctx):
            runs.append(core.cell_id(self.cell))
            return dict(self.cell, outcome="answered")

    monkeypatch.setattr(driver, "Run", FakeRun)
    monkeypatch.setattr(driver, "judge", lambda row, ctx: None)
    monkeypatch.setattr(driver, "record", lambda ctx, row, reason: row)
    cs = [
        (c, True) for c in cells.cell_list(["sqlite"], "tpch_small") if c["workload"] in ("read_modify_write", "update")
    ]
    driver.solo_pass({"solo_cpus": "0"}, cs, log=lambda *_: None, check_reps=core.CHECK_RUNS)
    assert {cid: runs.count(cid) for cid in set(runs)} == {
        "sqlite/table_oltp/tpch_small/read_modify_write@strict": core.CHECK_RUNS,
        "sqlite/table_oltp/tpch_small/read_modify_write@bounded": core.N_RUNS,
        "sqlite/table_oltp/tpch_small/update@bounded": core.N_RUNS,
    }
    assert core.CHECK_RUNS == 3
    # the table lanes' own command passes the check count
    assert "check_reps=core.CHECK_RUNS" in open(os.path.join(TL, "table_cli.py")).read()


def test_the_server_flag_of_postgresql_follows_the_class(monkeypatch, tmp_path):
    started = []

    class Cx:
        def close(self):
            pass

    class Psy:
        @staticmethod
        def connect(**kw):
            return Cx()

    class Done:
        returncode = 0
        stdout = ""

    (tmp_path / "store").mkdir()
    (tmp_path / "store" / "store.json").write_text(json.dumps({"volume": "v", "image": engines.PG_IMAGE}))
    monkeypatch.setattr(engines, "_sh", lambda *a, **k: Done())
    monkeypatch.setattr(engines.subprocess, "run", lambda *a, **k: Done())
    for klass, want in (("bounded", "off"), ("strict", "on")):
        e = engines.PostgresEngine(durability=klass)
        e.psycopg = Psy
        e.port = 1
        e._start = lambda vol, data_dir=None, flags=(): started.append(flags) or Cx()
        e.open(str(tmp_path / "store"), str(tmp_path / "run"), True)
        assert started[-1] == ("-c", f"synchronous_commit={want}"), klass


@pytest.mark.parametrize("meta", [{"volume": "v", "image": "postgres@sha256:" + "1" * 64}, {"volume": "v"}])
def test_a_postgres_store_loaded_on_another_image_is_refused_before_it_is_cloned(tmp_path, monkeypatch, meta):
    """A PostgreSQL 18 golden store must not be started on the PostgreSQL 19 pin (humemai/mmdbbench#636): the open says to reload, and touches no docker."""
    (tmp_path / "store").mkdir()
    (tmp_path / "store" / "store.json").write_text(json.dumps(meta))
    calls = []
    monkeypatch.setattr(engines, "_sh", lambda *a, **k: calls.append(a))
    monkeypatch.setattr(engines.subprocess, "run", lambda *a, **k: calls.append(a))
    with pytest.raises(RuntimeError, match="reload the store"):
        engines.PostgresEngine(durability="strict").open(str(tmp_path / "store"), str(tmp_path / "run"), True)
    assert calls == []


def test_the_arcadedb_flag_follows_the_class_and_the_setting_is_read_from_the_opened_database():
    import bench_common

    for klass, flush in (("bounded", 0), ("strict", 1)):
        e = engines.ArcadeEngine(durability=klass)
        e.bc = bench_common
        assert f"-Darcadedb.txWalFlush={flush}" in e._kw()["jvm_kwargs"]["jvm_args"], klass

        class Row:
            def get(self, k):
                return [{"key": "arcadedb.txWalFlush", "value": str(flush)}]

        class Res:
            def first(self):
                return Row()

        class Db:
            def query(self, lang, sql):
                assert "schema:database" in sql
                return Res()

        e.db = Db()
        assert e.tx_wal_flush() == flush and e.settings_ok()[0], klass
    wrong = engines.ArcadeEngine(durability="bounded")
    wrong.bc = bench_common
    wrong.db = Db()  # answers 1 (the strict setting) at the class bounded
    assert wrong.settings_ok() == (False, {"txWalFlush": (1, 0)})
    assert (
        "ALTER DATABASE arcadedb" not in open(os.path.join(TL, "table_engines.py")).read()
    )  # a read-back right after ALTER is not proof (design 6.6)


def test_the_durability_rows_of_the_prereg_are_the_generated_block_of_design_6_6():
    """The rows are never typed: the shared module regenerates them from the design and the PREREG must hold exactly that block."""
    keys = ["arcadedb", "duckdb", "humemdb", "postgresql", "sqlite"]
    assert bc.generated_block(keys) in PREREG and bc.splice(PREREG, keys) == PREREG


def test_the_registration_names_the_bounded_settings_the_check_cell_and_the_flag():
    for token in (
        "`synchronous=NORMAL` (class `bounded`",
        "`synchronous_commit=off` and `fsync=on` (class `bounded`",
        "`txWalFlush=0` (class `bounded`",
        "`read_modify_write` at `strict`",
        "`stricter`",
        "loss window",
    ):
        assert token in PREREG, token
    assert (
        "#354" not in PREREG
        and "still name the `strict` settings" not in PREREG
        and "class `strict`, set explicitly" not in PREREG
    )


def test_an_engine_class_that_declares_no_durability_puts_no_durability_fields_on_a_row(tmp_path):
    """The other kits build on these classes and on `run_envelope`; an engine class that states nothing about its settings must not get the fields of this kit."""

    class Quiet(engines.Engine):
        name = "quiet"

        def open(self, store, run_dir, writable):
            pass

        def version(self):
            return "quiet 1"

    assert (
        not Quiet.declares_durability()
        and engines.SQLiteEngine.declares_durability()
        and engines.DuckDBEngine.declares_durability()
    )
    got = []
    cell = {"backend": "quiet", "lane": "x", "scale": "s", "workload": "w", "durability_class": "strict"}
    cells.run_envelope(
        cell,
        Quiet(durability="strict"),
        str(tmp_path),
        str(tmp_path / "r"),
        "0",
        lambda row, hard: got.append(row),
        True,
        lambda row, on_cap: None,
    )
    assert (
        got[0]["settings_ok"] is True
        and "durability_setting" not in got[0]
        and "durability_flag" not in got[0]
        and got[0]["durability_class"] == "strict"
    )


def test_cratedb_class_is_registered_served_and_reads_the_class_back_from_the_engine():
    c = engines.ENGINES["cratedb"]
    assert c.klass == "served" and not c.has_txn and c.has_check_cell()
    assert c.CLASS_SETTINGS[engines.CLASS_STRICT] == {"translog.durability": "REQUEST"}
    assert c.CLASS_SETTINGS[engines.CLASS_BOUNDED] == {
        "translog.durability": "ASYNC",
        "translog.sync_interval_ms": 1000,
    }
    e = c(cpus="0-3", mem_gb=4, durability=engines.CLASS_STRICT)
    e.layout = {"shards": 4}
    assert e.expected_settings() == {"translog.durability": "REQUEST", "tables": 8, "shards": [4], "replicas": ["0"]}
    assert e.forms()[-1].endswith("fold-literal-arith") and "@sha256:" in __import__("table_engine_cratedb").CRATE_IMAGE
    assert e.is_syntax_error(Exception("ParsingException[line 1:16: missing 'AS' at '(']")) and not e.is_syntax_error(
        Exception("timeout")
    )


# ---------------------------------------------------------------- the classes whose engine does not take the lane's SQL (table_native.py, #328)


def test_mongodb_class_is_registered_served_reads_the_class_back_and_has_one_native_form():
    import table_engine_mongodb as tm
    import table_native as nat

    c = engines.ENGINES["mongodb"]
    assert c.klass == "served" and c.has_txn and c.TXN_CHECK and c.has_check_cell() and c.FORM == "mql"
    assert (
        c.CLASS_SETTINGS[engines.CLASS_STRICT]["write_concern_j"] is True
        and c.CLASS_SETTINGS[engines.CLASS_BOUNDED]["write_concern_j"] is False
    )
    e = c(cpus="0-3", mem_gb=3, durability=engines.CLASS_STRICT)
    assert (
        e.forms() == ["mql"]
        and e.expected_settings()["write_concern_j"] is True
        and e.expected_settings()["wiredTigerCacheSizeGB"] == 1.0
    )
    assert e.is_syntax_error(nat.CannotExpress("x")) and not e.is_syntax_error(
        RuntimeError("an error of the server is an error, not a limit")
    )
    # the image is the pin of the document lanes, by digest
    doc = open(os.path.join(HERE, "document_lanes", "document_engine_mongodb.py"), encoding="utf-8").read()
    assert re.search(r'"(mongo@sha256:[0-9a-f]{64})"', doc).group(1) == tm.MONGO_IMAGE


def test_every_tpch_query_has_a_mongodb_pipeline_of_known_stages_over_the_eight_tables():
    import table_mongo_queries as mq

    assert sorted(mq.QUERIES) == list(range(1, 23))
    for n, (coll, pipe, cols, scalar, tokens) in mq.QUERIES.items():
        assert coll in tpch.TABLES and cols and tokens, n
        json.dumps(pipe)

        def walk(stages):
            for st in stages:
                assert len(st) == 1 and next(iter(st)) in mq.STAGES, (n, st)
                if "$lookup" in st:
                    assert st["$lookup"]["from"] in tpch.TABLES, n
                    walk(st["$lookup"].get("pipeline", []))

        walk(pipe)
        last = pipe[-1].get("$project") or {}
        assert scalar == (n in (6, 14, 17, 19)), n
        if "$project" in pipe[-1]:
            assert set(cols) <= set(last), (n, set(cols) - set(last))


def test_a_translation_refuses_a_query_text_with_other_parameters_and_folds_dates_like_the_rule():
    import table_native as nat

    nat.check_params(
        1,
        ["SELECT x FROM t WHERE d <= date '1998-12-01' - interval '90' day (3)"],
        ["'1998-12-01'", "interval '90' day"],
    )
    with pytest.raises(ValueError, match="parameters"):
        nat.check_params(1, ["select 1 where d <= date '1998-12-01' - interval '60' day"], ["interval '90' day"])
    assert (
        nat.date_plus("1993-07-01", months=3) == "1993-10-01"
        and nat.date_plus("1998-12-01", days=-90) == "1998-09-02"
        and nat.date_plus("1995-09-01", months=1) == "1995-10-01"
    )
    assert nat.to_rows([], ["a", "b"], True) == [(None, None)] and nat.to_rows([], ["a"], False) == []


def test_every_statement_of_the_oltp_cells_has_a_native_operation():
    import table_native as nat

    calls = []

    class Fake(nat.NativeMixin, engines.Engine):
        name = "fake"

        def begin(self):
            pass

        def commit(self):
            pass

        def op_insert(self, table, docs):
            calls.append(("insert", table, len(docs)))

        def op_get(self, table, keycol, key, col):
            calls.append(("get", table, keycol, col))
            return [(7,)]

        def op_inc(self, table, col, delta, keycol, key):
            calls.append(("inc", table, col, delta))

        def op_delete(self, table, keycol, key):
            calls.append(("delete", table, keycol))

        def op_count_in(self, table, col, keys):
            calls.append(("count_in", table))
            return 0

        def op_aggregates(self, table, cols):
            calls.append(("agg", table, tuple(cols)))
            return [0] * len(cols)

    order = ("1", "7", "O", "1.0", "1995-01-01", "p", "c", "0", "x")
    line = (
        "1",
        "1",
        "1",
        "1",
        "1",
        "1.0",
        "0.0",
        "0.0",
        "N",
        "O",
        "1995-01-01",
        "1995-01-01",
        "1995-01-01",
        "i",
        "m",
        "c",
    )
    ws = {w: ([], [1, 2]) for w in ("point_read", "update", "delete", "read_modify_write")}
    ws["insert"] = ([], [order])
    ws["tpch_rf1"] = [(order, [line])]
    ws["tpch_rf2"] = [1, 2]
    for w in ("point_read", "insert", "update", "delete", "read_modify_write", "tpch_rf1", "tpch_rf2"):
        cells.run_oltp(Fake(), {"workload": w}, ws, {})
    kinds = {c[0] for c in calls}
    assert kinds == {"insert", "get", "inc", "delete", "count_in", "agg"}, kinds
    with pytest.raises(nat.CannotExpress):
        nat.parse_statement("TRUNCATE orders")


def test_arangodb_class_is_registered_served_reads_the_class_back_and_has_an_aql_text_for_every_query():
    import table_arango_queries as aq
    import table_engine_arangodb as ta
    import table_mongo_queries as mq

    c = engines.ENGINES["arangodb"]
    assert c.klass == "served" and c.has_txn and c.TXN_CHECK and c.has_check_cell() and c.FORM == "aql"
    assert (
        c.CLASS_SETTINGS[engines.CLASS_STRICT]["waitForSync"] is True
        and c.CLASS_SETTINGS[engines.CLASS_BOUNDED]["waitForSync"] is False
    )
    e = c(cpus="0-3", mem_gb=3, durability=engines.CLASS_STRICT)
    assert e.forms() == ["aql"] and e.expected_settings() == {
        "waitForSync": True,
        "rocksdb.sync-interval": 100,
        "collections": 8,
    }
    assert sorted(aq.AQL) == list(range(1, 23))
    for n, text in aq.AQL.items():
        assert text.lstrip().startswith(("FOR", "LET")) and "RETURN [" in text, n
        for coll in re.findall(r"\bIN (\w+)\b", text):
            assert (
                coll in tpch.TABLES
                or coll in ("rows", "q", "cands", "rev", "codes")
                or coll.isupper()
                or coll[0] == "["
            ), (n, coll)
    # the image is the pin of the document lanes, by digest
    doc = open(os.path.join(HERE, "document_lanes", "document_engine_arangodb.py"), encoding="utf-8").read()
    assert re.search(r'"(arangodb@sha256:[0-9a-f]{64})"', doc).group(1) == ta.ARANGO_IMAGE
    assert mq.QUERIES[1][4]  # the parameters the AQL texts rely on are those of the MQL translation


def test_surrealdb_class_is_registered_served_reads_the_class_back_and_has_a_surrealql_text_for_every_query():
    import table_engine_surrealdb as ts
    import table_surreal_queries as sq

    c = engines.ENGINES["surrealdb"]
    assert c.klass == "served" and c.has_txn and c.TXN_CHECK and c.has_check_cell() and c.FORM == "surrealql"
    assert c.CLASS_SETTINGS[engines.CLASS_BOUNDED] == {
        "sync_mode": "background syncing on interval",
        "wal_flush_interval_ms": 1000,
    }
    assert c.CLASS_SETTINGS[engines.CLASS_STRICT] == {"sync_mode": "every transaction commit"}
    e = c(cpus="0-3", mem_gb=3, durability=engines.CLASS_STRICT)
    assert e.forms() == ["surrealql"] and e.expected_settings() == {"sync_mode": "every transaction commit"}
    assert sorted(sq.SURREALQL) == list(range(1, 23))
    for n, text in sq.SURREALQL.items():
        assert text.lstrip().startswith(("SELECT", "RETURN")) and "JOIN" not in text.upper().replace("JOINED", ""), n
        assert text.count("(") == text.count(")") and text.count("{") == text.count("}"), n
    # the record id of a row is its primary key: the value, or the array of both columns
    assert ts.record_key("orders", {"o_orderkey": 7}) == 7 and ts.record_key(
        "lineitem", {"l_orderkey": 7, "l_linenumber": 2}
    ) == [7, 2]
    # the image is the pin of the document lanes, by digest
    doc = open(os.path.join(HERE, "document_lanes", "document_engine_surrealdb.py"), encoding="utf-8").read()
    assert re.search(r'"(surrealdb/surrealdb@sha256:[0-9a-f]{64})"', doc).group(1) == ts.SURREAL_IMAGE


def test_surrealdb_class_sends_the_writes_of_a_transactional_cell_as_one_transaction_block():
    """#547: between `begin` and `commit` the writes are collected and sent as one BEGIN .. COMMIT query with the variables renamed per statement; `rollback` sends nothing."""
    import table_engine_surrealdb as ts

    sent = []

    class Cx:
        def query(self, sql, vars=None):
            sent.append((sql, vars))
            return type("B", (), {"execute": staticmethod(lambda: [[]])})()

        def query_raw(self, sql, vars=None):
            sent.append((sql, vars))
            return {"id": "x", "result": [{"result": None, "status": "OK"}]}

    e = ts.SurrealEngine(cpus="0-3", mem_gb=3)
    e.cx = Cx()
    e.op_inc("orders", "o_totalprice", 1, "o_orderkey", 5)  # outside a transaction: sent at once
    assert len(sent) == 1 and "BEGIN" not in sent[0][0]
    e.begin()
    e.op_inc("orders", "o_totalprice", 1, "o_orderkey", 5)
    e.op_inc("customer", "c_acctbal", -1, "c_custkey", 2)
    e.op_insert("region", [{"r_regionkey": 1, "r_name": "x", "r_comment": "c"}])
    assert len(sent) == 1
    e.commit()
    assert len(sent) == 2
    sql, vars = sent[1]
    assert sql.startswith("BEGIN TRANSACTION;") and sql.endswith("COMMIT TRANSACTION;") and sql.count(";") == 5
    assert "$d0" in sql and "$k0" in sql and "$d1" in sql and "$k1" in sql and "$docs2" in sql
    assert vars["d0"] == 1 and vars["k0"] == 5 and vars["d1"] == -1 and vars["k1"] == 2 and "docs2" in vars
    e.begin()
    e.op_delete("orders", "o_orderkey", 9)
    e.rollback()
    e.commit()
    assert len(sent) == 2 and e._buf is None
    # the read of a cell is part of the block: a LET, and the next write uses its variable
    e.begin()
    r = e.fetch("SELECT o_custkey FROM orders WHERE o_orderkey = ?", (7,))
    e.exec("UPDATE customer SET c_acctbal = c_acctbal - 1 WHERE c_custkey = ?", (e.key_value(r[0][0]),))
    assert len(sent) == 2
    e.commit()
    sql, vars = sent[2]
    assert (
        "LET $r0 = (SELECT VALUE o_custkey FROM orders WHERE o_orderkey = $k0)[0];" in sql
        and "c_custkey = $r0" in sql
        and "$k1" not in sql
    )
    assert vars == {"k0": 7, "d1": -1}


def test_surrealdb_class_checks_every_statement_result_of_a_block():
    """#547 review: `query()` looks at the first statement only; a block the server cancelled must raise, and only the injected THROW counts as proof of a rollback."""
    import table_engine_surrealdb as ts

    ok = {"id": "x", "result": [{"result": None, "status": "OK"}, {"result": [], "status": "OK"}]}
    thrown = {
        "id": "x",
        "result": [
            {"result": None, "status": "OK"},
            {"details": {"kind": "NotExecuted"}, "kind": "Query", "result": "not executed", "status": "ERR"},
            {"kind": "Thrown", "result": "An error occurred: injected failure", "status": "ERR"},
            {"details": {"kind": "NotExecuted"}, "kind": "Query", "result": "Cannot COMMIT", "status": "ERR"},
        ],
    }

    class Cx:
        def __init__(self, resp):
            self.resp = resp

        def query_raw(self, sql, vars=None):
            if isinstance(self.resp, Exception):
                raise self.resp
            return self.resp

        def query(self, sql, vars=None):
            return type("B", (), {"execute": staticmethod(lambda: [[{"o_totalprice": 1}]])})()

    assert ts._block_errors(ok) == [] and ts._block_errors(thrown) == [
        ("Thrown", "An error occurred: injected failure")
    ]
    assert ts._block_errors({"error": {"message": "boom"}}) == [("Error", "boom")] and ts._block_errors(
        {"id": "x", "result": []}
    )
    e = ts.SurrealEngine(cpus="0-3", mem_gb=3)
    e.cx = Cx(thrown)
    e.begin()
    e.op_delete("orders", "o_orderkey", 9)
    with pytest.raises(RuntimeError, match="injected failure"):
        e.commit()
    assert e.server_failure_check(1)["status"] == "ok"
    e.cx = Cx(ok)
    assert e.server_failure_check(1)["status"] == "error"  # the block did not fail: nothing was proven
    e.cx = Cx({"error": {"message": "connection lost"}})
    assert e.server_failure_check(1)["status"] == "error"  # an unrelated failure is not a rollback
    e.cx = Cx(ConnectionError("down"))
    with pytest.raises(ConnectionError):
        e.server_failure_check(1)


def test_a_calibration_peak_is_the_cgroup_peak_plus_the_server_peak_not_maxrss():
    assert driver.run_peak_mib({"cgroup_peak_mib": 900.0, "server_mem_peak_mib": 300.0, "maxrss_mib": 50.0}) == 1200.0
    assert driver.run_peak_mib({"cgroup_peak_mib": 900.0, "maxrss_mib": 50.0}) == 900.0
    assert driver.run_peak_mib({"maxrss_mib": 50.0}) is None  # no scope of its own: no figure, the cell keeps the cap


def test_arcadedb_classes_have_their_own_jobs_and_the_server_class_runs_plain_sql_over_http():
    import table_engine_arcadedb_server as ta

    emb, srv = engines.ENGINES["arcadedb_embedded"], engines.ENGINES["arcadedb_server"]
    assert emb.OWN_JOB and emb.JAVA == "21" and emb.EXTRA_DEPS == ["arcadedb-jvm==26.11.1"]
    assert (
        srv.klass == "served"
        and srv.has_txn
        and srv.TXN_CHECK
        and srv.has_check_cell()
        and srv.IMAGE == ta.IMAGE
        and "@sha256:" in ta.IMAGE
    )
    assert srv.CLASS_SETTINGS == {engines.CLASS_BOUNDED: {"txWalFlush": 0}, engines.CLASS_STRICT: {"txWalFlush": 1}}
    assert srv(cpus="0-3", mem_gb=3).forms() == emb(cpus="0-3", mem_gb=3).forms()
    sql, params = ta.positional_to_named("UPDATE t SET a = ? WHERE b = ?", (1, 2))
    assert sql == "UPDATE t SET a = :p0 WHERE b = :p1" and params == {"p0": 1, "p1": 2}
    assert ta.flush_value([{"key": "x", "value": "1"}, {"key": "arcadedb.txWalFlush", "value": "0"}]) == 0
    e = srv(cpus="0-3", mem_gb=3)
    assert e.is_syntax_error(RuntimeError("HTTP 500: Syntax error: encountered JOIN")) and not e.is_syntax_error(
        RuntimeError("HTTP 401: unauthorized")
    )
    assert srv._row({"@rid": "#1:0", "a": 1, "b": 2}) == (1, 2)


def test_surrealdb_embedded_class_reads_the_environment_back_and_runs_the_served_queries_unchanged():
    import table_engine_surrealdb as ts

    c = engines.ENGINES["surrealdb_embedded"]
    assert c.klass == "in-process" and c.OWN_JOB and c.has_check_cell() and c.DESIGN_ROW == "surrealdb_embedded"
    assert c.CLASS_SETTINGS == {engines.CLASS_BOUNDED: {"sync": "1s"}, engines.CLASS_STRICT: {"sync": "every"}}
    # core 4.0.0 needs none of the three rewrites the 2.3.10 core did (humemai/mmdbbench#501): the statements are the served ones
    assert not hasattr(ts, "CORE2_QUERIES") and not hasattr(c, "LEAD")
    assert c.run_query is ts.SurrealEngine.run_query and c.op_get is ts.SurrealEngine.op_get
    # the transaction block of the served class (#547): same flags, same methods, no statement-by-statement override
    assert (
        c.has_txn
        and c.TXN_CHECK
        and c.begin is ts.SurrealEngine.begin
        and c.commit is ts.SurrealEngine.commit
        and c.rollback is ts.SurrealEngine.rollback
    )


def test_surrealdb_embedded_runs_a_transactional_cell_in_one_transaction_on_the_in_process_core():
    """#547 on the embedded class: a block commits as a unit, a block with a failing statement leaves nothing, and the adapter job's server-side check (THROW inside a block) passes."""
    pytest.importorskip("surrealdb")
    import table_engine_surrealdb as ts
    from surrealdb import Surreal

    e = ts.SurrealEmbeddedEngine(cpus="0-3", mem_gb=3)
    e.cx = e.db = Surreal("mem://")
    e.cx.use("t", "t")
    e.cx.query("CREATE orders:1 SET o_orderkey = 1, o_totalprice = 10").execute()
    e.begin()
    e.op_inc("orders", "o_totalprice", 5, "o_orderkey", 1)
    e.op_inc("orders", "o_totalprice", 5, "o_orderkey", 1)
    assert (
        e.cx.query("SELECT o_totalprice FROM orders").execute()[-1][0]["o_totalprice"] == 10
    )  # nothing is sent before commit
    e.commit()
    assert e.cx.query("SELECT o_totalprice FROM orders").execute()[-1][0]["o_totalprice"] == 20
    e.begin()
    e.op_inc("orders", "o_totalprice", 1, "o_orderkey", 1)
    e.rollback()
    e.commit()
    assert e.cx.query("SELECT o_totalprice FROM orders").execute()[-1][0]["o_totalprice"] == 20
    assert e.server_failure_check(1)["status"] == "ok"
    assert e.cx.query("SELECT o_totalprice FROM orders").execute()[-1][0]["o_totalprice"] == 20


def test_humemdb_transactions_are_real(tmp_path):
    """HumemDB refuses BEGIN in SQL text but has `transaction()` blocks: the class enters one at `begin`, commits at `commit` and rolls back at `rollback` (so has_txn is True)."""
    pytest.importorskip("humemdb")
    import table_engine_humemdb as h

    c = h.HumemDBEngine.__new__(h.HumemDBEngine)
    c.durability = engines.CLASS_BOUNDED
    c._connect(str(tmp_path / "t.humemdb"))
    assert c.has_txn
    c.exec("CREATE TABLE t (a INTEGER)")
    c.begin()
    c.exec("INSERT INTO t VALUES (1)")
    assert c.cx.in_transaction
    c.commit()
    assert not c.cx.in_transaction
    c.begin()
    c.exec("INSERT INTO t VALUES (2)")
    c.rollback()
    assert c.fetch("SELECT a FROM t") == [(1,)]
