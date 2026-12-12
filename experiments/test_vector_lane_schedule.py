"""vector_lane: the schedule of the parallel whole-host study (PREREG section 12; humemai/mmdbbench#265, #195, #378, #331)."""

import pytest

from vector_lane import engines, schedule


def cells(n):
    return [f"a{i // 4}/d{i % 4}" for i in range(n)] + [schedule.CONTROL_CELL]


@pytest.mark.parametrize("n", [6, 18, 27])
def test_schedule_has_the_control_and_the_registered_counts(n):
    s = schedule.build_schedule(cells(n))
    assert schedule.check_schedule(s)
    assert s["needed"] == 5 and s["run_cap_s"] == 7200 and "solo" not in s and "anchors" not in s and "pairs" not in s
    assert schedule.queue_cells(s) == sorted(s["cells"] + [schedule.CONTROL_CELL + "@aa"])


def test_schedule_is_deterministic_and_seeded():
    a = schedule.build_schedule(cells(19))
    assert a == schedule.build_schedule(cells(19))
    assert schedule.build_schedule(cells(19), seed=1)["seed"] == 1 and a["seed"] == 20261203


def test_the_control_copy_runs_the_same_arm_and_dataset():
    assert (
        schedule.split_cell("duckdb_vss/sift1m@aa")
        == ("duckdb_vss", "sift1m")
        == schedule.split_cell("duckdb_vss/sift1m")
    )
    assert schedule.real_cell("pgvector/wiki768") == "pgvector/wiki768"


def test_a_schedule_without_the_control_cell_is_refused():
    with pytest.raises(AssertionError):
        schedule.build_schedule(["a/x", "b/y"])


def test_the_small_size_cells_leave_out_what_the_engine_cannot_express_and_the_large_comparison():
    c = schedule.small_cells(engines.support_table())
    assert "sqlite_vec/wiki768" not in c and "sqlite_vec/caselaw1536" in c
    assert "sqlite_vec1/wiki768" not in c and "sqlite_vec1/caselaw1536" in c and "sqlite_vec1/sift1m" in c
    assert not any(x.endswith("/deep96") for x in c) and not any(x.startswith("tiervec") for x in c)
    assert "pgvector/sift1m" in c and "arcadedb_native/wiki768" in c and "arcadedb_jvm/wiki768" in c
    assert len(c) == 11 * 3 - 3 and "ladybugdb/wiki768" not in c and "ladybugdb/caselaw1536" in c
    s = schedule.build_schedule(c)
    assert schedule.check_schedule(s) and len(schedule.queue_cells(s)) == 31
