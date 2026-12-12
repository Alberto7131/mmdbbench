"""`cmd_analyze` of every lane CLI writes verdicts.json and verdicts.md and exits 0 on the rows of a parallel pass (the summary line read keys
that `table_analyze.verdicts` no longer returns, so the pass ended rc=1 after the files were written)."""

import importlib
import json
import math
import os
import random
import sys
from types import SimpleNamespace

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
LANES = {
    "cross_model_lane": "cross_model_cli",
    "document_lanes": "document_cli",
    "graph_lanes": "graph_cli",
    "key_value_lane": "key_value_cli",
    "lifecycle_lane": "lifecycle_cli",
    "table_lanes": "table_cli",
    "text_search_lane": "text_search_cli",
    "time_series_lane": "time_series_cli",
}
for d in LANES:
    if os.path.join(HERE, d) not in sys.path:
        sys.path.insert(0, os.path.join(HERE, d))


def _row(cell, value, t0, **kw):
    r = {
        "backend": "sqlite",
        "lane": "table_olap",
        "scale": "tpch_small",
        "workload": cell,
        "durability_class": "-",
        "mode": "parallel",
        "role": "data",
        "valid": True,
        "outcome": "answered",
        "metrics": {"median_ms": value},
        "t0": t0,
        "engine_version": "sqlite 3",
    }
    r.update(kw)
    return r


def _rows():
    rng = random.Random(4)
    rows, t = [], 0.0
    for i in range(3):
        for _ in range(5):
            t += 1.0
            rows.append(_row(f"q{i:02d}", 50.0 * (1 + i) * math.exp(rng.gauss(0, 0.004)), t))
    for _ in range(5):
        t += 1.0
        rows.append(_row("q00", 50.0 * math.exp(rng.gauss(0, 0.004)), t, aa_copy=True))
    return rows


@pytest.mark.parametrize("lane,mod", sorted(LANES.items()))
def test_cmd_analyze_exits_zero_and_writes_the_files(lane, mod, tmp_path, capsys):
    cli = importlib.import_module(mod)
    with open(tmp_path / "rows.jsonl", "w") as f:
        for r in _rows():
            f.write(json.dumps(r) + "\n")
    json.dump({"classes": {}}, open(tmp_path / "schedule.json", "w"))
    assert cli.cmd_analyze(SimpleNamespace(work=str(tmp_path))) == 0
    v = json.load(open(tmp_path / "verdicts.json"))
    assert len(v["cells"]) == 3 and v["aa"]["verdict"]
    assert (tmp_path / "verdicts.md").read_text().startswith("| cell")
    assert f"cells 3 A/A {v['aa']['verdict']}" in capsys.readouterr().out
