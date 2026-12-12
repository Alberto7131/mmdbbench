"""Verdicts per cell from the rows of a study (PREREG sections 8 to 10). Pure functions over rows; no engine, no host."""

import math
import os
import statistics
import sys

import table_core as core

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from vector_lane import verdict as vv  # noqa: E402  (one implementation of the mixed-load figure and the A/A verdict)


PASS_ID = None  # the identity of a mixed pass (mixed_pass.py `analyze`); None reads the per-lane pass, whose rows carry no `mixed_pass`


def valid(rows, mode):
    return [
        r
        for r in rows
        if r.get("mode") == mode
        and r.get("valid")
        and r.get("outcome") in ("answered", "rewrite", "wrong")
        and r.get("metrics")
    ]


def by_cell(rows):
    out = {}
    for r in rows:
        out.setdefault(core.cell_id(r), []).append(r)
    return out


def solo_stats(rows):
    """Per cell figures for the schedule: peak memory, bytes per second, busy cores, heat, wall time (medians of the valid solo runs)."""
    out = []
    for cid, rs in sorted(by_cell(valid(rows, "solo")).items()):

        def med(key, default=0.0):
            v = [r.get(key) for r in rs if r.get(key) is not None]
            return statistics.median(v) if v else default

        wall = med("wall_s", 1.0)
        io = med("io_blocks") * 512 / 1048576 + med("server_io_read_mib") + med("server_io_write_mib")
        cpu = med("cpu_s") + med("server_cpu_s")
        heat = (
            (med("temp_max_c", None) or 0) - (med("temp_start_c", None) or 0)
            if any(r.get("temp_max_c") is not None for r in rs)
            else cpu
        )
        # the admission figure of the shared queue is a peak, not a median: the largest of (client maxrss plus server container peak) over the valid solo runs (#378)
        peak = max(((r.get("maxrss_mib") or 0.0) + (r.get("server_mem_peak_mib") or 0.0) for r in rs), default=0.0)
        out.append(
            {
                "id": cid,
                "rss": peak,
                "io_rate": io / max(wall, 1e-6),
                "cores": cpu / max(wall, 1e-6),
                "heat": heat,
                "wall": wall,
            }
        )
    return out


def engine_versions(rows):
    """{backend: sorted engine versions} over the valid runs of the given rows."""
    out = {}
    for r in rows:
        if r.get("valid") and r.get("engine_version"):
            out.setdefault(r["backend"], set()).add(r["engine_version"])
    return {b: sorted(v) for b, v in out.items()}


def _table_log(row, name):
    v = (row.get("metrics") or {}).get(name)
    return None if v is None or not v > 0 else math.log(v)


def _table_index(row):
    return core.run_index(row["metrics"])


def verdicts(rows, classes=None):
    """The mixed-load figure per cell and the A/A control of the parallel pass (PREREG-vector-lane.md sections 6 and 12, the same code: `vector_lane.verdict`).
    There is no solo reference and no anchor: a cell is read from its first 5 valid runs in queue order, and what is said about a cell is that figure with
    its number of valid runs. The A/A control compares the control cell with its copy (`core.AA_SUFFIX`), permuted with all the others."""
    par = {}
    rows = [
        r for r in rows if r.get("mixed_pass") == PASS_ID or r.get("mode") != "parallel"
    ]  # only the rows of this pass (#588)
    # a filler (a run of a cell that already had 5 valid runs, started to keep the workers busy) is never data
    for r in sorted(
        (r for r in valid(rows, "parallel") if r.get("role") == "data" and not r.get("extra_run")),
        key=lambda r: r.get("t0", 0.0),
    ):
        par.setdefault(core.row_key(r), []).append(r)
    cells = {}
    for key, rs in sorted(par.items()):
        if key.endswith(core.AA_SUFFIX):
            continue
        first = rs[: core.N_RUNS]
        names = sorted({m for r in first for m in r["metrics"]})
        fig = vv.cell_figure(first, index=_table_index, metrics=names, log_of=_table_log)
        fig["n_valid"] = len(rs)
        fig["short"] = len(rs) < core.N_RUNS
        cells[key] = fig
    aa = None
    for key in sorted(par):
        if key.endswith(core.AA_SUFFIX):
            orig = key[: -len(core.AA_SUFFIX)]
            aa = dict(
                vv.aa_control(par[key][: core.N_RUNS], par.get(orig, [])[: core.N_RUNS], index=_table_index),
                cell=orig,
                copy=key,
            )
    return {"cells": cells, "aa": aa, "engine_versions": engine_versions(valid(rows, "parallel"))}


def table(v):
    """Markdown: the mixed-load figure of every cell (geometric mean of each metric over its first 5 valid runs) and the A/A verdict."""
    lines = ["| cell | valid runs | run index (mean, sd) | metrics (geometric mean) |", "|---|---|---|---|"]
    for cid, c in v["cells"].items():
        mets = ", ".join(f"{m} {x['geomean']:.4g}" for m, x in c.items() if isinstance(x, dict))
        ix = "n/a" if c["index_mean"] is None else f"{c['index_mean']:.4f}, {c['index_sd']:.4f}"
        lines.append(f"| `{cid}` | {c['n_valid']}{' (fewer than 5)' if c['short'] else ''} | {ix} | {mets} |")
    out = "\n".join(lines) + "\n"
    aa = v.get("aa")
    if aa:
        out += (
            f"\nA/A control of the pass, `{aa['cell']}` against its copy: {aa['verdict']}"
            + (
                f", ratio {aa['ratio']:.3f}, 95 percent interval {aa['ci95'][0]:.3f} to {aa['ci95'][1]:.3f}, bound {aa['bound']:.1%}"
                if "ratio" in aa
                else f" ({aa.get('reason', '')})"
            )
            + "\n"
        )
    else:
        out += "\nA/A control of the pass: no copy run.\n"
    return out
