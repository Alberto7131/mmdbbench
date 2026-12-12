#!/usr/bin/env python3
"""The lifecycle lane: one command for every step of the study (rules in PREREG-lifecycle-lane.md, steps in docs/reproduce-next.md, cell `lifecycle_lane`).

  make-inputs  generate the schedules (the ten-step growth life and the three-step kill life) of a profile into a data root, with `inputs.json`
  check-data   verify the data root against its SHA-256 manifest
  prepare      read the schedules back, check them against the manifest and write `params.json` (hashes, operation counts, the digest of the final model state)
  engines      print the durability settings of design 6.6 (the `bounded` setting and window, the strict setting) with the flags the harness derives, and which engines run here
  kill-classes print the classes the `kill` workload runs at for one engine (both, or `bounded` only for an engine with the one cell)
  cell         run one cell (growth or kill, one engine, one class) in this process and append its row
  run-one      (internal) one cell in this process, prints one ROW line (the child of the table lanes' driver)
  series       the per-step series and the measurements tables from rows.jsonl
  solo / plan / parallel / analyze   the passes of the table lanes, unchanged (table_driver, table_core, table_analyze), over these cells
  smoke        every step on a tiny data root: every cell once per engine and class, then the outcome table and the series

Run with the engines' packages in one environment, for example
  uv run --no-project --with numpy --with duckdb==2.0.1 python -I lifecycle_lane/lifecycle_cli.py ...
"""

import argparse
import csv
import json
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(os.path.dirname(HERE), "table_lanes")
for p_ in (HERE, TL):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import lifecycle_cells as lc  # noqa: E402
import lifecycle_data as data  # noqa: E402
import lifecycle_engines as le  # noqa: E402
import lifecycle_series as series  # noqa: E402
import table_analyze as analyze  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402


def setup():
    """Tell the shared harness this lane before anything reads a cell id (called by `main`, never at import). Every cell of the lane is an OLTP cell for the pass
    code: 20 runs per side, and the verdict is printed as it comes: a lifecycle cell is disk-bound and memory-bound, so UNDECIDED or FAIL is expected (design 3.11)."""
    core.HARNESS = lc.HARNESS
    core.use_lanes((lc.LANE,), (lc.LANE,))
    driver.CLI = os.path.abspath(__file__)


BACKENDS = list(le.ENGINES) + list(le.STUBS)


def p(work, *a):
    return os.path.join(work, *a)


def read_json(path):
    with open(path) as fh:
        return json.load(fh)


def check(a):
    man = read_json(p(a.data_root, "inputs.json"))
    return man, core.verify_inputs(a.data_root, man)


def cmd_make_inputs(a):
    man = data.write_inputs(a.data_root, a.profile, seed=a.seed)
    print(f"data root {a.data_root}: {len(man['files'])} schedules, {man['params']['n']} rows, kind {man['kind']}")
    return 0


def cmd_check_data(a):
    man, probs = check(a)
    print(f"{a.data_root}: {len(man['files'])} files, {len(probs)} problems")
    for x in probs:
        print("  " + x)
    return 1 if probs else 0


def cmd_prepare(a):
    man, probs = check(a)
    if probs:
        print("inputs differ from their manifest, nothing is prepared:\n  " + "\n  ".join(probs))
        return 1
    os.makedirs(a.work, exist_ok=True)
    out = {
        "profile": man["profile"],
        "seed": man["seed"],
        "kind": man["kind"],
        "params": man["params"],
        "inputs_sha256": core.sha256_file(p(a.data_root, "inputs.json")),
        "schedules": {},
    }
    for name in ("growth", "kill"):
        s = data.read_schedule(a.data_root, name)
        m = data.Model(s)
        out["schedules"][name] = {
            "ops": len(s),
            "sha256": man["files"][f"schedule-{name}.jsonl.gz"]["sha256"],
            "final_digest": m.digest_after[-1],
            "final_rows": len(m.after(len(s))),
            "writes": m.writes_after[-1],
        }
    json.dump(out, open(p(a.work, "params.json"), "w"), sort_keys=True, indent=1)
    print("prepared", {k: (v["ops"], v["final_rows"]) for k, v in out["schedules"].items()})
    return 0


def cmd_engines(a):
    print(
        "| engine | `bounded` setting (timed) | loss window | within 1 s | strict (check cell) | flag | classes of the kill workload | runs here |\n|---|---|---|---|---|---|---|---|"
    )
    for e, key, default, strict, note, _ in le.DURABILITY:
        runs = (
            "yes"
            if key in le.ENGINES and not le.ENGINES[key].unavailable_reason()
            else ("not installed" if key in le.ENGINES else "stub")
        )
        b = le.BOUNDED_BY_KEY[key]
        print(
            f"| {e} | {b['setting']} | {b['window']} | {b['fits_1s']} | {strict} | {le.class_flag(key, 'strict') or ''} | {', '.join(le.classes_of(key))} | {runs} |"
        )
    return 0


def cmd_kill_classes(a):
    """The classes the `kill` workload runs at for one engine, one per line (`bounded` first): both, or `bounded` only for an engine that has the one cell (design 3.0)."""
    print("\n".join(le.classes_of(a.backend)))
    return 0


def make_handle(name, durability, a):
    return lc.LifeHandle(
        name,
        cpus=a.cpus,
        mem_gb=a.mem_gb,
        durability=durability,
        seed=read_json(p(a.data_root, "inputs.json"))["seed"],
        dim=read_json(p(a.data_root, "inputs.json"))["params"]["dim"],
        nice=getattr(a, "nice", None),
    )


def cfg_of(a):
    return lc.Cfg(settle_s=a.settle_s, kills=a.kills)


def not_run_row(cell, reason):
    key, klass = cell["backend"], cell["durability_class"]
    flag = le.class_flag(key, klass)
    return dict(
        cell,
        kind=data.KIND,
        dataset=data.SOURCE,
        harness=lc.HARNESS,
        ts_utc=core.now_utc(),
        outcome="class unreachable" if flag == "class unreachable" else "not run",
        error=reason,
        metrics={},
        valid=True,
        engine_kind="engine",
        class_flag=flag,
        vector="does not apply (not run)",
    )


def cmd_cell(a, emit_to=None):
    cell = json.loads(a.cell_json)
    key, klass = cell["backend"], cell["durability_class"]
    cls = le.ENGINES.get(key) or (le.DOUBLES.get(key) if a.allow_doubles else None)
    why = le.STUBS.get(key) if cls is None else cls.unavailable_reason()
    if cls is None or why:
        row = not_run_row(cell, why or f"{key} is not an engine of this harness")
        core.append_row(emit_to or p(a.work, "rows.jsonl"), row)
        return 0
    run_dir = p(a.work, "run", f"{key}-{cell['workload']}-{klass}")
    shutil.rmtree(run_dir, ignore_errors=True)
    eng = make_handle(key, klass, a)

    def emit(row, hard):
        row.update({"mode": "direct", "role": "data"})
        core.append_row(emit_to or p(a.work, "rows.jsonl"), row)

    lc.execute(
        cell,
        eng,
        None,
        run_dir,
        a.data_root,
        cfg_of(a),
        a.cpus,
        emit,
        read_json(p(a.data_root, "inputs.json"))["seed"],
        log=(print if a.verbose else (lambda *_: None)),
    )
    shutil.rmtree(run_dir, ignore_errors=True)
    return 0


def cmd_run_one(a):
    cell = json.loads(a.cell_json)
    eng = make_handle(cell["backend"], cell["durability_class"], a)

    def emit(row, hard):
        sys.stdout.write("ROW " + json.dumps(row, default=str) + "\n")
        sys.stdout.flush()
        if hard:
            os._exit(0)

    lc.execute(
        cell,
        eng,
        None,
        a.run_dir,
        a.data_root,
        cfg_of(a),
        a.claim_cpus,
        emit,
        read_json(p(a.data_root, "inputs.json"))["seed"],
    )
    shutil.rmtree(a.run_dir, ignore_errors=True)
    return 0


def cmd_series(a):
    rows = core.read_rows(p(a.work, "rows.jsonl"))
    ser = series.series(rows)
    with open(p(a.work, "series.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(series.SERIES_COLUMNS)
        for r in ser:
            w.writerow([r.get(c) for c in series.SERIES_COLUMNS])
    md = series.measurements_md(rows, ser)
    open(p(a.work, "measurements.md"), "w").write(md)
    print(md)
    return 0


# ---------------------------------------------------------------- the shared passes


def study_cells(a):
    out = []
    for b in a.backends.split(","):
        cls = le.ENGINES.get(b)
        why = le.STUBS.get(b) if cls is None else cls.unavailable_reason()
        for c in lc.cell_list([b], a.scale):
            out.append((c, {"outcome": "not run", "error": why} if why else {"form": "lifecycle"}))
    return out


def static_rows(a, cs):
    for c, f in cs:
        if not f.get("form"):
            core.append_row(
                p(a.work, "rows.jsonl"), dict(not_run_row(c, f["error"]), mode="static", role="static", run=a.run_name)
            )


def mkctx(a):
    return {
        "work": a.work,
        "data_root": a.data_root,
        "mem_gb": a.mem_gb,
        "nice": a.nice,
        "solo_cpus": a.solo_cpus,
        "queue": {"workers": a.workers, "budget_gb": a.budget_gb, "margin_mb": a.margin_mb},
        "no_cgroup": getattr(a, "no_cgroup", False),
        "claim_cpus": a.solo_cpus,
        "run_name": a.run_name,
        "allow_foreign": a.allow_foreign,
        "gate_c": 70.0,
        "gate_wait_s": a.gate_wait_s,
    }


def cmd_solo(a):
    cs = study_cells(a)
    static_rows(a, cs)
    driver.solo_pass(mkctx(a), [(c, bool(f.get("form"))) for c, f in cs], reps=a.reps)
    return 0


def cmd_plan(a):
    rows = core.read_rows(p(a.work, "rows.jsonl"))
    sched = core.build_schedule(
        core.plan_stats(
            analyze.solo_stats(rows),
            lambda: [core.cell_id(c) for c, _ in study_cells(a)],
            getattr(a, "peak_fallback_gb", None),
        )
    )
    probs = core.schedule_check(sched)
    json.dump(sched, open(p(a.work, "schedule.json"), "w"), indent=1)
    print(
        f"schedule: {len(sched['needed'])} queued cells, {len(sched['cells'])} cells, {len(probs)} problems; schedule sha256 {core.sha256_file(p(a.work, 'schedule.json'))[:16]}"
    )
    for x in probs[:10]:
        print("  " + x)
    return 1 if probs and not a.allow_problems else 0


def parallel_lane(a):
    """(ctx, schedule, cells) of this lane's parallel pass: what `driver.parallel_pass` takes, and what a mixed pass (experiments/mixed_pass.py) merges."""
    sched = read_json(p(a.work, "schedule.json"))
    return mkctx(a), sched, [c for c, f in study_cells(a)]


def cmd_parallel(a):
    driver.parallel_pass(*parallel_lane(a))
    return 0


def cmd_analyze(a):
    rows = core.read_rows(p(a.work, "rows.jsonl"))
    sched = read_json(p(a.work, "schedule.json")) if os.path.exists(p(a.work, "schedule.json")) else {"classes": {}}
    v = analyze.verdicts(rows, sched.get("classes"))
    json.dump(v, open(p(a.work, "verdicts.json"), "w"), indent=1, default=str)
    open(p(a.work, "verdicts.md"), "w").write(analyze.table(v))
    aa = v["aa"] or {}
    ratio = f", ratio {aa['ratio']:.3f}" if "ratio" in aa else ""
    print("cells", len(v["cells"]), "A/A", aa.get("verdict", "none"), ratio.lstrip(", "))
    return 0


# ---------------------------------------------------------------- smoke


def outcome_table(rows, backends):
    first = {}
    for r in rows:
        first.setdefault((r["workload"], r["durability_class"], r["backend"]), r)
    cells = sorted({(w, d) for w, d, _ in first}, key=lambda x: (lc.WORKLOADS.index(x[0]), x[1] == "strict"))
    lines = ["| cell | class | " + " | ".join(backends) + " |", "|---|---|" + "---|" * len(backends)]
    for w, d in cells:
        cols = []
        for b in backends:
            r = first.get((w, d, b))
            o = "no row" if r is None else r.get("outcome", "?")
            if r is not None and r.get("class_flag"):
                o += f" [{r['class_flag']}]"
            if r is not None and r.get("summary"):
                o += f": {r['summary']}"
            cols.append(o)
        lines.append(f"| {w} | {d} | " + " | ".join(cols) + " |")
    return "\n".join(lines)


def cmd_smoke(a):
    work = os.path.abspath(a.work)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    root = p(work, "data")
    data.write_inputs(root, a.profile)
    sub = argparse.Namespace(
        data_root=root,
        work=p(work, "study"),
        cpus=a.cpus,
        mem_gb=a.mem_gb,
        settle_s=0.0,
        kills=a.kills,
        verbose=False,
        allow_doubles=False,
        nice=19,
    )
    os.makedirs(sub.work)
    cmd_check_data(sub)
    if cmd_prepare(sub):
        return 1
    names = a.backends.split(",")
    for b in names:
        for c in lc.cell_list([b], a.profile):
            sub.cell_json = json.dumps(c)
            try:
                cmd_cell(sub)
            except Exception as e:
                print(f"{b} {c['workload']} {c['durability_class']}: {type(e).__name__}: {str(e)[:300]}")
    rows = core.read_rows(p(sub.work, "rows.jsonl"))
    table = outcome_table(rows, names)
    open(p(sub.work, "smoke_outcomes.md"), "w").write(table + "\n")
    print("\nOutcomes of one run of each cell (smoke data on the stand-in, never a result of the study):\n")
    print(table)
    print()
    cmd_series(sub)
    return 0


def parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(sp, study=False):
        sp.add_argument("--data-root", required=True, help="a data root: the schedules and inputs.json")
        sp.add_argument("--work", required=True, help="the study folder: params, rows, series, schedule, verdicts")
        sp.add_argument("--cpus", default="0-5")
        sp.add_argument("--mem-gb", type=int, default=24)
        sp.add_argument(
            "--settle-s",
            type=float,
            default=0.0,
            help="the wait before size and memory are read (0 s, decided in PREREG section 6)",
        )
        sp.add_argument("--kills", type=int, default=lc.KILLS_SMALL)
        sp.add_argument("--nice", type=int, default=None)
        sp.add_argument("--allow-doubles", action="store_true", help="smoke and tests only: run the test doubles")
        sp.add_argument("--verbose", action="store_true")
        if study:
            sp.add_argument("--backends", default=",".join(BACKENDS))
            sp.add_argument("--scale", default="small")
            sp.add_argument("--solo-cpus", default="0-11")
            sp.add_argument(
                "--workers",
                default=None,
                help="parallel: the equal pinned cpusets of the shared queue, separated by '/', for example 0-3/4-7 (no default: set after humem-ops#771)",
            )
            sp.add_argument(
                "--budget-gb",
                type=float,
                default=None,
                help="parallel: the memory budget of the host in GiB, no default",
            )
            sp.add_argument(
                "--margin-mb",
                type=int,
                default=None,
                help="parallel: MiB added to the solo peak of a cell for its memory need, no default",
            )
            sp.add_argument(
                "--peak-fallback-gb",
                type=float,
                default=None,
                help="plan: a cell with no measured solo peak is queued at this memory cap (GiB) instead of staying solo only; the schedule records `peak_source`",
            )
            sp.add_argument("--no-cgroup", action="store_true", help="smoke only: no cgroup memory limit per run")
            sp.add_argument("--run-name", default="unnamed")
            sp.add_argument("--allow-foreign", action="store_true")
            sp.add_argument("--gate-wait-s", type=int, default=900)

    s = sub.add_parser("make-inputs")
    s.add_argument("--data-root", required=True)
    s.add_argument("--profile", default="small", choices=sorted(data.PROFILES))
    s.add_argument("--seed", type=int, default=data.SEED)
    s.set_defaults(f=cmd_make_inputs)
    s = sub.add_parser("check-data")
    common(s)
    s.set_defaults(f=cmd_check_data)
    s = sub.add_parser("prepare")
    common(s)
    s.set_defaults(f=cmd_prepare)
    s = sub.add_parser("engines")
    s.set_defaults(f=cmd_engines)
    s = sub.add_parser("kill-classes")
    s.add_argument("--backend", required=True)
    s.set_defaults(f=cmd_kill_classes)
    s = sub.add_parser("cell")
    common(s)
    s.add_argument("--cell-json", required=True)
    s.set_defaults(f=cmd_cell)
    s = sub.add_parser("run-one")
    common(s)
    s.add_argument("--cell-json", required=True)
    s.add_argument("--claim-cpus", required=True)
    s.add_argument("--run-dir", required=True)
    s.set_defaults(f=cmd_run_one)
    s = sub.add_parser("series")
    s.add_argument("--work", required=True)
    s.set_defaults(f=cmd_series)
    s = sub.add_parser("solo")
    common(s, True)
    s.add_argument("--reps", type=int, default=core.N_RUNS)
    s.set_defaults(f=cmd_solo)
    s = sub.add_parser("plan")
    common(s, True)
    s.add_argument("--allow-problems", action="store_true")
    s.set_defaults(f=cmd_plan)
    s = sub.add_parser("parallel")
    common(s, True)
    s.set_defaults(f=cmd_parallel)
    s = sub.add_parser("analyze")
    common(s, True)
    s.set_defaults(f=cmd_analyze)
    s = sub.add_parser("smoke")
    s.add_argument("--work", required=True)
    s.add_argument("--backends", default="sqlite,duckdb,lancedb,postgresql")
    s.add_argument("--profile", default="smoke", choices=sorted(data.PROFILES))
    s.add_argument("--cpus", default="0-3")
    s.add_argument("--mem-gb", type=int, default=2)
    s.add_argument("--kills", type=int, default=10)
    s.set_defaults(f=cmd_smoke)
    return ap


def main(argv=None):
    setup()
    a = parser().parse_args(argv)
    return a.f(a)


if __name__ == "__main__":
    sys.exit(main())
