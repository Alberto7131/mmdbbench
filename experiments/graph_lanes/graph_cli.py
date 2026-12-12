#!/usr/bin/env python3
"""The graph lanes: one command for every step of the study (rules in PREREG-graph-lanes.md, steps in docs/reproduce-next.md, cell `graph_lanes`).

  make-synth   a stand-in data root (the five tables of `graph_data`): the smoke data of the lane, never a study input
  make-ldbc    a data root from the pinned LDBC SNB Interactive v1 SF1 files (`graph_ldbc`), whole or the N best-connected persons
  check-data   verify the data root against its SHA-256 manifest (`inputs.json`)
  prepare      draw the seeded bindings and compute the expected answers (the oracle, in Python, from the files)
  print-queries  the SQL text of each cell (the text of the reference engines)
  options      the analytics option of each engine of the roster, its arms and what each needs (`graph_options`, #272)
  load         bulk-load one engine once into a store (the state the read cells run on)
  qualify      untimed: pick each cell's form per engine and check its answer against the oracle (writes forms_<engine>.json); check that the loaded
               state equals the manifest (writes load_<engine>.json)
  solo / plan / parallel / analyze   the passes of the table lanes, unchanged (table_driver, table_core, table_analyze), over these cells
  run-one      (internal) one run in this process, prints one ROW line
  smoke        every step on a tiny stand-in data root: every cell once per engine, then the cells and outcomes table

Run with the engines' packages in one environment, for example
  uv run --no-project --with duckdb==2.0.1 python -I graph_lanes/graph_cli.py ...
"""

import argparse
import gzip
import importlib.util
import json
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(os.path.dirname(HERE), "table_lanes")
EXP = os.path.dirname(HERE)
for p_ in (HERE, TL, EXP):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import graph_cells as gc  # noqa: E402
import graph_data as data  # noqa: E402
import graph_engines as ge  # noqa: E402
import graph_options as options  # noqa: E402
import table_analyze as analyze  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402
import bounded_class as bc  # noqa: E402


def setup():
    """Tell the shared harness this lane family before anything reads a cell id: rows say graph_lanes/1, graph OLTP is the OLTP lane of the schedule (as the
    table lanes: more runs per side), the A/A control pools over the two lanes, and the driver starts this file for a run. Called by `main`, never at import,
    so a test session that also imports the table lanes keeps their settings."""
    core.HARNESS = gc.HARNESS
    core.use_lanes((gc.LANE_OLTP, gc.LANE_OLAP), (gc.LANE_OLTP,))
    driver.CLI = os.path.abspath(__file__)


ENGINES = {**ge.ENGINES, **ge.STUBS}
BACKENDS = list(ge.ENGINES) + list(ge.STUBS)


def p(work, *a):
    return os.path.join(work, *a)


def read_json(path, gz=False):
    with gzip.open(path, "rt") if gz else open(path) as fh:
        return json.load(fh)


def make_engine(name, a, durability=None):
    durability = durability or getattr(a, "durability", bc.DEFAULT_CLASS)
    try:
        bc.check_class(durability)
    except ValueError as e:
        raise SystemExit(str(e))
    return ENGINES[name](cpus=a.cpus, mem_gb=a.mem_gb, durability=durability)


def check(a):
    man = read_json(p(a.data_root, "inputs.json"))
    probs = core.verify_inputs(a.data_root, man)
    return man, probs


def cmd_make_synth(a):
    man = data.generate(a.data_root, a.profile)
    print(f"{a.data_root}: stand-in, profile {a.profile}, {man['tables']}")
    return 0


def cmd_make_ldbc(a):
    import graph_ldbc

    man = graph_ldbc.build(a.snb_dir, a.data_root, a.max_persons or None)
    print(f"{a.data_root}: LDBC {man['generator']['selection']}, {man['tables']}")
    return 0


def cmd_check_data(a):
    man, probs = check(a)
    print(f"{a.data_root}: {len(man['files'])} files, {man['generator']['kind']} generator, {len(probs)} problems")
    for x in probs:
        print("  " + x)
    return 1 if probs else 0


def cmd_prepare(a):
    man, probs = check(a)
    if probs:
        print("inputs differ from their manifest, nothing is prepared:\n  " + "\n  ".join(probs))
        return 1
    os.makedirs(a.work, exist_ok=True)
    params, golden = data.draw_params(data.read_tables(a.data_root), a.profile)
    params["profile"] = a.profile
    params["answers_sha256"] = data.answers_sha256(golden)
    params["inputs_sha256"] = core.sha256_file(p(a.data_root, "inputs.json"))
    params["tables"] = man["tables"]
    params["generator"] = man["generator"]
    json.dump(params, open(p(a.work, "params.json"), "w"), sort_keys=True)
    with gzip.open(p(a.work, "golden.json.gz"), "wt") as fh:
        json.dump(golden, fh)
    print(
        f"prepared {len(gc.QUERIES)} cells, {sum(len(v) for v in golden.values())} bindings, answers sha256 {params['answers_sha256'][:16]}"
    )
    return 0


def cmd_print_queries(a):
    out = [
        "# SQL text of the graph cells",
        "",
        "Written by us from the logical definitions (`graph_lanes/graph_cells.py`); one text for SQLite and DuckDB.",
        "",
    ]
    for q in gc.QUERIES:
        c = gc.BY_ID[q]
        out += [f"## {q} {c['name']} ({c['lane']})", "", c["logical"], "", "```sql", ge.sql_text(q), "```", ""]
    text = "\n".join(out)
    if a.out:
        open(a.out, "w").write(text)
    else:
        print(text)
    return 0


def cmd_options(a):
    probs = options.problems()
    print(options.markdown())
    for x in probs:
        print("PROBLEM " + x)
    return 1 if probs else 0


def cmd_load(a):
    _, probs = check(a)
    if probs:
        print("inputs differ from their manifest, nothing is loaded:\n  " + "\n  ".join(probs))
        return 1
    eng = make_engine(a.backend, a)
    store = p(a.work, "store", a.backend)
    info = eng.load(a.data_root, store)
    man = read_json(p(a.data_root, "inputs.json"))
    want = {t: v["rows"] for t, v in man["tables"].items()}
    info.update(
        {
            "backend": a.backend,
            "scale": gc.scale_name(a.profile),
            "inputs_sha256": core.sha256_file(p(a.data_root, "inputs.json")),
            "ts_utc": core.now_utc(),
            "counts_equal_manifest": info["rows"] == want,
        }
    )
    json.dump(info, open(p(store, "load.json"), "w"), indent=1, default=str)
    print(
        a.backend,
        "loaded in",
        round(info["build_s"], 1),
        "s",
        "counts match the manifest" if info["counts_equal_manifest"] else f"COUNTS DIFFER {info['rows']} vs {want}",
    )
    return 0 if info["counts_equal_manifest"] else 1


def stub_form(eng_cls, q):
    if q in eng_cls.CANNOT:
        return {"outcome": "cannot express", "error": eng_cls.CANNOT[q], "tried": []}
    return {"outcome": "not run", "error": eng_cls.reason, "tried": []}


def classify(eng):
    return lambda e: "syntax" if eng.is_syntax_error(e) else "error"


def cmd_qualify(a):
    params = read_json(p(a.work, "params.json"))
    golden = read_json(p(a.work, "golden.json.gz"), gz=True)
    fpath = p(a.work, f"forms_{a.backend}.json")
    forms = read_json(fpath) if os.path.exists(fpath) else {}
    eng = make_engine(a.backend, a)
    run_dir = p(a.work, "run", "qualify-" + a.backend)
    eng.open(p(a.work, "store", a.backend), run_dir, False)
    ok, bad = eng.settings_ok()
    if not ok:
        print("settings differ:", bad)
        return 1
    for q in gc.QUERIES:
        if q in forms:
            continue
        forms[q] = gc.qualify_query(eng, q, params, golden, classify(eng))
        json.dump(forms, open(fpath, "w"), indent=1)
        print(a.backend, q, forms[q]["outcome"], forms[q].get("form", ""))
        for t in forms[q].get("tried", []):
            if t["status"] != "ok":
                print(
                    "   tried", t["form"], t["status"], t.get("error", "")
                )  # a form that failed stays in the log: it is the evidence of `rewrite` and `cannot express`
    eng.close()
    shutil.rmtree(p(a.work, "run"), ignore_errors=True)
    load = read_json(p(a.work, "store", a.backend, "load.json"))
    json.dump(
        {
            "counts_equal_manifest": load["counts_equal_manifest"],
            "rows": load["rows"],
            "bulk_path": load.get("bulk_path"),
        },
        open(p(a.work, f"load_{a.backend}.json"), "w"),
        indent=1,
    )
    print(
        a.backend,
        "loaded state: equal to the manifest"
        if load["counts_equal_manifest"]
        else "LOADED STATE DIFFERS FROM THE MANIFEST",
    )
    return 0 if load["counts_equal_manifest"] else 1


def cmd_run_one(a):
    cell = json.loads(a.cell_json)
    eng = make_engine(cell["backend"], a, bc.class_of_cell(cell["durability_class"]))
    fpath = p(a.work, f"forms_{cell['backend']}.json")
    forms = read_json(fpath) if os.path.exists(fpath) else {}
    params = read_json(p(a.work, "params.json"))
    golden = read_json(p(a.work, "golden.json.gz"), gz=True)

    def emit(row, hard):
        sys.stdout.write("ROW " + json.dumps(row, default=str) + "\n")
        sys.stdout.flush()
        if hard:
            os._exit(0)

    gc.execute(cell, eng, p(a.work, "store", cell["backend"]), a.run_dir, forms, params, golden, a.claim_cpus, emit)
    shutil.rmtree(a.run_dir, ignore_errors=True)
    return 0


def study_cells(a):
    out = []
    only = set(a.only.split(",")) if a.only else None
    scale = gc.scale_name(a.profile)
    for b in a.backends.split(","):
        fp = p(a.work, f"forms_{b}.json")
        forms = read_json(fp) if os.path.exists(fp) else {}
        for c in gc.cell_list([b], scale):
            if only and c["workload"] not in only:
                continue
            w = c["workload"]
            f = stub_form(ENGINES[b], w) if getattr(ENGINES[b], "STUB", False) else forms.get(w, {})
            out.append((c, f))
    return out


def mkctx(a):
    return {
        "work": a.work,
        "data_root": a.data_root,
        "mem_gb": a.mem_gb,
        "nice": a.nice,
        "solo_cpus": a.solo_cpus,
        "slots": {"measured": a.slot_a, "code": a.slot_b},
        "claim_cpus": a.solo_cpus,
        "run_name": a.run_name,
        "allow_foreign": a.allow_foreign,
        "gate_c": 70.0,
        "gate_wait_s": a.gate_wait_s,
    }


def cmd_solo(a):
    cs = study_cells(a)
    ctx = mkctx(a)
    driver.static_rows(ctx, [(c, f) for c, f in cs if not f.get("form")])
    driver.solo_pass(ctx, [(c, bool(f.get("form"))) for c, f in cs], reps=a.reps)
    return 0


def cmd_plan(a):
    rows = core.read_rows(p(a.work, "rows.jsonl"))
    sched = core.build_schedule(analyze.solo_stats(rows))
    probs = core.schedule_check(sched)
    json.dump(sched, open(p(a.work, "schedule.json"), "w"), indent=1)
    print(
        f"schedule: {len(sched['needed'])} queued cells, {len(sched['cells'])} cells, {len(probs)} problems; schedule sha256 {core.sha256_file(p(a.work, 'schedule.json'))[:16]}"
    )
    for x in probs[:10]:
        print("  " + x)
    return 1 if probs and not a.allow_problems else 0


def cmd_parallel(a):
    sched = read_json(p(a.work, "schedule.json"))
    cs = [c for c, f in study_cells(a)]
    ctx = mkctx(a)
    ctx["claim_cpus"] = f"{a.slot_a},{a.slot_b}"
    rounds = None
    if a.rounds:
        lo, _, hi = a.rounds.partition("-")
        rounds = (int(lo), int(hi or lo))
    driver.parallel_pass(ctx, sched, cs, rounds=rounds)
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
    """Cells x engines: the outcome of the one run of each cell (static rows included), generated from the rows file."""
    first = {}
    for r in rows:
        if r.get("mode") in ("solo", "static") and r.get("role") in ("data", "static"):
            first.setdefault((r["workload"], r["backend"]), r)
    lines = ["| cell | " + " | ".join(backends) + " |", "|---|" + "---|" * len(backends)]
    for q in gc.QUERIES:
        cols = []
        for b in backends:
            r = first.get((q, b))
            if r is None:
                cols.append("no row")
                continue
            o = r.get("outcome", "?")
            if r.get("form") and r.get("form_outcome") == "rewrite":
                o += f" ({r['form']})"
            if "is a stub" in str(r.get("error")):
                o = "stub"
            elif o != "answered" and r.get("error"):
                o += f": {str(r['error'])[:60]}"
            cols.append(o)
        lines.append(f"| {q} {gc.BY_ID[q]['name']} | " + " | ".join(cols) + " |")
    return "\n".join(lines)


def installed(name):
    """Whether the engine can run here: its Python package, and docker for a served engine."""
    served = getattr(ENGINES.get(name), "klass", "") == "served"
    pkg = {
        "duckdb": "duckdb",
        "duckdb_duckpgq": "duckdb",
        "neo4j": "neo4j",
        "memgraph": "neo4j",
        "arangodb": "arango",
        "ladybugdb": "ladybug",
        "surrealdb_embedded": "surrealdb",
        "surrealdb_server": "surrealdb",
    }.get(name)
    return (pkg is None or importlib.util.find_spec(pkg) is not None) and (
        not served or shutil.which("docker") is not None
    )


def cmd_smoke(a):
    """Every step on a tiny stand-in data root: every cell once per engine (through the same child process as a study run), then the table of outcomes."""
    work = os.path.abspath(a.work)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    root = p(work, "data")
    data.generate(root, a.profile)
    backends = [
        b for b in a.backends.split(",") if b in ENGINES and (installed(b) or getattr(ENGINES.get(b), "STUB", False))
    ]
    sub = argparse.Namespace(
        data_root=root,
        work=p(work, "study"),
        cpus=a.cpus,
        mem_gb=a.mem_gb,
        profile=a.profile,
        solo_cpus=a.cpus,
        slot_a=a.slot_a,
        slot_b=a.slot_b,
        nice=19,
        run_name="smoke",
        allow_foreign=True,
        gate_wait_s=1,
        backends=",".join(backends),
        only=a.only,
        reps=1,
        rounds="",
        allow_problems=True,
    )
    os.makedirs(sub.work)
    cmd_check_data(sub)
    if cmd_prepare(sub):
        return 1
    for b in backends:
        if getattr(ENGINES[b], "STUB", False):
            continue
        sub.backend = b
        try:
            cmd_load(sub)
            cmd_qualify(sub)
        except Exception as e:
            print(f"{b}: {type(e).__name__}: {str(e)[:300]}")
    cmd_solo(sub)
    table = outcome_table(core.read_rows(p(sub.work, "rows.jsonl")), backends)
    open(p(sub.work, "smoke_outcomes.md"), "w").write(table + "\n")
    print("\nOutcomes of one run of each cell (stand-in smoke data, never a result of the study):\n")
    print(table)
    if a.parallel:
        cmd_plan(sub)
        cmd_parallel(sub)
        cmd_analyze(sub)
    return 0


def parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(sp, study=False):
        sp.add_argument("--data-root", required=True, help="a data root: load/ and inputs.json")
        sp.add_argument(
            "--work", required=True, help="the study folder: stores, forms, params, rows, schedule, verdicts"
        )
        sp.add_argument("--cpus", default="0-5")
        sp.add_argument("--mem-gb", type=int, default=24)
        sp.add_argument("--profile", default="small", choices=sorted(data.PROFILES))
        if study:
            sp.add_argument("--backends", default=",".join(BACKENDS))
            sp.add_argument("--only", default="", help="comma list of cells to keep (smoke)")
            sp.add_argument("--solo-cpus", default="0-11")
            sp.add_argument("--slot-a", default="0-5")
            sp.add_argument("--slot-b", default="6-11")
            sp.add_argument("--nice", type=int, default=None)
            sp.add_argument("--run-name", default="unnamed")
            sp.add_argument(
                "--allow-foreign",
                action="store_true",
                help="smoke only: do not void runs for containers of other users",
            )
            sp.add_argument("--gate-wait-s", type=int, default=900)
            sp.add_argument("--rounds", default="", help="parallel only: the rounds A-B of the schedule (default all)")

    s = sub.add_parser("make-synth")
    s.add_argument("--data-root", required=True)
    s.add_argument("--profile", default="smoke", choices=sorted(data.PROFILES))
    s.set_defaults(f=cmd_make_synth)
    s = sub.add_parser("make-ldbc")
    s.add_argument("--data-root", required=True)
    s.add_argument(
        "--snb-dir",
        required=True,
        help="the unpacked social_network-sf1-CsvCompositeMergeForeign-LongDateFormatter folder",
    )
    s.add_argument(
        "--max-persons",
        type=int,
        default=0,
        help="keep the N best-connected persons and what hangs on them (0: the whole graph)",
    )
    s.set_defaults(f=cmd_make_ldbc)
    s = sub.add_parser("check-data")
    common(s)
    s.set_defaults(f=cmd_check_data)
    s = sub.add_parser("prepare")
    common(s)
    s.set_defaults(f=cmd_prepare)
    s = sub.add_parser("print-queries")
    s.add_argument("--out", default="")
    s.set_defaults(f=cmd_print_queries)
    s = sub.add_parser("options")
    s.set_defaults(f=cmd_options)
    s = sub.add_parser("load")
    common(s)
    s.add_argument("--backend", required=True, choices=list(ge.ENGINES))
    s.set_defaults(f=cmd_load)
    s = sub.add_parser("qualify")
    common(s)
    s.add_argument("--backend", required=True, choices=list(ge.ENGINES))
    s.set_defaults(f=cmd_qualify)
    s = sub.add_parser("run-one")
    common(s)
    s.add_argument("--cell-json", required=True)
    s.add_argument("--claim-cpus", required=True)
    s.add_argument("--run-dir", required=True)
    s.set_defaults(f=cmd_run_one)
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
    s.add_argument("--backends", default=",".join(BACKENDS))
    s.add_argument("--profile", default="smoke", choices=sorted(data.PROFILES))
    s.add_argument("--cpus", default="0-5")
    s.add_argument("--slot-a", default="0-2")
    s.add_argument("--slot-b", default="3-5")
    s.add_argument("--mem-gb", type=int, default=2)
    s.add_argument("--only", default="", help="comma list of cells to keep")
    s.add_argument(
        "--parallel", action="store_true", help="also plan, run the parallel pass and analyze (slow: every cell again)"
    )
    s.set_defaults(f=cmd_smoke)
    return ap


def main(argv=None):
    setup()
    a = parser().parse_args(argv)
    return a.f(a)


if __name__ == "__main__":
    sys.exit(main())
