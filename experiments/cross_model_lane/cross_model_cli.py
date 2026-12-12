#!/usr/bin/env python3
"""The cross-model lane: one command for every step of the study (rules in PREREG-cross-model-lane.md, design 3.10 of docs/next-design.md).

  generate     the stand-in data root of a profile (smoke, micro); the registered Caselaw and CourtListener join is not built yet and the real profile refuses
  check-data   verify the data root against its SHA-256 manifest (`inputs.json`); `--deep` also re-reads the files and checks the row hashes
  prepare      draw the seeded bindings of CM01 to CM10 and compute the exact top-10 of every vector step (the oracle)
  load         bulk-load one engine once into a store (the state the read cells run on)
  qualify      untimed: pick each operation's form per engine and check its answer (a write operation by its post-state on a copy), run the CM10 atomicity trial, check that
               the bulk-loaded state equals the manifest, read back the setting of each class and count the `fsync` calls against commits
  solo / plan / parallel / analyze   the passes of the table lanes, unchanged (table_driver, table_core, table_analyze), over these cells
  run-one      (internal) one run in this process, prints one ROW line
  smoke        every step on a tiny stand-in data root, then the cells and outcomes table

Run with the engines' packages in one environment, for example
  uv run --no-project --with duckdb==2.0.1 python -I cross_model_lane/cross_model_cli.py ...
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
for p_ in (HERE, TL):
    if p_ not in sys.path:
        sys.path.insert(0, p_)

import cross_model_cells as cc  # noqa: E402
import cross_model_data as data  # noqa: E402
import cross_model_engines as ce  # noqa: E402
import table_analyze as analyze  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402

EXP = os.path.dirname(HERE)
if EXP not in sys.path:
    sys.path.insert(0, EXP)
import bounded_class as bc  # noqa: E402


def setup():
    """Tell the shared harness this lane family before anything reads a cell id: rows say cross_model_lane/1, no lane is an OLTP lane (one stream, no concurrent clients:
    n=5 for every cell), and the driver starts this file for a run. Called by `main`, never at import."""
    core.HARNESS = cc.HARNESS
    core.use_lanes((cc.LANE_READ, cc.LANE_WRITE), ())
    driver.CLI = os.path.abspath(__file__)


ENGINES = {**ce.ENGINES, **ce.STUBS}
BACKENDS = list(ce.ENGINES) + list(ce.STUBS)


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


def check(a, deep=False):
    man = read_json(p(a.data_root, "inputs.json"))
    probs = core.verify_inputs(a.data_root, man)
    if deep and not probs:
        got = data.table_digests(data.files_of(a.data_root))
        for m in sorted(set(got) | set(man["tables"])):
            if got.get(m) != man["tables"].get(m):
                probs.append(
                    f"table {m}: rows and row hash {got.get(m)} differ from the manifest's {man['tables'].get(m)}"
                )
    return man, probs


def cmd_generate(a):
    man = data.generate(a.data_root, a.profile, a.seed, standin_flag=a.standin)
    print(
        f"{a.data_root}: {man['generator']['kind']} generator, profile {a.profile}, {man['tables']['records']['rows']} records, {man['tables']['edges']['rows']} edges"
    )
    return 0


def cmd_check_data(a):
    man, probs = check(a, a.deep)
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
    params, golden = data.draw_params(a.data_root, man["profile"])
    params["inputs_sha256"] = core.sha256_file(p(a.data_root, "inputs.json"))
    params["tables"] = man["tables"]
    params["generator"] = {k: man["generator"].get(k) for k in ("kind", "name", "seed", "n", "dim")}
    json.dump(params, open(p(a.work, "params.json"), "w"), sort_keys=True)
    with gzip.open(p(a.work, "golden.json.gz"), "wt") as fh:
        json.dump(golden, fh)
    print(
        f"prepared {len(data.READ_OPS) + len(data.WRITE_OPS)} operations with {params['k']} results per vector step, answers sha256 {params['answers_sha256'][:16]}"
    )
    return 0


def cmd_load(a):
    _, probs = check(a)
    if probs:
        print("inputs differ from their manifest, nothing is loaded:\n  " + "\n  ".join(probs))
        return 1
    eng = make_engine(a.backend, a)
    store = p(a.work, "store", a.backend)
    info = eng.load(a.data_root, store)
    man = read_json(p(a.data_root, "inputs.json"))
    want = {m: t["rows"] for m, t in man["tables"].items()}
    info.update(
        {
            "backend": a.backend,
            "scale": cc.scale_name(man["profile"]),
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


def stub_form(eng_cls, op):
    if op in eng_cls.CANNOT:
        return {"outcome": "cannot express", "error": eng_cls.CANNOT[op], "tried": []}
    return {"outcome": "not run", "error": eng_cls.reason, "tried": []}


def classify(eng):
    return lambda e: "syntax" if eng.is_syntax_error(e) else "error"


CHILD = """
import json, sys, time
sys.path[:0] = {paths!r}
import cross_model_engines as ce
e = ce.ENGINES[{backend!r}](cpus="0", mem_gb=1, durability={cls!r})
e.probe_open({run_dir!r})
t0 = time.time()
for i in range({n}):
    e.probe_commit(i)
t1 = time.time()
print(json.dumps({{"t0": t0, "t1": t1}}))
"""


def durability_record(a, commits=300):
    """Per class (design 3.0): the setting read back from the running engine, and the durability calls per commit counted under a tracer in a short untimed pass of
    single-row commits. Returns ({class: record}, ok). `ok` is False when a read-back differs or a count fails its rule; a tracer that cannot run is `not run` with its
    reason, never a pass."""
    out, ok_all = {}, True
    key = cc.ENGINE_DESIGN_ROW.get(a.backend)
    if key is None:
        return {}, True
    for cls in [bc.BOUNDED] + ([bc.STRICT] if bc.has_check_cell(key) else []):
        run = p(a.work, "run", f"dur-{a.backend}-{cls}")
        e = make_engine(a.backend, a, cls)
        if getattr(ENGINES[a.backend], "klass", "") == "served":
            e.open(
                p(a.work, "store", a.backend), run + "-open", True
            )  # a served engine has no in-process probe: its class is read back from a run on a copy of the store
        else:
            e.probe_open(run + "-open")
        ok, bad = e.settings_ok()
        fields = e.durability_fields()
        e.close()
        shutil.rmtree(run + "-open", ignore_errors=True)
        if getattr(ENGINES[a.backend], "klass", "") == "served":
            check_ = {
                "class": cls,
                "status": "not run",
                "reason": "a served engine: its sync calls are counted on the server side by experiments/durability_audit",
            }
            counted = check_
        else:
            counted = bc.count_sync_calls(
                CHILD.format(paths=[HERE, TL, EXP], backend=a.backend, cls=cls, run_dir=run + "-traced", n=commits),
                commits,
                run + "-trace",
                cpus=a.cpus,
            )
            check_ = (
                bc.sync_check_for(key, cls, counted["calls"], counted["commits"])
                if "calls" in counted
                else {"class": cls, **counted}
            )
        out[cls] = {
            "settings_ok": ok,
            "differs": bad,
            "readback": fields["durability_readback"],
            "row_fields": fields,
            "sync_count": counted,
            "sync_check": check_,
        }
        ok_all = ok_all and ok and check_["status"] != "failed"
        for d in ("-traced", "-trace"):
            shutil.rmtree(run + d, ignore_errors=True)
        print(
            a.backend,
            cls,
            "settings read back",
            "ok" if ok else f"DIFFER {bad}",
            "|",
            check_["status"],
            check_.get("calls_per_commit", ""),
            check_.get("reason", ""),
        )
    return out, ok_all


def cmd_qualify(a):
    params = read_json(p(a.work, "params.json"))
    golden = read_json(p(a.work, "golden.json.gz"), gz=True)
    man = read_json(p(a.data_root, "inputs.json"))
    fpath = p(a.work, f"forms_{a.backend}.json")
    forms = read_json(fpath) if os.path.exists(fpath) else {}
    grader = cc.Grader(a.data_root, params, golden)
    store = p(a.work, "store", a.backend)
    eng = make_engine(a.backend, a)
    run_dir = p(a.work, "run", "qualify-" + a.backend)
    eng.open(store, run_dir, False)
    ok, bad = eng.settings_ok()
    if not ok:
        print("settings differ:", bad)
        return 1
    eng.dim = params["dim"]
    counter = [0]

    def open_writable():
        counter[0] += 1
        e = make_engine(a.backend, a)
        e.open(store, p(a.work, "run", f"qualify-{a.backend}-w{counter[0]}"), True)
        e.dim = params["dim"]
        return e

    for op in cc.OPS:
        if op in forms:
            continue
        forms[op] = cc.qualify_op(eng, op, params, grader, classify(eng), open_writable)
        json.dump(forms, open(fpath, "w"), indent=1)
        print(a.backend, op, forms[op]["outcome"], forms[op].get("form", ""))
        for t_ in (
            forms[op].get("tried", [])[:-1] if forms[op]["outcome"] == "rewrite" else []
        ):  # the forms that were tried first and not accepted, with what the engine answered
            print("   tried", t_.get("form"), t_.get("status"), (t_.get("error") or t_.get("note") or "")[:300])
    state = eng.state_digests()
    if (
        hasattr(eng, "clock") and hasattr(eng.clock, "inside")
    ):  # the composed stacks: the time in our glue against the time in the three engines (design 3.10), over the qualify calls
        gs = eng.run_stats()
        print(
            f"{a.backend} glue share {gs['glue_share']:.3f} (glue {gs['glue_s']:.2f} s of {gs['op_s']:.2f} s in the operations, qualify calls on the smoke profile)"
            if gs["glue_share"] is not None
            else f"{a.backend} glue share not measured"
        )
    eng.close()
    shutil.rmtree(run_dir, ignore_errors=True)
    if cc.TRIAL not in forms:

        def trial_engine():
            e = make_engine(a.backend, a)
            e.open(store, p(a.work, "run", f"qualify-{a.backend}-trial"), True)
            return e

        forms[cc.TRIAL] = cc.qualify_trial(trial_engine, params)
        json.dump(forms, open(fpath, "w"), indent=1)
        print(a.backend, cc.TRIAL, forms[cc.TRIAL]["outcome"], "torn", forms[cc.TRIAL].get("torn"))
    equal = state == {m: {"rows": t["rows"], "row_hash": t["row_hash"]} for m, t in man["tables"].items()}
    load = {"digests": state, "equal_to_manifest": equal, "bulk_path": eng.BULK_PATH}
    json.dump(load, open(p(a.work, f"load_{a.backend}.json"), "w"), indent=1)
    print(a.backend, "loaded state: equal to the manifest" if equal else "LOADED STATE DIFFERS FROM THE MANIFEST")
    dur, dur_ok = durability_record(a)
    json.dump(dur, open(p(a.work, f"durability_{a.backend}.json"), "w"), indent=1, default=str)
    shutil.rmtree(p(a.work, "run"), ignore_errors=True)
    return 0 if equal and dur_ok else 1


def cmd_run_one(a):
    cell = json.loads(a.cell_json)
    eng = make_engine(
        cell["backend"], a, bc.class_of_cell(cell["durability_class"])
    )  # a read-only cell has no class: its engine is opened in the default
    fpath = p(a.work, f"forms_{cell['backend']}.json")
    forms = read_json(fpath) if os.path.exists(fpath) else {}
    params = read_json(p(a.work, "params.json"))
    golden = read_json(p(a.work, "golden.json.gz"), gz=True)

    def emit(row, hard):
        sys.stdout.write("ROW " + json.dumps(row, default=str) + "\n")
        sys.stdout.flush()
        if hard:
            os._exit(0)

    cc.execute(
        cell,
        eng,
        p(a.work, "store", cell["backend"]),
        a.run_dir,
        forms,
        params,
        cc.Grader(a.data_root, params, golden),
        a.claim_cpus,
        emit,
    )
    shutil.rmtree(a.run_dir, ignore_errors=True)
    return 0


def study_cells(a):
    out = []
    only = set(a.only.split(",")) if a.only else None
    man = read_json(p(a.data_root, "inputs.json"))
    scale = cc.scale_name(man["profile"])
    for b in a.backends.split(","):
        fp = p(a.work, f"forms_{b}.json")
        forms = read_json(fp) if os.path.exists(fp) else {}
        for c in cc.cell_list([b], scale):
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
    ctx = mkctx(a)
    driver.static_rows(ctx, [(c, f) for c, f in cs if not f.get("method")])
    driver.solo_pass(ctx, [(c, bool(f.get("method"))) for c, f in cs if not cc.is_check_cell(c)], reps=a.reps)
    check_cells = [(c, bool(f.get("method"))) for c, f in cs if cc.is_check_cell(c)]
    if check_cells:  # the `strict` check cell: solo, n=3, never in the parallel pass (design 3.0)
        driver.solo_pass(ctx, check_cells, reps=cc.CHECK_REPS)
    return 0


def cmd_plan(a):
    rows = [
        r for r in core.read_rows(p(a.work, "rows.jsonl")) if not cc.is_check_cell(r)
    ]  # the check cell is not part of the parallel pass
    sched = core.build_schedule(analyze.solo_stats(rows))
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
    return mkctx(a), sched, [c for c, f in study_cells(a) if not cc.is_check_cell(c)]


def cmd_parallel(a):
    driver.parallel_pass(*parallel_lane(a))
    return 0


def cmd_analyze(a):
    rows = [
        r for r in core.read_rows(p(a.work, "rows.jsonl")) if not cc.is_check_cell(r)
    ]  # a check cell has solo rows only: no verdict of the parallel pass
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
            first.setdefault((r["workload"], r["durability_class"], r["backend"]), r)
    cells = sorted({(w, d) for w, d, _ in first}, key=lambda x: (cc.OPS.index(x[0]), x[1]))
    lines = ["| cell | class | " + " | ".join(backends) + " |", "|---|---|" + "---|" * len(backends)]
    for w, d in cells:
        cols = []
        for b in backends:
            r = first.get((w, d, b))
            if r is None:
                cols.append("no row")
                continue
            o = r.get("outcome", "?")
            if r.get("form"):
                o += f" ({r['form']})"
            if r.get("durability_flag"):
                o += f" [{r['durability_flag']}]"
            if "is a stub" in str(r.get("error")):
                o = "stub"
            elif r.get("outcome") != "answered" and r.get("error"):
                o += f": {str(r['error'])[:60]}"
            cols.append(o)
        lines.append(f"| {w} | {d} | " + " | ".join(cols) + " |")
    return "\n".join(lines)


def installed(name):
    return {"duckdb": importlib.util.find_spec("duckdb") is not None}.get(name, True)


def cmd_smoke(a):
    """Every step on a tiny stand-in data root: every cell once per engine (through the same child process as a study run), then the table of outcomes."""
    work = os.path.abspath(a.work)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    root = p(work, "data")
    data.generate(root, a.profile)
    backends = [
        b for b in a.backends.split(",") if b in ENGINES and installed(b) or getattr(ENGINES.get(b), "STUB", False)
    ]
    sub = argparse.Namespace(
        data_root=root,
        work=p(work, "study"),
        cpus=a.cpus,
        mem_gb=a.mem_gb,
        solo_cpus=a.cpus,
        workers=a.workers,
        budget_gb=a.budget_gb,
        margin_mb=a.margin_mb,
        no_cgroup=getattr(a, "no_cgroup", False),
        nice=19,
        run_name="smoke",
        allow_foreign=True,
        gate_wait_s=1,
        backends=",".join(backends),
        only=a.only,
        reps=1,
        allow_problems=True,
        deep=True,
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
        except Exception as e:  # noqa: BLE001
            print(f"{b}: {type(e).__name__}: {str(e)[:300]}")
    cmd_solo(sub)
    rows = core.read_rows(p(sub.work, "rows.jsonl"))
    table = outcome_table(rows, backends)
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
        if study:
            sp.add_argument("--backends", default=",".join(BACKENDS))
            sp.add_argument("--only", default="", help="comma list of workloads to keep (smoke)")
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
            sp.add_argument("--no-cgroup", action="store_true", help="smoke only: no cgroup memory limit per run")
            sp.add_argument("--nice", type=int, default=None)
            sp.add_argument("--run-name", default="unnamed")
            sp.add_argument(
                "--allow-foreign",
                action="store_true",
                help="smoke only: do not void runs for containers of other users",
            )
            sp.add_argument("--gate-wait-s", type=int, default=900)

    s = sub.add_parser("generate")
    s.add_argument("--data-root", required=True)
    s.add_argument("--profile", default="smoke", choices=sorted(data.PROFILES))
    s.add_argument("--seed", type=int, default=data.GEN_SEED)
    s.add_argument("--standin", action="store_true", help="required: the real join is not built yet")
    s.set_defaults(f=cmd_generate)
    s = sub.add_parser("check-data")
    common(s)
    s.add_argument("--deep", action="store_true", help="also re-read the data and compare the row hashes")
    s.set_defaults(f=cmd_check_data)
    s = sub.add_parser("prepare")
    common(s)
    s.set_defaults(f=cmd_prepare)
    s = sub.add_parser("load")
    common(s)
    s.add_argument("--backend", required=True, choices=list(ce.ENGINES))
    s.set_defaults(f=cmd_load)
    s = sub.add_parser("qualify")
    common(s)
    s.add_argument("--backend", required=True, choices=list(ce.ENGINES))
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
    s.add_argument("--profile", default="smoke", choices=["smoke", "micro"])
    s.add_argument("--cpus", default="0-5")
    s.add_argument("--workers", default=None)
    s.add_argument("--budget-gb", type=float, default=None)
    s.add_argument("--margin-mb", type=int, default=None)
    s.add_argument("--mem-gb", type=int, default=2)
    s.add_argument("--only", default="", help="comma list of workloads to keep")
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
