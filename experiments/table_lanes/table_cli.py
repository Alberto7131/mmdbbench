#!/usr/bin/env python3
"""The table lanes: one command for every step of the study (see PREREG-pass-1.md and docs/reproduce.md, cell `table_lanes`).

  check-data   verify the input files against their SHA-256 manifest
  prepare      write the seeded worksets (keys, update sets) next to the study
  load         load one engine once into a store, from the checksummed inputs
  qualify      untimed: pick each query's form per engine and check its answer (writes forms_<engine>.json)
  solo         the solo pass, n runs per cell
  plan         schedule of the parallel pass and the bounds, from the solo rows
  parallel     the shared-queue parallel pass (--workers, --budget-gb, --margin-mb: no default)
  analyze      verdict per cell, class verdicts, the A/A control, a markdown table
  run-one      (internal) one run in this process, prints one ROW line
  txncheck     untimed: on a class with a transaction, a read_modify_write whose second write fails leaves no partial write (#547)
  readback     untimed: open the loaded engine at each class it has (bounded, and strict where it has a check cell), apply and READ BACK the class settings, fail on a difference
  durability   untimed: the setting read back at each class and the durability calls per commit under a tracer (design 3.0), in-process engines
  smoke-data   tiny-scale data from the official dbgen, for smoke.sh (never a study input)
  standin-data the same from DuckDB's own dbgen, where the official tool cannot be fetched (CI), with a check against DuckDB's expected answers (never a study input)

Run with the engines' packages in one environment, for example
  uv run --no-project --with duckdb==2.0.1 --with arcadedb-jvm==26.11.1 --with 'psycopg[binary]' python table_lanes/table_cli.py ...
"""

import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import table_analyze as analyze  # noqa: E402
import table_cells as cells  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402
import table_engines as engines  # noqa: E402
import table_standin as standin  # noqa: E402
import table_tpch as tpch  # noqa: E402

BACKENDS = list(engines.ENGINES)


def setup():
    """Put the table lanes' own registration back (harness name, lanes, the driver's child command). Only a mixed pass (mixed_pass.py) calls it: it runs the
    lanes of several families in one process, and each lane's `setup` sets what the others change."""
    core.HARNESS, lanes, oltp = core.DEFAULTS
    core.use_lanes(lanes, oltp)
    driver.CLI = os.path.abspath(__file__)


def p(work, *a):
    return os.path.join(work, *a)


def manifest_for(args):
    path = args.manifest or os.path.join(HERE, "inputs_small.json")
    return json.load(open(path)), path


def scale_tag(manifest):
    return manifest.get("scale", "tpch_small")


def cmd_check_data(a):
    m, path = manifest_for(a)
    probs = core.verify_inputs(a.data_root, m)
    print(f"{path}: {len(m['files'])} files, {len(probs)} problems")
    for x in probs:
        print("  " + x)
    return 1 if probs else 0


def cmd_prepare(a):
    m, path = manifest_for(a)
    probs = core.verify_inputs(a.data_root, m)
    if probs:
        print("inputs differ from their manifest, nothing is prepared:\n  " + "\n  ".join(probs))
        return 1
    os.makedirs(a.work, exist_ok=True)
    ws = tpch.workset(os.path.join(a.data_root, "data"), os.path.join(a.data_root, "updates"))
    json.dump(ws, open(p(a.work, "workset.json"), "w"))
    json.dump(
        {"manifest": path, "manifest_sha256": core.sha256_file(path), "scale": scale_tag(m)},
        open(p(a.work, "inputs_used.json"), "w"),
    )
    print(
        "prepared",
        {
            k: (
                len(v[1])
                if isinstance(v, (list, tuple)) and len(v) == 2 and isinstance(v[0], list)
                else (len(v) if isinstance(v, list) else v)
            )
            for k, v in ws.items()
        },
    )
    return 0


def make_engine(name, a, durability=None):
    return engines.ENGINES[name](
        cpus=a.cpus, mem_gb=a.mem_gb, durability=durability or getattr(a, "durability", engines.CLASS_BOUNDED)
    )


def cmd_load(a):
    m, _ = manifest_for(a)
    probs = core.verify_inputs(a.data_root, m)
    if probs:
        print("inputs differ from their manifest, nothing is loaded:\n  " + "\n  ".join(probs))
        return 1
    eng = make_engine(a.backend, a)
    store = p(a.work, "store", a.backend)
    info = eng.load(os.path.join(a.data_root, "data"), store)
    info.update(
        {
            "backend": a.backend,
            "scale": scale_tag(m),
            "manifest_sha256": core.sha256_file(a.manifest or os.path.join(HERE, "inputs_small.json")),
            "ts_utc": core.now_utc(),
        }
    )
    json.dump(info, open(p(store, "load.json"), "w"), indent=1, default=str)
    print(a.backend, "loaded in", round(info["build_s"], 1), "s", info["rows"])
    return 0


def _syntaxish(eng, exc):
    return eng.is_syntax_error(exc)


def cmd_qualify(a):
    m, _ = manifest_for(a)
    eng = make_engine(a.backend, a)
    qs = tpch.load_queries(os.path.join(a.data_root, "queries-validation"))
    answers_dir = os.path.join(a.data_root, "answers")
    ref_dir = p(a.work, "ref")
    os.makedirs(ref_dir, exist_ok=True)
    fpath = p(a.work, f"forms_{a.backend}.json")
    forms = json.load(open(fpath)) if os.path.exists(fpath) else {}
    run_dir = p(a.work, "run", "qualify-" + a.backend)
    eng.open(p(a.work, "store", a.backend), run_dir, True)  # Q15 creates a view: a copy of the store, like a write cell
    import threading

    for n in range(1, 23):
        key = f"q{n:02d}"
        if key in forms:
            continue
        ref, src = cells.reference(n, answers_dir, ref_dir)
        tried, chosen, outcome, last_err = [], None, None, None
        kinds = set()
        for form in eng.forms():
            stmts = tpch.apply_form(qs[n]["stmts"], form)
            eng.query_no = n  # an engine with a language of its own (table_native.py) runs its translation of query n

            def fire():
                forms[key] = {
                    "outcome": "over cap",
                    "error": f"form {form} passed the cap of {core.CAP_S} s",
                    "tried": tried + [{"form": form, "status": "over cap"}],
                }
                json.dump(forms, open(fpath, "w"), indent=1)
                os._exit(3)

            timer = threading.Timer(core.CAP_S, fire)
            timer.daemon = True
            timer.start()
            try:
                rows = eng.script(stmts)
                timer.cancel()
            except Exception as e:
                timer.cancel()
                err = f"{type(e).__name__}: {e}"[:500]
                kinds.add("syntax" if _syntaxish(eng, e) else "other")
                tried.append({"form": form, "status": "error", "error": err})
                last_err = err
                continue
            if ref is None and a.backend == "duckdb":
                json.dump(
                    [[str(v) if v is not None else None for v in r] for r in rows],
                    open(os.path.join(ref_dir, f"q{n}.json"), "w"),
                )
                ref, src = cells.reference(n, answers_dir, ref_dir)
            ok, note = cells.check_answer(rows, ref)
            tried.append(
                {
                    "form": form,
                    "status": "ok" if ok else ("wrong" if ok is False else "no reference"),
                    "note": note,
                    "rows": len(rows),
                }
            )
            if ok:
                chosen = form
                break
            kinds.add("wrong")
        if chosen:
            forms[key] = {
                "form": chosen,
                "outcome": "answered" if chosen == "suite" else "rewrite",
                "tried": tried,
                "reference": src,
            }
        else:
            noref = any(t["status"] == "no reference" for t in tried)
            outcome = (
                "not run"
                if noref
                else ("wrong" if "wrong" in kinds else ("cannot express" if kinds == {"syntax"} else "error"))
            )
            if noref:
                last_err = "no reference answer for this query"
            forms[key] = {"outcome": outcome, "error": last_err, "tried": tried}
        json.dump(forms, open(fpath, "w"), indent=1)
        print(a.backend, key, forms[key]["outcome"], forms[key].get("form", ""))
    eng.close()
    import shutil

    shutil.rmtree(run_dir, ignore_errors=True)
    return 0


def _load_ctx(a):
    ws_path = p(a.work, "workset.json")
    return json.load(open(ws_path)) if os.path.exists(ws_path) else {}


def cmd_run_one(a):
    engines.install_term_handlers()  # the driver ends a filler with SIGTERM: the engine must close first (#370)
    cell = json.loads(a.cell_json)
    # the engine runs at the class of its cell; a read has no class and runs at the one class of the study
    eng = make_engine(cell["backend"], a, None if cell["durability_class"] == "-" else cell["durability_class"])
    qs = tpch.load_queries(os.path.join(a.data_root, "queries-validation")) if cell["lane"] == cells.LANE_OLAP else None
    fpath = p(a.work, f"forms_{cell['backend']}.json")
    forms = json.load(open(fpath)) if os.path.exists(fpath) else {}
    ws = _load_ctx(a)

    def emit(row, hard):
        sys.stdout.write("ROW " + json.dumps(row, default=str) + "\n")
        sys.stdout.flush()
        if hard:
            os._exit(0)

    cells.execute(
        cell,
        eng,
        p(a.work, "store", cell["backend"]),
        a.run_dir,
        forms,
        qs,
        ws,
        os.path.join(a.data_root, "answers"),
        p(a.work, "ref"),
        a.claim_cpus,
        emit,
    )
    import shutil

    shutil.rmtree(a.run_dir, ignore_errors=True)
    return 0


def study_cells(a):
    out = []
    only = set(a.only.split(",")) if a.only else None
    m, _ = manifest_for(a)
    tag = scale_tag(m)
    for c in cells.cell_list(a.backends.split(","), tag):
        if only and c["workload"] not in only:
            continue
        f = {}
        if c["lane"] == cells.LANE_OLAP:
            fp = p(a.work, f"forms_{c['backend']}.json")
            f = json.load(open(fp)).get(c["workload"], {}) if os.path.exists(fp) else {}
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
    driver.static_rows(ctx, [(c, f) for c, f in cs if c["lane"] == cells.LANE_OLAP and not f.get("form")])
    driver.solo_pass(
        ctx,
        [(c, c["lane"] != cells.LANE_OLAP or bool(f.get("form"))) for c, f in cs],
        reps=a.reps,
        check_reps=core.CHECK_RUNS,
    )
    return 0


def cmd_plan(a):
    rows = core.read_rows(p(a.work, "rows.jsonl"))
    stats = core.plan_stats(
        analyze.solo_stats(rows),
        lambda: [core.cell_id(c) for c, _ in study_cells(a)],
        getattr(a, "peak_fallback_gb", None),
    )  # the check cell is solo only
    sched = core.build_schedule(stats)
    probs = core.schedule_check(sched)
    json.dump(sched, open(p(a.work, "schedule.json"), "w"), indent=1)
    # no bounds here: the bound of a cell comes from its anchors of the pass and is computed by `analyze` (PREREG-pass-2 section 3)
    print(
        f"schedule: {len(sched['needed'])} queued cells, {len(stats)} cells, {len(probs)} problems; schedule sha256 {core.sha256_file(p(a.work, 'schedule.json'))[:16]}"
    )
    for x in probs[:10]:
        print("  " + x)
    return 1 if probs and not a.allow_problems else 0


def parallel_lane(a):
    """(ctx, schedule, cells) of this lane's parallel pass: what `driver.parallel_pass` takes, and what a mixed pass (experiments/mixed_pass.py) merges."""
    sched = json.load(open(p(a.work, "schedule.json")))
    cs = [c for c, _ in study_cells(a)]
    return mkctx(a), sched, cs


def cmd_parallel(a):
    driver.parallel_pass(*parallel_lane(a))
    return 0


def cmd_import_solo(a):
    """Reuse the valid solo rows of an earlier pass as the solo column (PREREG-pass-2 section 7). The file's SHA-256 must be the one given."""
    if core.sha256_file(a.source) != a.source_sha256:
        print("IMPORT_FAIL: the file differs from the given SHA-256", file=sys.stderr)
        return 2
    path = p(a.work, "rows.jsonl")
    have = {r.get("run_id") for r in core.read_rows(path)} if os.path.exists(path) else set()
    keep = [
        r
        for r in analyze.valid(core.read_rows(a.source), "solo")
        if r.get("role") == "data" and r.get("run_id") not in have
    ]
    for r in keep:
        core.append_row(path, dict(r, reused_from=a.source_sha256[:16]))
    print(f"imported {len(keep)} solo rows of {len({core.cell_id(r) for r in keep})} cells from {a.source_sha256[:16]}")
    return 0


def cmd_analyze(a):
    rows = core.read_rows(p(a.work, "rows.jsonl"))
    sched = (
        json.load(open(p(a.work, "schedule.json"))) if os.path.exists(p(a.work, "schedule.json")) else {"classes": {}}
    )
    v = analyze.verdicts(rows, sched.get("classes"))
    json.dump(v, open(p(a.work, "verdicts.json"), "w"), indent=1, default=str)
    open(p(a.work, "verdicts.md"), "w").write(analyze.table(v))
    aa = v["aa"] or {}
    ratio = f", ratio {aa['ratio']:.3f}" if "ratio" in aa else ""
    print("cells", len(v["cells"]), "A/A", aa.get("verdict", "none"), ratio.lstrip(", "))
    return 0


def cmd_readback(a):
    """For the engines that run in a container or a process of their own (`durability` traces the in-process ones): the class is applied at open and the settings are
    read back from the running engine, as the write rows carry them (#328, the `strict` read-back). Writes `capabilities_<backend>.json`, one entry per class."""
    os.makedirs(a.work, exist_ok=True)
    out, bad_any = {}, False
    classes = [engines.CLASS_BOUNDED] + ([engines.CLASS_STRICT] if engines.ENGINES[a.backend].has_check_cell() else [])
    fpath = p(a.work, f"capabilities_{a.backend}.json")
    if a.only_class:
        # an engine whose setting is a JVM argument of the process (ArcadeDB embedded) reads one class per process: the call merges its class into the file
        classes = [c for c in classes if c == a.only_class]
        out = json.load(open(fpath)) if os.path.exists(fpath) else {}
    for cls in classes:
        eng = make_engine(a.backend, a, cls)
        run_dir = p(a.work, "run", f"readback-{a.backend}-{cls}")
        try:
            eng.open(p(a.work, "store", a.backend), run_dir, True)
            ok, bad = eng.settings_ok()
            out[f"durability_{cls}"] = {
                "status": "ok" if ok else "error",
                "error": "" if ok else f"read back differs from the class: {bad}",
                "readback": eng.settings(),
                "row_fields": eng.durability_fields(),
            }
        except Exception as e:
            out[f"durability_{cls}"] = {"status": "error", "error": f"{type(e).__name__}: {e}"[:400]}
        finally:
            eng.close()
        bad_any |= out[f"durability_{cls}"]["status"] == "error"
        print(a.backend, cls, out[f"durability_{cls}"]["status"], out[f"durability_{cls}"].get("error", ""))
    json.dump(out, open(fpath, "w"), indent=1, default=str)
    return 1 if bad_any else 0


def cmd_txncheck(a):
    """Untimed, for the classes that have a transaction and say `TXN_CHECK` (#547): a read_modify_write whose second write fails must leave no partial write. Opens a copy of the loaded
    engine (as `readback` does), runs `cells.rollback_check` on the first key of the workset, and writes `capabilities_<backend>.txn.json` (status ok or error)."""
    os.makedirs(a.work, exist_ok=True)
    cls = engines.ENGINES[a.backend]
    out = {}
    eng = make_engine(a.backend, a, engines.CLASS_BOUNDED)
    try:
        if not cls.has_txn:
            out["transaction_rollback"] = {"status": "error", "error": "the class says it has no transaction"}
        else:
            eng.open(p(a.work, "store", a.backend), p(a.work, "run", f"txncheck-{a.backend}"), True)
            out["transaction_rollback"] = cells.rollback_check(eng, _load_ctx(a))
    except Exception as e:
        out["transaction_rollback"] = {"status": "error", "error": f"{type(e).__name__}: {e}"[:400]}
    finally:
        eng.close()
    print(
        a.backend,
        "transaction_rollback",
        out["transaction_rollback"]["status"],
        out["transaction_rollback"].get("error", ""),
    )
    json.dump(out, open(p(a.work, f"capabilities_{a.backend}.txn.json"), "w"), indent=1, default=str)
    return 1 if out["transaction_rollback"]["status"] == "error" else 0


def cmd_durability(a):
    """Untimed: per class, the setting read back from the opened engine and the durability calls per commit under a tracer (design 3.0). In-process engines."""
    os.makedirs(a.work, exist_ok=True)
    out = cells.durability_check(a.backend, a.cpus, a.work, a.commits)
    json.dump(out, open(p(a.work, f"durability_{a.backend}.json"), "w"), indent=1, default=str)
    return (
        1
        if any(
            not v.get("settings_ok", True) or v.get("sync_check", {}).get("status") == "failed"
            for v in out.values()
            if isinstance(v, dict)
        )
        else 0
    )


def cmd_smoke_data(a):
    """Smoke data at a tiny scale from the official dbgen and qgen binaries (a built `dbgen/` of the kit) and its manifest. Never a study input."""
    import subprocess

    data = a.data_root
    os.makedirs(p(data, "data"), exist_ok=True)
    os.makedirs(p(data, "updates"), exist_ok=True)
    os.makedirs(p(data, "queries-validation"), exist_ok=True)
    env = dict(
        os.environ, DSS_PATH=p(data, "data"), DSS_QUERY=os.path.join(a.dbgen_dir, "queries"), DSS_CONFIG=a.dbgen_dir
    )
    pre = ["taskset", "-c", a.solo_cpus]
    sf = str(a.sf)
    subprocess.run(
        pre + [os.path.join(a.dbgen_dir, "dbgen"), "-f", "-s", sf],
        cwd=a.dbgen_dir,
        env=env,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        pre + [os.path.join(a.dbgen_dir, "dbgen"), "-f", "-s", sf, "-U", "2"],
        cwd=a.dbgen_dir,
        env=dict(env, DSS_PATH=p(data, "updates")),
        check=True,
        capture_output=True,
    )
    for n in range(1, 23):
        out = subprocess.run(
            [os.path.join(a.dbgen_dir, "qgen"), "-d", "-s", sf, str(n)],
            cwd=a.dbgen_dir,
            env=env,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        open(p(data, "queries-validation", f"q{n}.sql"), "w").write(out)
    rels = [f"data/{t}.tbl" for t in tpch.LOAD_ORDER] + [f"queries-validation/q{n}.sql" for n in range(1, 23)]
    man = core.make_manifest(data, rels)
    man.update({"dataset": "tpch-smoke", "scale": f"tpch_sf{sf}"})
    json.dump(man, open(p(data, "inputs.json"), "w"), indent=1)
    print("smoke data written", {r.split("/")[1]: v["bytes"] for r, v in list(man["files"].items())[:3]})
    return 0


def cmd_standin_data(a):
    """The smoke data of `smoke-data` without the official tools: see table_standin.py. Never a study input."""
    man = standin.build(a.data_root, a.sf)
    print("stand-in data written", {r.split("/")[1]: v["bytes"] for r, v in list(man["files"].items())[:3]})
    return 0


def parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(sp, study=False):
        sp.add_argument(
            "--data-root", required=True, help="a dbgen output folder: data/, queries-validation/, answers/, updates/"
        )
        sp.add_argument("--work", required=True, help="the study folder: stores, forms, rows, schedule, verdicts")
        sp.add_argument("--manifest", default=None, help="inputs manifest (default: inputs_small.json of this folder)")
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
            sp.add_argument(
                "--peak-fallback-gb",
                type=float,
                default=None,
                help="plan: a cell with no measured solo peak is queued at this memory cap (GiB) instead of staying solo only; the schedule records `peak_source`",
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

    s = sub.add_parser("check-data")
    common(s)
    s.set_defaults(f=cmd_check_data)
    s = sub.add_parser("prepare")
    common(s)
    s.set_defaults(f=cmd_prepare)
    s = sub.add_parser("load")
    common(s)
    s.add_argument("--backend", required=True, choices=BACKENDS)
    s.set_defaults(f=cmd_load)
    s = sub.add_parser("qualify")
    common(s)
    s.add_argument("--backend", required=True, choices=BACKENDS)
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
    s = sub.add_parser("import-solo")
    common(s)
    s.add_argument("--source", required=True)
    s.add_argument("--source-sha256", required=True)
    s.set_defaults(f=cmd_import_solo)
    s = sub.add_parser("analyze")
    common(s, True)
    s.set_defaults(f=cmd_analyze)
    s = sub.add_parser("durability")
    s.add_argument("--work", required=True)
    s.add_argument("--backend", required=True, choices=BACKENDS)
    s.add_argument("--cpus", default="14,15")
    s.add_argument("--commits", type=int, default=300)
    s.set_defaults(f=cmd_durability)
    s = sub.add_parser("readback")
    common(s)
    s.add_argument("--backend", required=True, choices=BACKENDS)
    s.add_argument("--only-class", default="", choices=["", "bounded", "strict"])
    s.set_defaults(f=cmd_readback)
    s = sub.add_parser("txncheck")
    common(s)
    s.add_argument("--backend", required=True, choices=BACKENDS)
    s.set_defaults(f=cmd_txncheck)
    s = sub.add_parser("smoke-data")
    common(s, True)
    s.add_argument("--dbgen-dir", required=True, help="the built dbgen folder of the TPC-H kit (smoke data only)")
    s.add_argument("--sf", default="0.01")
    s.set_defaults(f=cmd_smoke_data)
    s = sub.add_parser("standin-data")
    s.add_argument("--data-root", required=True)
    s.add_argument("--sf", default=standin.SF)
    s.set_defaults(f=cmd_standin_data)
    return ap


def main(argv=None):
    a = parser().parse_args(argv)
    return a.f(a)


if __name__ == "__main__":
    sys.exit(main())
