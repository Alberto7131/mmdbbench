"""Command line of the vector lane: plan, check-data, build, cell, run-plan, verdict, smoke. See docs/reproduce.md and PREREG-vector-lane.md."""

import argparse
import hashlib
import json
import math
import os
import sys

from . import cell as cellmod
from . import containers, datasets, engines, queue_run, schedule, scoring, verdict

import bench_common  # noqa: E402  (engines puts experiments/ on sys.path)
import shared_queue as sq  # noqa: E402

PEAK_FACTOR = (
    1.2  # PREREG section 12: the need of a cell in the timed queue is 1.2 times its learned peak, never above the cap
)
HERE = os.path.dirname(os.path.abspath(__file__))
EXPERIMENTS = os.path.dirname(HERE)
ARM_DEPS = {
    "arcadedb_native": ["numpy", "arcadedb{spec}"],
    "arcadedb_jvm": ["numpy", "arcadedb-jvm{spec}"],
    "duckdb_vss": ["numpy", "pyarrow", "duckdb==2.0.1"],
    "sqlite_vec": ["numpy", "sqlite-vec"],
    "sqlite_vec1": [
        "numpy",
        "apsw==3.54.1.0",
    ],  # the SQLite library of the release that vec1 is pinned to (vec1_ext.py)
    "pgvector": ["numpy", "psycopg[binary]", "pgvector"],
    "qdrant": ["numpy", "qdrant-client==1.20.0"],
    "redis": ["numpy", "redis==8.2.0"],
    "mongodb": ["numpy", "pymongo==4.20.2"],
    "arangodb": ["numpy", "python-arango==8.3.8"],
    "ladybugdb": ["numpy", "pyarrow", "ladybug==0.23.1"],
}


def cell_argv(arm, ds, args_list, arcadedb_spec=""):
    """The command of one cell: `uv run` with the dependencies of its arm, then `python -m vector_lane cell ...`."""
    withs = []
    for d in ARM_DEPS[arm] + ["h5py"]:
        withs += ["--with", d.format(spec=arcadedb_spec)]
    return [
        "env",
        f"PYTHONPATH={EXPERIMENTS}",
        "uv",
        "run",
        "--no-project",
        *withs,
        "python",
        "-m",
        "vector_lane",
        "cell",
        "--arm",
        arm,
        "--dataset",
        ds,
        *args_list,
    ]


def read_rows(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(x) for x in f if x.strip()]


def cmd_plan(a):
    s = schedule.build_schedule(schedule.small_cells(engines.support_table()), seed=a.seed)
    schedule.check_schedule(s)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(s, f, indent=1)
    print(
        f"{len(s['cells'])} cells and the A/A copy {s['control']['copy']}, {s['needed']} valid runs per cell, run cap {s['run_cap_s']} s; seed {s['seed']}"
    )


def cmd_check_data(a):
    man = datasets.load_manifest(a.data_root)
    for ds_id, spec in datasets.SPECS.items():
        if spec.fmt == "bigann":
            p = os.path.join(a.data_root, spec.base)
            if not os.path.exists(p):
                print(f"{ds_id}: base file missing")
                continue
            n = datasets.rows_in_file(p, spec.dim)
            hdr = datasets.read_header(p)[0]
            print(
                f"{ds_id}: base {n} rows from the file size (header says {hdr}); expected {spec.n_base}: {'ok' if n == spec.n_base else 'MISMATCH'}"
            )
    if man:
        bad = (
            [e["file"] for e in man["entries"] if os.path.getsize(os.path.join(a.data_root, e["file"])) != e["bytes"]]
            if all(os.path.exists(os.path.join(a.data_root, e["file"])) for e in man["entries"])
            else ["incomplete copy"]
        )
        print("manifest sizes:", "ok" if not bad else f"differ or missing: {bad}")
        return 0 if not bad else 1
    return 0


def cmd_cell(a):
    containers.install_term_handlers()  # the driver ends a `repeat` run with SIGTERM: the engine must still be closed (containers.py)
    cpus = cellmod.parse_cpus(a.cpus or os.environ.get("VECLANE_CPUS", "")) or None
    row = cellmod.run_cell(
        a.arm,
        a.dataset,
        a.rep,
        a.mode,
        a.data_root,
        a.workdir,
        cpus,
        mem_gib=a.mem_gib,
        heap=a.heap,
        calibrate=a.calibrate,
        oppoints_path=a.oppoints,
        calibrate_if_missing=a.calibrate_if_missing,
        smoke_base=a.smoke_base,
        n_base=a.n_base,
        n_queries=a.n_queries,
        verify_sha=a.verify_sha,
        store_root=a.store_root,
    )
    if a.out and os.environ.get("VECLANE_ROLE", "data") == "data":
        cellmod.append_row(a.out, row)
    print(
        json.dumps(
            {
                k: row.get(k)
                for k in (
                    "backend",
                    "dataset",
                    "rep",
                    "outcome",
                    "recall10",
                    "operating_breadth",
                    "p50_ms",
                    "qps",
                    "ingest_s",
                    "index_s",
                    "error",
                    "reason",
                )
            }
        )
    )
    return 0 if row.get("outcome") in ("reached", "not reached", "cannot express") else 1


def common_cell_args(a, out_dir):
    return [
        "--data-root",
        a.data_root,
        "--workdir",
        a.workdir,
        "--mem-gib",
        str(a.mem_gib),
        "--heap",
        a.heap,
        "--oppoints",
        os.path.join(out_dir, "oppoints.json"),
        "--out",
        os.path.join(out_dir, "rows.jsonl"),
    ]


def store_args(a, arm):
    """`--store-root` for the cells of an arm that has a store copy; an arm with none (a served engine) runs as one claim, and says so in its row (`store_phase` single)."""
    return ["--store-root", a.store_root] if getattr(a, "store_root", None) and engines.ENGINES[arm].COPY_KIND else []


def build_argv(arm, ds, args_list, arcadedb_spec=""):
    """The command of the build phase of one cell, with the same dependencies as its measure runs."""
    argv = cell_argv(arm, ds, args_list, arcadedb_spec)
    argv[argv.index("cell")] = "build"
    return argv


def cmd_build(a):
    """Build the store of every copyable cell of the plan (or of --arm and --dataset) into --store-root: untimed, a `bulk` claim, never on the solo lane. A cell whose
    engine has no store copy is listed with the reason and stays one claim."""
    import subprocess

    containers.install_term_handlers()
    if a.one:
        cpus = cellmod.parse_cpus(a.cpus or "") or None
        meta = cellmod.build_cell(
            a.arm,
            a.dataset,
            a.store_root,
            a.data_root,
            a.workdir,
            cpus,
            mem_gib=a.mem_gib,
            heap=a.heap,
            smoke_base=a.smoke_base,
            n_base=a.n_base,
            n_queries=a.n_queries,
            verify_sha=a.verify_sha,
        )
        print(
            json.dumps(
                {
                    k: meta.get(k)
                    for k in (
                        "arm",
                        "dataset",
                        "n",
                        "logical_sha256",
                        "store_sha256",
                        "copy_kind",
                        "ingest_s",
                        "index_s",
                        "build_s",
                        "skipped",
                    )
                }
            )
        )
        return 0
    if not a.schedule:
        raise SystemExit("build needs --schedule (every copyable cell of the plan) or --one with --arm and --dataset")
    s = json.load(open(a.schedule, encoding="utf-8"))
    spec = f"=={a.arcadedb}" if a.arcadedb else ""
    rc = 0
    for cid in s["cells"]:
        arm, ds = schedule.split_cell(cid)
        if engines.ENGINES[arm].COPY_KIND is None:
            print(f"{cid}: no store built, one claim: {engines.ENGINES[arm].COPY_NOTE}", flush=True)
            continue
        if cellmod.store.read_meta(cellmod.store.store_dir(a.store_root, arm, ds)) is not None:
            print(f"{cid}: store already built", flush=True)
            continue
        extra = [
            "--one",
            "--store-root",
            a.store_root,
            "--data-root",
            a.data_root,
            "--workdir",
            a.workdir,
            "--mem-gib",
            str(a.mem_gib),
            "--heap",
            a.heap,
        ]
        rc |= subprocess.run(build_argv(arm, ds, extra, spec), check=False).returncode != 0
    return int(rc)


def cmd_run_plan(a):
    try:
        return run_plan(a)
    finally:
        containers.sweep_dead_owners()  # the end of the claim: nothing of this phase may stay up


def run_plan(a):
    s = json.load(open(a.schedule, encoding="utf-8"))
    os.makedirs(a.out_dir, exist_ok=True)
    spec = f"=={a.arcadedb}" if a.arcadedb else ""
    cfg = queue_config(a)
    peaks_path = a.peaks or os.path.join(a.out_dir, "peaks.json")
    peaks = json.load(open(peaks_path, encoding="utf-8")) if os.path.exists(peaks_path) else {}
    missing = [c for c in s["cells"] if c not in peaks]
    if a.phase == "calibrate":
        run_block(a, s, cfg, spec, missing, peaks, peaks_path, calibration=True)
        return 0
    if missing:  # the learned peaks come first: a cell absent from peaks.json is calibrated, once, never as data (PREREG section 12)
        run_block(a, s, cfg, spec, missing, peaks, peaks_path, calibration=True)
        peaks = json.load(open(peaks_path, encoding="utf-8")) if os.path.exists(peaks_path) else {}
    run_block(a, s, cfg, spec, schedule.queue_cells(s), peaks, peaks_path, calibration=False)
    return 0


def queue_config(a):
    """The workers config of the shared queue: no default; without it the pass does not start (humem-ops#771)."""
    try:
        return sq.QueueConfig.from_args(a.workers, a.budget_gb, a.margin_mb)
    except sq.QueueError as e:
        sys.exit(f"QUEUE_CONFIG: {e}")


def block_needs(a, cells, peaks, cfg, calibration):
    """The memory need of every cell of a block in MiB, before the margin. Calibration block: the lane cap (`--mem-gib`, 24 GiB), because nothing is known yet.
    Timed block: ceil(1.2 x the cell's learned peak), never above the cap; a cell with no learned peak needs the cap. The copy of the control cell takes the
    figure of its original. A cell whose need plus margin is above the whole budget stops the start (that is the only refusal)."""
    cap = a.mem_gib * 1024
    measured = (
        {}
        if calibration
        else {
            c: min(cap, int(math.ceil(PEAK_FACTOR * peaks[schedule.real_cell(c)])))
            for c in cells
            if schedule.real_cell(c) in peaks
        }
    )
    need, too_big = queue_run.split_by_need(cells, cap, measured, cfg)
    if too_big:
        sys.exit("QUEUE_CONFIG: " + "; ".join(f"{c}: {why}" for c, why in sorted(too_big.items())))
    return need


def run_block(a, s, cfg, spec, cells, peaks, peaks_path, calibration):
    """One block of the queue: the calibration block (each missing cell once, never data) or the timed queue (every cell until 5 valid runs)."""
    tag = "_CALIBRATION" if calibration else ""
    if not cells:
        print("calibration: every cell has a learned peak, nothing to calibrate", flush=True)
        return
    needs = block_needs(a, cells, peaks, cfg, calibration)
    n_order = max(1, min(cfg.n, len(cells)))
    q = sq.build_queue(cells, n_order, needed=1 if calibration else s["needed"], seed=s["seed"])
    if calibration:
        for j in q["jobs"]:
            j["job"] = "c" + j["job"][1:]
    probs = sq.check_queue(q)
    with open(os.path.join(a.out_dir, f"queue{tag}.json"), "w", encoding="utf-8") as f:
        json.dump(
            dict(
                q,
                config=cfg.as_dict(),
                needs_mb=needs,
                control=s["control"],
                run_cap_s=s["run_cap_s"],
                problems=probs,
                calibration=calibration,
                peak_factor=PEAK_FACTOR,
                peaks_file=peaks_path,
            ),
            f,
            indent=1,
        )
    what = "calibration block (never data)" if calibration else "queue"
    print(
        f"{what}: {len(q['jobs'])} runs of {len(cells)} cells on {cfg.n} workers {cfg.workers}, memory budget {cfg.budget_mb} MiB, score {q['score']}",
        flush=True,
    )
    if probs:
        sys.exit("QUEUE_PROBLEMS: " + "; ".join(probs[:5]))
    if a.dry_run:
        dry_run(a, cfg, q, needs, s, title=what)
        return
    base = common_cell_args(a, a.out_dir)
    rows_path = os.path.join(a.out_dir, f"rows{tag}.jsonl")
    if calibration:
        base = base[: base.index("--out")] + ["--out", rows_path]
    log_path = os.path.join(a.out_dir, f"queue{tag}.jsonl")

    def argv_for(job):
        arm, ds = schedule.split_cell(job["cell"])
        mode = (
            ["--mode", "calibration", "--calibrate"]
            if calibration
            else ["--mode", "parallel", "--calibrate-if-missing"]
        )
        return cell_argv(arm, ds, base + ["--rep", str(job["rep"])] + mode + store_args(a, arm), spec)

    have = {}  # valid runs of a restart: read from the logged records (they have the cell), never from the first queue: top-up jobs (`t1-000`) are not in it
    qlog = queue_run.read_log(log_path)
    by_job = {x["job"]: x for x in qlog}
    for r in read_rows(rows_path):
        rec = by_job.get(r.get("job"))
        if rec is not None and r.get("mode") == ("calibration" if calibration else "parallel"):
            ok, _ = verdict.run_valid(r, None if calibration else rec, rec["foreign_busy_cores"])
            if ok:
                have[rec["cell"]] = have.get(rec["cell"], 0) + 1
    res = queue_run.run_queue_phase(
        cfg,
        q,
        needs,
        argv_for,
        lambda: read_rows(rows_path),
        log_path,
        cgroup=not a.no_cgroup,
        have=have,
        cap_s=s["run_cap_s"],
        busy_required=not calibration,
    )
    print(
        f"{what} done: valid runs {sum(res['valid'].values())}, cells short {res['short']}, broken {res['broken'] or 'none'}, stopped {res['stopped'] or 'none'}, never started {len(res['dropped'])}"
    )
    with open(
        os.path.join(a.out_dir, f"result{tag}.json"), "w", encoding="utf-8"
    ) as f:  # what the pass says about the cells it could not complete
        json.dump(
            {
                "valid": res["valid"],
                "short": res["short"],
                "broken": res["broken"],
                "stopped": res["stopped"],
                "never_started": len(res["dropped"]),
                "topup_blocks": len({j["block"] for j in res["topups"]}) if res.get("topups") else 0,
            },
            f,
            indent=1,
        )
    if calibration:
        learned = queue_run.learn_peaks(qlog=queue_run.read_log(log_path), rows=read_rows(rows_path))
        peaks = dict(peaks, **learned)
        tmp = peaks_path + ".new"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(peaks, f, indent=1, sort_keys=True)
        os.replace(tmp, peaks_path)
        lost = sorted(c for c in cells if c not in learned)
        print(
            f"learned peaks of {len(learned)} cells written to {peaks_path}; no peak read for {lost or 'none'} (these cells need the cap)"
        )


def dry_run(a, cfg, q, peaks, s, show=10, title="queue"):
    """Print the first `show` starts the queue would make, with their cores and memory, without starting any engine: the real admission code runs
    over fake runs that last a made-up time (60 to 600 s from the cell name), so the first starts are the real ones and later ones are only an example."""
    import hashlib

    class Fake:
        def __init__(self, end, clock):
            self.end, self.clock = end, clock

        def poll(self):
            return 0 if self.clock() >= self.end else None

        def kill(self):
            self.end = 0

    now = [0.0]
    starts, active = [], []

    def start(job, cpus, need):
        d = 60 + int(hashlib.sha256(job["cell"].encode()).hexdigest()[:4], 16) % 541
        active[:] = [(e, n) for e, n in active if e > now[0]]
        active.append((now[0] + d, need))
        starts.append((job, cpus, need, now[0], sum(n for _, n in active)))
        return Fake(now[0] + d, lambda: now[0])

    def sleep(dt):
        now[0] += dt

    sq.run_queue(
        cfg,
        q,
        peaks,
        start,
        lambda job, proc, rec: None,
        clock=lambda: now[0],
        sleep=sleep,
        poll_s=5.0,
        log=lambda *_: None,
    )
    print(
        f"dry run, {title}: first {show} of {len(starts)} starts with made-up run times of 60 to 600 s; nothing was started"
    )
    for job, cpus, need, t, used in starts[:show]:
        print(
            f"  t={t:5.0f} s  {job['job']}  {job['cell']:<28} rep {job['rep']}  cpus {cpus:<6} need {need:>6} MiB  declared in use {used:>6} of {cfg.budget_mb} MiB"
        )
    return 0


def cmd_verdict(a):
    """The mixed-load figure of every cell and the A/A control, from rows.jsonl and queue.jsonl (PREREG section 12). A cell with more valid runs than
    needed is read by its first 5 in queue order; a copy of the control cell is read by the job's queue cell, not by its arm and dataset."""
    rows = read_rows(os.path.join(a.out_dir, "rows.jsonl"))
    qjson = json.load(open(os.path.join(a.out_dir, "queue.json"), encoding="utf-8"))
    by_job = {r["job"]: r for r in queue_run.read_log(os.path.join(a.out_dir, "queue.jsonl"))}
    cell_of = {
        j: r["cell"] for j, r in by_job.items()
    }  # the logged records have the cell of every run, top-up jobs (`t1-000`) included
    valid, attempts, dnf = {}, {}, {}
    for r in sorted(
        rows, key=lambda r: by_job.get(r.get("job"), {}).get("start") or 0.0
    ):  # queue order is the order the runs started
        if r.get("mode") != "parallel" or r.get("role", "data") != "data" or r.get("job") not in cell_of:
            continue
        rec = by_job[r["job"]]
        cid = cell_of[r["job"]]
        ok, _ = verdict.run_valid(r, rec, rec["foreign_busy_cores"])
        attempts[cid] = attempts.get(cid, 0) + 1
        if ok:
            valid.setdefault(cid, []).append(r)
    for rec in by_job.values():
        if rec.get("timeout"):
            dnf[cell_of[rec["job"]]] = dnf.get(cell_of[rec["job"]], 0) + 1
    cells = {}
    for cid in sorted(set(cell_of.values())):
        runs = valid.get(cid, [])[: schedule.NEEDED]
        fig = verdict.cell_figure(runs)
        fig["attempts"] = attempts.get(cid, 0) + dnf.get(cid, 0)
        fig["did_not_finish"] = dnf.get(cid, 0)
        fig["outcomes"] = sorted({r.get("outcome") for r in runs})
        cells[cid] = fig
    ctl = qjson["control"]
    rpath = os.path.join(a.out_dir, "result.json")
    pass_result = json.load(open(rpath, encoding="utf-8")) if os.path.exists(rpath) else {}
    result = {
        "pass": {k: pass_result.get(k) for k in ("short", "broken", "stopped")},
        "cells": cells,
        "aa_control": dict(
            verdict.aa_control(
                valid.get(ctl["cell"], [])[: schedule.NEEDED], valid.get(ctl["copy"], [])[: schedule.NEEDED]
            ),
            cell=ctl["cell"],
            copy=ctl["copy"],
        ),
    }
    print(json.dumps(result, indent=1))
    return 0


SMOKE_ROWS, SMOKE_QUERIES, SMOKE_CENTERS = 10_000, 100, 32


def cmd_make_smoke_data(a):
    """Tiny synthetic stand-ins in the layout `smoke` reads (the first part of the published base and query files, Big-ANN binary format): a mixture of Gaussians (unit length where the metric is inner product), so
    that a graph index can reach the recall floor at a small breadth. Not a dataset of the lane: the answers are computed by brute force (`bruteforce-smoke`)."""
    import numpy as np

    for ds_id in a.datasets:
        spec = datasets.SPECS[ds_id]
        rng = np.random.default_rng(int.from_bytes(hashlib.sha256(f"smoke/{ds_id}".encode()).digest()[:8], "little"))
        centers = rng.normal(size=(SMOKE_CENTERS, spec.dim)).astype(np.float32)
        for rel, n, part in ((spec.base, SMOKE_ROWS, "parts_base"), (spec.queries, SMOKE_QUERIES, "parts_query")):
            x = centers[rng.integers(0, SMOKE_CENTERS, n)] + 0.3 * rng.normal(size=(n, spec.dim)).astype(np.float32)
            if (
                spec.engine_metric == "ip"
            ):  # inner-product embeddings are published unit length (Cohere), and an engine that offers only the unit-length form of the distance needs it
                x /= np.linalg.norm(x, axis=1, keepdims=True)
            path = os.path.join(a.data_root, os.path.dirname(rel), part, "part000")
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(np.array([n, spec.dim], dtype="<u4").tobytes())
                f.write(x.astype("<f4").tobytes())
            print(f"{path}: {n} x {spec.dim}")
    return 0


def cmd_smoke(a):
    """Every scheduled arm on a 10,000-vector prefix with brute-force answers (labelled bruteforce-smoke), seconds, nothing timed."""
    containers.install_term_handlers()
    rc = 0
    os.makedirs(a.out_dir, exist_ok=True)
    for arm in a.arms or engines.SCHEDULED:
        for ds_id in a.datasets:
            spec = datasets.SPECS[ds_id]
            base = os.path.join(a.data_root, spec.base)
            smoke_base = (
                None
                if os.path.exists(base)
                else os.path.join(a.data_root, os.path.dirname(spec.base), "parts_base", "part000")
            )
            qfile = os.path.join(a.data_root, spec.queries)
            smoke_query = (
                None
                if os.path.exists(qfile)
                else os.path.join(a.data_root, os.path.dirname(spec.queries), "parts_query", "part000")
            )
            if spec.engine_metric not in engines.ENGINES[arm].metrics:
                print(f"{arm}/{ds_id}: cannot express ({spec.engine_metric})")
            row = cellmod.run_cell(
                arm,
                ds_id,
                1,
                "smoke",
                a.data_root,
                a.workdir,
                cellmod.parse_cpus(a.cpus) if a.cpus else None,
                mem_gib=a.mem_gib,
                heap=a.heap,
                calibrate=True,
                oppoints_path=os.path.join(a.out_dir, "oppoints.json"),
                smoke_base=smoke_base if spec.fmt == "bigann" else None,
                smoke_query=smoke_query if spec.fmt == "bigann" else None,
                n_base=a.n_base,
                n_queries=a.n_queries,
                durability=a.durability,
            )
            cellmod.append_row(os.path.join(a.out_dir, "smoke_rows.jsonl"), row)
            print(
                arm,
                ds_id,
                row.get("outcome"),
                row.get("recall10"),
                row.get("operating_breadth"),
                row.get("p50_ms"),
                row.get("error") or row.get("reason") or "",
            )
            near = (
                row.get("outcome") == "not reached" and (row.get("best_recall10") or 0) >= scoring.SMOKE_BEST_FLOOR
            )  # a fresh graph index a few points under the target still passes the smoke
            rc |= not (row.get("outcome") in ("reached", "cannot express") or near)
            print(
                json.dumps(
                    {
                        k: row.get(k)
                        for k in ("durability_class_engine", "durability_readback", "recall10", "gt_source")
                    },
                    default=str,
                )
            )
    return int(rc)


def main(argv=None):
    p = argparse.ArgumentParser(prog="vector_lane")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("plan")
    s.add_argument("--out", required=True)
    s.add_argument("--seed", type=int, default=schedule.SEED)
    s.set_defaults(f=cmd_plan)
    s = sub.add_parser("check-data")
    s.add_argument("--data-root", required=True)
    s.set_defaults(f=cmd_check_data)

    def cellopts(s):
        s.add_argument("--data-root", required=True)
        s.add_argument("--workdir", default=bench_common.workdir_path("vector_lane"))
        s.add_argument("--mem-gib", type=int, default=24)
        s.add_argument("--heap", default="16g")

    s = sub.add_parser("cell")
    cellopts(s)
    s.add_argument("--arm", required=True, choices=sorted(engines.ENGINES))
    s.add_argument("--dataset", required=True, choices=sorted(datasets.SPECS))
    s.add_argument("--rep", type=int, default=1)
    s.add_argument("--mode", default="parallel")
    s.add_argument("--cpus")
    s.add_argument("--calibrate", action="store_true")
    s.add_argument(
        "--calibrate-if-missing",
        action="store_true",
        help="calibrate only when no operating point is stored for the cell (the first run of a cell in the queue)",
    )
    s.add_argument("--oppoints")
    s.add_argument("--out")
    s.add_argument("--smoke-base")
    s.add_argument("--n-base", type=int)
    s.add_argument("--n-queries", type=int)
    s.add_argument("--verify-sha", action="store_true")
    s.add_argument(
        "--store-root", help="measure on a copy of the store built there (`build`), never load or build in this run"
    )
    s.set_defaults(f=cmd_cell)
    s = sub.add_parser("build")
    cellopts(s)
    s.add_argument("--store-root", required=True, help="where stores are kept: <root>/<arm>/<dataset>/{db,store.json}")
    s.add_argument("--schedule", help="build every copyable cell of this plan")
    s.add_argument("--arcadedb", default="", help="version of the ArcadeDB wheels")
    s.add_argument(
        "--one", action="store_true", help="(internal) build the cell of --arm and --dataset in this process"
    )
    s.add_argument("--arm", choices=sorted(engines.ENGINES))
    s.add_argument("--dataset", choices=sorted(datasets.SPECS))
    s.add_argument("--cpus")
    s.add_argument("--smoke-base")
    s.add_argument("--n-base", type=int)
    s.add_argument("--n-queries", type=int)
    s.add_argument("--verify-sha", action="store_true")
    s.set_defaults(f=cmd_build)
    s = sub.add_parser("run-plan")
    cellopts(s)
    s.add_argument("--schedule", required=True)
    s.add_argument("--out-dir", required=True)
    s.add_argument("--phase", choices=("calibrate", "queue"), required=True)
    s.add_argument(
        "--dry-run",
        action="store_true",
        help="queue: print the first 10 starts with their cores and memory and stop; no engine runs",
    )
    s.add_argument(
        "--workers",
        default=None,
        help="queue: the equal pinned cpusets of the shared queue, separated by '/', for example 0-5/6-11 (no default)",
    )
    s.add_argument(
        "--budget-gb", type=float, default=None, help="queue: the memory budget of the host in GiB, no default"
    )
    s.add_argument(
        "--margin-mb",
        type=int,
        default=None,
        help="queue: MiB added to the memory need of a cell (its declared cap or its figure of --peaks), no default",
    )
    s.add_argument(
        "--peaks",
        default=None,
        help="queue: JSON {cell: learned peak in MiB}, read and written by the calibration block (default: <out-dir>/peaks.json); a cell in it is not calibrated again",
    )
    s.add_argument("--no-cgroup", action="store_true", help="queue: no cgroup memory limit per run (smoke only)")
    s.add_argument("--arcadedb", default="", help="version of the ArcadeDB wheels, for example 26.12.1")
    s.add_argument(
        "--store-root",
        help="measure every cell that has a store copy on a copy of its built store (`build`); a cell with no copy runs as one claim",
    )
    s.set_defaults(f=cmd_run_plan)
    s = sub.add_parser("verdict")
    s.add_argument("--out-dir", required=True)
    s.set_defaults(f=cmd_verdict)
    s = sub.add_parser("smoke")
    cellopts(s)
    s.add_argument("--out-dir", required=True)
    s.add_argument("--arms", nargs="*")
    s.add_argument("--cpus")
    s.add_argument("--datasets", nargs="+", default=["wiki768", "caselaw1536"])
    s.add_argument("--n-base", type=int, default=10_000)
    s.add_argument("--n-queries", type=int, default=100)
    s.add_argument("--durability", choices=engines.bc.CLASSES, default=engines.bc.DEFAULT_CLASS)
    s.set_defaults(f=cmd_smoke)
    s = sub.add_parser("make-smoke-data")
    s.add_argument("--data-root", required=True)
    s.add_argument("--datasets", nargs="+", default=["wiki768", "caselaw1536"])
    s.set_defaults(f=cmd_make_smoke_data)
    a = p.parse_args(argv)
    return a.f(a)


if __name__ == "__main__":
    sys.exit(main())
