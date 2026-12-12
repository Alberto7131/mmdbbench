"""The drivers: one run is one child process (`cli.py run-one`) pinned to its cpus; the solo pass and the shared-queue parallel pass start them.

The driver never imports an engine. It starts children, reads the one row each prints, judges the run valid or not (PREREG section 10),
appends the row and tops up an invalid run at most twice. A run it cannot read is a row with `valid: false`, never a silent gap.
"""

import json
import math
import os
import random
import shutil
import subprocess
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # experiments/: shared_queue.py
import memory_peak  # noqa: E402
import shared_queue as sq  # noqa: E402
import table_core as core  # noqa: E402

CLI = os.path.join(os.path.dirname(os.path.abspath(__file__)), "table_cli.py")

# How often the queue loop looks for a finished run: the longest a worker stays empty between two runs (plus the time to fork the child).
QUEUE_POLL_S = 0.005


def _docker(*a):
    try:
        return subprocess.run(["docker", *a], capture_output=True, text=True, timeout=60).stdout.split()
    except (OSError, subprocess.SubprocessError):
        return []


def _docker_lines(*a):
    try:
        return subprocess.run(["docker", *a], capture_output=True, text=True, timeout=60).stdout.splitlines()
    except (OSError, subprocess.SubprocessError):
        return []


def foreign_containers():
    """Names of running containers that carry no label of this study."""
    ours = set(_docker("ps", "-q", "--filter", "label=mmdb.table_lanes=1"))
    return [c for c in _docker("ps", "-q") if c not in ours]


# Runs this driver has ended. A container a run's docker client created after its cleanup (#370) carries the run's label, so a sweep by these ids finds it;
# a container of any other run, another driver or another study is never listed here.
ENDED = set()


def _labelled(kind, key):
    """(id or name, value of label `key`) of every container (`ps -a`) or volume that carries the label."""
    fmt = '{{.ID}} {{.Label "' + key + '"}}' if kind == "ps" else '{{.Name}} {{.Label "' + key + '"}}'
    args = (
        ["ps", "-a", "--filter", f"label={key}", "--format", fmt]
        if kind == "ps"
        else ["volume", "ls", "--filter", f"label={key}", "--format", fmt]
    )
    return [ln.split() for ln in _docker_lines(*args)]


def sweep_ended():
    """Remove what a run left behind after its own cleanup: containers and volumes whose run label names a run this driver has ended."""
    for kind, rm in (("ps", ["rm", "-f"]), ("volume", ["volume", "rm", "-f"])):
        ids = [x[0] for x in _labelled(kind, "mmdb.table_lanes.run") if len(x) == 2 and x[1] in ENDED]
        if ids:
            _docker(*rm, *ids)


def cleanup_run(run_id):
    ENDED.add(run_id)
    ids = _docker("ps", "-aq", "--filter", f"label=mmdb.table_lanes.run={run_id}")
    if ids:
        _docker("rm", "-f", *ids)
    vols = _docker("volume", "ls", "-q", "--filter", f"label=mmdb.table_lanes.run={run_id}")
    if vols:
        _docker("volume", "rm", "-f", *vols)


def temp_gate(max_c=70.0, wait_s=900):
    """Wait until the package is at most max_c, at most wait_s. Returns (gate_ok, temperature). No sensor: ok, None."""
    import table_cells as cells

    t0 = time.time()
    while True:
        t = cells.package_temp_c()
        if t is None or t <= max_c:
            return True, t
        if time.time() - t0 > wait_s:
            return False, t
        time.sleep(5)


class Run:
    """A child process: pinned, with its own output file; `finish()` reads its row."""

    def __init__(self, cell, cpus, claim, ctx, role, mode, extra=None):
        self.cell, self.cpus, self.role, self.mode = cell, cpus, role, mode
        self.extra = extra or {}
        self.run_id = uuid.uuid4().hex[:12]
        os.makedirs(os.path.join(ctx["work"], "logs"), exist_ok=True)
        self.out = os.path.join(ctx["work"], "logs", self.run_id + ".out")
        self.err = os.path.join(ctx["work"], "logs", self.run_id + ".err")
        cmd = ["taskset", "-c", cpus]
        if ctx.get("nice") is not None:
            cmd = ["nice", "-n", str(ctx["nice"])] + cmd
        self.limit_mb = self.extra.get("need_mb") if self.extra.get("cgroup") else None
        if self.limit_mb:
            cmd = sq.cgroup_prefix(self.limit_mb, "mmdb-" + self.run_id) + cmd
        cmd += [
            sys.executable,
            CLI,
            "run-one",
            "--cell-json",
            json.dumps(cell),
            "--work",
            ctx["work"],
            "--data-root",
            ctx["data_root"],
            "--cpus",
            cpus,
            "--claim-cpus",
            claim,
            "--mem-gb",
            str(ctx["mem_gb"]),
            "--run-dir",
            os.path.join(ctx["work"], "run", self.run_id),
        ]
        env = dict(os.environ, TABLELANES_RUN_ID=self.run_id)
        if self.extra.get(
            "need_mb"
        ):  # a served engine's container gets the run's need as its `--memory` (table_engines.docker_memory), never above the cap
            env["TABLELANES_MEM_LIMIT_MB"] = str(int(self.extra["need_mb"]))
        self.foreign0 = foreign_containers() if not ctx.get("allow_foreign") else []
        self.t0 = time.time()
        self.p = subprocess.Popen(cmd, stdout=open(self.out, "w"), stderr=open(self.err, "w"), env=env)
        self.t1 = None
        self.watch = (
            memory_peak.Watch(self.p.pid) if self.limit_mb else None
        )  # only a run in its own scope has a cgroup of its own to read (the pid of systemd-run is the scope's)

    def poll(self):
        if self.t1 is None and self.p.poll() is not None:
            self.t1 = time.time()
        elif self.t1 is None and self.watch:
            self.watch.poll()
        return self.t1 is not None

    def kill(self):
        """Stop the child (SIGTERM, then SIGKILL after 15 s) and remove what it started. The child closes its engine on SIGTERM; the cleanup is the second line."""
        if self.p.poll() is None:
            self.p.terminate()
            try:
                self.p.wait(15)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()
        self.poll()
        cleanup_run(self.run_id)

    def finish(self, ctx):
        self.poll()
        row = None
        try:
            for ln in open(self.out):
                if ln.startswith("ROW "):
                    row = json.loads(ln[4:])
        except OSError:
            pass
        cleanup_run(self.run_id)
        if row is None:
            tail = ""
            try:
                tail = open(self.err).read()[-300:]
            except OSError:
                pass
            row = dict(
                self.cell,
                harness=core.HARNESS,
                outcome="error",
                metrics={},
                valid=False,
                invalid_reason="no row",
                error=f"child exit {self.p.returncode}: {tail}",
            )
        row.update(
            {
                "mode": self.mode,
                "role": self.role,
                "cpus": self.cpus,
                "t0": self.t0,
                "t1": self.t1,
                "run_id": self.run_id,
                "run": ctx.get("run_name"),
                "foreign_containers": len(self.foreign0)
                + (0 if ctx.get("allow_foreign") else len(foreign_containers())),
            }
        )
        row.update(self.extra)
        row["cgroup_peak_mib"] = self.watch.peak_mib if self.watch else None
        return row


def judge(row, ctx):
    """The reason a run is invalid, or None (PREREG section 10)."""
    if row.get("invalid_reason") == "no row":
        return "no row"
    if row.get("outcome") == "error":
        return "errored"
    if row.get("settings_ok") is False:
        return "settings differ"
    f = row.get("foreign_cores_mean")
    if f is not None and f > core.FOREIGN_CORES and not ctx.get("allow_foreign"):
        return f"foreign CPU {f:.2f} cores"
    if row.get("foreign_containers"):
        return "foreign container"
    return None


def record(ctx, row, reason):
    row["valid"] = reason is None
    if reason:
        row["invalid_reason"] = reason
    core.append_row(os.path.join(ctx["work"], "rows.jsonl"), row)
    return row


# ---------------------------------------------------------------- solo


def solo_pass(ctx, cells, reps=core.N_RUNS, seed=core.SEED, log=print, check_reps=None):
    """cells: [(cell, has_form)]. Repetition-major; engine order shuffled per repetition. A `@strict` check cell runs `check_reps` times when it is given
    (the kits that register the check cell pass `core.CHECK_RUNS`). Returns the rows written."""
    rng = random.Random(seed)
    written = []
    backends = sorted({c["backend"] for c, _ in cells})
    for rep in range(1, reps + 1):
        order = list(backends)
        rng.shuffle(order)
        for b in order:
            for cell, ok in [x for x in cells if x[0]["backend"] == b]:
                if not ok or (check_reps is not None and core.is_check_cell(core.cell_id(cell)) and rep > check_reps):
                    continue
                for attempt in range(core.MAX_TOPUP + 1):
                    r = Run(
                        cell, ctx["solo_cpus"], ctx["solo_cpus"], ctx, "data", "solo", {"rep": rep, "topup": attempt}
                    )
                    while not r.poll():
                        time.sleep(0.2)
                    row = r.finish(ctx)
                    reason = judge(row, ctx)
                    record(ctx, row, reason)
                    written.append(row)
                    log(
                        f"solo rep {rep} {core.cell_id(row)} {row.get('outcome')} {'valid' if not reason else 'INVALID ' + reason}"
                    )
                    if not reason:
                        break
            sweep_ended()
    return written


def static_rows(ctx, cells_with_forms):
    """One row for each cell that has no form: its result is the recorded error, never a missing row."""
    for cell, f in cells_with_forms:
        row = dict(
            cell,
            harness=core.HARNESS,
            mode="static",
            role="static",
            valid=True,
            metrics={},
            ts_utc=core.now_utc(),
            run=ctx.get("run_name"),
            outcome=f.get("outcome", "not run"),
            error=f.get("error"),
            tried=f.get("tried"),
        )
        core.append_row(os.path.join(ctx["work"], "rows.jsonl"), row)


# ---------------------------------------------------------------- parallel


def _cell_by_id(cells):
    return {core.cell_id(c): c for c in cells}


class _Proc:
    """The `poll`/`kill` of a Popen, over a `Run` (whose `poll` is a bool)."""

    def __init__(self, run):
        self.run = run

    def poll(self):
        return 0 if self.run.poll() else None

    def kill(self):
        self.run.kill()


def queue_config(ctx):
    """The workers config of the pass, or a refusal: it has no default (set after humem-ops#771)."""
    q = ctx.get("queue") or {}
    try:
        return sq.QueueConfig.from_args(q.get("workers"), q.get("budget_gb"), q.get("margin_mb"))
    except sq.QueueError as e:
        raise SystemExit(f"QUEUE_CONFIG: {e}")


def have_valid(ctx, cells, mixed_pass=None):
    """Valid parallel data runs of this run name already in rows.jsonl, per cell: a restart of the pass does not repeat them. Only the rows of this pass
    count: a mixed pass (`mixed_pass` = its id, humemai/mmdbbench#588) counts the rows with its id, a per-lane pass the rows with none."""
    out = {}
    for r in core.read_rows(os.path.join(ctx["work"], "rows.jsonl")):
        if (
            r.get("mode") == "parallel"
            and r.get("role") == "data"
            and r.get("valid")
            and not r.get("extra_run")
            and r.get("run") == ctx.get("run_name")
            and r.get("mixed_pass") == mixed_pass
            and core.row_key(r) in cells
        ):
            out[core.row_key(r)] = out.get(core.row_key(r), 0) + 1
    return out


def lane_hooks(ctx, cfg, schedule, cells_by_id, peaks, calibration=False, row_extra=None, log=print):
    """The `start` and `finish` of `shared_queue.run_queue` over the `Run`s of one lane. Every parallel row carries its worker, its overlaps (the runs that
    overlapped it and for how long), `busy_fraction` (the share of the run in which all workers were busy, recorded and never a validity rule) and the
    memory need it was admitted with. `row_extra` is merged into every row (a mixed pass names the modality there). The job's `cell` is the lane's own cell id."""
    cgroup = bool(shutil.which("systemd-run")) and not ctx.get("no_cgroup")
    if not cgroup:
        log("no systemd-run (or --no-cgroup): the runs get no cgroup limit; rows say cgroup_limit_mb null")
    claim = ctx["claim_cpus"]
    classes = schedule["classes"]
    role = mode = "calibration" if calibration else None

    def start(job, cpus, need):
        sweep_ended()
        c = cells_by_id[job["cell"]]
        return _Proc(
            Run(
                c,
                cpus,
                claim,
                ctx,
                role or "data",
                mode or "parallel",
                {
                    "queue_job": job["job"],
                    "queue_rep": job["rep"],
                    "queue_block": job["block"],
                    "need_mb": need,
                    "cgroup": cgroup,
                    "peak_mb": peaks[job["cell"]],
                    "cell_class": classes.get(job["cell"]),
                    "aa_copy": job["cell"].endswith(core.AA_SUFFIX),
                },
            )
        )

    def finish(job, proc, rec):
        row = proc.run.finish(ctx)
        # the neighbours and the load are recorded over the timed section of the run (exec_t0 to exec_t1) when the row has one, else over the whole process; never a validity rule (#378)
        ov, busy = (rec["overlaps"], rec["busy_fraction"])
        if row.get("exec_t0") is not None and row.get("exec_t1") is not None:
            ov, busy = rec["window"](row["exec_t0"], row["exec_t1"])
        row.update(
            {
                "worker": rec["worker"],
                "extra_run": rec["extra"],
                "overlaps": ov,
                "busy_fraction": round(busy, 4),
                "n_workers": cfg.n,
                "cgroup_limit_mb": proc.run.limit_mb,
            }
        )
        row.update(row_extra or {})
        reason = judge(row, ctx) or rec.get(
            "throttle_reason"
        )  # the throttle bound is decided before the row is persisted (#596)
        if calibration:
            row["calibration_peak_mib"] = run_peak_mib(row)
        record(ctx, row, reason)
        return reason

    return start, finish


def queue_pass(ctx, cfg, queue, schedule, cells_by_id, log=print, calibration=False, peaks=None):
    """The shared queue (`shared_queue.run_queue`) over the `Run`s of one lane."""
    peaks = peaks or schedule["peaks_mb"]
    start, finish = lane_hooks(ctx, cfg, schedule, cells_by_id, peaks, calibration, log=log)
    have = (
        {} if calibration else have_valid(ctx, set(queue["needed"]))
    )  # the jobs are read from the logged records, never the first queue: top-up jobs (`t1-000`) are not in it
    return sq.run_queue(
        cfg,
        queue,
        peaks,
        start,
        finish,
        clock=time.time,
        sleep=time.sleep,
        poll_s=QUEUE_POLL_S,
        log=log,
        have=have,
        throttle_read=sq.sysfs_throttle_ms,
    )


PEAK_FACTOR = 1.2  # the need of a cell in the timed queue is 1.2 times its learned peak, never above the cap (PREREG-vector-lane.md section 12)


def run_peak_mib(row):
    """The peak memory of one run, measured as in the vector lane (`memory_peak`): the run's cgroup peak (client, children, every thread; not maxrss) plus the
    server's own container peak, read before it stopped. None when the run had no scope of its own (`--no-cgroup`): the cell then keeps the cap."""
    return memory_peak.run_peak_mib(row.get("cgroup_peak_mib"), row.get("server_mem_peak_mib"))


def read_peaks(ctx):
    path = os.path.join(ctx["work"], "peaks.json")
    return json.load(open(path)) if os.path.exists(path) else {}


def timed_needs(schedule, peaks):
    """{cell: need in MiB before the margin} of the timed queue: a cell with a learned peak needs ceil(1.2 x peak), never above its cap (the cap is its figure in the
    schedule); a cell with a measured solo peak keeps it; the A/A copy takes the figure of its original."""
    out = dict(schedule["peaks_mb"])
    for c, src in schedule["peak_source"].items():
        orig = c[: -len(core.AA_SUFFIX)] if c.endswith(core.AA_SUFFIX) else c
        if src == "cap" and orig in peaks:
            out[c] = min(schedule["peaks_mb"][c], math.ceil(PEAK_FACTOR * peaks[orig]))
    return out


def calibrate(ctx, cfg, schedule, cbid, log=print):
    """The calibration block: every queued cell whose peak is only the lane's cap runs once at the cap, never as data (rows of mode `calibration`), and its
    real peak is written to peaks.json. A cell that is not in peaks.json is calibrated; a restart skips the ones that are. Returns the peaks."""
    peaks = read_peaks(ctx)
    todo = sorted(
        c
        for c, src in schedule["peak_source"].items()
        if src == "cap"
        and c in schedule["needed"]
        and c in cbid
        and not c.endswith(core.AA_SUFFIX)
        and c not in peaks
        and schedule["peaks_mb"][c] > 0
    )
    if not todo:
        log("calibration: every cell has a peak, nothing to calibrate")
        return peaks
    n_order = max(1, min(cfg.n, len(todo)))
    q = sq.build_queue(todo, n_order, needed=1, seed=schedule["seed"], spares=0)
    for j in q["jobs"]:
        j["job"] = "c" + j["job"][1:]
    path = os.path.join(ctx["work"], "queue_calibration.json")
    with open(path, "w") as fh:
        json.dump(dict(q, config=cfg.as_dict(), calibration=True, peak_factor=PEAK_FACTOR), fh, indent=1)
    log(f"calibration block (never data): {len(q['jobs'])} runs of {len(todo)} cells at the cap on {cfg.n} workers")
    res = queue_pass(
        dict(ctx, claim_cpus=",".join(cfg.workers)),
        cfg,
        q,
        schedule,
        cbid,
        log,
        calibration=True,
        peaks={c: schedule["peaks_mb"][c] for c in todo},
    )
    learned = {}
    for r in core.read_rows(os.path.join(ctx["work"], "rows.jsonl")):
        if (
            r.get("mode") == "calibration"
            and r.get("valid")
            and r.get("run") == ctx.get("run_name")
            and r.get("calibration_peak_mib")
        ):
            learned[core.row_key(r)] = max(learned.get(core.row_key(r), 0.0), r["calibration_peak_mib"])
    peaks = dict(peaks, **{c: round(v, 1) for c, v in learned.items()})
    tmp = os.path.join(ctx["work"], "peaks.json.new")
    with open(tmp, "w") as fh:
        json.dump(peaks, fh, indent=1, sort_keys=True)
    os.replace(tmp, os.path.join(ctx["work"], "peaks.json"))
    lost = sorted(c for c in todo if c not in peaks)
    log(
        f"calibration done: peaks of {len(learned)} cells written to peaks.json; none read for {lost or 'none'} (these cells keep the cap); broken {sorted(res.get('broken', {}))}"
    )
    return peaks


def parallel_pass(ctx, schedule, cells, log=print):
    """The whole parallel pass: the shared queue and nothing else (no anchors, no solo reference). The workers config has no default; without it the
    pass does not start. The queue is a function of the schedule's seed and the config and is written to queue.json (with the config) before the first
    run. One cell is queued twice, the second time as its A/A copy (`aa` of the schedule), permuted with the others. A restart skips the valid runs
    already on disk."""
    cfg = queue_config(ctx)
    cbid = {core.cell_id(c): c for c in cells}
    if schedule.get("aa") and schedule["aa"]["cell"] in cbid:
        cbid[schedule["aa"]["copy"]] = cbid[schedule["aa"]["cell"]]
    peaks = timed_needs(schedule, calibrate(ctx, cfg, schedule, cbid, log))
    queued, solo_only = sq.split_by_peak([c for c in schedule["needed"] if c in cbid], peaks, cfg)
    solo_only = dict(schedule.get("solo_only", {}), **solo_only)
    wall = {c: v["wall"] for c, v in schedule["cells"].items()}
    queue = sq.build_queue(
        queued,
        cfg.n,
        needed={c: schedule["needed"][c] for c in queued},
        seed=schedule["seed"],
        durations=wall,
        classes=schedule["classes"],
    )
    probs = sq.check_queue(queue)
    path = os.path.join(ctx["work"], "queue.json")
    with open(path, "w") as fh:
        json.dump(dict(queue, config=cfg.as_dict(), solo_only=solo_only, problems=probs), fh, indent=1)
    log(
        f"queue: {len(queue['jobs'])} runs of {len(queued)} cells on {cfg.n} workers {cfg.workers}, score {queue['score']} (variant {queue['variant']}), "
        f"{len(solo_only)} cells stay solo, queue sha256 {core.sha256_file(path)[:16]}"
    )
    if probs:
        raise SystemExit("QUEUE_PROBLEMS: " + "; ".join(probs[:5]))
    ctx = dict(ctx, claim_cpus=",".join(cfg.workers))
    res = queue_pass(ctx, cfg, queue, schedule, cbid, log, peaks=peaks)
    log(
        f"queue done: {sum(res['valid'].values())} valid runs, cells short {res['short']}, broken {sorted(res.get('broken', {}))}, stopped {sorted(res.get('stopped', {}))}, "
        f"never started {len(res['dropped'])}, top-up runs {len(res.get('topups', []))}"
    )
    with open(os.path.join(ctx["work"], "queue_result.json"), "w") as fh:
        json.dump({k: res.get(k) for k in ("valid", "short", "broken", "stopped", "dropped", "topups")}, fh, indent=1)
    return res
