"""A mixed parallel pass: one plan and one shared queue over the cells of several lanes (humemai/mmdbbench#588).

Today each lane's `run_ab.sh par` runs its own shared queue, so a document pass only packs document cells. Here the cells of every lane are one
queue (`shared_queue.build_queue`): one random permutation over all cells, the best of the seeded shuffles by `neighbour_score`, with the modality as
one more balance term. Every lane keeps its own harness: its schedule (`plan`, with its A/A copy, so the noise floor is measured per modality), its
cells, its child command (`<lane>_cli.py run-one`), its work folder and its rows file, and its analysis (`analyze`, unchanged). This module only merges
the cell lists, runs one memory budget (`--budget-gb`, the host's) over all of them, and sends every run to its own lane's `start` and `finish`.

A cell of the queue is `<lane>|<cell id>`: the lane name keeps the cell ids of two lanes apart. Rows land in the lane's own rows file with a `modality`
column; the neighbour record of a run (`overlaps`) names the neighbours with their lane. Setup, loads and the solo pass of every lane are done before the
pass (the lanes' own phases); the lanes' `plan` writes `schedule.json` in each work folder.

    uv run --no-project python experiments/mixed_pass.py deps|plan|parallel|analyze ...   (see docs/reproduce-next.md for the environment: `deps` prints the lanes' `--with` union)
    uv run --no-project python experiments/mixed_pass.py plan --work DIR --workers 0-3/4-7 --budget-gb 56 --margin-mb 256 \\
        --lane "document=experiments/document_lanes/document_cli.py parallel --data-root ... --work ... --run-name 26.12 ..." \\
        --lane "table=experiments/table_lanes/table_cli.py parallel --data-root ... --work ... --run-name 26.12 ..."

A `--lane` is `NAME=PATH-TO-LANE-CLI` and then the lane's own arguments, the ones its `run_ab.sh` gives `parallel`. The lanes that run through the table
driver are supported (table, document, key-value, lifecycle, time series, text search, cross model); the vector and graph lanes have their own queue
runners and keep their own `par` phase. `plan` builds the merged queue and writes it without running anything; `parallel` calibrates, builds and runs it.
"""

import argparse
import importlib.util
import json
import os
import re
import shlex
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
for _d in (HERE, os.path.join(HERE, "table_lanes")):
    if _d not in sys.path:
        sys.path.insert(0, _d)
import shared_queue as sq  # noqa: E402
import table_analyze  # noqa: E402
import table_core as core  # noqa: E402
import table_driver as driver  # noqa: E402

SEP = "|"


def key(lane, cid):
    return f"{lane}{SEP}{cid}"


def split_key(k):
    lane, _, cid = k.partition(SEP)
    return lane, cid


class Lane:
    """One lane of the pass: its name, its `driver.parallel_pass` arguments (ctx, schedule, cells) and `setup`, which puts the harness globals of the lane
    (`core.HARNESS`, the lane registration, `driver.CLI`) in place; it is called before every step that reads them."""

    def __init__(self, name, ctx, schedule, cells, setup=None, analyze=None, deps=()):
        if SEP in name or not name:
            raise sq.QueueError(f"bad lane name {name!r}")
        self.name, self.ctx, self.schedule, self.cells = name, ctx, schedule, cells
        self.setup = setup or (lambda: None)
        self.analyze = analyze  # a callable: the lane's own `analyze`
        self.deps = list(deps)  # the `--with` packages of the lane's wrapper
        self.setup()
        self.cbid = {core.cell_id(c): c for c in cells}
        aa = schedule.get("aa")
        if aa and aa["cell"] in self.cbid:
            self.cbid[aa["copy"]] = self.cbid[aa["cell"]]  # the A/A copy of this lane's control cell

    def peaks(self, learned):
        return driver.timed_needs(self.schedule, learned)


def load_lane(spec):
    """`NAME=PATH-TO-LANE-CLI arg arg ...` to a Lane: the lane's own parser reads the arguments, its `parallel_lane` gives the pass."""
    head, _, rest = spec.partition(" ")
    name, eq, path = head.partition("=")
    if not eq:
        raise sq.QueueError(f"--lane wants NAME=PATH-TO-LANE-CLI [args], got {spec!r}")
    path = os.path.abspath(path)
    sp = importlib.util.spec_from_file_location("mixed_lane_" + name.replace("-", "_"), path)
    mod = importlib.util.module_from_spec(sp)
    sp.loader.exec_module(mod)
    if not hasattr(mod, "parallel_lane"):
        raise sq.QueueError(f"{path} has no parallel_lane: its lane does not run through the table driver")
    setup = getattr(mod, "setup", None)
    if setup:
        setup()
    argv = shlex.split(rest)
    a = mod.parser().parse_args(argv)
    ctx, sched, cells = mod.parallel_lane(a)
    an = mod.parser().parse_args(["analyze"] + argv[1:]) if argv[:1] == ["parallel"] else None
    return Lane(name, ctx, sched, cells, setup, (lambda: mod.cmd_analyze(an)) if an else None, wrapper_deps(path))


def wrapper_deps(cli_path):
    """The `--with` packages of the lane's `run_ab.sh` (its `cli()` line, next to the lane CLI): what the lane's children import. [] when it has no wrapper."""
    sh = os.path.join(os.path.dirname(os.path.abspath(cli_path)), "run_ab.sh")
    if not os.path.exists(sh):
        return []
    out = []
    for line in open(sh, encoding="utf-8"):
        if line.startswith("cli()"):
            for m in re.finditer(r"--with\s+(?:'([^']+)'|\"([^\"]+)\"|(\S+))", line):
                spec = next(g for g in m.groups() if g)
                d = re.fullmatch(
                    r"\$\{[A-Z_]+:-([^}]+)\}", spec
                )  # a default such as ${KV_ARCADE_PACKAGE:-arcadedb==26.11.1.post4}
                out.append(d.group(1) if d else spec)
    return out


def dist_name(spec):
    return re.split(r"[=<>!~\[ ;]", spec, maxsplit=1)[0]


def union_deps(lane_deps):
    """The union of the lanes' `--with` specs, or a QueueError when two lanes pin one package differently (no single environment can hold both)."""
    pins = {}
    for lane, specs in lane_deps.items():
        for s in specs:
            pins.setdefault(dist_name(s).lower().replace("_", "-"), {}).setdefault(s, []).append(lane)
    clash = {n: v for n, v in pins.items() if len(v) > 1}
    if clash:
        raise sq.QueueError(
            "the lanes pin one package differently, so no one environment holds them all: "
            + "; ".join(
                f"{n}: " + ", ".join(f"{s} ({'/'.join(ls)})" for s, ls in v.items()) for n, v in sorted(clash.items())
            )
            + ". Move the lanes to one pin, or run them in separate passes"
        )
    return sorted(s for v in pins.values() for s in v)


def check_env(lanes):
    """The children of the mixed pass run with this process's Python (`sys.executable`), not with the `--with` of each lane's wrapper. Refuse to start when a
    package of a participating lane's wrapper is not installed here, naming the command that builds the environment."""
    from importlib import metadata

    missing = []
    for s in union_deps({ln.name: ln.deps for ln in lanes}):
        try:
            metadata.version(dist_name(s))
        except metadata.PackageNotFoundError:
            missing.append(s)
    if missing:
        raise sq.QueueError(
            f"the environment lacks {missing}; start the pass with the union of the lanes' packages: "
            "`mapfile -t W < <(uv run --no-project python experiments/mixed_pass.py deps --lane ...)` and "
            '`uv run --no-project "${W[@]}" python -I experiments/mixed_pass.py parallel ...` (docs/reproduce-next.md)'
        )


def merge(lanes, cfg, learned=None, seed=None, tries=sq.TRIES):
    """The one queue of all lanes. `learned` is {lane: {cell: peak}} (the lane's peaks.json). Returns (queue, solo_only): the queue over `<lane>|<cell>`
    keys, with every lane's A/A copy and its own `needed`; `solo_only` is {key: reason} of the cells that stay out (no measured peak, or above the budget)."""
    seeds = {ln.schedule["seed"] for ln in lanes}
    if seed is None:
        if len(seeds) != 1:
            raise sq.QueueError(f"the lanes' schedules have different seeds {sorted(seeds)}; pass --seed")
        seed = seeds.pop()
    if len({ln.name for ln in lanes}) != len(lanes):
        raise sq.QueueError("two lanes have one name")
    cells, needed, durations, classes, modalities, peaks, solo_only = [], {}, {}, {}, {}, {}, {}
    for ln in lanes:
        lp = ln.peaks((learned or {}).get(ln.name, {}))
        queued, solo = sq.split_by_peak([c for c in ln.schedule["needed"] if c in ln.cbid], lp, cfg)
        for c, why in dict(ln.schedule.get("solo_only", {}), **solo).items():
            solo_only[key(ln.name, c)] = why
        for c in queued:
            k = key(ln.name, c)
            cells.append(k)
            needed[k] = ln.schedule["needed"][c]
            durations[k] = ln.schedule["cells"][c]["wall"]
            classes[k] = key(
                ln.name, ln.schedule["classes"][c]
            )  # a class name of one lane never meets the same name of another
            modalities[k] = ln.name
            peaks[k] = lp[c]
    if not cells:
        raise sq.QueueError("no cell is queued in any lane")
    queue = sq.build_queue(
        cells, cfg.n, needed=needed, seed=seed, tries=tries, durations=durations, classes=classes, modalities=modalities
    )
    queue["peaks_mb"] = peaks
    return queue, solo_only


def summary(queue, solo_only):
    """The merged plan in a few lines: runs per modality (A/A copies counted separately) and the score."""
    mods = queue["modalities"]
    per = {}
    for j in queue["jobs"]:
        m = mods[j["cell"]]
        per.setdefault(m, {"cells": set(), "runs": 0, "aa_runs": 0})
        per[m]["cells"].add(j["cell"])
        per[m]["runs"] += 1
        per[m]["aa_runs"] += split_key(j["cell"])[1].endswith(core.AA_SUFFIX)
    lines = [
        f"queue: {len(queue['jobs'])} runs of {len(queue['needed'])} cells in {len(per)} modalities, {queue['n_workers']} workers, "
        f"score {queue['score']} (conflicts {queue['conflicts']}, variant {queue['variant']} of {queue['tries']}), {len(solo_only)} cells stay solo"
    ]
    for m in sorted(per):
        v = per[m]
        lines.append(
            f"  {m}: {len(v['cells'])} cells, {v['runs']} runs queued, of which {v['aa_runs']} of the A/A copy"
        )
    return lines


def write_queue(work, queue, cfg, solo_only, lanes):
    probs = sq.check_queue(queue)
    os.makedirs(work, exist_ok=True)
    path = os.path.join(work, "queue_mixed.json")
    with open(path, "w") as fh:
        json.dump(
            dict(queue, config=cfg.as_dict(), solo_only=solo_only, problems=probs, lanes=[ln.name for ln in lanes]),
            fh,
            indent=1,
        )
    return path, probs


def default_pass_id(lanes):
    """The identity of a mixed pass: its lanes and their run names. A restart of the same pass has the same id; a per-lane pass has none."""
    runs = sorted({str(ln.ctx.get("run_name")) for ln in lanes})
    return "mixed-" + "+".join(sorted(ln.name for ln in lanes)) + "-" + "+".join(runs)


def mixed_pass(lanes, cfg, work, seed=None, log=print, pass_id=None):
    """Calibrate each lane's capped cells (as `driver.parallel_pass` does), build the one queue, write `queue_mixed.json` and run it. Returns
    `shared_queue.run_queue`'s result, whose cells are `<lane>|<cell>` keys."""
    pass_id = pass_id or default_pass_id(lanes)
    check_env(lanes)
    learned = {}
    for ln in lanes:
        ln.setup()
        learned[ln.name] = driver.calibrate(ln.ctx, cfg, ln.schedule, ln.cbid, log)
    queue, solo_only = merge(lanes, cfg, learned, seed)
    queue["pass_id"] = pass_id
    path, probs = write_queue(work, queue, cfg, solo_only, lanes)
    for line in summary(queue, solo_only):
        log(line)
    log(f"queue sha256 {core.sha256_file(path)[:16]}")
    if probs:
        raise SystemExit("QUEUE_PROBLEMS: " + "; ".join(probs[:5]))
    by_name = {ln.name: ln for ln in lanes}
    hooks, have = {}, {}
    for ln in lanes:
        ctx = dict(ln.ctx, claim_cpus=",".join(cfg.workers))
        lp = ln.peaks(learned[ln.name])
        hooks[ln.name] = driver.lane_hooks(
            ctx, cfg, ln.schedule, ln.cbid, lp, row_extra={"modality": ln.name, "mixed_pass": pass_id}, log=log
        )
        queued = [split_key(k)[1] for k in queue["needed"] if split_key(k)[0] == ln.name]
        for c, n in driver.have_valid(ctx, set(queued), mixed_pass=pass_id).items():
            have[key(ln.name, c)] = n

    def start(job, cpus, need):
        lane, cid = split_key(job["cell"])
        by_name[lane].setup()
        return hooks[lane][0](dict(job, cell=cid), cpus, need)

    def finish(job, proc, rec):
        lane, cid = split_key(job["cell"])
        by_name[lane].setup()
        return hooks[lane][1](dict(job, cell=cid), proc, rec)

    res = sq.run_queue(
        cfg,
        queue,
        queue["peaks_mb"],
        start,
        finish,
        clock=driver.time.time,
        sleep=driver.time.sleep,
        poll_s=driver.QUEUE_POLL_S,
        log=log,
        have=have,
        throttle_read=sq.sysfs_throttle_ms,
    )
    log(
        f"queue done: {sum(res['valid'].values())} valid runs, cells short {res['short']}, broken {sorted(res.get('broken', {}))}, "
        f"stopped {sorted(res.get('stopped', {}))}, never started {len(res['dropped'])}, top-up runs {len(res.get('topups', []))}"
    )
    with open(os.path.join(work, "queue_mixed_result.json"), "w") as fh:
        json.dump({k: res.get(k) for k in ("valid", "short", "broken", "stopped", "dropped", "topups")}, fh, indent=1)
    return res


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["plan", "parallel", "analyze", "deps"])
    ap.add_argument(
        "--work", help="the folder of the merged queue (queue_mixed.json, queue_mixed_result.json); plan and parallel"
    )
    ap.add_argument("--pass-id", help="the identity of the pass in its rows (default: its lanes and run names)")
    ap.add_argument(
        "--lane",
        action="append",
        required=True,
        help="NAME=PATH-TO-LANE-CLI and the lane's own arguments (see the top)",
    )
    ap.add_argument("--workers", help="the equal pinned cpusets of the shared queue, separated by '/' (no default)")
    ap.add_argument(
        "--budget-gb", type=float, help="the memory budget of the host in GiB, one for all lanes (no default)"
    )
    ap.add_argument(
        "--margin-mb", type=int, help="MiB added to the solo peak of a cell for its memory need (no default)"
    )
    ap.add_argument("--seed", type=int, help="the seed of the permutation (default: the lanes' schedule seed)")
    a = ap.parse_args(argv)
    if a.cmd == "deps":  # before any lane is loaded: loading needs the packages
        try:
            specs = union_deps({s.partition("=")[0]: wrapper_deps(s.partition("=")[2].split(" ")[0]) for s in a.lane})
        except sq.QueueError as e:
            raise SystemExit(f"MIXED_ENV: {e}")
        print("\n".join(x for s in specs for x in ("--with", s)))
        return 0
    if a.cmd != "analyze" and not a.work:
        raise SystemExit("--work is required")
    try:
        if a.cmd == "analyze":
            lanes = [load_lane(s) for s in a.lane]
            pid = a.pass_id or default_pass_id(lanes)
            table_analyze.PASS_ID = pid
            for ln in lanes:
                ln.setup()
                if ln.analyze is None:
                    raise sq.QueueError(f"lane {ln.name}: give its arguments starting with `parallel`")
                ln.analyze()
            return 0
        cfg = sq.QueueConfig.from_args(a.workers, a.budget_gb, a.margin_mb)
        lanes = [load_lane(s) for s in a.lane]
        if a.cmd == "parallel":
            mixed_pass(lanes, cfg, a.work, a.seed, pass_id=a.pass_id)
            return 0
        learned = {ln.name: driver.read_peaks(ln.ctx) for ln in lanes}
        queue, solo_only = merge(lanes, cfg, learned, a.seed)
    except sq.QueueError as e:
        raise SystemExit(f"QUEUE_CONFIG: {e}")
    path, probs = write_queue(a.work, queue, cfg, solo_only, lanes)
    print("\n".join(summary(queue, solo_only)))
    print(f"wrote {path}, sha256 {core.sha256_file(path)[:16]}, {len(probs)} problems")
    return 1 if probs else 0


if __name__ == "__main__":
    sys.exit(main())
