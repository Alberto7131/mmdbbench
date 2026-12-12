"""The shared queue of the parallel pass (humemai/mmdbbench#378): one list of runs, N equal pinned workers, one memory budget.

Replaces the two fixed slots and the pairing of neighbours. Every lane driver calls this module and keeps no pairing of its own. Stdlib only, no host
access: the driver passes in the function that starts a run, so the whole of it runs under test with fake runs that only sleep.

The rules (issue #378, design decided with the owner on 2026-12-06):

* Workers: equal pinned cpusets (the same number of cpus each, no cpu twice). The number and the cpus are a config value with NO default
  (`QueueConfig.from_args` raises `QueueError` without them); they are set after the placement study (humem-ops#771).
* Memory: one budget for the host. A run starts only when its need (the measured solo peak of its cell plus a margin) fits the free part of the
  budget given what runs now. If the next run in the queue does not fit, the first later run that does is taken. Each run also gets a cgroup limit
  of its need (`cgroup_prefix`), so one under-declared cell cannot take its neighbours' memory (that run is invalid and is repeated).
* Order: a seeded balanced shuffle. `build_queue` draws many seeded shuffles and keeps the one with the lowest neighbour-balance score. Two runs of
  one cell never run at once: the queue builder minimises the predicted conflicts and the runner never starts a cell that is already running.
* Runs: every cell is queued `needed + spares` times (5 + 1 by default); the spare runs are a second block at the end. The runner stops starting
  runs when every cell has `needed` valid runs and drops what is left. A spare also replaces any run that is invalid for another reason. While some
  cell still lacks runs, the next run in the queue starts even when its own cell is complete (`extra: true` in the log), because a spare that
  replaces an invalid run needs neighbours to be valid; a cell with more than `needed` valid runs is analysed by its first `needed` in queue order.
* Top-up (owner decision 2026-12-08, the pass is not capped at the 6 queued): when the queue is used up and a cell still lacks valid runs, the runner
  appends a block: one run per short cell, and nothing else (no filler runs; humemai/mmdbbench#378, #587). The block is ordered by the same seeded shuffle
  and `neighbour_score` (seed from the base seed and the block number). Blocks repeat until every cell is complete. Workers may idle in such a block;
  that is recorded, never a validity rule.
* Stops: a cell whose runs are invalid for its own reason `MAX_OWN_INVALID` (3) times (a crash, a wrong answer, out of memory; not a reason that starts
  with "foreign", which is the host's) is broken: no more runs of it, reported under `broken` with the reasons, and the pass goes on for the others. The pass also stops, with the cells reported short and the reason under `stopped`, when `MAX_STALL` blocks in a row
  give no new valid run of a short cell (#589).
* Record: per run, the runs that overlapped it and for how long, and the share of the run during which all workers were busy (`busy_fraction`).
* Validity: a run is invalid only for a cause outside the harness, and `finish` decides which: a crash or error, a wrong result, out of memory, or foreign
  load (a process or container that is not part of the pass), or throttling over the registered bound (`THROTTLE_MAX_SHARE`, 3 percent of the run's wall
  time, humemai/mmdbbench#596). The throttled time of a run is the delta of the host's package throttle counter between its start and its end; runs overlap,
  so the share is an upper bound for each of them. A throttled run is invalid for a cause outside the cell (it never breaks a cell) and is topped up. How busy the workers were is never a validity
  rule, because the harness itself decides it: the old rule "all workers busy for 90 percent of the run" voided 443 document runs, since a top-up
  block with few runs cannot keep the host busy. The neighbours and the load are recorded and reported.
"""

import glob
import math
import os
import random
import subprocess
import time

NEEDED = 5  # valid runs per cell
SPARE_SHARE = 0.2  # spare runs queued per cell: ceil(needed * SPARE_SHARE), at least 1 (5 needed gives 6 queued)
TRIES = 300  # seeded shuffles drawn by `build_queue`
CONFLICT_WEIGHT = 1_000_000
MAX_OWN_INVALID = 3  # invalid runs of one cell before the cell is broken
MAX_STALL = 3  # top-up blocks in a row without a new valid run of a short cell before the pass stops
THROTTLE_MAX_SHARE = 0.03  # a run whose host was throttled for more than this share of its wall time is invalid (PREREGs, amendments of 2026-12-12; #596)
THROTTLE_PREFIX = "throttled"  # its reason starts so: the host's heat, not the cell's, so it never breaks a cell either
FOREIGN_PREFIX = "foreign"  # a reason that starts so (foreign CPU, foreign container, foreign load) is the host's, not the cell's: it never breaks a cell


class QueueError(Exception):
    """A config or a queue that the driver must refuse to start with."""


# ---------------------------------------------------------------- config


def parse_cpus(spec):
    """'0-5,8,10-11' to a sorted list of cpu numbers."""
    out = set()
    for part in str(spec).replace(";", ",").split(","):
        part = part.strip()
        if not part:
            continue
        lo, sep, hi = part.partition("-")
        try:
            a, b = int(lo), int(hi if sep else lo)
        except ValueError:
            raise QueueError(f"bad cpu list {spec!r}") from None
        if b < a:
            raise QueueError(f"bad cpu range {part!r}")
        out |= set(range(a, b + 1))
    return sorted(out)


def format_cpus(cpus):
    cpus = sorted(cpus)
    parts, i = [], 0
    while i < len(cpus):
        j = i
        while j + 1 < len(cpus) and cpus[j + 1] == cpus[j] + 1:
            j += 1
        parts.append(str(cpus[i]) if i == j else f"{cpus[i]}-{cpus[j]}")
        i = j + 1
    return ",".join(parts)


class QueueConfig:
    """workers: list of cpuset strings (equal size, disjoint); budget_mb: the memory budget of the host; margin_mb: added to a cell's solo peak."""

    def __init__(self, workers, budget_mb, margin_mb):
        if not workers:
            raise QueueError(
                "the queue driver needs the workers (their number and cpus); there is no default, set it after the placement study (humem-ops#771)"
            )
        sets = [parse_cpus(w) for w in workers]
        if any(not s for s in sets):
            raise QueueError("a worker has no cpus")
        if len({len(s) for s in sets}) != 1:
            raise QueueError(f"workers must have equal cpusets, got sizes {[len(s) for s in sets]}")
        flat = [c for s in sets for c in s]
        if len(flat) != len(set(flat)):
            raise QueueError("a cpu is in two workers")
        if budget_mb is None or budget_mb <= 0:
            raise QueueError("the queue driver needs a memory budget (MiB) greater than 0; there is no default")
        if margin_mb is None or margin_mb < 0:
            raise QueueError("the queue driver needs a memory margin (MiB), 0 or more; there is no default")
        self.workers = [format_cpus(s) for s in sets]
        self.threads = len(sets[0])
        self.budget_mb = int(budget_mb)
        self.margin_mb = int(margin_mb)

    @property
    def n(self):
        return len(self.workers)

    @classmethod
    def from_args(cls, workers, budget_gb, margin_mb):
        """`workers` is the text of the command line: cpusets separated by spaces or `/`, for example '0-3/4-7/8-11'. None or '' is refused."""
        if not workers:
            raise QueueError(
                "the queue driver needs --workers (cpusets separated by '/', for example 0-3/4-7); there is no default (humem-ops#771)"
            )
        if budget_gb is None or margin_mb is None:
            raise QueueError("the queue driver needs --budget-gb and --margin-mb; there is no default")
        ws = [w for w in str(workers).replace(" ", "/").split("/") if w]
        return cls(ws, int(round(float(budget_gb) * 1024)), margin_mb)

    def as_dict(self):
        return {
            "workers": self.workers,
            "threads": self.threads,
            "budget_mb": self.budget_mb,
            "margin_mb": self.margin_mb,
        }


def need_mb(cfg, peak_mb):
    return int(math.ceil(peak_mb)) + cfg.margin_mb


def split_by_peak(cells, peaks_mb, cfg):
    """(queued, solo_only): a cell without a measured peak, or one whose need exceeds the whole budget, stays solo and is never queued."""
    queued, solo_only = [], {}
    for c in cells:
        p = peaks_mb.get(c)
        if p is None:
            solo_only[c] = "no measured solo peak"
        elif need_mb(cfg, p) > cfg.budget_mb:
            solo_only[c] = f"need {need_mb(cfg, p)} MiB is above the budget {cfg.budget_mb} MiB"
        else:
            queued.append(c)
    return queued, solo_only


def cgroup_prefix(limit_mb, name):
    """The command prefix that puts a run in its own cgroup scope with a hard memory limit (user scope, no swap)."""
    return [
        "systemd-run",
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        f"--unit={name}",
        "-p",
        f"MemoryMax={int(limit_mb)}M",
        "-p",
        "MemorySwapMax=0",
    ]


# ---------------------------------------------------------------- the queue


def spares_for(needed):
    return max(1, int(math.ceil(needed * SPARE_SHARE)))


def _simulate(order, durations, n_workers):
    """List scheduling of the order on n_workers with the expected durations: returns [(start, end)] indexed like `order`."""
    free = [0.0] * n_workers
    out = []
    for job in order:
        w = min(range(n_workers), key=lambda i: (free[i], i))
        s = free[w]
        e = s + durations.get(job[0], 1.0)
        free[w] = e
        out.append((s, e))
    return out


def neighbour_score(order, n_workers, durations=None, classes=None, modalities=None):
    """(conflicts, imbalance, score) of an order of (cell, rep) jobs from the predicted overlaps.

    conflicts: pairs of runs of one cell predicted to overlap in time. imbalance: the sum over unordered cell pairs of the squared predicted overlap
    time, plus, when `classes` ({cell: class}) is given, the sum over (cell, neighbour class) of the squared overlap. With the total overlap fixed,
    the sum of squares is smallest when every cell meets every other cell (and class) about equally often and no neighbour repeats. `modalities`
    ({cell: modality}, a mixed pass over several lanes) adds one more term of the same kind: the sum over (cell, neighbour modality) of the squared
    overlap, so every engine of a modality meets the other modalities for about the same time."""
    durations = durations or {}
    iv = _simulate(order, durations, n_workers)
    idx = sorted(range(len(order)), key=lambda i: iv[i][0])
    pair, per_class, per_mod, conflicts = {}, {}, {}, 0
    for a, i in enumerate(idx):
        si, ei = iv[i]
        for j in idx[a + 1 :]:
            sj, ej = iv[j]
            if sj >= ei:
                break
            ov = min(ei, ej) - max(si, sj)
            if ov <= 0:
                continue
            ci, cj = order[i][0], order[j][0]
            if ci == cj:
                conflicts += 1
                continue
            key = (ci, cj) if ci < cj else (cj, ci)
            pair[key] = pair.get(key, 0.0) + ov
            if classes:
                per_class[(ci, classes.get(cj))] = per_class.get((ci, classes.get(cj)), 0.0) + ov
                per_class[(cj, classes.get(ci))] = per_class.get((cj, classes.get(ci)), 0.0) + ov
            if modalities:
                per_mod[(ci, modalities.get(cj))] = per_mod.get((ci, modalities.get(cj)), 0.0) + ov
                per_mod[(cj, modalities.get(ci))] = per_mod.get((cj, modalities.get(ci)), 0.0) + ov
    imbalance = (
        sum(v * v for v in pair.values())
        + sum(v * v for v in per_class.values())
        + sum(v * v for v in per_mod.values())
    )
    return conflicts, imbalance, conflicts * CONFLICT_WEIGHT + imbalance


def _shuffle_apart(jobs, rng, k, prev=()):
    """A seeded shuffle of (cell, rep) jobs in which no cell repeats within k consecutive positions where that can be avoided: each step draws among the
    cells not in the last k-1 positions, weighted by the square of the runs they still have (so the last runs are not all one cell)."""
    left = {}
    for c, r in jobs:
        left.setdefault(c, []).append(r)
    for rs in left.values():
        rng.shuffle(rs)
    out, recent = [], list(prev)[-(k - 1) :] if k > 1 else []
    while left:
        elig = [c for c in sorted(left) if c not in recent] or sorted(left)
        c = rng.choices(elig, weights=[len(left[x]) ** 2 for x in elig])[0]
        out.append((c, left[c].pop()))
        if not left[c]:
            del left[c]
        recent = (recent + [c])[-(k - 1) :] if k > 1 else []
    return out


def build_queue(
    cells,
    n_workers,
    needed=NEEDED,
    seed=20261207,
    tries=TRIES,
    durations=None,
    classes=None,
    spares=None,
    modalities=None,
):
    """The queue: `needed` runs of every cell in a first block, the spares in a second block at the end, each block shuffled by a seed. Of `tries`
    seeded variants the one with the lowest `neighbour_score` is taken. `needed` is an int or {cell: int}. `modalities` ({cell: modality}) is the one
    random permutation of a mixed pass over several lanes: the score then balances the modalities too, and the queue records the map for the top-up blocks.
    Returns a JSON-able dict."""
    cells = sorted(cells)
    if n_workers < 1:
        raise QueueError("n_workers must be at least 1")
    if n_workers > 1 and len(cells) < n_workers:
        raise QueueError(f"{len(cells)} cells cannot fill {n_workers} workers without running one cell twice at once")
    need = {c: (needed[c] if isinstance(needed, dict) else needed) for c in cells}
    spare = {
        c: (spares[c] if isinstance(spares, dict) else spares) if spares is not None else spares_for(need[c])
        for c in cells
    }
    best = None
    for variant in range(tries):
        rng = random.Random(f"{seed}/{variant}")
        block1 = [(c, r) for c in cells for r in range(1, need[c] + 1)]
        block2 = [(c, need[c] + r) for c in cells for r in range(1, spare[c] + 1)]
        block1 = _shuffle_apart(block1, rng, n_workers)
        order = block1 + _shuffle_apart(block2, rng, n_workers, [c for c, _ in block1])
        conflicts, imbalance, score = neighbour_score(order, n_workers, durations, classes, modalities)
        if best is None or score < best[0]:
            best = (score, variant, order, conflicts, imbalance)
        if score == 0:
            break
    score, variant, order, conflicts, imbalance = best
    out = {
        "seed": seed,
        "variant": variant,
        "tries": tries,
        "n_workers": n_workers,
        "needed": need,
        "score": score,
        "conflicts": conflicts,
        "imbalance": imbalance,
        "jobs": [
            {"job": f"q{i:04d}", "cell": c, "rep": r, "block": 1 if r <= need[c] else 2}
            for i, (c, r) in enumerate(order)
        ],
    }
    if modalities:
        out["modalities"] = {c: modalities[c] for c in cells}
    return out


def check_queue(q):
    """Problems of a queue (empty list = fine): the runs of every cell, the spares in the second block, no run of one cell twice in a row of n_workers."""
    problems = []
    per = {}
    for j in q["jobs"]:
        per.setdefault(j["cell"], []).append(j)
    for c, need in q["needed"].items():
        reps = sorted(j["rep"] for j in per.get(c, []))
        if reps[:need] != list(range(1, need + 1)):
            problems.append(f"{c}: reps {reps}")
        if any(j["block"] != (1 if j["rep"] <= need else 2) for j in per.get(c, [])):
            problems.append(f"{c}: a spare is not in block 2")
    blocks = [j["block"] for j in q["jobs"]]
    if blocks != sorted(blocks):
        problems.append("block 2 does not follow block 1")
    k = q["n_workers"]
    jobs = q["jobs"]
    for i in range(len(jobs)):
        window = [j["cell"] for j in jobs[i : i + k]]
        if len(window) != len(set(window)):
            problems.append(f"position {i}: a cell twice among {k} consecutive runs")
            break
    return problems


# ---------------------------------------------------------------- overlaps


def _end(o):
    """The end of a run; one that is still running ends after everything judged now."""
    return float("inf") if o.get("t1") is None else o["t1"]


def overlaps_of(rec, others, t_from=None, t_to=None):
    """[{job, cell, seconds}] for every other run that overlapped `rec` (dicts with t0, t1, job, cell) within [t_from, t_to] (default: the whole run)."""
    a = rec["t0"] if t_from is None else t_from
    b = rec["t1"] if t_to is None else t_to
    out = []
    for o in others:
        if o is rec:
            continue
        s, e = max(a, o["t0"]), min(b, _end(o))
        if e > s:
            out.append({"job": o["job"], "cell": o["cell"], "seconds": round(e - s, 3)})
    return out


def busy_fraction(rec, others, n_workers, t_from=None, t_to=None):
    """Share of `rec`'s time (t0 to t1, or the window t_from to t_to, for example the timed section of the run) during which n_workers runs were
    running, itself included."""
    a = rec["t0"] if t_from is None else t_from
    b = rec["t1"] if t_to is None else t_to
    if b <= a:
        return 0.0
    ev = []
    for o in others:
        if o is rec:
            continue
        s, e = max(a, o["t0"]), min(b, _end(o))
        if e > s:
            ev += [(s, 1), (e, -1)]
    ev.sort()
    cur, last, full = 1, a, 0.0
    for t, d in ev:
        if cur >= n_workers:
            full += t - last
        cur += d
        last = t
    if cur >= n_workers:
        full += b - last
    return full / (b - a)


# ---------------------------------------------------------------- the runner


def sysfs_throttle_ms(root="/sys/devices/system/cpu"):
    """The host's package throttle counter in ms (the largest `package_throttle_total_time_ms` of any cpu), or None where the kernel has none."""
    vals = []
    for f in glob.glob(os.path.join(root, "cpu[0-9]*", "thermal_throttle", "package_throttle_total_time_ms")):
        try:
            with open(f) as fh:
                vals.append(int(fh.read()))
        except (OSError, ValueError):
            pass
    return max(vals) if vals else None


def throttle_reason(throttle_ms, wall_s, bound=THROTTLE_MAX_SHARE):
    """The invalid reason for a run throttled over the bound, else None. `throttle_ms` None (no counter) never voids."""
    if throttle_ms is None or wall_s <= 0:
        return None
    share = throttle_ms / (wall_s * 1000.0)
    if share > bound:
        return f"{THROTTLE_PREFIX} {share:.1%} of the run (bound {bound:.0%})"
    return None


def run_queue(
    cfg,
    queue,
    peaks_mb,
    start,
    finish,
    clock=time.time,
    sleep=time.sleep,
    poll_s=0.05,
    log=print,
    have=None,
    throttle_read=None,
):
    """Run the queue. `start(job, cpus, need_mb) -> proc` starts a run pinned to `cpus` (proc has `.poll()`, None while running, and `.kill()`);
    `finish(job, proc, rec) -> reason or None` reads the run's row after it ended, where rec holds t0, t1, worker, cpus, need_mb, overlaps,
    busy_fraction and `window(a, b)`, which gives (overlaps, busy_fraction) within a window such as the timed section of the run. `finish` returns the
    final reason (None = valid); how busy the workers were is recorded, never a reason. `throttle_read() -> ms or None` (e.g. `sysfs_throttle_ms`) is the
    host's throttle counter: it is read at the start and the end of every run, `rec["throttle_ms"]` is the delta, and a run over `THROTTLE_MAX_SHARE` of
    its wall time (`rec["throttle_reason"]`, set at completion, before `finish` runs, so a driver can persist the final decision) that `finish` found valid becomes invalid with a reason starting `throttled`. None (the default) records nothing and voids nothing.
    Returns {"records", "valid", "short", "dropped", "broken", "stopped", "topups"}: the log of every run, the valid runs per cell, the cells below
    `needed`, the runs never started, {cell: [reasons]} of the cells broken by `MAX_OWN_INVALID` runs invalid for their own reason, {cell: reason} of
    the cells the pass gave up on (`MAX_STALL` blocks without progress), and the jobs of the top-up blocks (see the top)."""
    needed = queue["needed"]
    for j in queue["jobs"]:
        if need_mb(cfg, peaks_mb[j["cell"]]) > cfg.budget_mb:
            raise QueueError(
                f"{j['cell']}: need {need_mb(cfg, peaks_mb[j['cell']])} MiB is above the budget {cfg.budget_mb} MiB; it stays solo"
            )
    pending = list(queue["jobs"])
    running = {}  # worker index -> (job, proc, rec)
    valid = {
        c: (have or {}).get(c, 0) for c in needed
    }  # `have`: valid runs of a cell already on disk (a restart of the pass)
    records = []
    own_bad = {}  # cell -> reasons of its runs invalid for their own reason
    broken = {}
    stopped = {}
    topups = []
    seed = queue.get("seed", 0)
    next_rep = {}
    for j in queue["jobs"]:
        next_rep[j["cell"]] = max(next_rep.get(j["cell"], 0), j["rep"])
    state = {"blocks": 0, "stall": 0, "valid_at_block": None, "evaluated": None}

    def active(c):
        return c not in broken and c not in stopped

    def used():
        return sum(r["need_mb"] for _, _, r in running.values())

    def complete():
        return all(valid[c] >= n for c, n in needed.items() if active(c))

    def expected(c):
        ok = [
            r["t1"] - r["t0"] for r in records if r["cell"] == c and r["t1"] is not None and not r.get("invalid_reason")
        ]
        if not ok:
            ok = [r["t1"] - r["t0"] for r in records if r["t1"] is not None]
        if not ok:
            return 1.0
        ok.sort()
        return max(ok[len(ok) // 2], 1e-6)

    def topup():
        """Append one block: one run per short cell. Returns nothing; the jobs go to `pending`."""
        run_cells = [j["cell"] for j, _, _ in running.values()]
        short_cells = sorted(c for c in needed if active(c) and valid[c] + run_cells.count(c) < needed[c])
        inflight_open = sorted({c for c in run_cells if active(c) and valid[c] < needed[c]})
        protected = set(short_cells) | set(inflight_open)
        if not protected:
            return
        total_valid = sum(min(valid[c], n) for c, n in needed.items())
        # a block counts as a stall only after every run of it has ended (#595): the jobs of a block leave `pending` when they start, so an empty `pending` says nothing about whether they finished
        last = 2 + state["blocks"]
        block_open = any(j["block"] == last for j, _, _ in running.values()) or any(j["block"] == last for j in pending)
        if block_open:
            return  # the newest block still has runs: evaluate it, then append, once it has ended (else completions that alternate could keep a block open forever and the stop never runs)
        if short_cells and state["valid_at_block"] is not None and state["evaluated"] != state["blocks"]:
            state["evaluated"] = state["blocks"]
            state["stall"] = state["stall"] + 1 if total_valid == state["valid_at_block"] else 0
        if state["stall"] >= MAX_STALL:
            gave_up = sorted(
                c for c in protected if c not in run_cells
            )  # a cell with a run in flight is never stopped under that run
            for c in gave_up:
                stopped[c] = f"{MAX_STALL} top-up blocks in a row gave no new valid run"
            if gave_up:
                log(f"queue: stop {gave_up}, {MAX_STALL} top-up blocks in a row gave no new valid run")
            state["stall"], state["valid_at_block"] = (
                0,
                total_valid,
            )  # the cells still in flight get their own MAX_STALL blocks
            return
        k = state["blocks"] + 1

        def new_job(c):
            next_rep[c] = next_rep.get(c, 0) + 1
            return (c, next_rep[c])

        jobs = [new_job(c) for c in short_cells]
        if not jobs:
            return
        state["blocks"] = k
        best = None
        for variant in range(TRIES):
            vr = random.Random(f"{seed}/topup{k}/{variant}")
            order = _shuffle_apart(jobs, vr, cfg.n)
            sc = neighbour_score(order, cfg.n, {c: expected(c) for c, _ in jobs}, modalities=queue.get("modalities"))[2]
            if best is None or sc < best[0]:
                best = (sc, order)
        for i, (c, r) in enumerate(best[1]):
            job = {"job": f"t{k}-{i:03d}", "cell": c, "rep": r, "block": 2 + k}
            pending.append(job)
            topups.append(job)
        state["valid_at_block"] = total_valid
        log(f"queue: top-up block {k}: {len(jobs)} run(s) of {short_cells}")

    def prune():
        for j in [j for j in pending if not active(j["cell"])]:
            pending.remove(j)
            dropped_extra.append(j["job"])

    def admit():
        free_w = [w for w in range(cfg.n) if w not in running]
        running_cells = {j["cell"] for j, _, _ in running.values()}
        for w in free_w:
            pick = None
            for j in pending:
                if j["cell"] in running_cells:
                    continue
                if need_mb(cfg, peaks_mb[j["cell"]]) + used() > cfg.budget_mb:
                    continue
                pick = j
                break
            if pick is None:
                return
            pending.remove(pick)
            need = need_mb(cfg, peaks_mb[pick["cell"]])
            rec = {
                "job": pick["job"],
                "cell": pick["cell"],
                "rep": pick["rep"],
                "block": pick["block"],
                "worker": w,
                "cpus": cfg.workers[w],
                "need_mb": need,
                "t0": clock(),
                "t1": None,
                "extra": valid[pick["cell"]] >= needed[pick["cell"]],
            }
            rec["throttle_at_start"] = throttle_read() if throttle_read else None
            proc = start(pick, cfg.workers[w], need)
            running[w] = (pick, proc, rec)
            running_cells.add(pick["cell"])
            records.append(rec)

    dropped_extra = []
    finished = []
    while True:
        t = clock()
        for w in [w for w, (_, p, _) in running.items() if p.poll() is not None]:
            finished.append(running.pop(w))
            r = finished[-1][2]
            r["t1"] = t
            # the end counter is read at completion, before any `finish` callback reads rows, writes logs or removes containers, so the delta and the wall time have the same boundaries
            t_end = throttle_read() if throttle_read else None
            t_beg = r.pop("throttle_at_start", None)
            r["throttle_ms"] = None if t_end is None or t_beg is None else max(0, t_end - t_beg)
            r["throttle_reason"] = throttle_reason(r["throttle_ms"], r["t1"] - r["t0"])
        for job, proc, rec in finished:
            rec["overlaps"] = overlaps_of(rec, records)
            rec["busy_fraction"] = busy_fraction(rec, records, cfg.n)
            rec["window"] = lambda a, b, rec=rec: (
                overlaps_of(rec, records, a, b),
                busy_fraction(rec, records, cfg.n, a, b),
            )
            reason = finish(job, proc, rec)
            del rec["window"]
            if reason is None:
                reason = rec[
                    "throttle_reason"
                ]  # a backstop: the drivers' `finish` read `rec["throttle_reason"]` themselves, before they persisted the row
            rec["valid"] = reason is None
            if reason:
                rec["invalid_reason"] = reason
                bad = own_bad.setdefault(rec["cell"], [])
                if not str(reason).startswith((FOREIGN_PREFIX, THROTTLE_PREFIX)):
                    bad.append(reason)
                if len(bad) >= MAX_OWN_INVALID and rec["cell"] not in broken:
                    broken[rec["cell"]] = list(bad)
                    log(f"queue: {rec['cell']} is broken, {len(bad)} runs invalid for their own reason: {bad}")
            else:
                valid[rec["cell"]] += 1
            log(
                f"queue {rec['job']} {rec['cell']} rep {rec['rep']} worker {rec['worker']}: {'valid' if rec['valid'] else 'INVALID ' + reason}"
            )
        finished = []
        prune()
        if not complete() and not pending:
            topup()
        if not complete():
            admit()
        if not running:
            break  # complete, or nothing left that could start (the queue is used up)
        sleep(poll_s)
    dropped = [j["job"] for j in pending] + dropped_extra
    short = {c: n - valid[c] for c, n in needed.items() if valid[c] < n}
    return {
        "records": records,
        "valid": valid,
        "short": short,
        "dropped": dropped,
        "broken": broken,
        "stopped": stopped,
        "topups": topups,
    }


def popen_start(argv_for, cwd=None, env=None, cgroup=False):
    """A `start` for `run_queue` that runs `argv_for(job, cpus, need_mb)` under taskset (and a cgroup scope when `cgroup`) as a child process."""

    def start(job, cpus, need):
        argv = ["taskset", "-c", cpus] + argv_for(job, cpus, need)
        if cgroup:
            argv = cgroup_prefix(need, "mmdbq-" + job["job"]) + argv
        return subprocess.Popen(argv, cwd=cwd, env=env, start_new_session=True)

    return start
