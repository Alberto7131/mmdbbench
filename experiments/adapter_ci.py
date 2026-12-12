#!/usr/bin/env python3
"""Adapter smoke for CI (humemai/mmdbbench#328 to #336): one job per lane and engine, on tiny stand-in data, answers checked, no timing.

  matrix   print the job matrix as JSON (the registries of the lane kits decide which engines have an adapter; a lane with none gets no job)
  run      one job: build the lane's tiny data root, load one engine through its adapter, qualify every cell against the lane's expected answers
           (the oracle that `prepare` computes from the data in Python, which the SQLite and DuckDB reference engines are qualified against too),
           and fail when any cell is not `answered` or `rewrite` (`cannot express` is allowed: it is a declared outcome, listed in the summary)

The engines run as the adapters start them: the pinned image digests are in the adapter files (nothing here says `latest`), and the adapter starts its own
container with `docker run`, Redis of the key-value lane included; the job only pulls the image when the adapter wants it present.

`EXPECTED_RED` (an environment variable of the workflow, a comma list of `lane/engine`) names the jobs that are known to fail. A listed job that fails ends
green with a warning; a listed job that passes ends red, so the entry is removed in the same change. The list can only shrink.

The lifecycle lane is the one lane that runs its own `smoke` command instead of the load, qualify and capabilities steps: every cell once per engine and class on the tiny
schedules, the served engine killed with `docker kill --signal KILL` of its container and started again, and the recovery checked against the oracle (nothing is timed or judged by time).

Run it the way the workflow does:  uv run --no-project python -I experiments/adapter_ci.py run --lane document --backend postgresql
"""

import argparse
import fnmatch
import json
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))

REDIS_IMAGE = (
    "redis@sha256:29f0fcb48d8fe958e80767ca3f92d30aae798f940f257764620be3eec1b2fce5"  # 8.12.0, the pin of COMPARATORS.md
)
REFERENCE = ("sqlite", "duckdb")
OK_OUTCOMES = ("answered", "rewrite")
RECALL_FLOOR = 0.95  # the vector lane's target (vector_lane.scoring.TARGET): a tiny cell must reach it against the brute-force answers
SMOKE_BEST_FLOOR = 0.90  # the same as vector_lane.scoring.SMOKE_BEST_FLOOR: see there
DECLARED = "cannot express"
# the table lane also has `over cap` as an outcome of a cell (a query that passes the cap of one execution); the smoke runs with a cap of 20 s (TABLELANES_SMOKE_CAP_S)
TABLE_DECLARED = (DECLARED, "over cap")
TABLE_ENV = {"TABLELANES_SMOKE_CAP_S": "20", "TABLELANES_RUN_ID": f"adapter-ci-{os.getpid()}"}

# lane id -> kit folder, registry module, packages of the engines' clients (the pins of docs/reproduce-next.md), paths that put the lane in a pull request's matrix
LANES = {
    "document": {
        "dir": "document_lanes",
        "cli": "document_cli.py",
        "registry": "document_engines",
        "deps": [
            "duckdb==2.0.1",
            "psycopg[binary]==3.3.9",
            "python-arango==8.3.8",
            "surrealdb[embedded]==3.0.0",
            "pymongo==4.20.2",
            "elasticsearch==9.5.1",
            "crate==2.4.0",
        ],
    },
    "key_value": {
        "dir": "key_value_lane",
        "cli": "key_value_cli.py",
        "registry": "key_value_engines",
        "deps": [
            "duckdb==2.0.1",
            "redis==8.2.0",
            "requests",
            "psycopg[binary]==3.3.9",
            "pymongo==4.20.2",
            "surrealdb[embedded]==3.0.0",
            "python-arango==8.3.8",
            "crate==2.4.0",
        ],
    },
    # the data is the stand-in of table_standin.py (DuckDB's own dbgen, answers checked against DuckDB's expected ones): the official dbgen and qgen cannot be fetched
    "table": {
        "dir": "table_lanes",
        "cli": "table_cli.py",
        "registry": "table_engines",
        "deps": [
            "duckdb==2.0.1",
            "psycopg[binary]==3.3.9",
            "crate==2.4.0",
            "pymongo==4.20.2",
            "python-arango==8.3.8",
            "surrealdb[embedded]==3.0.0",
        ],
    },
    "text_search": {
        "dir": "text_search_lane",
        "cli": "text_search_cli.py",
        "registry": "text_search_engines",
        "deps": [
            "duckdb==2.0.1",
            "psycopg[binary]==3.3.9",
            "elasticsearch==9.5.1",
            "crate==2.4.0",
            "surrealdb[embedded]==3.0.0",
            "neo4j==6.4.1",
            "python-arango==8.3.8",
            "pymongo==4.20.2",
            "numpy",
        ],
    },
    # the data is the stand-in of time_series_data.py (the pinned TSBS generator is not run here; the data root says `standin` and no row of a figure comes from it)
    "time_series": {
        "dir": "time_series_lane",
        "cli": "time_series_cli.py",
        "registry": "time_series_engines",
        "deps": [
            "duckdb==2.0.1",
            "psycopg[binary]==3.3.9",
            "crate==2.4.0",
            "surrealdb[embedded]==3.0.0",
            "python-arango==8.3.8",
            "pymongo==4.20.2",
            "redis==8.2.0",
        ],
    },
    # the data is the stand-in of cross_model_data.py (the Caselaw and CourtListener join is not built; the data root says `standin` and no row of a figure comes from it)
    "cross_model": {
        "dir": "cross_model_lane",
        "cli": "cross_model_cli.py",
        "registry": "cross_model_engines",
        "deps": [
            "duckdb==2.0.1",
            "psycopg[binary]==3.3.9",
            "python-arango==8.3.8",
            "surrealdb[embedded]==3.0.0",
            "qdrant-client==1.20.0",
            "neo4j==6.4.1",
            "pymongo==4.20.2",
            "lancedb==0.39.0",
            "ladybug==0.23.1",
            "pyarrow",
        ],
    },
    "vector": {"dir": "vector_lane", "cli": None, "registry": None, "deps": None},
    "graph": {
        "dir": "graph_lanes",
        "cli": "graph_cli.py",
        "registry": "graph_engines",
        "deps": [
            "duckdb==2.0.1",
            "neo4j==6.4.1",
            "python-arango==8.3.8",
            "ladybug==0.23.1",
            "surrealdb[embedded]==3.0.0",
            "pymongo==4.20.2",
            "psycopg[binary]==3.3.9",
        ],
    },
    # the lifecycle lane runs its own `smoke` command (every cell once per engine and class on the tiny `smoke` stand-in schedules, no timing is judged); a served engine is killed by
    # `docker kill --signal KILL` of its container and started again, and the recovery is checked against the oracle
    "lifecycle": {
        "dir": "lifecycle_lane",
        "cli": "lifecycle_cli.py",
        "registry": "lifecycle_engines",
        "deps": [
            "numpy",
            "duckdb==2.0.1",
            "psycopg[binary]==3.3.9",
            "redis==8.2.0",
            "pymongo==4.20.2",
            "surrealdb[embedded]==3.0.0",
            "neo4j==6.4.1",
            "python-arango==8.3.8",
            "crate==2.4.0",
            "qdrant-client==1.20.0",
            "lancedb==0.39.0",
            "pyarrow",
            "ladybug==0.23.1",
        ],
    },
}
# The vector lane has no registry of the table-lane kind: its kit (experiments/vector_lane) is a package that needs numpy, which this file does not import, so the arms
# and what each one needs are listed here, and test_adapter_ci.py checks the list against `vector_lane.engines` and `vector_lane.__main__.ARM_DEPS`.
# job name -> arms; arm -> client packages (the pins of docs/reproduce-next.md) and the image the job pulls first (the adapter starts its own container from it)
VECTOR_JOBS = {
    "arcadedb_native": ["arcadedb_native"],
    "arcadedb_jvm": ["arcadedb_jvm"],
    "reference": ["sqlite_vec", "sqlite_vec1", "duckdb_vss"],
    "pgvector": ["pgvector"],
    "qdrant": ["qdrant"],
    "redis": ["redis"],
    "mongodb": ["mongodb"],
    "arangodb": ["arangodb"],
    "ladybugdb": ["ladybugdb"],
}
ARCADEDB_SPEC = "==26.11.1.post4"  # the two ArcadeDB wheels at the latest release of PyPI (docs/reproduce-next.md); the kit's `ARM_DEPS` write the version as `{spec}`
VECTOR_ARMS = {
    "arcadedb_native": {"deps": ["numpy", f"arcadedb{ARCADEDB_SPEC}"], "image": ""},
    "arcadedb_jvm": {
        "deps": ["numpy", f"arcadedb-jvm{ARCADEDB_SPEC}"],
        "image": "",
        "java": "21",
    },  # the Java engine through JPype: the job sets up the JDK first
    "sqlite_vec": {"deps": ["numpy", "sqlite-vec"], "image": ""},
    "sqlite_vec1": {
        "deps": ["numpy", "apsw==3.54.1.0"],
        "image": "",
    },  # vec1 is compiled from the pinned SQLite release by the arm (vector_lane/vec1_ext.py)
    "duckdb_vss": {"deps": ["numpy", "pyarrow", "duckdb==2.0.1"], "image": ""},
    "pgvector": {
        "deps": ["numpy", "psycopg[binary]", "pgvector"],
        "image": "pgvector/pgvector@sha256:4bdc16048580b56345bca441bffe8d9b45dd2f5d76963808c853df1661df6e00",
    },
    "redis": {"deps": ["numpy", "redis==8.2.0"], "image": REDIS_IMAGE},
    # an image that is built from a Dockerfile of this repository (both digests it starts from are pinned in the file) and not pulled: tag and file
    "mongodb": {
        "deps": ["numpy", "pymongo==4.20.2"],
        "image": "",
        "build": ("dbbench:mongo-search", "experiments/Dockerfile.mongosearch"),
    },
    "arangodb": {
        "deps": ["numpy", "python-arango==8.3.8"],
        "image": "arangodb@sha256:b3a7b110e12770ea9558e125b34d672703daf2473bdad5447f026364cb338899",
    },
    "ladybugdb": {
        "deps": ["numpy", "pyarrow", "ladybug==0.23.1"],
        "image": "",
    },  # embedded: the job downloads the official `vector` extension at connect
    "qdrant": {
        "deps": ["numpy", "qdrant-client==1.20.0"],
        "image": "qdrant/qdrant@sha256:c5e32ee251293d2e1f4dd34890ad75eeee5a4f3821a121d6d8b7e4323448b386",
    },
}
VECTOR_DATASETS = {
    "bounded": ["wiki768", "caselaw1536"],
    "strict": ["caselaw1536"],
}  # ip and l2; the strict check cell runs on the one every engine can express
# files that every lane shares: the table lanes' harness (the engine base classes, the driver, the oracle helpers) and this file
SHARED = [
    "experiments/table_lanes/table_*.py",
    "experiments/bounded_class.py",
    "experiments/adapter_ci.py",
    ".github/workflows/adapter-smoke.yml",
]


def lane_paths(lane):
    return [f"experiments/{LANES[lane]['dir']}/*", f"experiments/test_{LANES[lane]['dir']}*.py"]


def registry(lane):
    cfg = LANES[lane]
    sys.path[:0] = [os.path.join(HERE, cfg["dir"]), os.path.join(HERE, "table_lanes")]
    return dict(__import__(cfg["registry"]).ENGINES)


def served_engines(lane):
    """The engines of the lane's registry that are real (not a stub) and served (or in-process with their own job: `OWN_JOB`), and the in-process reference engines that are there."""
    engines = registry(lane)
    return [k for k, v in engines.items() if getattr(v, "klass", None) == "served" or getattr(v, "OWN_JOB", False)], [
        k for k in REFERENCE if k in engines
    ]


def build_matrix(changed=None, only_lanes=None, only_backends=None):
    """`changed` None: every lane. A list of repository paths: the lanes whose files are in it (a shared file brings every lane)."""
    jobs, skipped = [], []
    for lane in LANES:
        if only_lanes and lane not in only_lanes:
            continue
        if changed is not None:
            pats = lane_paths(lane) + SHARED
            if not any(fnmatch.fnmatch(c, p) for c in changed for p in pats):
                continue
        if lane == "vector":
            served, ref = [], []
            entries = [(name, ",".join(arms)) for name, arms in VECTOR_JOBS.items()]
        else:
            served, ref = served_engines(lane)
            if not served and not ref:
                skipped.append(lane)
                continue
            entries = [(b, b) for b in served]
            if ref:
                entries.append(("reference", ",".join(ref)))
        for name, backends in entries:
            if only_backends and name not in only_backends:
                continue
            # an adapter whose `unavailable_reason` wants the image present (the key-value ArcadeDB server) does not pull it: the job does
            if lane == "vector":
                pull = next((VECTOR_ARMS[a]["image"] for a in VECTOR_JOBS[name] if VECTOR_ARMS[a]["image"]), "")
            else:
                pull = getattr(registry(lane).get(name), "IMAGE", "") if name != "reference" else ""
            if lane == "vector":
                build = next(
                    (VECTOR_ARMS[a]["build"] for a in VECTOR_JOBS[name] if VECTOR_ARMS[a].get("build")), ("", "")
                )
            else:
                # an engine class of a table-kind lane names the image of this repository that its adapter starts (`BUILD = (tag, Dockerfile)`): the job builds it, and pulls nothing
                build = getattr(registry(lane).get(name), "BUILD", ("", "")) if name != "reference" else ("", "")
                if build[0]:
                    pull = ""
            jobs.append(
                {
                    "lane": lane,
                    "name": name,
                    "backends": backends,
                    "pull_image": pull,
                    "build_image": build[0],
                    "build_file": build[1],
                    "java": next((VECTOR_ARMS[a]["java"] for a in VECTOR_JOBS[name] if VECTOR_ARMS[a].get("java")), "")
                    if lane == "vector"
                    else getattr(registry(lane).get(name), "JAVA", ""),
                    "expected_red": f"{lane}/{name}" in expected_red(),
                }
            )
    return jobs, skipped


def expected_red():
    return {x.strip() for x in os.environ.get("EXPECTED_RED", "").split(",") if x.strip()}


def cmd_matrix(a):
    changed = None
    if a.changed_from:
        changed = [x.strip() for x in open(a.changed_from).read().splitlines() if x.strip()]
    jobs, skipped = build_matrix(
        changed, set(filter(None, a.lanes.split(","))), set(filter(None, a.backends.split(",")))
    )
    names = {f"{j['lane']}/{j['name']}" for j in jobs}
    # a name in the list that is no job in the full matrix is a typo or a job that is gone: the list must not hold it
    full = {f"{j['lane']}/{j['name']}" for j in build_matrix()[0]}
    stale = sorted(expected_red() - full)
    if stale:
        print(f"EXPECTED_RED names jobs that do not exist: {stale}", file=sys.stderr)
        return 1
    # only `include` goes to the matrix: GitHub rejects a matrix with any other key that is not a list
    print(json.dumps({"include": jobs}))
    print(f"{len(names)} job(s); lanes without an adapter, no job: {skipped}", file=sys.stderr)
    return 0


# ---------------------------------------------------------------- one job


def uv(deps, script, args, env_extra=None):
    cmd = ["uv", "run", "--no-project"]
    for d in deps:
        cmd += ["--with", d]
    cmd += ["python", "-I", script] + list(args)
    env = (
        dict(os.environ, **TABLE_ENV, **(env_extra or {}))
        if "table_lanes" in script
        else dict(os.environ, **(env_extra or {}))
    )
    print("+", " ".join(cmd[:2]), "...", os.path.basename(script), " ".join(args), flush=True)
    return subprocess.run(cmd, env=env).returncode


def lane_steps(lane, work, cpus, mem_gb):
    """The untimed steps of the lane before the engines: the tiny data root, its manifest check and the expected answers."""
    data, study = os.path.join(work, "data"), os.path.join(work, "study")
    common = ["--data-root", data, "--work", study, "--cpus", cpus, "--mem-gb", str(mem_gb)]
    if lane == "document":
        return [
            ["make-synth", "--data-root", data],
            ["check-data", *common, "--profile", "smoke"],
            ["prepare", *common, "--profile", "smoke"],
        ], common + [
            "--profile",
            "smoke",
        ]
    if lane == "key_value":
        return [
            ["make-inputs", "--data-root", data, "--profile", "smoke"],
            ["check-data", *common],
            ["prepare", *common],
        ], common
    if lane == "table":
        common += ["--manifest", os.path.join(data, "inputs.json")]
        return [["standin-data", "--data-root", data], ["check-data", *common], ["prepare", *common]], common
    if lane == "text_search":
        smoke = ["--profile", "smoke"]
        return [
            ["make-inputs", "--data-root", data, "--synthetic", *smoke],
            ["check-data", *common, *smoke],
            ["prepare", *common, *smoke],
        ], common + smoke
    if lane == "time_series":
        prof = ["--profile", "smoke"]
        return [
            ["generate", "--data-root", data, "--scale", "10", "--log-interval", "600s", "--standin"],
            ["check-data", *common, *prof, "--deep"],
            ["prepare", *common, *prof],
        ], common + prof
    if lane == "graph":
        profile = ["--profile", "smoke"]
        return [
            ["make-synth", "--data-root", data, *profile],
            ["check-data", *common, *profile],
            ["prepare", *common, *profile],
        ], common + profile
    if lane == "cross_model":
        return [
            ["generate", "--data-root", data, "--profile", "smoke", "--standin"],
            ["check-data", *common, "--deep"],
            ["prepare", *common],
        ], common
    raise SystemExit(f"no steps for lane {lane}")


def engine_steps(lane, backend):
    """(step, extra arguments) in order. The text lane loads and qualifies each engine in both configurations on both datasets and reads the class settings back once."""
    if lane == "document":
        return [(st, []) for st in ("load", "qualify", "capabilities")]
    if lane == "table":
        if getattr(
            registry(lane).get(backend), "JAVA", ""
        ):  # the class is a JVM argument of the process: one process per class
            return [
                ("load", []),
                ("qualify", []),
                ("readback", ["--only-class", "bounded"]),
                ("readback", ["--only-class", "strict"]),
            ]
        steps = [(st, []) for st in ("load", "qualify", "readback")]
        if getattr(
            registry(lane).get(backend), "TXN_CHECK", False
        ):  # a class with a transaction: a failure inside read_modify_write leaves no partial write (#547)
            steps.append(("txncheck", []))
        return steps
    if lane in ("time_series", "graph", "cross_model"):
        return [(st, []) for st in ("load", "qualify")]
    if lane == "text_search":
        out = []
        for cfg in ("aligned", "vendor"):
            for ds in ("nq", "cohere"):
                out += [
                    (st, ["--config", cfg, "--dataset", ds])
                    for st in (("load", "qualify", "capabilities") if ds == "nq" else ("load", "qualify"))
                ]
        return out + [("readback", ["--config", "aligned", "--dataset", "nq"])]
    return [(st, []) for st in ("load", "integrity", "qualify")]


def remove_run_containers(volumes=False):
    """The containers (and at the end of the job the volumes, which hold the loaded stores) that this run's adapters labelled (`TABLELANES_RUN_ID`), nothing else."""
    label = "mmdb.table_lanes.run=" + TABLE_ENV["TABLELANES_RUN_ID"]
    ids = subprocess.run(
        ["docker", "ps", "-aq", "--filter", f"label={label}"], capture_output=True, text=True
    ).stdout.split()
    if ids:
        subprocess.run(["docker", "rm", "-f", "-v", *ids], capture_output=True)
    vols = (
        subprocess.run(
            ["docker", "volume", "ls", "-q", "--filter", f"label={label}"], capture_output=True, text=True
        ).stdout.split()
        if volumes
        else []
    )
    if vols:
        subprocess.run(["docker", "volume", "rm", "-f", *vols], capture_output=True)


def read_json_files(study, prefix):
    """The files `<prefix>.json` and `<prefix>.<suffix>.json` of the study folder, merged. A suffix after the engine name (the text lane's `forms_<engine>.<config>.<dataset>.json`)
    goes onto the keys, so that two configurations of one cell stay two entries."""
    out = {}
    for fn in sorted(os.listdir(study)) if os.path.isdir(study) else []:
        if fn.startswith(prefix + ".") and fn.endswith(".json"):
            tail = fn[len(prefix) : -len(".json")].lstrip(".")
            for k, v in json.load(open(os.path.join(study, fn))).items():
                out[f"{k} [{tail}]" if tail else k] = v
    return out


def read_forms(study, backend):
    return read_json_files(study, f"forms_{backend}")


def read_caps(study, backend):
    return read_json_files(study, f"capabilities_{backend}")


def judge(forms, caps, declared_outcomes=(DECLARED,)):
    """(problems, declared): a problem is a cell without an answer equal to the expected one, a capability that errored; declared are `cannot express` cells."""
    problems, declared = [], []
    if not forms:
        problems.append("no cell was qualified (no forms file)")
    for cell, f in sorted(forms.items()):
        o = f.get("outcome")
        if o in OK_OUTCOMES:
            continue
        if o in declared_outcomes:
            declared.append((cell, (("" if o == DECLARED else o + ": ") + (f.get("error") or ""))[:160]))
            continue
        tried = "; ".join(
            f"{t.get('form')}: {t.get('status')} {t.get('note') or t.get('error') or ''}"[:200]
            for t in f.get("tried", [])
        )
        problems.append(f"{cell}: {o}: {(f.get('error') or '')[:200]} [{tried}]")
    for k, v in sorted(caps.items()):
        if v.get("status") == "error":
            problems.append(f"capability {k}: error: {(v.get('error') or '')[:200]}")
    return problems, declared


def summary_md(lane, backend, forms, caps, problems, declared, seconds):
    lines = [f"### {lane} / {backend}: {'red' if problems else 'green'} ({seconds:.0f} s)", ""]
    if forms:
        lines += ["| cell | outcome | form |", "|---|---|---|"]
        lines += [f"| {c} | {f.get('outcome')} | {f.get('form', '')} |" for c, f in sorted(forms.items())]
        lines.append("")
    for c, why in declared:
        lines.append(f"- `{c}` {'cannot express: ' if not why.startswith('over cap') else ''}{why}")
    for pr in problems:
        lines.append(f"- PROBLEM {pr}")
    return "\n".join(lines) + "\n"


def uv_vector(deps, args):
    """One `python -m vector_lane` command of the vector kit, isolated (`-I`): the experiments folder is put on the path by the command itself."""
    cmd = ["uv", "run", "--no-project"]
    for d in deps:
        cmd += ["--with", d]
    cmd += [
        "python",
        "-I",
        "-c",
        "import sys; sys.path.insert(0, sys.argv[1]); from vector_lane.__main__ import main; sys.exit(main(sys.argv[2:]))",
        HERE,
        *args,
    ]
    print("+ uv run ... vector_lane", " ".join(args), flush=True)
    return subprocess.run(cmd).returncode


def judge_vector(rows, durability):
    """(problems, declared) of the smoke rows of one arm at one class. A cell passes when its recall by score against the brute-force answers reaches the floor of the lane
    and the row says the class it ran in with a read-back that did not fail; `cannot express` is a declared outcome with its reason."""
    problems, declared = [], []
    if not rows:
        problems.append("no cell was run (no smoke rows)")
    for r in rows:
        cell = f"{r.get('backend')}/{r.get('dataset')}@{durability}"
        if r.get("outcome") == DECLARED:
            declared.append((cell, (r.get("reason") or "")[:160]))
            if not r.get("reason"):
                problems.append(f"{cell}: cannot express with no reason")
            continue
        if (
            r.get("outcome") == "not reached"
            and (r.get("best_recall10") or 0) >= SMOKE_BEST_FLOOR
            and r.get("gt_source") == "bruteforce-smoke"
            and r.get("durability_class_engine") == durability
            and r.get("durability_readback")
            and "error" not in r["durability_readback"]
        ):
            continue
        if r.get("outcome") != "reached":
            problems.append(
                f"{cell}: {r.get('outcome')}: {r.get('error') or ''} (recall {r.get('recall10')}, best {r.get('best_recall10')})"[
                    :300
                ]
            )
            continue
        if not (r.get("recall10") is not None and r["recall10"] >= RECALL_FLOOR):
            problems.append(f"{cell}: recall {r.get('recall10')} is under the floor {RECALL_FLOOR}")
        if r.get("gt_source") != "bruteforce-smoke":
            problems.append(f"{cell}: the answers are from {r.get('gt_source')}, not the brute-force oracle")
        if r.get("durability_class_engine") != durability:
            problems.append(
                f"{cell}: the row says class {r.get('durability_class_engine')}, the job asked {durability}"
            )
        back = r.get("durability_readback")
        if not back or "error" in back:
            problems.append(f"{cell}: the durability setting was not read back: {back}")
    return problems, declared


def run_vector_job(arms, work, expected, cpus, mem_gb):
    mem_gb = max(
        mem_gb, 8
    )  # the memory cap of the container: pgvector derives shared_buffers from it (a quarter), which must be at least 1 GB
    data = os.path.join(work, "data")
    os.makedirs(work, exist_ok=True)
    failures, summary = [], []
    if uv_vector(["numpy"], ["make-smoke-data", "--data-root", data]):
        failures.append("step make-smoke-data failed")
    for arm in [] if failures else arms:
        t_b = time.time()
        problems, declared, lines = [], [], []
        for durability, dsets in VECTOR_DATASETS.items():
            out = os.path.join(work, "out", f"{arm}-{durability}")
            shutil.rmtree(out, ignore_errors=True)  # the rows of an earlier run in this folder are not this run's
            rc = uv_vector(
                VECTOR_ARMS[arm]["deps"],
                [
                    "smoke",
                    "--data-root",
                    data,
                    "--workdir",
                    os.path.join(work, "engine", f"{arm}-{durability}"),
                    "--out-dir",
                    out,
                    "--arms",
                    arm,
                    "--cpus",
                    cpus,
                    "--mem-gib",
                    str(mem_gb),
                    "--heap",
                    "2g",
                    "--durability",
                    durability,
                    "--datasets",
                    *dsets,
                ],
            )
            path = os.path.join(out, "smoke_rows.jsonl")
            rows = [json.loads(x) for x in open(path) if x.strip()] if os.path.exists(path) else []
            if rc:
                problems.append(f"smoke at {durability} exited {rc}")
            more, decl = judge_vector(rows, durability)
            problems += more
            declared += decl
            lines += [
                f"| {r.get('dataset')} | {durability} | {r.get('outcome')} | {r.get('recall10')} | {r.get('operating_breadth')} |"
                for r in rows
            ]
        text = [
            f"### vector / {arm}: {'red' if problems else 'green'} ({time.time() - t_b:.0f} s)",
            "",
            "| dataset | class | outcome | recall at 10 | breadth |",
            "|---|---|---|---|---|",
            *lines,
            "",
        ]
        text += [f"- `{c}` cannot express: {why}" for c, why in declared] + [f"- PROBLEM {p}" for p in problems]
        summary.append("\n".join(text) + "\n")
        failures += [f"{arm}: {x}" for x in problems]
    return finish("vector", arms, summary, failures, expected)


def finish(lane, backends, summary, failures, expected):
    text = "".join(summary)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as fh:
            fh.write(text)
    if failures:
        print("\n".join("FAIL " + f for f in failures))
        if expected:
            print("::warning::expected red, and it is red: " + f"{lane}/{','.join(backends)}")
            return 0
        return 1
    if expected:
        print(f"::error::{lane}/{','.join(backends)} is listed in EXPECTED_RED and passes: remove it from the list")
        return 1
    return 0


LIFECYCLE_RUN_ID = f"adapter-ci-{os.getpid()}"


def remove_lifecycle_containers():
    """The containers of this run that the lifecycle harness labelled (`mmdb.lifecycle.run`): normally the harness removes its own, this is for a job that ended abnormally."""
    ids = subprocess.run(
        ["docker", "ps", "-aq", "--filter", f"label=mmdb.lifecycle.run={LIFECYCLE_RUN_ID}"],
        capture_output=True,
        text=True,
    ).stdout.split()
    if ids:
        subprocess.run(["docker", "rm", "-f", "-v", *ids], capture_output=True)


def judge_lifecycle(rows, backends, classes_of):
    """(problems, declared) of the smoke rows of the lifecycle lane. A cell passes when it ended `answered` (the whole schedule applied and the state equal to the model; for the
    kill workload every kill recovered with no invariant failed and the life completed) with the settings of its class read back. `classes_of(engine)` is the registry's list of the
    classes the kill workload runs at. Nothing is timed here: the figures of a smoke row are never judged."""
    problems, declared = [], []
    if not rows:
        problems.append("no cell was run (no rows)")
    by = {(r.get("backend"), r.get("workload"), r.get("durability_class")): r for r in rows}
    for b in backends:
        want = [("growth", "bounded")] + [("kill", k) for k in classes_of(b)]
        for w, k in want:
            cell = f"{b}/{w}@{k}"
            r = by.get((b, w, k))
            if r is None:
                problems.append(f"{cell}: no row")
                continue
            if r.get("outcome") == DECLARED:
                declared.append((cell, (r.get("error") or "")[:160]))
                continue
            if (
                r.get("transaction")
                and r.get("outcome") == "wrong"
                and r.get("failures") == ["INV3"]
                and not r.get("completed")
                and r.get("settings_ok") is True
            ):
                # an engine with no multi-statement transaction (#336, option A): a kill inside a multi-row insert left part of the batch, which ends the life. A finding about the engine, not a fault of the harness.
                declared.append((cell, "finding: " + (r.get("summary") or "")[:150]))
                continue
            if r.get("outcome") != "answered":
                notes = [
                    f"kill {k.get('kill')}: {str(v.get('note'))[:600]}"
                    for k in r.get("kills") or []
                    for v in (k.get("invariants", {}).get("INV1", {}),)
                    if v.get("status") == "fail"
                ]
                problems.append(
                    f"{cell}: {r.get('outcome')}: {(r.get('error') or r.get('summary') or '')[:3000]}"
                    + (f" ({'; '.join(notes)})" if notes else "")
                )
                continue
            if r.get("settings_ok") is not True:
                problems.append(f"{cell}: the settings read back differ from the class: {r.get('settings')}")
            if w == "kill" and not (r.get("completed") and r.get("kills_done")):
                problems.append(f"{cell}: the life did not complete ({r.get('kills_done')} kills)")
            if w == "kill" and r.get("failures"):
                problems.append(f"{cell}: invariants failed: {r.get('failures')}")
    return problems, declared


def run_lifecycle_job(backends, work, expected, cpus, mem_gb):
    cfg = LANES["lifecycle"]
    script = os.path.join(HERE, cfg["dir"], cfg["cli"])
    out = os.path.join(work, "lifecycle")
    os.makedirs(work, exist_ok=True)
    registry("lifecycle")
    classes_of = sys.modules["lifecycle_engines"].classes_of
    t0 = time.time()
    failures, summary, problems, declared, rows = [], [], [], [], []
    try:
        rc = uv(
            engine_deps("lifecycle", backends),
            script,
            ["smoke", "--work", out, "--backends", ",".join(backends), "--cpus", cpus, "--mem-gb", str(max(mem_gb, 2))],
            {"LIFELANE_RUN_ID": LIFECYCLE_RUN_ID},
        )
    finally:
        remove_lifecycle_containers()
    path = os.path.join(out, "study", "rows.jsonl")
    rows = [json.loads(x) for x in open(path) if x.strip()] if os.path.exists(path) else []
    if rc:
        problems.append(f"smoke exited {rc}")
    more, declared = judge_lifecycle(rows, backends, classes_of)
    problems += more
    first = {}
    for r in rows:
        first.setdefault((r["backend"], r["workload"], r["durability_class"]), r)
    lines = [
        f"| {b} | {w} | {k} | {r.get('outcome')} | {(r.get('summary') or '')[:120]} |"
        for (b, w, k), r in sorted(first.items())
    ]
    text = [
        f"### lifecycle / {','.join(backends)}: {'red' if problems else 'green'} ({time.time() - t0:.0f} s)",
        "",
        "| engine | cell | class | outcome | what the kills showed |",
        "|---|---|---|---|---|",
        *lines,
        "",
    ]
    text += [
        f"- `{c}` {why}" if why.startswith("finding: ") else f"- `{c}` cannot express: {why}" for c, why in declared
    ] + [f"- PROBLEM {x}" for x in problems]
    text += ["", "Forms of each engine (probed on the pinned version when its class opens):"] + [
        f"- `{b}` `{f}`: {' '.join(str(w).split())[:300]}"
        for b in backends
        for f, w in sorted(((first.get((b, "growth", "bounded")) or {}).get("forms") or {}).items())
    ]
    summary.append("\n".join(text) + "\n")
    failures += problems
    return finish("lifecycle", backends, summary, failures, expected)


def engine_deps(lane, backends):
    """The client packages of the lane plus the `EXTRA_DEPS` of the engine classes of the job (an in-process engine with its own wheel, such as `arcadedb-jvm`)."""
    deps = list(LANES[lane]["deps"])
    engines = registry(lane)
    for b in backends:
        deps += [d for d in getattr(engines.get(b), "EXTRA_DEPS", []) if d not in deps]
    return deps


def run_job(lane, backends, work, expected, cpus, mem_gb):
    if lane == "vector":
        return run_vector_job(backends, work, expected, cpus, mem_gb)
    if lane == "lifecycle":
        return run_lifecycle_job(backends, work, expected, cpus, mem_gb)
    cfg = LANES[lane]
    script = os.path.join(HERE, cfg["dir"], cfg["cli"])
    deps = engine_deps(lane, backends)
    steps, common = lane_steps(lane, work, cpus, mem_gb)
    os.makedirs(work, exist_ok=True)
    study = os.path.join(work, "study")
    failures, summary = [], []
    for st in steps:
        if uv(deps, script, st):
            failures.append(f"step {st[0]} failed")
            break
    if not failures and lane == "table":
        # the answers of the stand-in data are DuckDB's (the lane's own rule, smoke.sh: DuckDB first): it is qualified first, and it is the reference of the others
        if "duckdb" in backends:
            backends = ["duckdb"] + [b for b in backends if b != "duckdb"]
        else:
            for st, extra in engine_steps(lane, "duckdb"):
                if uv(deps, script, [st, *common, "--backend", "duckdb", *extra]):
                    failures.append(f"reference step {st} failed")
                    break
    if not failures:
        for b in backends:
            t_b = time.time()
            problems, forms, caps = [], {}, {}
            for st, extra in engine_steps(lane, b):
                rc = uv(deps, script, [st, *common, "--backend", b, *extra])
                # the lane's `qualify` ends the process (exit 3) when a query passes the cap, after it has written the cell; the next call resumes at the next query. The
                # container of the query that is over cap still runs: it is removed (by the run label) before the next call, or it would take cpus from the next query.
                while rc == 3 and lane == "table" and st == "qualify":
                    remove_run_containers()
                    rc = uv(deps, script, [st, *common, "--backend", b])
                if rc:
                    problems.append(f"step {st} exited {rc}")
                    if st == "load":
                        break
            forms, caps = read_forms(study, b), read_caps(study, b)
            more, declared = judge(forms, caps, TABLE_DECLARED if lane == "table" else (DECLARED,))
            problems += more
            summary.append(summary_md(lane, b, forms, caps, problems, declared, time.time() - t_b))
            failures += [f"{b}: {x}" for x in problems]
    if lane == "table":
        remove_run_containers(volumes=True)
    return finish(lane, backends, summary, failures, expected)


def cmd_run(a):
    backends = a.backend.split(",")
    return run_job(
        a.lane,
        backends,
        os.path.abspath(a.work),
        a.expected_red,
        a.cpus or f"0-{max(os.cpu_count() or 1, 1) - 1}",
        a.mem_gb,
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("matrix")
    s.add_argument(
        "--changed-from",
        default="",
        help="a file with the changed paths, one per line (pull requests); default: every lane",
    )
    s.add_argument("--lanes", default="", help="comma list: only these lanes")
    s.add_argument("--backends", default="", help="comma list of job names: only these")
    s.set_defaults(f=cmd_matrix)
    s = sub.add_parser("run")
    s.add_argument("--lane", required=True, choices=list(LANES))
    s.add_argument("--backend", required=True, help="one engine, or a comma list (the reference job: sqlite,duckdb)")
    s.add_argument("--work", default="adapter-ci-work")
    s.add_argument("--cpus", default="")
    s.add_argument("--mem-gb", type=int, default=3)
    s.add_argument("--expected-red", action="store_true")
    s.set_defaults(f=cmd_run)
    a = ap.parse_args()
    return a.f(a)


if __name__ == "__main__":
    sys.exit(main())
