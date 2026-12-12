#!/usr/bin/env bash
# The study folder of the vector lane, small size (humemai/mmdbbench#265, rules in ../PREREG-vector-lane.md). The host's job runner starts it as
# `bash ./run_ab.sh` with OUT=<phase> in the environment, one claim per phase, in this order:
#   plan        writes schedule.json from the fixed seed (seconds, nothing timed)
#   build       (a `bulk` claim, untimed, needs VECLANE_STORES) load and index every cell whose engine has a store copy, once, into $VECLANE_STORES; `store.json` of each
#               carries the SHA-256 of the logical state and of the stored bytes (humemai/mmdbbench#326, vector_lane/store.py). The timed claims below then measure on a copy.
#   smoke       every arm on a 10,000-vector prefix with brute-force answers (minutes, no result)
#   calibrate   the calibration block (PREREG section 12): each cell absent from run/peaks.json runs once at the lane cap (24 GiB plus the margin), never data (rows in
#               run/rows_CALIBRATION.jsonl), and its peak (cgroup memory.peak of the run plus the container's own peak) is written to run/peaks.json (seconds of setup, hours of runs)
#   queue       the whole-host parallel study: first the calibration block for the cells that have no learned peak, then one shared queue on N equal pinned workers, every cell
#               5 valid runs, need = 1.2 x learned peak (never above the cap), one A/A control in the same permutation (humemai/mmdbbench#378, #331). Needs QUEUE_WORKERS,
#               QUEUE_BUDGET_GB and QUEUE_MARGIN_MB (no defaults); QUEUE_PEAKS (a peaks file, default run/peaks.json) is optional
#   dryrun      the same command with --dry-run: prints the first 10 scheduled starts with their cores and memory for the calibration block and the queue, starts no engine
#   verdict     the mixed-load figure per cell and the A/A verdict, from ./run/rows.jsonl and ./run/queue.jsonl (seconds)
# Needed in the environment: MMDB_DATA (the directory of the data files; see docs/reproduce-vector.md). Optional: ARCADEDB_VERSION (default 26.12.1),
# VECLANE_WORKDIR (engine files, default ./work), VECLANE_STORES (the folder of built stores: set, every timed claim below measures on a copy of the store of its cell and
# only a cell whose engine has no copy loads and builds in its own claim; unset, every claim loads and builds, as before). Everything else is written below ./run and ./$OUT.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
export PATH="$HOME/.local/bin:$PATH"
OUT="${OUT:?OUT names the phase}"
DRY=""
if [ "$OUT" = dryrun ]; then DRY=1; fi
DATA="${MMDB_DATA:?MMDB_DATA is the directory of the data files}"
AVER="${ARCADEDB_VERSION:-26.12.1}"
WORK="${VECLANE_WORKDIR:-$HERE/work}"
export PYTHONPATH="$HERE/../.."
mkdir -p "$HERE/$OUT" "$HERE/run" "$WORK"
SA=()
if [ -n "${VECLANE_STORES:-}" ]; then mkdir -p "$VECLANE_STORES"; SA=(--store-root "$VECLANE_STORES"); fi

# The MongoDB arm runs in an image built from pinned digests (Dockerfile.mongosearch); build it once when the host has not got it (any phase that runs a cell).
case "$OUT" in build|smoke|calibrate|queue)
  if ! docker image inspect dbbench:mongo-search >/dev/null 2>&1; then
    docker build -t dbbench:mongo-search -f "$HERE/../../Dockerfile.mongosearch" "$HERE/../.."
  fi ;;
  *) ;;
esac

# numpy is imported at module top (datasets, scoring, engines), so every subcommand needs it, also plan and verdict, which read no data.
# The host has no numpy in its Python and this folder is no project. Per-arm dependencies come from cell_argv (run-plan) and the smoke loop.
vl() { uv run --no-project --with numpy python -m vector_lane "$@"; }

case "$OUT" in
  plan)
    vl plan --out "$HERE/schedule.json" ;;
  build)
    [ -n "${VECLANE_STORES:-}" ] || { echo "OUT=build needs VECLANE_STORES, the folder of built stores" >&2; exit 2; }
    vl build --schedule "$HERE/schedule.json" --store-root "$VECLANE_STORES" --data-root "$DATA" --workdir "$WORK" --arcadedb "$AVER" ;;
  smoke)
    for arm in arcadedb_native arcadedb_jvm duckdb_vss sqlite_vec sqlite_vec1 pgvector qdrant redis mongodb arangodb ladybugdb; do
      case "$arm" in
        arcadedb_native) deps=(--with numpy --with "arcadedb==$AVER") ;;
        arcadedb_jvm) deps=(--with numpy --with "arcadedb-jvm==$AVER") ;;
        duckdb_vss) deps=(--with numpy --with pyarrow --with duckdb==2.0.1) ;;
        sqlite_vec) deps=(--with numpy --with sqlite-vec) ;;
        sqlite_vec1) deps=(--with numpy --with apsw==3.54.1.0) ;;
        pgvector) deps=(--with numpy --with 'psycopg[binary]' --with pgvector) ;;
        qdrant) deps=(--with numpy --with qdrant-client==1.20.0) ;;
        redis) deps=(--with numpy --with redis==8.2.0) ;;
        mongodb) deps=(--with numpy --with pymongo==4.20.2) ;;
        arangodb) deps=(--with numpy --with python-arango==8.3.8) ;;
        ladybugdb) deps=(--with numpy --with pyarrow --with ladybug==0.23.1) ;;
      esac
      uv run --no-project "${deps[@]}" python -m vector_lane smoke --data-root "$DATA" --workdir "$WORK" \
        --out-dir "$HERE/$OUT" --arms "$arm" --heap 4g --mem-gib 6
    done ;;
  queue|calibrate|dryrun)
    PH=queue; if [ "$OUT" = calibrate ]; then PH=calibrate; fi
    vl run-plan --schedule "$HERE/schedule.json" --out-dir "$HERE/run" --data-root "$DATA" --workdir "$WORK" \
      --phase "$PH" --arcadedb "$AVER" ${QUEUE_WORKERS:+--workers "$QUEUE_WORKERS"} ${QUEUE_BUDGET_GB:+--budget-gb "$QUEUE_BUDGET_GB"} \
      ${QUEUE_MARGIN_MB:+--margin-mb "$QUEUE_MARGIN_MB"} ${QUEUE_PEAKS:+--peaks "$QUEUE_PEAKS"} ${DRY:+--dry-run} "${SA[@]}" ;;
  verdict)
    vl verdict --out-dir "$HERE/run" | tee "$HERE/$OUT/verdict.json" ;;
  *)
    echo "unknown phase OUT=$OUT" >&2
    exit 2 ;;
esac
