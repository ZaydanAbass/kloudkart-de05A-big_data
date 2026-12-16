#!/usr/bin/env bash
# Rebuild the curated tables and the promotion results from the raw exports, in order, with no manual step.
#
#   work/run_all.sh              # the full two-year history (generates it first if the data volume is empty)
#   work/run_all.sh dev          # the small development copy (scale 0.02)
#
# Needs: Docker running and a filled-in .env (COHORT and JUPYTER_TOKEN) in the folder above this one.
# Order (each step reads what the one before wrote):
#   1. start the Spark container and wait until it is healthy
#   2. generate the raw exports if the dataset folder is empty (the lab's generate_history.py, unchanged)
#   3. build_curated.py      products, promotions, events, order lines (through the check-before-publish gate),
#                            Finance's corrections, then the reconciliation checks; fails loudly if any check fails
#   4. promo_performance.py  the per-promotion results from the curated tables
#   5. maintain_tables.py    report only (--list-only): files, size, snapshots; changes nothing
#   6. status.py             what the last run did and what each table holds
# Timings of the same jobs are taken with profiling/measure_spark.sh (see runtime_report.md).
set -euo pipefail

DATASET="${1:-history}"
case "$DATASET" in
  history) SCALE_ARG="" ;;
  dev)     SCALE_ARG="--scale 0.02" ;;
  *) echo "usage: work/run_all.sh [history|dev]" >&2; exit 2 ;;
esac

cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows must not rewrite the container paths below
JOBS=/home/jovyan/work/jobs
run() { docker compose exec -T spark spark-submit "$JOBS/$1" --dataset "$DATASET" "${@:2}"; }

echo "== 1. environment"
docker compose up -d --wait spark

echo "== 2. raw exports for '$DATASET'"
if docker compose exec -T spark bash -c "[ -z \"\$(ls -A /home/jovyan/data/$DATASET 2>/dev/null)\" ]"; then
  docker compose exec -T spark bash -c \
    "python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" --out /home/jovyan/data/$DATASET $SCALE_ARG"
else
  echo "already present, left as they are (raw exports are read-only evidence)"
fi

echo "== 3. curated tables and checks"
run build_curated.py
echo "== 4. promotion results"
run promo_performance.py
echo "== 5. table report (changes nothing)"
run maintain_tables.py --list-only
echo "== 6. status"
run status.py
