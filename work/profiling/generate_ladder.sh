#!/usr/bin/env bash
# Generate the scale ladder used to find where the Pandas baseline stops
# surviving, and to measure how Spark's cost grows with data size.
#
#   work/profiling/generate_ladder.sh 0.1 0.25 0.5
#
# Run from the project root on the host. Each scale goes to its own folder
# /home/jovyan/data/scale-<scale> inside the data volume, one after another
# (the generator is CPU-bound; running two at once would slow both).
# The cohort is read inside the container from .env, as the README requires.
# A folder that already exists is skipped, because the generator refuses to
# write into a non-empty folder. Timings go to work/profiling/results/.

set -u
[ "$#" -ge 1 ] || { echo "usage: generate_ladder.sh <scale> [<scale> ...]"; exit 2; }

cd "$(dirname "$0")/../.."
OUT_DIR="work/profiling/results"
mkdir -p "$OUT_DIR"
SUMMARY="$OUT_DIR/generate_ladder_$(date -u +%Y%m%dT%H%M%SZ).txt"

for SCALE in "$@"; do
  FOLDER="scale-${SCALE}"
  if docker compose exec -T spark test -e "/home/jovyan/data/${FOLDER}/reference"; then
    echo "${FOLDER}: already exists, skipped" | tee -a "$SUMMARY"
    continue
  fi
  START=$(date +%s)
  docker compose exec -T spark bash -c \
    "python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" \
       --out /home/jovyan/data/${FOLDER} --scale ${SCALE}" \
    2> "$OUT_DIR/generate_${FOLDER}.log"
  CODE=$?
  END=$(date +%s)
  echo "${FOLDER}: exit=${CODE} seconds=$((END-START)) | $(tail -n 1 "$OUT_DIR/generate_${FOLDER}.log")" \
    | tee -a "$SUMMARY"
  [ "$CODE" -eq 0 ] || { echo "stopping: ${FOLDER} failed, see its log" | tee -a "$SUMMARY"; exit "$CODE"; }
done
