#!/usr/bin/env bash
# Run Adwoa's Pandas script under the 2 GB / 2 CPU "laptop" and record evidence.
#
#   work/profiling/run_baseline.sh <dataset>      e.g. dev, history, scale-0.25
#
# <dataset> is a folder name under /home/jovyan/data inside the container.
# For each run it writes, to work/profiling/results/:
#   baseline_<dataset>_<UTC time>.samples.csv   memory and CPU every few seconds
#   baseline_<dataset>_<UTC time>.summary.txt   exit code, wall seconds, peak memory
# Exit code 137 means the kernel killed the process for running out of memory.
# The container limits come from docker-compose.yml and are not changed here.

set -u
DATASET="${1:?usage: run_baseline.sh <dataset folder name>}"
SAMPLE_EVERY_SECONDS=3

cd "$(dirname "$0")/../.."          # project root, where docker-compose.yml lives
OUT_DIR="work/profiling/results"
mkdir -p "$OUT_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BASE="$OUT_DIR/baseline_${DATASET}_${STAMP}"

echo "utc_time,container,mem_usage,cpu_percent" > "$BASE.samples.csv"

START=$(date +%s)
BASELINE_DATASET="$DATASET" docker compose --profile baseline run --rm pandas \
  > "$BASE.stdout.txt" 2>&1 &
RUN_PID=$!

# Sample the baseline container until the run finishes.
while kill -0 "$RUN_PID" 2>/dev/null; do
  docker stats --no-stream --format '{{.Name}},{{.MemUsage}},{{.CPUPerc}}' 2>/dev/null \
    | grep -i 'pandas' \
    | while IFS= read -r line; do
        echo "$(date -u +%H:%M:%S),$line" >> "$BASE.samples.csv"
      done
  sleep "$SAMPLE_EVERY_SECONDS"
done
wait "$RUN_PID"; CODE=$?
END=$(date +%s)

# Peak memory = largest "used" figure, converted to MiB.
PEAK=$(tail -n +2 "$BASE.samples.csv" | awk -F, '
  { split($3, a, " / "); v=a[1]; n=v+0;
    if (v ~ /GiB/) n*=1024; else if (v ~ /KiB/) n/=1024; else if (v ~ /MiB/) n=n; else n/=1048576;
    if (n>m) m=n } END { printf "%.0f", m }')

{
  echo "dataset=$DATASET"
  echo "exit_code=$CODE   (137 = killed for running out of memory)"
  echo "wall_seconds=$((END-START))"
  echo "peak_memory_mib=${PEAK:-unknown}   (limit: 2048 MiB, 2 CPUs)"
  echo "samples=$(($(wc -l < "$BASE.samples.csv")-1))"
} | tee "$BASE.summary.txt"
