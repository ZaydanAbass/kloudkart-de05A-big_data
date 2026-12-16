#!/usr/bin/env bash
# Run one Spark job as it is and record wall time, CPU and memory beside it.
#
#   work/profiling/measure_spark.sh <label> <job.py> [job arguments...]
#   e.g. work/profiling/measure_spark.sh full-rebuild-cold build_curated.py --dataset history
#
# <job.py> is a file in work/jobs. The job runs unwrapped and unlimited by
# anything except the container's own limits from docker-compose.yml (4 CPUs,
# 6 GB), which are not changed here. Evidence is written to
# work/profiling/results/run_<label>_<UTC time>.{samples.csv,stdout.txt,summary.txt}.
# The Spark application id in the summary is the key to the history-server view
# of the same run (stages, shuffle, spill).

set -u
LABEL="${1:?usage: measure_spark.sh <label> <job.py> [args...]}"; shift
JOB="${1:?usage: measure_spark.sh <label> <job.py> [args...]}"; shift
SAMPLE_EVERY_SECONDS=1

cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
OUT_DIR="work/profiling/results"; mkdir -p "$OUT_DIR"
BASE="$OUT_DIR/run_${LABEL}_$(date -u +%Y%m%dT%H%M%SZ)"
CID="$(docker compose ps -q spark)"
echo "utc_time,mem_usage,cpu_percent" > "$BASE.samples.csv"

# Power source (Windows laptops slow down on battery): 1 = discharging (battery), 2 = on AC, blank = no battery
power() { powershell.exe -NoProfile -Command "(Get-CimInstance Win32_Battery).BatteryStatus" 2>/dev/null | tr -d '\r\n'; }
POWER_START="$(power)"
START=$(date +%s)
docker compose exec -T spark spark-submit "/home/jovyan/work/jobs/$JOB" "$@" > "$BASE.stdout.txt" 2>&1 &
RUN_PID=$!
while kill -0 "$RUN_PID" 2>/dev/null; do
  docker stats --no-stream --format '{{.MemUsage}},{{.CPUPerc}}' "$CID" 2>/dev/null \
    | while IFS= read -r line; do echo "$(date -u +%H:%M:%S),$line" >> "$BASE.samples.csv"; done
  sleep "$SAMPLE_EVERY_SECONDS"
done
wait "$RUN_PID"; CODE=$?
END=$(date +%s)
POWER_END="$(power)"

# memory column looks like "1.2GiB / 6GiB"; CPU is a percentage of one core (400% = all four)
read -r PEAK MEAN_CPU MAX_CPU < <(tail -n +2 "$BASE.samples.csv" | awk -F, '
  { split($2, a, " / "); v=a[1]; n=v+0;
    if (v ~ /GiB/) n*=1024; else if (v ~ /KiB/) n/=1024; else if (v ~ /MiB/) n=n; else n/=1048576;
    if (n>m) m=n; c=$3; sub(/%/, "", c); c+=0; s+=c; k++; if (c>x) x=c }
  END { printf "%.0f %.0f %.0f\n", m, (k? s/k : 0), x }')

{
  echo "label=$LABEL"
  echo "job=$JOB $*"
  echo "exit_code=$CODE"
  echo "wall_seconds=$((END-START))"
  echo "peak_memory_mib_sampled=${PEAK:-unknown}   (container limit 6144 MiB; a floor, sampling can miss spikes)"
  echo "cpu_percent_mean=${MEAN_CPU:-unknown} max=${MAX_CPU:-unknown}   (400 = all 4 CPUs busy)"
  echo "spark_application=$(grep -o 'application_id=[^ ]*' "$BASE.stdout.txt" | head -1 | cut -d= -f2)"
  echo "samples=$(($(wc -l < "$BASE.samples.csv")-1))"
  echo "battery_status_start=${POWER_START:-none} end=${POWER_END:-none}   (1 = running on battery, 2 = on AC; runs on battery are not comparable)"
} | tee "$BASE.summary.txt"
exit "$CODE"
