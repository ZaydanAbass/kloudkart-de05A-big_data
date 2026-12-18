#!/usr/bin/env bash
# Run the single-machine report once and record wall time, CPU and memory.
#
#   work/single_machine/measure_single_machine.sh <label> <laptop|labbox> <dataset>
#   e.g. work/single_machine/measure_single_machine.sh duck-laptop-history-run1 laptop history
#
#   laptop  the Pandas service's container: 2 CPUs, 2 GB, no swap (docker-compose.yml, unchanged)
#   labbox  the Spark service's container: 4 CPUs, 6 GB, the same machine the Spark runs use
#
# The engine settings below follow the container: threads = CPUs, memory cap a
# little under the container limit so Python and the operating system keep room.
# Evidence goes to work/profiling/results/single_<label>_<UTC>.{samples.csv,stdout.txt,summary.txt}.
# Exit code 137 means the kernel killed the process for running out of memory.

set -u
LABEL="${1:?usage: measure_single_machine.sh <label> <laptop|labbox> <dataset>}"
WHERE="${2:?laptop or labbox}"
DATASET="${3:?dataset folder name}"
LAPTOP_THREADS="${LAPTOP_THREADS:-2}"; LAPTOP_MEM="${LAPTOP_MEM:-1500MB}"
LABBOX_THREADS="${LABBOX_THREADS:-4}"; LABBOX_MEM="${LABBOX_MEM:-5000MB}"
ID_BUCKETS="${ID_BUCKETS:-1}"   # see promo_report_duckdb.py --id-buckets

cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
OUT_DIR="work/profiling/results"; mkdir -p "$OUT_DIR"
BASE="$OUT_DIR/single_${LABEL}_$(date -u +%Y%m%dT%H%M%SZ)"
CSV="/home/jovyan/work/single_machine/out_${DATASET}.csv"
echo "utc_time,mem_usage,cpu_percent" > "$BASE.samples.csv"

JOB="cd /home/jovyan/work/single_machine && python promo_report_duckdb.py --dataset $DATASET --out $CSV --id-buckets $ID_BUCKETS"
START=$(date +%s)
if [ "$WHERE" = "laptop" ]; then
  LIMIT_MIB=2048; CPUS=2
  MONITOR="kk-duckdb-baseline-$$-$(date +%s)"
  docker compose --profile baseline run --rm --name "$MONITOR" --entrypoint bash pandas -c "$JOB --threads $LAPTOP_THREADS --memory-limit $LAPTOP_MEM
    code=\$?
    echo CGROUP_PEAK_BYTES=\$(cat /sys/fs/cgroup/memory.peak)
    echo CGROUP_OOM_KILLS=\$(awk '/^oom_kill /{print \$2}' /sys/fs/cgroup/memory.events)
    exit \$code" > "$BASE.stdout.txt" 2>&1 &
else
  LIMIT_MIB=6144; CPUS=4
  MONITOR="$(docker compose ps -q spark)"
  if [ -z "$MONITOR" ]; then echo "The Lab 5A Spark service is not running" >&2; exit 1; fi
  docker compose exec -T spark bash -c "$JOB --threads $LABBOX_THREADS --memory-limit $LABBOX_MEM" \
    > "$BASE.stdout.txt" 2>&1 &
fi
RUN_PID=$!
while kill -0 "$RUN_PID" 2>/dev/null; do
  docker stats --no-stream --format '{{.MemUsage}},{{.CPUPerc}}' "$MONITOR" 2>/dev/null \
    | while IFS= read -r line; do echo "$(date -u +%H:%M:%S),$line" >> "$BASE.samples.csv"; done
  sleep 1
done
wait "$RUN_PID"; CODE=$?
END=$(date +%s)

read -r PEAK MEAN_CPU MAX_CPU < <(tail -n +2 "$BASE.samples.csv" | awk -F, '
  { split($2, a, " / "); v=a[1]; n=v+0;
    if (v ~ /GiB/) n*=1024; else if (v ~ /KiB/) n/=1024; else if (v ~ /MiB/) n=n; else n/=1048576;
    if (n>m) m=n; c=$3; sub(/%/, "", c); c+=0; s+=c; k++; if (c>x) x=c }
  END { printf "%.0f %.0f %.0f\n", m, (k? s/k : 0), x }')
CG_PEAK=$(grep -o 'CGROUP_PEAK_BYTES=[0-9]*' "$BASE.stdout.txt" | cut -d= -f2)
CG_OOM=$(grep -o 'CGROUP_OOM_KILLS=[0-9]*' "$BASE.stdout.txt" | cut -d= -f2)

{
  echo "label=$LABEL"
  echo "where=$WHERE (limit $LIMIT_MIB MiB, $CPUS CPUs) dataset=$DATASET"
  echo "exit_code=$CODE   (137 = killed for running out of memory)"
  echo "wall_seconds=$((END-START))"
  [ "$WHERE" = "laptop" ] && echo "peak_memory_mib_exact=$(( ${CG_PEAK:-0} / 1048576 ))   (container's own counter)"
  [ "$WHERE" = "laptop" ] && echo "oom_kills_recorded_by_kernel=${CG_OOM:-unknown}"
  echo "peak_memory_mib_sampled=${PEAK:-unknown}   (docker stats; a floor)"
  echo "cpu_percent_mean=${MEAN_CPU:-unknown} max=${MAX_CPU:-unknown}   (100 = one CPU busy)"
  echo "$(grep -h '^report_rows\|^total_seconds' "$BASE.stdout.txt" | tr '\n' ' ')"
  echo "samples=$(($(wc -l < "$BASE.samples.csv")-1))"
} | tee "$BASE.summary.txt"
exit "$CODE"
