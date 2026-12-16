#!/usr/bin/env bash
# Rehearsal of drill 05A-1: kill a job while it is writing a curated table.
# Runs INSIDE the spark container, on the scratch dataset "drill" (a copy of the dev raw files in
# /tmp/kk_drill/drill; the real raw files are not touched). Start with:
#   docker compose exec -T -e KK_DATA_ROOT=/tmp/kk_drill spark bash /home/jovyan/work/drills/drill1_kill_mid_write.sh
set -u
TABLE=/home/jovyan/lake/warehouse/kk_drill/events
OUT=/home/jovyan/work/postmortems/evidence
mkdir -p "$OUT"
stamp() { date -u +%H:%M:%S.%N | cut -c1-12; }
python /home/jovyan/work/drills/poll_committed_state.py "$TABLE" --seconds 600 > "$OUT/drill_05A-1_reader_view.txt" 2>&1 &
POLL=$!
sleep 1
BASE=$(find "$TABLE/data" -type f -name '*.parquet' | wc -l)
echo "$(stamp) data files before the job: $BASE"
spark-submit /home/jovyan/work/jobs/build_curated.py --dataset drill --steps events > "$OUT/drill_05A-1_killed_job_stdout.txt" 2>&1 &
echo "$(stamp) job started"
while true; do
  NOW=$(find "$TABLE/data" -type f -name '*.parquet' | wc -l)
  if [ "$NOW" -gt "$BASE" ]; then echo "$(stamp) first new data file seen ($NOW files, $BASE before): killing the job now"; break; fi
  if ! pgrep -f "build_curated.py --dataset drill" > /dev/null; then echo "$(stamp) the job ended before any new file appeared"; break; fi
  sleep 0.1
done
pkill -9 -f "build_curated.py --dataset drill"
echo "$(stamp) kill signal sent (SIGKILL)"
sleep 8
kill "$POLL" 2>/dev/null
echo "$(stamp) data files now: $(find "$TABLE/data" -type f -name '*.parquet' | wc -l)"
echo "last lines of the killed job's output:"; tail -3 "$OUT/drill_05A-1_killed_job_stdout.txt" | cut -c1-200
