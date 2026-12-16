#!/usr/bin/env bash
# Test of the check-before-publish gate against the case that got past every other check in the 05A-2 rehearsal:
# a re-sent export with the same column names and types and prices 100 times larger (money in pesewas).
#
#   docker compose exec -T -e KK_DATA_ROOT=/tmp/kk_drill spark bash /home/jovyan/work/drills/test_gate_pesewas.sh
#
# Works on the scratch copy of the raw files (/tmp/kk_drill/drill) and the scratch dataset 'drill' only.
# Stages: numbers before; drop the bad export; run (must be REFUSED, table unchanged, result left on branch audit);
# look at the staged result; remove the bad export; run again (must publish); numbers after.
set -u
JOBS=/home/jovyan/work/jobs
DRILLS=/home/jovyan/work/drills
OUT=/home/jovyan/work/profiling/results
TAG=gate_test_pesewas
RAW=/tmp/kk_drill/drill
MONTHS=2026-07,2026-08,2026-09
quiet() { grep -v -E "WARN|INFO|incubator|log4j|Setting default"; }
stamp() { date -u +%H:%M:%S; }

echo "$(stamp) 1. numbers before" | tee "$OUT/${TAG}_log.txt"
spark-submit $DRILLS/month_numbers.py --dataset drill --months $MONTHS 2>&1 | quiet > "$OUT/${TAG}_1_numbers_before.txt"

echo "$(stamp) 2. drop the pesewas export into the scratch raw copy" | tee -a "$OUT/${TAG}_log.txt"
python3 $DRILLS/make_changed_export.py --raw $RAW --variant pesewas --source-export-date 2026-09-02 > "$OUT/${TAG}_2_bad_export.txt" 2>&1

echo "$(stamp) 3. run order_lines (full) with the gate: must be refused" | tee -a "$OUT/${TAG}_log.txt"
spark-submit $JOBS/build_curated.py --dataset drill --steps order_lines > "$OUT/${TAG}_3_refused_run_stdout.txt" 2>&1
echo "exit code of the refused run: $?" | tee -a "$OUT/${TAG}_log.txt" "$OUT/${TAG}_3_refused_run_exit.txt"

echo "$(stamp) 4. numbers after the refused run, and the staged result on the branch" | tee -a "$OUT/${TAG}_log.txt"
spark-submit $DRILLS/month_numbers.py --dataset drill --months $MONTHS 2>&1 | quiet > "$OUT/${TAG}_4_numbers_after_refusal.txt"
spark-submit $DRILLS/month_numbers.py --dataset drill --months $MONTHS --branch audit 2>&1 | quiet > "$OUT/${TAG}_4_numbers_on_staged_branch.txt"
spark-submit $JOBS/status.py --dataset drill --runs 1 --snapshots 3 2>&1 | quiet > "$OUT/${TAG}_4_status_after_refusal.txt"

echo "$(stamp) 5. remove the bad export (the data owner's fix) and run again: must publish" | tee -a "$OUT/${TAG}_log.txt"
rm -rf "$RAW/orders/export_date=2026-11-02"
spark-submit $JOBS/build_curated.py --dataset drill --steps order_lines > "$OUT/${TAG}_5_recovery_run_stdout.txt" 2>&1
echo "exit code of the recovery run: $?" | tee -a "$OUT/${TAG}_log.txt" "$OUT/${TAG}_5_recovery_run_exit.txt"

echo "$(stamp) 6. numbers and status after the recovery run" | tee -a "$OUT/${TAG}_log.txt"
spark-submit $DRILLS/month_numbers.py --dataset drill --months $MONTHS 2>&1 | quiet > "$OUT/${TAG}_6_numbers_after_recovery.txt"
spark-submit $JOBS/status.py --dataset drill --runs 1 --snapshots 3 2>&1 | quiet > "$OUT/${TAG}_6_status_after_recovery.txt"
echo "$(stamp) done" | tee -a "$OUT/${TAG}_log.txt"
