#!/usr/bin/env bash
# Test of the check-before-publish gate against the case that got past every other check in the 05A-2 rehearsal:
# a re-sent export with the same column names and types and prices 100 times larger (money in pesewas).
#
#   docker compose exec -T -e KK_DATA_ROOT=/tmp/kk_drill spark bash /home/jovyan/work/drills/test_gate_pesewas.sh
#
# Works on the SCRATCH copy of the raw files ($KK_DATA_ROOT/drill) and the scratch dataset 'drill' only; it refuses
# to run against the real data root. Stages: numbers before; drop the bad export; run (must be REFUSED, table
# unchanged, result left on branch audit); look at the staged result; remove the bad export; run again (must
# publish); numbers after. The drill FAILS (exit 1) if the refused run exits 0, if the table changed after the
# refusal, if the recovery run does not exit 0, or if the table differs from the start after the recovery.
#
# Optional settings (environment): MONTHS (months to compare), SOURCE_EXPORT_DATE (the export the bad copy is made
# from), BAD_EXPORT_DATE (the folder date given to the bad copy), OUT (where the evidence files are written).
set -euo pipefail

readonly HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly WORK="$(dirname "$HERE")"
readonly JOBS="$WORK/jobs"
readonly DRILLS="$HERE"
readonly OUT="${OUT:-$WORK/profiling/results}"
readonly TAG=gate_test_pesewas
readonly SCRATCH="${KK_DATA_ROOT:?set KK_DATA_ROOT to the scratch folder, for example /tmp/kk_drill}"
readonly RAW="$SCRATCH/drill" # the scratch copy of the raw files, never the real data root
readonly MONTHS="${MONTHS:-2026-07,2026-08,2026-09}"
readonly SOURCE_EXPORT_DATE="${SOURCE_EXPORT_DATE:-2026-09-02}"
readonly BAD_EXPORT_DATE="${BAD_EXPORT_DATE:-2026-11-02}"
readonly LOG="$OUT/${TAG}_log.txt"

case "$SCRATCH" in
  /home/jovyan/data | /home/jovyan/data/*) echo "refusing to run on the real data root $SCRATCH" >&2; exit 2 ;;
esac

stamp() { date -u +%H:%M:%S; }
say() { echo "$(stamp) $*" | tee -a "$LOG"; }
fail() { echo "DRILL FAILED: $*" | tee -a "$LOG" >&2; exit 1; }

# Drops only Spark's own start-up log lines (a timestamp and WARN or INFO, or the known banner lines);
# any other line, including an error that mentions those words, is kept.
quiet() {
  grep -v -E '^([0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]{8} (WARN|INFO) |WARNING: Using incubator|Using Spark.s default log4j|Setting default log level)' || true
}

# snapshot <file suffix> <note or ""> <script> [arguments]: run a read-only job, keep its output without log noise.
# A failed job fails the drill (pipefail), and a note, if given, becomes the first line of the file.
snapshot() {
  local file="$OUT/${TAG}_$1" note="$2"
  shift 2
  { [ -z "$note" ] || echo "# NOTE: $note"; spark-submit "$@" 2>&1 | quiet; } > "$file"
}

# order_lines_run <stdout file>: the build of the order lines; sets RC to its exit code without stopping the drill.
order_lines_run() {
  RC=0
  spark-submit "$JOBS/build_curated.py" --dataset drill --steps order_lines > "$1" 2>&1 || RC=$?
}

# the numbers files without the line that names the snapshot (a republish gives a new snapshot id)
without_snapshot() { grep -v -E 'snapshot' "$1" || true; }

: > "$LOG" # start a fresh log
say "1. numbers before"
snapshot 1_numbers_before.txt "" "$DRILLS/month_numbers.py" --dataset drill --months "$MONTHS"

say "2. drop the pesewas export into the scratch raw copy"
python3 "$DRILLS/make_changed_export.py" --raw "$RAW" --variant pesewas \
  --source-export-date "$SOURCE_EXPORT_DATE" --new-export-date "$BAD_EXPORT_DATE" > "$OUT/${TAG}_2_bad_export.txt" 2>&1

say "3. run order_lines (full) with the gate: must be refused"
order_lines_run "$OUT/${TAG}_3_refused_run_stdout.txt"
echo "exit code of the refused run: $RC" | tee -a "$LOG" "$OUT/${TAG}_3_refused_run_exit.txt"
[ "$RC" -ne 0 ] || fail "the gate did not refuse the bad export (exit code 0)"

say "4. numbers after the refused run, and the staged result on the branch"
snapshot 4_numbers_after_refusal.txt "" "$DRILLS/month_numbers.py" --dataset drill --months "$MONTHS"
snapshot 4_numbers_on_staged_branch.txt \
  "this is the staged, refused result on branch 'audit': the deliberately bad (pesewas) prices, not real revenue; the published table is in the file before this one." \
  "$DRILLS/month_numbers.py" --dataset drill --months "$MONTHS" --branch audit
snapshot 4_status_after_refusal.txt "" "$JOBS/status.py" --dataset drill --runs 1 --snapshots 3
diff <(without_snapshot "$OUT/${TAG}_1_numbers_before.txt") <(without_snapshot "$OUT/${TAG}_4_numbers_after_refusal.txt") > /dev/null \
  || fail "the published table changed after the refused run"

say "5. remove the bad export (the data owner's fix) and run again: must publish"
rm -rf "${RAW:?}/orders/export_date=$BAD_EXPORT_DATE"
order_lines_run "$OUT/${TAG}_5_recovery_run_stdout.txt"
echo "exit code of the recovery run: $RC" | tee -a "$LOG" "$OUT/${TAG}_5_recovery_run_exit.txt"
[ "$RC" -eq 0 ] || fail "the recovery run did not publish (exit code $RC)"

say "6. numbers and status after the recovery run"
snapshot 6_numbers_after_recovery.txt "" "$DRILLS/month_numbers.py" --dataset drill --months "$MONTHS"
snapshot 6_status_after_recovery.txt \
  "only the order lines were built in this scratch dataset, so a line such as 'promotion_performance: table does not exist yet' is expected, not a gap." \
  "$JOBS/status.py" --dataset drill --runs 1 --snapshots 3
diff <(without_snapshot "$OUT/${TAG}_1_numbers_before.txt") <(without_snapshot "$OUT/${TAG}_6_numbers_after_recovery.txt") > /dev/null \
  || fail "the table after the recovery differs from the table before the bad export"
say "done: refused, unchanged, recovered, identical to the start"
