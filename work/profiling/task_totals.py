"""Total tasks and stages of finished runs, from the history server, for every stored run summary.

    python work/profiling/task_totals.py [glob of run summaries]   (default: month and full-rebuild runs)

Reads work/profiling/results/run_*.summary.txt (label, wall seconds, Spark application id) and asks the
history server (http://localhost:18080, or KK_HISTORY_URL) for the stages of each application. Writes
work/profiling/results/task_totals_<date>.txt. Standard library only; runs on the host.
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

BASE = os.environ.get("KK_HISTORY_URL", "http://localhost:18080")
RESULTS = Path(__file__).resolve().parent / "results"


def get(path: str):
    with urllib.request.urlopen(f"{BASE}/api/v1{path}", timeout=120) as r:
        return json.load(r)


def main() -> int:
    pattern = sys.argv[1] if len(sys.argv) > 1 else "run_*month*.summary.txt"
    rows = []
    for f in (
        sorted(RESULTS.glob(pattern))
        + sorted(RESULTS.glob("run_*full-rebuild*.summary.txt"))
        + sorted(RESULTS.glob("run_scale-*build*.summary.txt"))
    ):
        text = f.read_text(encoding="utf-8", errors="ignore")
        app = re.search(r"spark_application=(\S+)", text)
        wall = re.search(r"wall_seconds=(\d+)", text)
        exit_code = re.search(r"exit_code=(\d+)", text)
        if not (app and wall):
            continue
        try:
            stages = get(f"/applications/{app.group(1)}/stages")
        except Exception as exc:  # application missing from the history server
            rows.append(
                (f.name, app.group(1), wall.group(1), "n/a", "n/a", "n/a", f"no stage data: {type(exc).__name__}")
            )
            continue
        done = [s for s in stages if s.get("status") == "COMPLETE"]
        tasks = sum(s.get("numCompleteTasks", 0) for s in done)
        spill = sum(s.get("diskBytesSpilled", 0) for s in done) / 1048576
        rows.append(
            (
                f.name,
                app.group(1),
                wall.group(1),
                str(len(done)),
                str(tasks),
                f"{spill:,.0f}",
                f"exit {exit_code.group(1) if exit_code else '?'}",
            )
        )
    out = RESULTS / f"task_totals_{datetime.now(UTC):%Y%m%d}.txt"
    lines = ["run summary | application | wall s | completed stages | completed tasks | disk spill MB | note"]
    lines += [" | ".join(r) for r in rows]
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
