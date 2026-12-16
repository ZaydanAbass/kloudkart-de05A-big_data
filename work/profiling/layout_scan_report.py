"""Bytes and rows scanned per query and layout, from the history server.

    python work/profiling/layout_scan_report.py <application id>

Reads the history server's REST API (profile "history", default http://localhost:18080,
override with KK_HISTORY_URL) for an application run by category_layout_experiment.py,
whose jobs are described "<layout>|<query>|rep<n>". For each (query, layout) it sums,
over the stages of that query's jobs, the input bytes and input records the scan read
and the tasks that did it, and reports the median across repetitions. Writes
work/profiling/results/layout_scan_<application id>.md. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics as st
import urllib.request
from collections import defaultdict
from pathlib import Path

BASE = os.environ.get("KK_HISTORY_URL", "http://localhost:18080")
OUT = Path(__file__).resolve().parent / "results"


def get(path: str):
    with urllib.request.urlopen(f"{BASE}/api/v1{path}", timeout=120) as r:
        return json.load(r)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("app_id")
    args = ap.parse_args()
    jobs = get(f"/applications/{args.app_id}/jobs")
    stages = {s["stageId"]: s for s in get(f"/applications/{args.app_id}/stages?status=complete")}
    per = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))  # (q, layout) -> rep -> [bytes, records, tasks]
    for j in jobs:
        d = j.get("description") or ""
        parts = d.split("|")
        if len(parts) != 3 or not parts[2].startswith("rep"):
            continue
        layout, q, rep = parts
        for sid in j.get("stageIds", []):
            s = stages.get(sid)
            if not s or not s.get("inputBytes"):
                continue
            acc = per[(q, layout)][rep]
            acc[0] += s["inputBytes"]
            acc[1] += s["inputRecords"]
            acc[2] += s["numCompleteTasks"]
    lines = [
        f"# Scan figures per query and layout ({args.app_id})",
        "",
        "Input bytes and rows are what the scan stages read (the history server's stage input), summed over "
        "the stages of each query run; the figure is the median across repetitions, with the range in brackets. "
        "Tasks = tasks of the scan stages.",
        "",
        "| Query | Layout | Reps | MB read (median) | MB range | Rows read (median) | Scan tasks (median) |",
        "|---|---|---:|---:|---|---:|---:|",
    ]
    for q, layout in sorted(per):
        reps = list(per[(q, layout)].values())
        b = [r[0] / 1048576 for r in reps]
        lines.append(
            f"| {q} | {layout} | {len(reps)} | {st.median(b):.1f} | {min(b):.1f} to {max(b):.1f} | "
            f"{int(st.median(r[1] for r in reps)):,} | {int(st.median(r[2] for r in reps)):,} |"
        )
    text = "\n".join(lines) + "\n"
    (OUT / f"layout_scan_{args.app_id}.md").write_text(text, encoding="utf-8", newline="\n")
    print(text)


if __name__ == "__main__":
    main()
