"""Summarise where a finished Spark application spent its time, from the history server.

    python work/profiling/stage_report.py <application id> [--top 12]

Reads the history server's REST API (profile "history" of docker-compose.yml, default
http://localhost:18080, override with KK_HISTORY_URL) and writes
work/profiling/results/stages_<application id>.md: the slowest stages with task counts,
bytes read and written, shuffle, spill to disk, and task-time skew (slowest task divided
by the median task of the same stage). Uses only the standard library; runs on the host.
"""

from __future__ import annotations

import argparse
import json
import os
import urllib.request
from pathlib import Path

BASE = os.environ.get("KK_HISTORY_URL", "http://localhost:18080")


def get(path: str):
    with urllib.request.urlopen(f"{BASE}/api/v1{path}", timeout=120) as r:
        return json.load(r)


def mb(n) -> str:
    return f"{(n or 0) / 1048576:,.0f}"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("app_id")
    ap.add_argument("--top", type=int, default=12)
    args = ap.parse_args()
    app = get(f"/applications/{args.app_id}")
    stages = [s for s in get(f"/applications/{args.app_id}/stages?status=complete") if s["numCompleteTasks"]]

    def seconds(s):  # wall time of the stage
        from datetime import datetime

        f = "%Y-%m-%dT%H:%M:%S.%fGMT"
        a, b = s.get("firstTaskLaunchedTime"), s.get("completionTime")
        return (datetime.strptime(b, f) - datetime.strptime(a, f)).total_seconds() if a and b else 0.0

    for s in stages:
        s["_wall"] = seconds(s)
    top = sorted(stages, key=lambda s: s["_wall"], reverse=True)[: args.top]
    rows = []
    for s in top:
        d = get(
            f"/applications/{args.app_id}/stages/{s['stageId']}/{s['attemptId']}?withSummaries=true&quantiles=0.5,1.0"
        )
        q = d.get("taskMetricsDistributions", {}).get("executorRunTime", [0, 0])
        skew = (q[1] / q[0]) if q and q[0] else 0
        rows.append(
            (
                s["stageId"],
                s["name"].split("\n")[0][:60],
                s["numTasks"],
                s["_wall"],
                s["inputBytes"],
                s["outputBytes"],
                s["shuffleReadBytes"],
                s["shuffleWriteBytes"],
                s["diskBytesSpilled"],
                skew,
                (q[0] or 0) / 1000,
                (q[1] or 0) / 1000,
            )
        )
    total_shuffle = sum(s["shuffleWriteBytes"] for s in stages)
    total_spill = sum(s["diskBytesSpilled"] for s in stages)
    lines = [
        f"# Stages of {args.app_id} ({app['name']})",
        "",
        f"{len(stages)} completed stages; shuffle written {mb(total_shuffle)} MB in total; "
        f"spilled to disk {mb(total_spill)} MB in total.",
        "",
        "| Stage | Name | Tasks | Wall s | Input MB | Output MB | Shuffle read MB | Shuffle write MB | Spill MB | Median task s | Slowest task s | Skew (max/median task) |",
        "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in rows:
        lines.append(
            f"| {r[0]} | {r[1]} | {r[2]:,} | {r[3]:,.0f} | {mb(r[4])} | {mb(r[5])} | "
            f"{mb(r[6])} | {mb(r[7])} | {mb(r[8])} | {r[10]:.2f} | {r[11]:.1f} | {r[9]:.1f} |"
        )
    out = Path(__file__).resolve().parent / "results" / f"stages_{args.app_id}.md"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))
    print(f"\nwritten to {out}")


if __name__ == "__main__":
    main()
