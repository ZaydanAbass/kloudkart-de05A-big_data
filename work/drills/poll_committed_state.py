"""Show what a reader of an Iceberg table can see, twice a second, without Spark.

    python poll_committed_state.py <table folder> [--seconds N]

A reader of a file-system-catalog table starts from the newest ``v<N>.metadata.json``
in the table's ``metadata`` folder. It names the table's current snapshot and that
snapshot's row total. Data files that no snapshot lists cannot be seen by any reader.
This script prints that view whenever it changes (and a heartbeat count), so a job
killed mid-write can be shown to have changed nothing a reader sees.
"""

from __future__ import annotations

import argparse
import json
import re
import time
from datetime import UTC, datetime
from pathlib import Path


def committed_view(table: Path) -> tuple:
    files = [
        (int(m.group(1)), p)
        for p in (table / "metadata").glob("*.metadata.json")
        if (m := re.match(r"v?(\d+)", p.name))
    ]
    version, path = max(files)
    meta = json.loads(path.read_text(encoding="utf-8"))
    cur = meta.get("current-snapshot-id")
    snaps = {s["snapshot-id"]: s for s in meta.get("snapshots", [])}
    total = snaps[cur]["summary"].get("total-records") if cur in snaps else None
    return version, cur, len(snaps), total


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("table")
    ap.add_argument("--seconds", type=int, default=3600)
    args = ap.parse_args()
    table, last, polls = Path(args.table), None, 0
    end = time.time() + args.seconds
    while time.time() < end:
        view = committed_view(table)
        polls += 1
        if view != last:
            now = datetime.now(UTC).strftime("%H:%M:%S.%f")[:-3]
            print(
                f"{now} metadata v{view[0]} current_snapshot={view[1]} snapshots={view[2]} total_records={view[3]}",
                flush=True,
            )
            last = view
        time.sleep(0.5)
    print(f"stopped after {polls} polls; the view changed only at the lines above", flush=True)


if __name__ == "__main__":
    main()
