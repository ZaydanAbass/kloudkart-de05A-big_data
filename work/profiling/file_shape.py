"""Row counts, row groups and sizes of the raw clickstream files (read-only, file footers only).

    docker compose exec spark python /home/jovyan/work/profiling/file_shape.py history

Backs the 'uneven raw files' finding and the uneven-work ADR.
"""

import glob
import os
import statistics as st
import sys

import pyarrow.parquet as pq

root = f"/home/jovyan/data/{sys.argv[1] if len(sys.argv) > 1 else 'history'}/clickstream"
groups = {"legacy": f"{root}/year=*/month=*/*.parquet", "platform": f"{root}/ingest_date=*/*.parquet"}
print(f"Shape of the clickstream files under {root}")
for name, pattern in groups.items():
    files = sorted(glob.glob(pattern))
    rows, rgs, mb = [], [], []
    for f in files:
        meta = pq.ParquetFile(f).metadata
        rows.append(meta.num_rows)
        rgs.append(meta.num_row_groups)
        mb.append(os.path.getsize(f) / 1e6)
    print(f"{name}: files={len(files)} total_rows={sum(rows):,}")
    print(f"  rows per file   min={min(rows):,} median={int(st.median(rows)):,} max={max(rows):,}")
    print(f"  row groups/file min={min(rgs)} median={int(st.median(rgs))} max={max(rgs)}")
    print(f"  MB per file     min={min(mb):.2f} median={st.median(mb):.2f} max={max(mb):.2f}")
