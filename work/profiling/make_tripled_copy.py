"""Make a tripled copy of a raw dataset, for the volume test in experiments_triple_volume.md.

    python make_tripled_copy.py --source history --target scale-3x-copy [--copies 3]

The source folder is only read. In the target:
  * copy 0 is every source file, byte for byte;
  * copies 1 and 2 are the same Parquet files (same name plus "-x1", "-x2", same folder, same schema,
    same compression) with two id columns rewritten so no row duplicates a row of another copy:
      order_id  "KK-n"  ->  "KK-(n + 10,000,000 * k)"   (orders, and the purchase events pointing at them)
      event_id  "evn" or "En" (platform or legacy system)  ->  same prefix + (n + 200,000,000 * k)
    The rewrite depends only on the old id, so a duplicate inside the source stays a duplicate inside each copy;
  * reference/ and corrections/ are copied once (the corrections therefore apply to copy 0 only).
Dates, customers, products and sessions are not changed.

It refuses to write into a target that already exists. Plain pyarrow, no Spark, so it can run beside nothing else.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

DATA_ROOT = Path(os.environ.get("KK_DATA_ROOT", "/home/jovyan/data"))
ORDER_STEP = 10_000_000  # source order ids stay below 4,000,000
EVENT_STEP = 200_000_000  # source event ids stay below 108,000,000
ID_COLUMNS = {"order_id": (("KK-",), ORDER_STEP), "event_id": (("ev", "E"), EVENT_STEP)}


def remap(col: pa.ChunkedArray, prefixes: tuple[str, ...], step: int, k: int) -> pa.Array:
    """prefix + (number + step * k), keeping each value's own prefix; nulls stay null.

    Raises if a non-null value is not one of the prefixes followed by digits, or if a number is not below ``step``
    (the copies would then overlap)."""
    out_parts = []
    matched = pc.is_null(col)
    result = pa.nulls(len(col), pa.string())
    for prefix in prefixes:
        is_p = pc.fill_null(pc.match_substring_regex(col, f"^{prefix}[0-9]+$"), False)
        matched = pc.or_(matched, is_p)
        number = pc.cast(
            pc.utf8_slice_codeunits(pc.if_else(is_p, col, pa.scalar(prefix + "0")), len(prefix)), pa.int64()
        )
        biggest = pc.max(number).as_py() if len(col) else 0
        if biggest is not None and biggest >= step:
            raise ValueError(f"id number {biggest} is not below {step}; the copies would overlap")
        shifted = pc.binary_join_element_wise(pa.scalar(prefix), pc.cast(pc.add(number, step * k), pa.string()), "")
        out_parts.append((is_p, shifted))
    bad = len(col) - pc.sum(pc.cast(matched, pa.int64())).as_py() if len(col) else 0
    if bad:
        raise ValueError(f"{bad} value(s) are not one of {prefixes} + digits; copy stopped")
    for is_p, shifted in out_parts:
        result = pc.if_else(is_p, shifted, result)
    return result


def write_copy(src: Path, dst: Path, k: int) -> int:
    pf = pq.ParquetFile(src)  # the file's own content, no folder-name columns
    table = pf.read()
    for name, (prefix, step) in ID_COLUMNS.items():
        if name in table.schema.names:
            i = table.schema.get_field_index(name)
            table = table.set_column(i, table.schema.field(i), remap(table.column(i), prefix, step, k))
    codec = pf.metadata.row_group(0).column(0).compression.lower() if pf.metadata.num_row_groups else "snappy"
    rows_per_group = max(pf.metadata.row_group(g).num_rows for g in range(pf.metadata.num_row_groups))
    pq.write_table(table, dst, compression="none" if codec == "uncompressed" else codec, row_group_size=rows_per_group)
    return table.num_rows


def one_file(task: tuple[Path, Path, Path, int]) -> tuple[int, int]:
    """Copy 0 of one file plus its rewritten copies; returns (files written, rows in the rewritten copies)."""
    src_root, dst_root, rel, copies = task
    src = src_root / rel
    (dst_root / rel).parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst_root / rel)  # copy 0, byte for byte
    rows = 0
    for k in range(1, copies):
        rows += write_copy(src, dst_root / rel.with_name(f"{rel.stem}-x{k}{rel.suffix}"), k)
    return copies, rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="history")
    ap.add_argument("--target", default="scale-3x-copy")
    ap.add_argument("--copies", type=int, default=3)
    ap.add_argument("--workers", type=int, default=4, help="processes (the container has 4 CPUs)")
    args = ap.parse_args()
    src_root, dst_root = DATA_ROOT / args.source, DATA_ROOT / args.target
    if not src_root.is_dir():
        sys.exit(f"source {src_root} not found")
    if dst_root.exists():
        sys.exit(f"{dst_root} already exists; remove it yourself if it is a failed earlier copy of this script")
    t0 = time.time()
    shutil.copytree(src_root / "reference", dst_root / "reference")
    shutil.copytree(src_root / "corrections", dst_root / "corrections")
    files = rows = 0
    for part in ("clickstream", "orders"):
        tasks = [
            (src_root, dst_root, p.relative_to(src_root), args.copies)
            for p in sorted((src_root / part).rglob("*.parquet"))
        ]
        with ProcessPoolExecutor(max_workers=args.workers) as pool:
            for n_files, n_rows in pool.map(one_file, tasks, chunksize=50):
                files += n_files
                rows += n_rows
        print(f"{part} done, {time.time() - t0:,.0f}s", flush=True)
    print(f"done in {time.time() - t0:,.0f}s: {files} files written, {rows:,} rows in the rewritten copies")
    return 0


if __name__ == "__main__":
    sys.exit(main())
