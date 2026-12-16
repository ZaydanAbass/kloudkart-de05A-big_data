"""Drop a changed order export beside the history, in a COPY of the raw files (drill 05A-2 rehearsal).

    python make_changed_export.py --raw /tmp/kk_drill/drill --variant rename|retype|extra|pesewas|clean

Reads the newest existing export in <raw>/orders and writes <raw>/orders/export_date=<new>/part-00000.parquet
with one change, so the pipeline's response can be watched. Never point --raw at the real raw volume:
it is mounted read-only, and the runbook forbids touching it.

  rename   a column is renamed (discount_ghs -> discount_amount_ghs)
  retype   a column changes type (quantity int32 -> string)
  extra    a new column appears (discount_code)
  pesewas  same column names and types, but unit_price_ghs is 100 times larger (money in pesewas):
           the schema is unchanged, so only a value-level check can notice
  clean    an unchanged copy (the control: a new export with the expected layout)
"""

from __future__ import annotations

import argparse
import glob
import os

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True)
    ap.add_argument("--variant", required=True, choices=["rename", "retype", "extra", "pesewas", "clean"])
    ap.add_argument("--new-export-date", default="2026-11-02")
    ap.add_argument("--source-export-date", default=None, help="default: the newest export")
    args = ap.parse_args()
    if not args.raw.startswith("/tmp/"):
        raise SystemExit("refusing to write outside /tmp: this script is for a scratch copy only")
    new_dir = f"{args.raw}/orders/export_date={args.new_export_date}"
    folders = [
        f for f in sorted(glob.glob(f"{args.raw}/orders/export_date=*")) if f != new_dir
    ]  # never build on a file this script wrote
    src = f"{args.raw}/orders/export_date={args.source_export_date}" if args.source_export_date else folders[-1]
    # ParquetFile, not read_table: read_table would add the folder name as an extra partition column
    table = pq.ParquetFile(sorted(glob.glob(f"{src}/*.parquet"))[0]).read()
    if args.variant == "rename":
        table = table.rename_columns(["discount_amount_ghs" if n == "discount_ghs" else n for n in table.column_names])
    elif args.variant == "retype":
        i = table.column_names.index("quantity")
        table = table.set_column(i, "quantity", pc.cast(table["quantity"], pa.string()))
    elif args.variant == "extra":
        table = table.append_column("discount_code", pa.array(["X"] * table.num_rows, pa.string()))
    elif args.variant == "pesewas":
        i = table.column_names.index("unit_price_ghs")
        scaled = pc.multiply(table["unit_price_ghs"], pa.scalar(100, pa.decimal128(12, 2)))
        table = table.set_column(i, "unit_price_ghs", pc.cast(scaled, table.schema.field("unit_price_ghs").type))
        # the re-sent export is stamped as exported on the new date, which is what makes it the "latest"
        j = table.column_names.index("exported_at")
        stamp = pa.scalar(
            __import__("datetime").datetime.fromisoformat(f"{args.new_export_date}T06:00:00"), pa.timestamp("us")
        )
        table = table.set_column(j, "exported_at", pa.array([stamp.as_py()] * table.num_rows, pa.timestamp("us")))
    out_dir = f"{args.raw}/orders/export_date={args.new_export_date}"
    os.makedirs(out_dir, exist_ok=True)
    for old in glob.glob(f"{out_dir}/*"):
        os.remove(old)
    pq.write_table(table, f"{out_dir}/part-00000.parquet")
    print(f"wrote {out_dir}/part-00000.parquet from {src}: {table.num_rows} rows, variant={args.variant}")
    print(pq.read_schema(f"{out_dir}/part-00000.parquet"))


if __name__ == "__main__":
    main()
