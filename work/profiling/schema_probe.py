"""Read the footer schema of every raw Parquet file (metadata only, no data
is read and Spark is not involved) and group files by identical schema.

    python work/profiling/schema_probe.py <dataset-dir> [--out report.txt]

Purpose: the explicit schemas used by the pipeline must come from what is
really in the files, and any folder whose files disagree with its neighbours
must be found before a read is written. Raw files are only read, never changed.
"""

import argparse
import collections
import pathlib

import pyarrow.parquet as pq


def signature(path):
    schema = pq.read_schema(path)
    return tuple((f.name, str(f.type)) for f in schema)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dataset_dir")
    ap.add_argument("--out")
    args = ap.parse_args()
    root = pathlib.Path(args.dataset_dir)

    lines = []
    for source in ("clickstream", "orders"):
        groups = collections.defaultdict(list)  # signature -> [relative paths]
        for p in sorted((root / source).rglob("*.parquet")):
            groups[signature(p)].append(p.relative_to(root / source))
        lines.append(f"=== {source}: {sum(map(len, groups.values())):,} files, {len(groups)} distinct schema(s)")
        for i, (sig, files) in enumerate(sorted(groups.items(), key=lambda kv: str(kv[1][0])), 1):
            folders = sorted(
                {
                    f.parts[0]
                    + "/"
                    + (f.parts[1] if f.parts[0] == "year=2024" or f.parts[0].startswith("year=") else "")
                    for f in files
                }
            )
            lines.append(
                f"-- schema {i}: {len(files):,} files; "
                f"folders {folders[0].rstrip('/')} .. {folders[-1].rstrip('/')} "
                f"({len({f.parts[0] + str(f.parts[1:-1]) for f in files}):,} folders)"
            )
            lines.extend(f"     {name}: {typ}" for name, typ in sig)
    prod = pq.read_schema(root / "reference" / "products.parquet")
    lines.append("=== reference/products.parquet")
    lines.extend(f"     {f.name}: {f.type}" for f in prod)
    text = "\n".join(lines)
    print(text)
    if args.out:
        pathlib.Path(args.out).write_text(text + "\n")


if __name__ == "__main__":
    main()
