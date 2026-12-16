"""Check raw files against the schemas we expect, and stop loudly if they drift.

Reading a Parquet footer is metadata only: no rows are read and Spark does no
inference. Every file must match one of the known signatures exactly. A file
that matches none (a renamed, retyped, added or removed column) raises
``SchemaDriftError`` naming the file and the column differences, instead of
being absorbed and silently producing wrong numbers.
"""

from __future__ import annotations

import pyarrow.parquet as pq


class SchemaDriftError(RuntimeError):
    pass


def footer_signature(path: str) -> tuple:
    return tuple((f.name, str(f.type)) for f in pq.read_schema(path))


def _diff(found: tuple, expected: tuple) -> str:
    f, e = dict(found), dict(expected)
    parts = [f"missing column {c!r}" for c in e if c not in f]
    parts += [f"unexpected column {c!r} ({t})" for c, t in f.items() if c not in e]
    parts += [f"column {c!r} is {f[c]}, expected {e[c]}" for c in e if c in f and f[c] != e[c]]
    return "; ".join(parts) or "same columns in a different order"


def classify(paths: list[str], known: dict[str, tuple]) -> dict[str, list[str]]:
    """Group files by which known signature they match.

    ``known`` maps a name to an expected signature. Raises SchemaDriftError on
    the first file that matches none of them.
    """
    groups: dict[str, list[str]] = {name: [] for name in known}
    by_sig = {sig: name for name, sig in known.items()}
    for p in paths:
        sig = footer_signature(p)
        name = by_sig.get(sig)
        if name is None:
            closest = min(known.values(), key=lambda k: len(set(k) ^ set(sig)))
            raise SchemaDriftError(
                f"{p} does not match any known schema ({', '.join(known)}). "
                f"Against the closest: {_diff(sig, closest)}. "
                "Nothing was processed. Check with the data owner before changing "
                "the expected schema in schemas.py."
            )
        groups[name].append(p)
    return groups
