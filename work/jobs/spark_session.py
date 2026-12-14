"""One place that builds the Spark session, so every job starts the same way.

spark-defaults.conf (mounted by compose) already provides the Iceberg runtime,
the ``lake`` catalog, driver memory and event logging. This builder adds only
what must be explicit in code:

* the session time zone, pinned so results never depend on the container's OS
  setting (the reasoning belongs in an ADR, written once it is measured);
* ``extra_conf``, where a tuning experiment passes its settings. Keeping them
  as visible arguments, not edits to a shared file, is what makes a
  before/after row reproducible.

Do not raise memory or CPU here: the container limits are the measurement.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

_SESSION_TIME_ZONE = "UTC"


def build_session(app_name: str, extra_conf: dict[str, str] | None = None) -> SparkSession:
    builder = (SparkSession.builder
               .appName(app_name)
               .config("spark.sql.session.timeZone", _SESSION_TIME_ZONE))
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
