"""Incremental reconciliation as the files land.

Each source drops one file per day into a landing area: the ledger and the warehouse per New
York business date, the processor per UTC settlement date. One Spark Structured Streaming query
per source picks up new files (file source, checkpointed, so every file is read exactly once)
and appends them to a state table. After each day's drop the engine reconciles everything
received so far *as of* that day, so a break is visible the day its evidence arrives instead of
at month end, and a sale that hasn't settled yet is pending (timing), not missing.

This is daily micro-batching with `trigger(availableNow=True)`, the shape of a scheduled job
that a file-arrival trigger would start; it is not a sub-second stream.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import engine

DROP_COLUMN = {"ledger": "business_date", "processor": "settled_at", "warehouse": "business_date"}


def split_into_daily_drops(period_dir: Path, out: Path) -> list[date]:
    """Cut a period's three extracts into the daily files each system would deliver."""
    days: set[date] = set()
    for source, col in DROP_COLUMN.items():
        t = pq.read_table(period_dir / f"{source}.parquet")
        dates = pc.cast(t[col], "date32") if col == "settled_at" else t[col]
        for d in pc.unique(dates).to_pylist():
            day_dir = out / str(d) / source
            day_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(t.filter(pc.equal(dates, d)), day_dir / "part-0.parquet")
            days.add(d)
    return sorted(days)


@dataclass
class DayResult:
    as_of: date
    open_breaks: int
    pending: int
    new_breaks: dict[str, int] = field(default_factory=dict)


def run(spark: SparkSession, drops: Path, work: Path, period: engine.Period) -> list[DayResult]:
    """Replay the daily drops in order, reconciling after each one. Returns one result per day
    and writes `work/first_seen` (key -> root cause, day first flagged)."""
    landing, state, ckpt = work / "landing", work / "state", work / "checkpoints"
    schemas = {}
    first_day = sorted(p.name for p in drops.iterdir())[0]
    for source in DROP_COLUMN:
        sample = next((drops / first_day).glob(f"{source}/*.parquet"), None) or next(
            drops.glob(f"*/{source}/*.parquet")
        )
        schemas[source] = spark.read.parquet(str(sample)).schema
        (landing / source).mkdir(parents=True, exist_ok=True)

    seen: dict[str, tuple[str, date]] = {}
    results = []
    for day_dir in sorted(drops.iterdir()):
        as_of = date.fromisoformat(day_dir.name)
        for source in DROP_COLUMN:
            src = day_dir / source / "part-0.parquet"
            if src.exists():
                shutil.copy(src, landing / source / f"{as_of}.parquet")
            (
                spark.readStream.schema(schemas[source])
                .parquet(str(landing / source))
                .writeStream.format("parquet")
                .option("path", str(state / source))
                .option("checkpointLocation", str(ckpt / source))
                .trigger(availableNow=True)
                .start()
                .awaitTermination()
            )
        ledger, processor, warehouse = (
            spark.read.schema(schemas[s]).parquet(str(state / s)) for s in DROP_COLUMN
        )
        as_of_period = engine.Period(period.start, min(as_of, period.end), period.tz)
        res = engine.reconcile(ledger, processor, warehouse, as_of_period)
        flagged = (
            res.filter("status != 'matched'")
            .select(F.concat_ws("|", "txn_ref", "kind").alias("key"), "status", "root_cause")
            .collect()
        )
        new: dict[str, int] = {}
        for r in flagged:
            if r.status == "break" and r.key not in seen:
                seen[r.key] = (r.root_cause, as_of)
                new[r.root_cause] = new.get(r.root_cause, 0) + 1
        results.append(
            DayResult(
                as_of,
                open_breaks=sum(1 for r in flagged if r.status == "break"),
                pending=sum(1 for r in flagged if r.status == "timing"),
                new_breaks=new,
            )
        )
    spark.createDataFrame(
        [(k, c, d) for k, (c, d) in seen.items()], "key string, root_cause string, first_seen date"
    ).write.mode("overwrite").parquet(str(work / "first_seen"))
    return results


def as_of_days(period: engine.Period) -> list[date]:
    d, out = period.start, []
    while d <= period.end:
        out.append(d)
        d += timedelta(days=1)
    return out
