"""Three-way reconciliation in PySpark: general ledger vs payment processor vs warehouse.

The unit of reconciliation is a *key*: (txn_ref, kind) with kind in sale / refund / chargeback.
Each source is aggregated to one row per key, the three are full-outer-joined, and every key
that doesn't tie out is classified by root cause with the evidence that decided it. The point
is the classification: a list of 2,000 mismatches is a week of triage, a list of 200 fee
bookings, 150 duplicate postings and 4,000 timing differences is an afternoon.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

KINDS = ("sale", "refund", "chargeback")
FEE_TYPE = {"sale": "fee", "chargeback": "chargeback_fee"}

# root cause -> (needs action, what to do)
ROOT_CAUSES = {
    "timing": (False, "none: counterpart falls in the adjacent period"),
    "missing_in_ledger": (True, "book the settled transaction"),
    "missing_in_processor": (True, "check capture status with the processor; reverse if failed"),
    "missing_in_warehouse": (True, "re-run the warehouse load for the business date"),
    "ledger_duplicate": (True, "reverse the duplicate journal line"),
    "warehouse_duplicate": (True, "delete the replayed load batch"),
    "fee_booked_net": (True, "rebook gross and post the processor fee separately"),
    "fx_rate_date": (True, "rebook at the processor's rate for the capture date"),
    "unbooked_refund": (True, "book the refund"),
    "unbooked_chargeback": (True, "book the chargeback and its fee"),
    "amount_mismatch": (True, "investigate: amounts differ with no known pattern"),
    "unmatched_no_reference": (
        True,
        "pair by hand: same-amount candidates for a processor row with no reference",
    ),
    "warehouse_mismatch": (True, "re-run the warehouse load for the business date"),
}


@dataclass(frozen=True)
class Period:
    start: date  # first business date (inclusive)
    end: date  # last business date (inclusive)
    tz: str = "America/New_York"  # the ledger's business-date timezone
    fx_rounding_cents: int = 1  # conversion rounding allowed when recomputing an FX amount
    match_window_s: int = 900  # missing-reference pairing: upper bound on the learned lag window


def spark_session(app: str = "recon") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def _ledger(ledger: DataFrame) -> DataFrame:
    main = (
        ledger.filter(F.col("entry_type").isin(*KINDS))
        .groupBy("txn_ref", F.col("entry_type").alias("kind"))
        .agg(
            F.count("*").alias("l_lines"),
            F.sum("amount_usd_cents").alias("l_amount"),
            F.min("booked_at").alias("l_booked_at"),
            F.min("business_date").alias("l_business_date"),
        )
    )
    fee_kind = F.when(F.col("entry_type") == "fee", "sale").otherwise("chargeback")
    fees = (
        ledger.filter(F.col("entry_type").isin(*FEE_TYPE.values()))
        .groupBy("txn_ref", fee_kind.alias("kind"))
        .agg(F.sum("amount_usd_cents").alias("l_fee"))
    )
    return main.join(fees, ["txn_ref", "kind"], "left").fillna({"l_fee": 0})


def _processor(processor: DataFrame) -> DataFrame:
    return processor.groupBy(
        F.col("merchant_ref").alias("txn_ref"), F.col("type").alias("kind")
    ).agg(
        F.count("*").alias("p_lines"),
        F.sum("gross_usd_cents").alias("p_gross"),
        F.sum("fee_usd_cents").alias("p_fee"),
        F.sum("net_usd_cents").alias("p_net"),
        F.first("currency").alias("p_currency"),
        F.min("captured_at").alias("p_captured_at"),
        F.min("settled_at").alias("p_settled_at"),
        F.first("psp_txn_id").alias("psp_txn_id"),
        F.max("unreferenced").alias("p_unreferenced"),
        F.sum("orig_amount_minor").alias("p_orig"),
    )


def _warehouse(warehouse: DataFrame) -> DataFrame:
    return warehouse.groupBy("txn_ref", F.col("entry_type").alias("kind")).agg(
        F.count("*").alias("w_lines"),
        F.sum("amount_usd_cents").alias("w_amount"),
    )


def daily_rates(processor: DataFrame) -> DataFrame:
    """The processor's conversion rate per currency and UTC capture date, from its own report."""
    return (
        processor.filter(F.col("currency") != "USD")
        .groupBy("currency", F.to_date("captured_at").alias("rate_date"))
        .agg(F.first("fx_rate").alias("rate"))
    )


def _with_adjacent_day_amounts(keyed: DataFrame, processor: DataFrame) -> DataFrame:
    """Add what the original amount converts to at the previous and next day's rate."""
    rates = daily_rates(processor)
    day = F.to_date("p_captured_at")
    for name, offset in (("fx_prev_amount", -1), ("fx_next_amount", 1)):
        r = rates.select(
            F.col("currency").alias("_c"), F.col("rate_date").alias("_d"), F.col("rate").alias("_r")
        )
        keyed = (
            keyed.join(
                r,
                (F.col("p_currency") == F.col("_c")) & (F.date_add(day, offset) == F.col("_d")),
                "left",
            )
            .withColumn(name, F.bround(F.col("p_orig") * F.col("_r"), 0).cast("long"))
            .drop("_c", "_d", "_r")
        )
    return keyed


def booking_lag_window(ledger: DataFrame, processor: DataFrame, period: Period) -> int:
    """How long after capture the ledger books, learned from the ~98% of rows that do carry a
    reference (99.9th percentile, capped at `match_window_s`)."""
    lines = ledger.filter(F.col("entry_type").isin(*KINDS)).select(
        "txn_ref", F.col("entry_type").alias("type"), "booked_at"
    )
    lags = (
        processor.filter(F.col("merchant_ref").isNotNull())
        .join(lines, (F.col("merchant_ref") == F.col("txn_ref")) & (processor.type == lines.type))
        .select((F.col("booked_at").cast("long") - F.col("captured_at").cast("long")).alias("lag"))
        .filter("lag >= 0")
    )
    q = lags.approxQuantile("lag", [0.999], 0.0005)
    return min(period.match_window_s, int(q[0]) + 1) if q else period.match_window_s


def resolve_missing_refs(
    ledger: DataFrame, processor: DataFrame, period: Period
) -> tuple[DataFrame, DataFrame]:
    """Give processor rows without a merchant reference the ref of a ledger line with the same
    USD amount and kind, booked within the learned booking-lag window after capture.

    Only ledger lines that no referenced row already covers are candidates, and a pairing is
    made only when it is the *only* candidate on both sides. Nearest-in-time is not enough: at
    volume it pairs an orphan with the line of a sale that never settled, which hides a real
    break. Returns the processor rows (paired ones with their ref) and the ledger keys that
    were candidates for a pairing that couldn't be made, so `reconcile` can send both sides to
    a human as unmatched_no_reference."""
    window = booking_lag_window(ledger, processor, period)
    orphans = processor.filter(F.col("merchant_ref").isNull())
    covered = (
        processor.filter(F.col("merchant_ref").isNotNull())
        .select(F.col("merchant_ref").alias("txn_ref"), "type")
        .distinct()
    )
    lines = (
        ledger.filter(F.col("entry_type").isin(*KINDS))
        .select("txn_ref", F.col("entry_type").alias("type"), "amount_usd_cents", "booked_at")
        .join(covered, ["txn_ref", "type"], "left_anti")
    )
    cand = (
        orphans.alias("p")
        .join(
            lines.alias("l"),
            (F.col("p.type") == F.col("l.type"))
            & (F.col("p.gross_usd_cents") == F.col("l.amount_usd_cents"))
            & (F.col("l.booked_at") >= F.col("p.captured_at"))
            & (
                F.col("l.booked_at")
                <= F.col("p.captured_at") + F.expr(f"INTERVAL {window} SECONDS")
            ),
        )
        .select("p.psp_txn_id", F.col("l.txn_ref").alias("resolved_ref"), F.col("l.type"))
    )
    per_orphan = Window.partitionBy("psp_txn_id")
    per_line = Window.partitionBy("resolved_ref", "type")
    cand = cand.withColumn("n_o", F.count("*").over(per_orphan)).withColumn(
        "n_l", F.count("*").over(per_line)
    )
    unique = cand.filter("n_o = 1 AND n_l = 1").select("psp_txn_id", "resolved_ref")
    ambiguous_lines = (
        cand.filter("n_o > 1 OR n_l > 1")
        .select(F.col("resolved_ref").alias("txn_ref"), F.col("type").alias("kind"))
        .distinct()
        .withColumn("l_pairing_candidate", F.lit(True))
    )
    paired = (
        processor.join(unique, "psp_txn_id", "left")
        .withColumn("merchant_ref", F.coalesce("merchant_ref", "resolved_ref"))
        .drop("resolved_ref")
    )
    return paired, ambiguous_lines


def reconcile(
    ledger: DataFrame, processor: DataFrame, warehouse: DataFrame, period: Period
) -> DataFrame:
    """One row per key with `status` (matched / break / timing), `root_cause`, `action` and
    the per-source figures that decided it."""
    processor, ambiguous_lines = resolve_missing_refs(ledger, processor, period)
    # rows still without a reference get a key of their own so they are reported, not lost
    processor = processor.withColumn("unreferenced", F.col("merchant_ref").isNull()).withColumn(
        "merchant_ref", F.coalesce("merchant_ref", F.concat(F.lit("psp:"), "psp_txn_id"))
    )
    keyed = (
        _ledger(ledger)
        .join(_processor(processor), ["txn_ref", "kind"], "full")
        .join(_warehouse(warehouse), ["txn_ref", "kind"], "full")
        .join(ambiguous_lines, ["txn_ref", "kind"], "left")
    )
    in_l, in_p, in_w = (F.col(c).isNotNull() for c in ("l_lines", "p_lines", "w_lines"))
    # the processor stamps UTC; the period is defined in the ledger's business dates
    captured_date = F.to_date(F.from_utc_timestamp("p_captured_at", period.tz))
    period_end = F.lit(period.end.isoformat()).cast("timestamp") + F.expr("INTERVAL 1 DAY")
    non_usd = F.col("p_currency") != "USD"
    diff = F.abs(F.col("l_amount") - F.col("p_gross"))
    # an FX difference is one the processor's own rate for an adjacent day reproduces
    keyed = _with_adjacent_day_amounts(keyed, processor)
    fx_explained = F.lit(False)
    for c in ("fx_prev_amount", "fx_next_amount"):
        fx_explained = fx_explained | (
            F.abs(F.col("l_amount") - F.col(c)) <= period.fx_rounding_cents
        )

    cause = (
        F.when(F.col("l_lines") > 1, "ledger_duplicate")
        .when(F.col("w_lines") > 1, "warehouse_duplicate")
        # one side only: timing if the counterpart belongs to the adjacent period
        .when(
            in_l & ~in_p & (F.col("l_booked_at") >= period_end - F.expr("INTERVAL 1 DAY")), "timing"
        )
        .when(in_p & ~in_l & (captured_date < F.lit(period.start)), "timing")
        .when(in_p & ~in_l & F.col("p_unreferenced"), "unmatched_no_reference")
        .when(in_l & ~in_p & F.col("l_pairing_candidate"), "unmatched_no_reference")
        .when(in_l & ~in_p, "missing_in_processor")
        .when(in_p & ~in_l & (F.col("kind") == "refund"), "unbooked_refund")
        .when(in_p & ~in_l & (F.col("kind") == "chargeback"), "unbooked_chargeback")
        .when(in_p & ~in_l, "missing_in_ledger")
        # both sides: why don't the amounts tie?
        .when(
            in_l
            & in_p
            & (F.col("l_amount") == F.col("p_net"))
            & (F.col("l_fee") == 0)
            & (F.col("p_fee") != 0),
            "fee_booked_net",
        )
        .when(in_l & in_p & (diff > 0) & non_usd & fx_explained, "fx_rate_date")
        .when(in_l & in_p & (diff > 0), "amount_mismatch")
        .when(in_l & ~in_w, "missing_in_warehouse")
        .when(in_l & in_w & (F.col("w_amount") != F.col("l_amount")), "warehouse_mismatch")
    )
    actions = F.create_map(*[x for k, (_, a) in ROOT_CAUSES.items() for x in (F.lit(k), F.lit(a))])
    return (
        keyed.withColumn("root_cause", cause)
        .withColumn(
            "status",
            F.when(F.col("root_cause").isNull(), "matched")
            .when(F.col("root_cause") == "timing", "timing")
            .otherwise("break"),
        )
        .withColumn("action", actions[F.col("root_cause")])
        .withColumn("difference_cents", F.col("l_amount") - F.col("p_gross"))
    )


def load(spark: SparkSession, root: str) -> tuple[DataFrame, DataFrame, DataFrame]:
    return tuple(
        spark.read.parquet(f"{root}/{n}.parquet") for n in ("ledger", "processor", "warehouse")
    )  # type: ignore[return-value]


def summary(result: DataFrame) -> dict:
    rows = result.groupBy("status", "root_cause").count().collect()
    out: dict = {"matched": 0, "timing": 0, "breaks": {}}
    for r in rows:
        if r["status"] == "break":
            out["breaks"][r["root_cause"]] = r["count"]
        else:
            out[r["status"]] += r["count"]
    out["total_breaks"] = sum(out["breaks"].values())
    return out
