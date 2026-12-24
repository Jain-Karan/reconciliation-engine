"""FX differences are recognised by recomputing the conversion, not by how small they are."""

from datetime import date, datetime

from recon import engine
from tests.conftest import PERIOD

RATES = {date(2026, 10, 4): 1.071234, date(2026, 10, 5): 1.083311}  # USD per EUR


def _frames(spark, ledger_cents, orig=10_000):
    rate = RATES[date(2026, 10, 5)]
    gross = round(orig * rate)
    ledger = spark.createDataFrame(
        [("GL-1", "A", "sale", ledger_cents, datetime(2026, 10, 5, 15, 5), date(2026, 10, 5))],
        "entry_id string, txn_ref string, entry_type string, amount_usd_cents long,"
        " booked_at timestamp, business_date date",
    )
    rows = [
        (
            "psp_a",
            "A",
            "sale",
            "EUR",
            orig,
            rate,
            gross,
            0,
            gross,
            datetime(2026, 10, 5, 15),
            datetime(2026, 10, 6, 2),
        )
    ]
    # another EUR sale the day before, so the processor's report carries that day's rate
    rows.append(
        (
            "psp_b",
            "B",
            "sale",
            "EUR",
            5_000,
            RATES[date(2026, 10, 4)],
            round(5_000 * RATES[date(2026, 10, 4)]),
            0,
            round(5_000 * RATES[date(2026, 10, 4)]),
            datetime(2026, 10, 4, 12),
            datetime(2026, 10, 5, 2),
        )
    )
    processor = spark.createDataFrame(
        rows,
        "psp_txn_id string, merchant_ref string, type string, currency string,"
        " orig_amount_minor long, fx_rate double, gross_usd_cents long, fee_usd_cents long,"
        " net_usd_cents long, captured_at timestamp, settled_at timestamp",
    )
    warehouse = ledger.select("txn_ref", "entry_type", "amount_usd_cents", "business_date")
    return ledger, processor, warehouse


def _cause(spark, ledger_cents):
    res = engine.reconcile(*_frames(spark, ledger_cents), PERIOD)
    return res.filter("txn_ref = 'A'").first().root_cause


def test_conversion_at_the_previous_days_rate_is_fx_rate_date(spark):
    assert _cause(spark, round(10_000 * RATES[date(2026, 10, 4)])) == "fx_rate_date"


def test_small_unexplained_difference_on_a_foreign_sale_is_an_amount_mismatch(spark):
    """1.5% off, inside the old 2% tolerance, but no day's rate produces this amount."""
    gross = round(10_000 * RATES[date(2026, 10, 5)])
    assert _cause(spark, gross - round(gross * 0.015)) == "amount_mismatch"
