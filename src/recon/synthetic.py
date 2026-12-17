"""Seeded synthetic estate for one reconciliation period: a merchant's general ledger, its
payment processor's settlement report, and the warehouse fact table loaded from the ledger.

Everything is vectorized (numpy -> Arrow -> Parquet) so the benchmark can generate 5M ledger
records in seconds. Money is int64 minor units (cents) everywhere: no floats touch an amount.

What a real estate does that this one reproduces:

* three clocks: the processor timestamps in UTC and settles once a day at 02:00 UTC for the
  previous UTC day's captures; the ledger books in New York business dates; the warehouse
  loads from the ledger overnight.
* period extracts that don't line up: the ledger extract is October business dates (NY), the
  processor extract is October settlement dates (UTC). Captures late on 31 Oct settle in
  November; captures early on 1 Oct UTC are still 30 Sep in New York.
* card-present and some wallet payments arrive at the processor without the merchant's order
  reference, so ~2% of processor rows can only be matched on amount, currency and time.
* non-USD sales converted at a daily rate with 6 decimal places, which the ledger sometimes
  takes from the wrong day.
* refunds and chargebacks a few days after the sale.

Injected breaks, one per affected sale, each recorded with its root cause in `truth.json`.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

PERIOD_START = datetime(2026, 10, 1, tzinfo=UTC)
PERIOD_DAYS = 31
NY = ZoneInfo("America/New_York")

BREAKS = {  # root cause -> share of sales it is injected into
    "missing_in_ledger": 0.0020,
    "missing_in_processor": 0.0020,
    "missing_in_warehouse": 0.0020,
    "ledger_duplicate": 0.0015,
    "warehouse_duplicate": 0.0015,
    "fee_booked_net": 0.0020,
    "fx_rate_date": 0.0020,  # non-USD sales only
    "unbooked_refund": 0.0015,  # sales with a refund only
    "amount_mismatch": 0.0010,
}
CURRENCIES = np.array(["USD", "EUR", "GBP"])
FX_BASE = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27}  # USD per unit
REFUND_RATE = 0.05
CHARGEBACK_RATE = 0.005
MISSING_REF_RATE = 0.02


def _ts(seconds: np.ndarray) -> pa.Array:
    base = int(PERIOD_START.timestamp() * 1_000_000)
    return pa.array(base + seconds.astype(np.int64) * 1_000_000, pa.timestamp("us", tz="UTC"))


def _ny_dates(seconds: np.ndarray) -> np.ndarray:
    """Business date in New York for UTC offsets (seconds from PERIOD_START), vectorized via
    the two UTC offsets that apply in Oct/Nov (DST ends 1 Nov 2026 at 06:00 UTC)."""
    dst_end = int((datetime(2026, 11, 1, 6, tzinfo=UTC) - PERIOD_START).total_seconds())
    offset = np.where(seconds < dst_end, -4 * 3600, -5 * 3600)
    epoch_days = (int(PERIOD_START.timestamp()) + seconds + offset) // 86400
    return epoch_days.astype("datetime64[D]")


def _round_half_even(x: np.ndarray) -> np.ndarray:
    return np.rint(x).astype(np.int64)


def build(root: str | Path, n_sales: int = 100_000, seed: int = 7) -> dict:
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    n = n_sales
    idx = np.arange(n)
    ref = np.char.add("ORD-", np.char.zfill(idx.astype(str), 9))

    # --- sales ------------------------------------------------------------------------------
    captured = rng.integers(0, PERIOD_DAYS * 86400, n)
    ccy = CURRENCIES[rng.choice(3, n, p=[0.7, 0.2, 0.1])]
    orig = np.maximum(100, rng.lognormal(8.0, 1.0, n)).astype(np.int64)  # cents, median ~$30
    day = captured // 86400
    rates = {
        c: np.round(FX_BASE[c] * (1 + rng.normal(0, 0.004, PERIOD_DAYS + 3)), 6) for c in FX_BASE
    }
    rates["USD"] = np.ones(PERIOD_DAYS + 3)
    rate = np.select([ccy == c for c in FX_BASE], [rates[c][day] for c in FX_BASE])
    gross = _round_half_even(orig * rate)
    fee = _round_half_even(gross * 0.029) + 30
    settled = (day + 1) * 86400 + 2 * 3600  # next UTC day, 02:00
    booked = captured + rng.integers(5, 600, n)  # the ledger books a few minutes later

    # --- which records fall inside each source's period extract -----------------------------
    period_dates = (np.datetime64("2026-10-01"), np.datetime64("2026-10-31"))
    s_date = _ny_dates(booked)
    led_in = (s_date >= period_dates[0]) & (s_date <= period_dates[1])
    proc_in = (settled // 86400) < PERIOD_DAYS
    missing_ref = rng.random(n) < MISSING_REF_RATE

    # --- refunds / chargebacks ---------------------------------------------------------------
    has_refund = rng.random(n) < REFUND_RATE
    has_cb = (~has_refund) & (rng.random(n) < CHARGEBACK_RATE)
    adj = np.flatnonzero(has_refund | has_cb)
    adj_type = np.where(has_refund[adj], "refund", "chargeback")
    adj_cap = captured[adj] + rng.integers(1, 6, len(adj)) * 86400 + rng.integers(0, 3600, len(adj))
    adj_settled = (adj_cap // 86400 + 1) * 86400 + 2 * 3600
    adj_booked = adj_cap + rng.integers(5, 600, len(adj))
    adj_led_in = _ny_dates(adj_booked) <= period_dates[1]
    adj_proc_in = (adj_settled // 86400) < PERIOD_DAYS
    refund_in = np.zeros(n, bool)
    refund_in[adj[(adj_type == "refund") & adj_led_in & adj_proc_in]] = True

    # --- breaks: disjoint sets of sales, all visible on both sides of the period --------------
    label = np.full(n, "", dtype=object)
    free = led_in & proc_in & ~missing_ref
    for cause, share in BREAKS.items():
        eligible = free.copy()
        if cause == "fx_rate_date":
            eligible &= ccy != "USD"
        if cause == "unbooked_refund":
            eligible &= refund_in
        pick = np.flatnonzero(eligible)
        k = min(len(pick), int(round(share * n)))
        chosen = rng.choice(pick, k, replace=False)
        label[chosen] = cause
        free[chosen] = False

    # fx_rate_date: the ledger converted at the previous day's rate; keep only real differences
    ledger_gross = gross.copy()
    fxr = label == "fx_rate_date"
    prev_rate = np.select(
        [ccy == c for c in FX_BASE], [rates[c][np.maximum(day - 1, 0)] for c in FX_BASE]
    )
    ledger_gross[fxr] = _round_half_even(orig[fxr] * prev_rate[fxr])
    label[fxr & (ledger_gross == gross)] = ""  # the two rates happened to agree: not a break
    mism = label == "amount_mismatch"
    ledger_gross[mism] += rng.choice([-1, 1], mism.sum()) * rng.integers(100, 5000, mism.sum())
    fbn = label == "fee_booked_net"
    ledger_gross[fbn] = gross[fbn] - fee[fbn]

    part = np.where(adj_type == "refund", rng.choice([1, 2], len(adj)), 1)  # full or half refund
    adj_amt = -(gross[adj] // part)
    adj_orig = -(orig[adj] // part)
    adj_fee = np.where(adj_type == "chargeback", 1500, 0)  # chargeback fee

    # --- processor settlement report ---------------------------------------------------------
    proc_keep = label != "missing_in_processor"
    p_ref = ref.astype(object)
    p_ref[missing_ref] = None
    psp = np.concatenate([idx[proc_keep], n + np.arange(len(adj))])
    proc = {
        "psp_txn_id": np.char.add("psp_", np.char.zfill(psp.astype(str), 10)),
        "merchant_ref": np.concatenate([p_ref[proc_keep], ref[adj].astype(object)]),
        "type": np.concatenate([np.full(proc_keep.sum(), "sale"), adj_type]),
        "currency": np.concatenate([ccy[proc_keep], ccy[adj]]),
        "orig_amount_minor": np.concatenate([orig[proc_keep], adj_orig]),
        "fx_rate": np.concatenate([rate[proc_keep], rate[adj]]),
        "gross_usd_cents": np.concatenate([gross[proc_keep], adj_amt]),
        "fee_usd_cents": np.concatenate([fee[proc_keep], adj_fee]),
    }
    proc["net_usd_cents"] = proc["gross_usd_cents"] - proc["fee_usd_cents"]
    p_cap = np.concatenate([captured[proc_keep], adj_cap])
    p_set = np.concatenate([settled[proc_keep], adj_settled])
    in_period = (p_set // 86400) < PERIOD_DAYS  # settlement date (UTC) in October
    proc_tbl = pa.table(
        {k: v[in_period] if isinstance(v, np.ndarray) else v for k, v in proc.items()}
        | {"captured_at": _ts(p_cap[in_period]), "settled_at": _ts(p_set[in_period])}
    )

    # --- ledger --------------------------------------------------------------------------------
    led_keep = label != "missing_in_ledger"
    rows_ref = [ref[led_keep], ref[led_keep & (label != "fee_booked_net")]]
    rows_type = [
        np.full(led_keep.sum(), "sale"),
        np.full((led_keep & (label != "fee_booked_net")).sum(), "fee"),
    ]
    rows_amt = [ledger_gross[led_keep], -fee[led_keep & (label != "fee_booked_net")]]
    rows_bk = [booked[led_keep], booked[led_keep & (label != "fee_booked_net")]]
    dup = label == "ledger_duplicate"
    rows_ref.append(ref[dup])
    rows_type.append(np.full(dup.sum(), "sale"))
    rows_amt.append(ledger_gross[dup])
    rows_bk.append(booked[dup] + 3600)
    booked_adj = label[adj] != "unbooked_refund"
    rows_ref += [ref[adj][booked_adj], ref[adj][booked_adj & (adj_fee > 0)]]
    rows_type += [
        adj_type[booked_adj],
        np.full((booked_adj & (adj_fee > 0)).sum(), "chargeback_fee"),
    ]
    rows_amt += [adj_amt[booked_adj], -adj_fee[booked_adj & (adj_fee > 0)]]
    rows_bk += [adj_booked[booked_adj], adj_booked[booked_adj & (adj_fee > 0)]]
    l_ref, l_type = np.concatenate(rows_ref), np.concatenate(rows_type)
    l_amt, l_bk = np.concatenate(rows_amt), np.concatenate(rows_bk)
    l_date = _ny_dates(l_bk)
    l_in = (l_date >= period_dates[0]) & (l_date <= period_dates[1])
    ledger_tbl = pa.table(
        {
            "entry_id": np.char.add("GL-", np.char.zfill(np.arange(len(l_ref)).astype(str), 10))[
                l_in
            ],
            "txn_ref": l_ref[l_in],
            "entry_type": l_type[l_in],
            "amount_usd_cents": l_amt[l_in],
            "booked_at": _ts(l_bk[l_in]),
            "business_date": pa.array(l_date[l_in], pa.date32()),
        }
    )

    # --- warehouse: the nightly load of ledger sale/refund/chargeback lines -------------------
    w_mask = l_in & ~np.isin(l_type, ["fee", "chargeback_fee"])
    w_ref, w_type, w_amt, w_date = l_ref[w_mask], l_type[w_mask], l_amt[w_mask], l_date[w_mask]
    sale_label = dict(zip(ref[label != ""], label[label != ""], strict=True))
    w_lab = np.array([sale_label.get(r, "") for r in w_ref], dtype=object)
    drop = (w_lab == "missing_in_warehouse") & (w_type == "sale")
    again = (w_lab == "warehouse_duplicate") & (w_type == "sale")
    keep_w = ~drop
    wh = {
        "txn_ref": np.concatenate([w_ref[keep_w], w_ref[again]]),
        "entry_type": np.concatenate([w_type[keep_w], w_type[again]]),
        "amount_usd_cents": np.concatenate([w_amt[keep_w], w_amt[again]]),
        "business_date": np.concatenate([w_date[keep_w], w_date[again]]),
    }
    nightly = wh["business_date"].astype("datetime64[D]")
    batch = np.char.add("load_", nightly.astype(str))
    batch[len(w_ref[keep_w]) :] = np.char.add(batch[len(w_ref[keep_w]) :], "_replay")
    wh_tbl = pa.table(
        {
            "txn_ref": wh["txn_ref"],
            "entry_type": wh["entry_type"],
            "amount_usd_cents": wh["amount_usd_cents"],
            "business_date": pa.array(nightly, pa.date32()),
            "batch_id": batch,
        }
    )

    for name, tbl in (("ledger", ledger_tbl), ("processor", proc_tbl), ("warehouse", wh_tbl)):
        pq.write_table(tbl, root / f"{name}.parquet")

    # --- truth: expected outcome per (txn_ref, type) ------------------------------------------
    expected = {}
    for i in np.flatnonzero(label != ""):
        kind = "refund" if label[i] == "unbooked_refund" else "sale"
        expected[f"{ref[i]}|{kind}"] = str(label[i])
    # records visible on one side of the period boundary only are timing, not breaks
    for i in np.flatnonzero(led_in != proc_in):
        # a processor-only row without a merchant reference can only be keyed by its own id
        key = f"psp:psp_{i:010d}" if (proc_in[i] and missing_ref[i]) else ref[i]
        expected[f"{key}|sale"] = "timing"
    for j in np.flatnonzero(adj_led_in != adj_proc_in):
        expected[f"{ref[adj[j]]}|{adj_type[j]}"] = "timing"
    truth = {
        "period": {
            "business_dates": ["2026-10-01", "2026-10-31"],
            "settlement_dates_utc": ["2026-10-01", "2026-10-31"],
        },
        "n_sales": n,
        "rows": {
            "ledger": ledger_tbl.num_rows,
            "processor": proc_tbl.num_rows,
            "warehouse": wh_tbl.num_rows,
        },
        "missing_ref_sales": int((missing_ref & proc_keep).sum()),
        "expected": expected,  # "ref|type" -> root cause or "timing"; absent = fully matched
    }
    (root / "truth.json").write_text(json.dumps(truth))
    return truth


def settlement_cutoff() -> datetime:
    return PERIOD_START + timedelta(days=PERIOD_DAYS)
