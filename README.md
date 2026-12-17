# ReconciliationEngine

[![ci](https://github.com/Jain-Karan/reconciliation-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/Jain-Karan/reconciliation-engine/actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.11%20|%203.12%20|%203.13-blue)
![spark](https://img.shields.io/badge/Apache%20Spark-4.0-orange)
![license](https://img.shields.io/badge/license-MIT-green)

Three-way reconciliation of a merchant's **general ledger**, its **payment processor's
settlement report** and the **warehouse** fact table, in PySpark. Every item that doesn't tie
out is given a **root cause**, the evidence behind it, and the action that clears it. A plain
count of mismatches is not the output.

A month of 2.4M sales produces about 135,000 items that don't tie. 97,000 of them are
period-boundary timing that needs no one, 300 need a human to pair a reference by hand, and
the rest arrive already labeled:
"4,910 fees booked net", "3,682 duplicate journal lines", "4,672 converted at the wrong
day's rate".

- **Keyed three-way match:** each source is aggregated to one row per `(txn_ref, kind)` (sale,
  refund, chargeback), and the three are full-outer-joined. Money is integer cents throughout.
- **Root-cause classification:** missing on any side, ledger or warehouse duplicates, fee
  booked net, FX converted at an adjacent day's rate (checked by recomputing the conversion
  from the processor's own daily rates), unbooked refunds and chargebacks, and timing at the
  period boundary (judged in the ledger's New York business dates, not UTC). An amount
  difference matching none of these is called unexplained.
- **Unreferenced processor rows** (~2%: card-present, some wallets) are paired on amount, kind
  and a booking-lag window learned from the referenced rows. A pairing is made only when it is
  the only candidate on both sides. Everything ambiguous goes to a human. Nothing is dropped.
- **Daily incremental mode:** one checkpointed Structured Streaming file source per system
  appends each day's drop to a state table, and the engine reconciles everything received so
  far, as of that day. Breaks surface the day their evidence lands. Unsettled sales show as
  pending, not missing.

```mermaid
flowchart LR
    GL[(general ledger<br/>NY business dates)] --> A1[aggregate per key]
    PSP[(processor settlement<br/>UTC, ~2% no reference)] --> P0[pair unreferenced rows<br/>unique match only] --> A2[aggregate per key]
    WH[(warehouse fact<br/>nightly loads)] --> A3[aggregate per key]
    A1 & A2 & A3 --> J[full outer join<br/>txn_ref, kind]
    J --> C{classify}
    C --> M[matched]
    C --> T[timing<br/>adjacent period]
    C --> B[break + root cause<br/>+ evidence + action]
```

## Quickstart

```bash
pip install -e ".[dev]"                       # needs Java 17+ for Spark
recon generate --out data/period --sales 100000
recon run --data data/period --out data/out    # classified breaks -> data/out/breaks (parquet)
recon stream --data data/period --work data/stream   # replay the month as daily drops
pytest
```

## Results

All data is synthetic (`src/recon/synthetic.py`), with breaks injected at known keys and a
ground-truth file. The generator reproduces the parts that make reconciliation hard: three
clocks (processor in UTC with a 02:00 settlement run, ledger in New York business dates,
warehouse loading overnight), extracts whose period edges don't line up, unreferenced
processor rows, multi-currency sales at daily rates, and partial refunds and chargebacks
days after the sale.

Full run, `python benchmarks/run_benchmark.py --sales 2455000 --stream-sales 100000`
(results in `reports/benchmark.json`):

| | |
|---|---|
| ledger / processor / warehouse records | **5,003,182** / 2,489,087 / 2,558,968 |
| reconcile time, `local[*]` on 2 vCPU | 57.5 s (87,000 ledger records/s) |
| injected breaks detected | **37,812 / 37,813 (99.997%)** |
| root cause correct | **99.976%** |
| timing items recognised as timing | **96,721 / 96,721** |
| settled sales sent for manual pairing (not errors, but human work) | 292 |
| daily mode: breaks surfaced earlier than the month-end close | mean **15.5 days**, median 16 |

The one missed break is a sale captured 23:5x UTC on 30 Oct and booked just after midnight. A
ledger-only item booked on the last UTC day looks exactly like one that settles in November.
Eight never-settled sales were labelled `unmatched_no_reference` instead of
`missing_in_processor`. That isn't hidden: they still go to a human, just to the wrong queue.

### Investigation time (modeled, not measured)

`benchmarks/triage_model.json` states minutes per item for the **same list of flagged items**,
with and without root causes. In the manual case the analyst has to work out what each item
is, timing items included. With the engine, timing clears automatically and a classified
break needs only confirming. These are assumptions, so there are two sets:

| scenario | manual | with root causes | reduction | breaks only (timing excluded) |
|---|---:|---:|---:|---:|
| base | 15,939 h | 2,421 h | **84.8%** | 74.5% |
| pessimistic | 9,565 h | 5,801 h | **39.4%** | 33.9% |

Unexplained amount differences and manual pairings cost the same minutes in both cases. The
engine only saves time where it can say what happened.

## Issues found while building it

| issue | what happened | fix |
|---|---|---|
| #1 | Captures in the first hours of 1 Oct UTC are still 30 Sep in New York. The ledger books them in September while the processor settles them in October. Comparing the raw UTC timestamp to midnight UTC made **515** of them false `missing_in_ledger` breaks (100k-sale period). | Judge the boundary in the ledger's business-date timezone. PR #5 |
| #2 | The amount-and-time heuristic for unreferenced processor rows gave up whenever two same-amount lines fell in the window, even when one was already matched by reference. Rows it couldn't pair were **filtered out before the join and vanished**. | Exclude covered lines; report unpairable rows as `unmatched_no_reference`; never drop a row (tested: processor rows in == rows out). PR #6 |
| #3 | "Non-USD and within 2% of gross" was called an FX difference, so an unexplained 1.5% error on a EUR sale went to the FX rebooking queue. | Rebuild the processor's daily rates from its own report, and call it FX only when an adjacent day's rate reproduces the ledger amount to the cent. PR #7 |
| #4 | At 5M ledger records, mutual-nearest pairing gave an unreferenced row to the line of a sale that **never settled**. **3 real breaks were hidden** as matched, and 37 settled sales were reported as missing. | Pair only a unique candidate on both sides, within a lag window learned from referenced rows; send the rest to a human. Hidden breaks 3 → 0, false `missing_in_processor` 37 → 0, cost 292 manual pairings. PR #9 |

## Layout

```
src/recon/
  engine.py      aggregation, unreferenced-row pairing, three-way join, classification
  stream.py      daily drops, Structured Streaming state, as-of reconciliation
  synthetic.py   vectorized period generator + ground truth
  cli.py         recon generate | run | stream
benchmarks/      run_benchmark.py, triage_model.json; results in reports/
tests/           unit cases per root cause and per fixed issue, streaming replay
```

## Limits

- Runs on `local[*]`. The joins are plain DataFrame operations and should scale out on a
  cluster, but only a 2-vCPU machine has been measured.
- The daily mode is micro-batch (`availableNow`), sized to how processors actually deliver,
  which is a daily settlement file. It is not a sub-second stream.
- One merchant, one processor, one ledger currency (USD). Multi-processor routing and
  intercompany ledgers are out of scope.
- The ledger carries no currency or original amount, which limits how much unreferenced
  pairing can tell apart. With them, most of the 292 manual pairings would resolve.

## License

MIT
