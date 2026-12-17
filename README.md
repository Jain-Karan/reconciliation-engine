# reconciliation-engine

Three-way reconciliation of a general ledger, a payment processor's settlement report and the
warehouse fact table, in PySpark. Every break is classified by root cause with the evidence
that decided it.

```bash
pip install -e ".[dev]"
recon generate --out data/period --sales 100000
recon run --data data/period --out data/out
pytest
```

Work in progress.
