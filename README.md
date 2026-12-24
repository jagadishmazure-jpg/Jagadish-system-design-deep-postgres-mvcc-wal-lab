# Jagadish-system-design-deep-postgres-mvcc-wal-lab

By Aventure Cloud

## Postgres-Style MVCC, WAL Replay, and Vacuum (Simulation)

A simulation of MVCC row versions (xmin/xmax) and snapshot visibility, write-ahead log replay that rebuilds state after a crash and is idempotent by LSN, and vacuum cleanup of dead tuples. Fictional NorthHarvest orders are the rows.

All data is fictional (NorthHarvest) and offline. Standard library only;
no keys, no live services.

## Run it

```bash
python3 scripts/demo.py
python3 scripts/eval_gate.py
uv run --with pytest python -m pytest -q
```

The demo prints the real behaviour of the code. The evaluation gate checks
that behaviour and prints PASS only when every check holds.

## Layout

- `postgres_mvcc_wal/core.py` — the implementation
- `tests/test_core.py` — the test suite
- `scripts/demo.py` — runnable demonstration
- `scripts/eval_gate.py` — evaluation gate

## Honest limits

Simulation only: no Postgres server is contacted. Transaction ids are small integers, snapshots are a single xmin horizon, and locking, indexes, and isolation anomalies beyond visibility are out of scope and labelled as such.
