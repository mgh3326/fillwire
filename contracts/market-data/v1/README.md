# Auto Trader market-data schema snapshot

`tables.json` is the unmodified Auto Trader export from commit
[e4a3e28a3](https://github.com/mgh3326/auto_trader/commit/e4a3e28a39ea870661f4327ad0ea7b24ed00e250),
which includes `public.market_events` from hk 7715 on top of the hk 7543 and
hk 7488 exports. `toss-flows.json` records the seven `research.toss_*` tables
from the same Auto Trader commit's hk 7826 migration
(`20261201_hk7826_toss_flow`); `scripts.export_market_data_schema` does not yet
project those non-chart research tables.

Auto Trader owns the DDL and the exporter. Fillwire CI exercises its insert
against a throwaway PostgreSQL table built from the exported column names,
types, nullability and keys. The test supplies the DB-owned `ingested_at` default
and the instrument lookup fixture separately.
