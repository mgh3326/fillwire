# Auto Trader market-data schema snapshot

`tables.json` is the unmodified Auto Trader export from
[hk 7488, commit 6fb48a2](https://github.com/mgh3326/auto_trader/pull/2823).
Auto Trader owns the DDL and the exporter. Fillwire CI exercises its insert
against a throwaway PostgreSQL table built from the exported column names,
types, nullability and keys. The test supplies the DB-owned `ingested_at` default
and the instrument lookup fixture separately.
