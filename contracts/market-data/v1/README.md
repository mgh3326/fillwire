# Auto Trader market-data schema snapshot

`tables.json` is the Auto Trader export from commit
[e4a3e28a3](https://github.com/mgh3326/auto_trader/commit/e4a3e28a39ea870661f4327ad0ea7b24ed00e250),
which includes `public.market_events` from hk 7715 on top of the hk 7543 and
hk 7488 exports. `toss-flows.json` records the seven `toss_*` tables from the
same Auto Trader commit's hk 7826 migration (`20261201_hk7826_toss_flow`);
`scripts.export_market_data_schema` does not yet project those non-chart
tables.

Auto Trader hk 8716 moved `kr_auction_observations`,
`kr_auction_minute_revisions`, `kr_futures_candles_1m` and the seven
`toss_*` tables from `research` to `public`. This vendored copy applies that
rename to the table keys and foreign-key references; Auto Trader's exporter
still emits the pre-move `research.*` names until its own follow-up, so the
next re-export should be diffed against this rename rather than copied
verbatim.

Auto Trader owns the DDL and the exporter. Fillwire CI exercises its insert
against a throwaway PostgreSQL table built from the exported column names,
types, nullability and keys. The test supplies the DB-owned `ingested_at` default
and the instrument lookup fixture separately.
