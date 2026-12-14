# Toss investor and sector collector

```sh
fillwire toss-flows -gatewayd-url https://gatewayd.example \
  -gatewayd-token-env GATEWAYD_FETCH_TOKEN -calendar xkrx-dates.json
```

Dry mode is the default. It prints newline-delimited JSON with the snapshot
payload and receipt time for each change observed in the current run. It opens
no database connection. Both modes fetch the Toss access token from gatewayd.
Run one instance per Toss account so the account's rate limits remain shared
correctly. The collector paces each of `RANKING`, `SECTOR`, and
`SECTOR_RANKING` at up to four requests per second. Tree and constituent
requests share the same `SECTOR` budget.

The calendar file is a JSON object with explicit XKRX session dates in KST.
Use `true` for trading days and `false` for known closures, for example
`{"2026-10-19":true,"2026-10-20":true,"2026-10-24":false}`. Supply the
dates covered by the run from the exchange calendar. Missing dates, including
when the file is omitted in dry mode, skip investor collection with a reason.

- Investor rankings are fetched once per minute from 08:00 through the 20:00
  KST slot on known trading days. Each investor and side retains its own
  provider timestamp. Foreign and institution snapshots observed before the
  20:00 slot are provisional. A prior-day individual timestamp keeps its
  original date. A documented unavailable group yields no snapshot for that
  group. A malformed response or failed request increments the failure count
  on stderr.
- The tree is fetched in the 07:00 KST slot each day. The collector fetches
  Korean constituents for every sector and hashes the hierarchy and sorted
  member symbols together. A tree or member fetch failure discards that poll.
- Korean one-day sector rankings are fetched every minute, including outside
  the investor window. Each type is compared independently. The API omits a
  provider timestamp, so the collector records `not_provided` with a null
  provider time and keeps the first receipt time. Amounts remain decimal
  strings in dry output and exact PostgreSQL numerics in the writer.

Write mode requires the seven `public.toss_*` tables (hk 7826, moved from
`research` by auto_trader hk 8716) and a DSN in
`FILLWIRE_MARKETDATA_DSN` by default. The login must belong to
`at_marketdata_writer`; startup verifies `public` schema USAGE, INSERT-only
access on all seven tables, identity `id` reads, and the latest-ranking column
reads. `-calendar` is required in write mode, and `-dsn-env` can select a
different environment variable.
