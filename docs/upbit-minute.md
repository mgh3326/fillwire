# Upbit KRW one-minute writer

`fillwire upbit-minute` is disabled by default. Enable one of these modes for
a dedicated process.

| Mode | Output |
| --- | --- |
| `-mode dry` | Logs each closed bar |
| `-mode shadow -out /path/to/upbit-minute.jsonl` | Appends closed bars and timestamps to JSONL |
| `-mode write` | Inserts into Auto Trader's `public.crypto_candles_1m` |

Every enabled mode reads the latest crypto snapshot for
`UPBIT_MINUTE_HOLDINGS_ACCOUNT` from `review.account_value_snapshots` over
`UPBIT_MINUTE_HOLDINGS_DSN`. Use the scoped read login and the Upbit
`upbit:upbit:<64 hex digits>` snapshot account ID. The holdings list reflects
the most recent snapshot for that account. It can lag intraday balance changes.

Targets combine positive snapshot holdings still listed on Upbit, KRW-BTC,
KRW-XRP, KRW-ETH and the top 20 KRW pairs by 24-hour turnover. Set
`UPBIT_MINUTE_CANDLE_TOP_N` or pass `-top-n` to change the ranking cutoff.
The cutoff is capped at 100. Equal turnover is ordered by market code.
The target list refreshes every five minutes by default. A selection error
leaves the last successfully loaded targets in service.

The writer builds bars from realtime trades and makes a minute eligible
two seconds after its exchange close. A pong confirms read progress after the
writer has observed an exchange trade timestamp beyond that margin. REST only
accepts a recovery window when Upbit’s HTTPS Date, minus the request round trip,
places the request after the same margin. REST recovers incomplete minutes,
including the minute interrupted by a reconnect, while websocket publication
continues. A pending recovery can still be settled by late websocket proof
while the trades are retained. The collector delivers each minute through
whichever source settles it first. A removed target drains its staged
bars and recovers up to the end of the minute in which it was removed. The default startup
lookback is five minutes. Use `-startup-lookback` to select a longer recovery
window when restarting after an extended outage. Recovery cursors are
in-memory. Quiet minutes produce no rows. A rotating sample of websocket minutes
is checked against REST and discrepancies are logged.
[Upbit trade reference](https://docs.upbit.com/kr/reference/websocket-trade) ·
[Upbit rate limits](https://docs.upbit.com/kr/reference/rate-limits)

For write mode, set `UPBIT_MINUTE_WRITER_DSN` to a dedicated login inheriting
`at_marketdata_writer`. The Auto Trader migration grants candle INSERT and
instrument SELECT. An unregistered instrument is logged and its candle is
skipped. Resolve registration in Auto Trader and use the startup lookback to
recover the skipped minutes. The storage key is `(instrument_id, time)`.
Conflict handling preserves the first committed candle and receipt timestamp.
Keep Auto Trader’s Python `at-upbit-1m` job active until an equivalent
producer supplies `public.upbit_minute_collection_coverage`. The squeeze-shadow
recorder uses those coverage rows to select eligible bars and label windows.

The minute's local first receipt is stored in `source_event_at`. This is the
collector clock at closed-bar materialization for websocket bars or at response
receipt for REST recovery. Source tags are `upbit_ws_1m` and
`upbit_rest_recovery_1m`.
[Auto Trader writer contract and grants](https://github.com/mgh3326/auto_trader/pull/2823)

## Parallel comparison

Run shadow mode while Auto Trader's Python writer is producing
`upbit_rest_1m` rows. Wait for Python to finish collecting the intended UTC
interval. Set `UPBIT_MINUTE_COMPARE_DSN` to a reader for the candle and
instrument tables. Install Psycopg 3 in the Python environment used to run
the comparison (for example, `python3 -m pip install "psycopg[binary]"`).

```sh
python3 scripts/compare-upbit-minute.py /path/to/upbit-minute.jsonl \
  --from 2026-11-30T04:00:00Z --until 2026-11-30T05:00:00Z \
  --market KRW-BTC --market KRW-XRP --market KRW-ETH
```

The report includes exact OHLCV differences, one-sided gaps and publication
latency from minute close. It uses the shadow publication timestamp and
Python's database `ingested_at`. Minutes where both sides are absent are
excluded. Exit 1 indicates a mismatch, a one-sided gap or zero matched minutes
for a selected market. Exit 2 indicates an input or query error. Use shadow for
the comparison because the shared storage key permits only one writer's row
for each instrument and minute.
