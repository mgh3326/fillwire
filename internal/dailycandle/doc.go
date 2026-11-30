// Package dailycandle is fillwire's daily candle writer (hk 7495). It replaces
// auto_trader's at-batch2-daily-candles-{kr,us,crypto} Dagu sync
// (app/services/daily_candles/sync_service.py at auto_trader origin/main
// e6f8cd27b8dad5f0c5b61d4ad971673b9ba15db2) and keeps its rules:
//
//   - KR: KIS FHKST03010100 (market J, adjusted) only. Python falls back to
//     Toss 1d (source "toss"); fillwire does not (hk 7495 owner scope: Toss KR
//     candles are KRX+NXT integrated, not KRX daily). A bar dated on or after
//     the run's KST date is never kept: the KST day is still trading, so day D
//     is written from D+1 (the 16:30 run writes D-1, the next-day 07:10 run
//     writes D).
//   - US: one source per symbol per run. Lanes are [kis] or [kis, toss]; the
//     first lane is sha256(symbol)[:8] mod len(lanes), the other lanes are
//     tried in order after an error or no rows, and Yahoo is the last resort.
//     Source labels are kis, toss_fallback (the Toss lane, also when it is the
//     assigned lane) and yahoo_fallback.
//   - Crypto: Upbit day candles, closed buckets only (a KST 09:00 boundary),
//     source "upbit", is_closed TRUE, keyed by crypto_instruments.id.
//
//   - Binance USD-M (hk 7644): the rows auto_trader's
//     scripts/collect_binance_usdm_daily.py writes (hk 7584): klines from the
//     Futures Demo public data host, closed days only (UTC 00:00), source
//     "binance_usdm_demo_klines", is_closed TRUE, into crypto_candles_1d under
//     a crypto_instruments row (binance, usdm_futures). See binance_usdm.go.
//
// Every bar's time is the bar date at 00:00 UTC, and every numeric value is
// the text Python's numeric_bind(float(x)) binds (the shortest float repr),
// so the stored numeric scale matches the Python writer's rows.
//
// The writer is insert-only, as decision/2026-11-30/at-market-data-to-fillwire
// §3 grants (role at_marketdata_writer, SELECT and INSERT): INSERT ... ON
// CONFLICT DO NOTHING with ingested_at = first_received_at =
// statement_timestamp(). The Python writer's second statement (change or
// settlement confirmation with a *_revisions row) needs UPDATE and is not
// reproduced; each run counts the existing bars whose values differ and the
// subset the Python source precedence would have changed, so the gap is
// visible before cutover. Upbit instruments are never seeded: an unseeded
// market is a symbol failure. Binance USD-M instruments are seeded as the hk
// 7584 collector seeds them (INSERT ... ON CONFLICT DO NOTHING, then read the
// id); at_marketdata_writer holds INSERT on crypto_instruments (hk 7488).
//
// The package imports no order, ledger or token-issuance code.
package dailycandle
