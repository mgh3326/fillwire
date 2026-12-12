# Recorded Binance responses

Recorded 2026-12-13 from Binance's public spot market data REST (no key) with
`curl -A 'fillwire-fixture-recorder/1 (public data)'`. Bodies are byte-for-byte
as received. Tests use a page size of 5, so the fixtures stay small; the real
page size is 1000.

| File | Request |
|---|---|
| `klines_btcusdt_1m_p1.json` | `GET /api/v3/klines?symbol=BTCUSDT&interval=1m&startTime=<2026-12-12T00:00Z>&endTime=<00:10Z - 1ms>&limit=5` |
| `klines_btcusdt_1m_p2.json` | same, `startTime=<2026-12-12T00:05Z>` (page 1's last open + 1 minute) |
| `klines_btcusdt_1d.json` | `GET /api/v3/klines?symbol=BTCUSDT&interval=1d&startTime=<2026-12-08T00:00Z>&endTime=<2026-12-12T00:00Z - 1ms>&limit=5` |
| `klines_invalid_symbol.json` | `GET /api/v3/klines?symbol=NOPEXXXUSDT&interval=1m&limit=2` (HTTP 400, code -1121) |
| `klines_prelisting_empty.json` | `GET /api/v3/klines?symbol=BTCUSDT&interval=1m&startTime=<2010-01-01T00:00Z>&endTime=<00:05Z - 1ms>&limit=5` (an empty list) |

The 429 and 418 tests serve `klines_invalid_symbol.json` as the body with the
status and a `Retry-After` header set by the test server: a real rate-limit
answer cannot be recorded without causing one.
