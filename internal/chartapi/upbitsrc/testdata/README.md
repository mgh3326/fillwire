# Recorded Upbit responses

Recorded 2026-11-30 from Upbit's public quotation REST (no credential) with
`curl -A 'fillwire-fixture-recorder/1 (public data)'`. Bodies are byte-for-byte
as received.

| File | Request |
|---|---|
| `minutes_krw_btc_page1.json` | `GET /v1/candles/minutes/1?market=KRW-BTC&count=200&to=2026-11-30T03:00:00Z` |
| `minutes_krw_btc_page2.json` | `GET /v1/candles/minutes/1?market=KRW-BTC&count=200&to=2026-11-29T23:40:00Z` (page 1's oldest bar) |
| `minutes_krw_moc.json` | `GET /v1/candles/minutes/1?market=KRW-MOC&count=30&to=2026-11-30T03:00:00Z` (an illiquid market: minutes without trades have no bar) |
| `days_krw_btc.json` | `GET /v1/candles/days?market=KRW-BTC&count=4&to=2026-11-29T00:00:00Z` |
| `minutes_unknown_market.json` | `GET /v1/candles/minutes/1?market=KRW-NOPE&count=2` (HTTP 404) |
