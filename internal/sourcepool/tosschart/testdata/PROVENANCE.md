# Fixture provenance

- `candles_1m_spec_example.json`: the Toss openapi.json v1.2.19
  `minuteCandles` example as auto_trader pins it verbatim
  (`tests/services/brokers/toss/test_minute_candles.py`, SPEC_MINUTE_EXAMPLE,
  origin/main 2d18b0b14), wrapped in the `{"result": ...}` envelope Toss
  answers with. It is a KR example (KRW); the adapter's parser does not
  depend on the market, and the tests use it to pin the row shape and the
  end-label rule. No US payload was recorded: the source-pool work called no
  Toss host.
