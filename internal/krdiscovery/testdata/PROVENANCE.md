# Fixture provenance (hk 7713)

No fixture here was recorded from a KIS host: this work held no KIS credential
and called no broker API.

- **Shape.** Every `fluctuation_*.json` answer carries the envelope KIS returns
  (`rt_cd`, `msg_cd`, `msg1`, `output`) and, per row, exactly the 25 output
  columns the official sample names for FHPST01700000:
  `koreainvestment/open-trading-api@f098dc73cd418042d74f3c09c8dc6b80ee50f6a0`,
  `examples_llm/domestic_stock/fluctuation/chk_fluctuation.py` (`COLUMN_MAPPING`).
  Values are strings, as KIS sends them and as auto_trader's
  `tests/test_kis_rankings.py` pins them.
- **Values.** Synthetic, modelled on the 2026-12-01 movers in the hk 7713 brief
  (Toss alerted +5% on 두산에너빌리티 in the NXT pre-market at 08:09, 대한조선,
  삼성SDI, 두산로보틱스, KB금융). Prices are invented so that
  `stck_prpr - prdy_vrss` gives the stated `prdy_ctrt`.
- `fluctuation_j_down.json` sends `prdy_vrss` with a minus sign *and* sign
  code 5, so the parser is checked against both conventions.
- `fluctuation_nx_up.json` row 4 crosses only against the session open
  (+1.00% vs previous close, +3.59% vs open); row 5 has an invalid code.
- `fluctuation_ratelimited.json` and `fluctuation_token_expired.json` use the
  message codes `internal/marketminute` already handles (`EGW00201`,
  `EGW00123`).

When the loop first runs live, replace or extend these with recorded answers
(one KRX and one NX surface) and keep this note in step.
- `fluctuation_refused.json` is a synthetic non-zero `rt_cd` answer with no
  known message code; it stands for any refusal that is neither a rate limit
  nor an expired token.
