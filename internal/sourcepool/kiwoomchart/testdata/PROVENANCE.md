# Fixture provenance

No fixture here was recorded from a Kiwoom host: this repository holds no
Kiwoom live credential and the source-pool work did not call a live host.

- `ka10080_minute.json`: the row shape (field names, sign-prefixed magnitude
  fields, `cntr_tm` YYYYMMDDHHMMSS, `return_code`, the `stk_min_pole_chart_qry`
  list key) is copied from auto_trader's pinned test payloads
  (`tests/test_kiwoom_chart_compare.py`, `tests/research/test_kr_backfill_kiwoom_payload.py`,
  origin/main 2d18b0b14). The dates, prices and volumes are synthetic.
- `ka10081_daily.json`: same provenance for `stk_dt_pole_chart_qry` (field list
  from auto_trader `chart_compare.py`); values synthetic.
