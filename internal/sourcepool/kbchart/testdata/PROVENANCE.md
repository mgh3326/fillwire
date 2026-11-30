# Fixture provenance

No fixture here was recorded from a KB host: the source-pool work read no KB
credential and called no KB API.

- `ivs11560_daily_doc_sample.json`: KB증권 Open API portal, API문서 > 국내주식 >
  기본시세 > 통합차트 (IVS11560), "Response JSON Sample", copied 2026-11-30
  from https://openapi.kbsec.com/apidoc_b2c (the first two out2 rows; the
  rest of the sample is omitted). This is KB's own published example.
- `ivs11560_minute.json`: built from the same documented field list
  (dt, tm, opn_prc_p2, hgh_prc_p2, lw_prc_p2, cls_prc_p2, vlm, dl_tw_amt,
  space-padded prices) for chrt_clsf B. KB publishes no minute sample; the
  values are synthetic and equal the Kiwoom fixture's closed bars so the two
  can be compared in tests.
