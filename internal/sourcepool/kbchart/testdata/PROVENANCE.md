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
- `gsc10060_minute.json`: built from the operator-supplied GSC10060 spec
  and sample (hk 9011 attachments) for chrt_clsf 2 minute reads: dt/tm in
  America/New_York, space-padded _p4 prices, vlm, dl_tw_amt, and the
  mrkt_prc_clsf "15분지연" feed-delay field. KB publishes no minute sample;
  the values are synthetic.
