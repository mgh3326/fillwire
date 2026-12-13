# Fixture provenance (hk 8841)

No fixture here was recorded from a broker host: this work calls no broker API
(brief: recorded fixtures, no live calls). Each file is a synthetic page shaped
like what `marketminute.Client` hands the KIS source, `[]marketminute.FrameRow`
(the overseas minute chart HHDFS76950200 after its fields are read), newest row
first as KIS answers:

- `kis_nasd_aapl_20261211.json`: AAPL on NASD, 20 regular-session minutes of
  2026-12-11, 09:30 to 09:49 ET (labels are the bar START in ET).
- `kis_baq_aapl_20261211.json`: AAPL on BAQ (KIS day market), 10 minutes of
  2026-12-11, 10:00 to 10:09 KST (labels are the bar START in KST).

Prices and volumes are made up; the per-bar `value` is price x volume.
