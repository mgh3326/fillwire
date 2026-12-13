# Fixture provenance

`kis_frame_005930_20261130.json` was not recorded from a KIS host: this
repository's tests make no live broker call and hold no credential. It has the
page shape of the KIS domestic minute chart (FHKST03010200) as
`marketminute.FrameRow` carries it, the same shape as
`internal/marketminute/testdata/bars/*.input.json` (bar-start label in KST,
`value` = the day's accumulated trade value). Dates, prices and volumes are
synthetic: twelve minutes 09:00-09:11 KST of Monday 2026-11-30.
