# Expected-execution sample frames

These frames are **constructed**, not captured from a live session. Each record
places values at the positions of the columns list in the official KIS sample
the hk 7543 contract pins (`exp_ccnl_krx` for H0STANC0, 45 fields;
`exp_ccnl_nxt` for H0NXANC0, 46 fields with `VI_STND_PRC` last):
<https://github.com/koreainvestment/open-trading-api/blob/f098dc73cd418042d74f3c09c8dc6b80ee50f6a0/examples_user/domestic_stock/domestic_stock_functions_ws.py#L616-L892>.
The envelope (`0|<tr_id>|<count>|<records joined by ^>`) is the one every KIS
domestic realtime quote frame uses. `frame_test.go` rebuilds the column lists
and checks the field positions against them.

| File | Content |
| --- | --- |
| `h0stanc0_one.txt` | One KRX record, 005930 at 08:59:58 on 2026-11-30, rising (`PRDY_VRSS_SIGN` 2) |
| `h0stanc0_two.txt` | Two KRX records in one frame: 005930 and its preferred 005935 (falling, sign 5) |
| `h0stanc0_unmatched.txt` | 005385 before a match: zero price and quotes, `BSOP_DATE` empty |
| `h0nxanc0_one.txt` | One NXT record, 005930 at 15:29:59 |
