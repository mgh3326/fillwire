# Fixtures (hk 7714)

- `dsac001_20261201_p1.html`, `dsac001_20261201_p2_empty.html`: responses of
  `GET https://dart.fss.or.kr/dsac001/search.ax?selectDate=2026.12.01&pageGrouping=A&currentPage={1,2}`,
  recorded 2026-12-01 09:47 KST, unmodified except that git stores the CRLF line endings as LF. Page 1 declares 68 rows and holds all of them; page 2 is the
  "검색된 자료가 없습니다" fragment. It includes the hk 7714 evidence filing, 대한조선
  단일판매ㆍ공급계약체결 `20261201800134` at 08:42.
- `list_*.json`: OpenDART `list.json` responses in the documented shape
  (https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001), built because no
  OpenDART key is available to this session. Receipt numbers, corp codes, names, report names and
  submitters (`flr_nm`) come from the dsac001 recording. Stock codes and market classes come from the
  DART company popup (`dsae001/selectPopup.ax`). `rm` is the recording's 비고 column.
- `dart_dividend_html_20261211900567.html` (hk 9914): the public DART filing 20261211900567 as
  the exchange delivered it, an HTML page in the `<receipt>.xml` entry, copied unmodified from hk
  evidence `evidence/2026-12-23/dart-krx-html-20261211900567`. Git stores the CRLF line endings as
  LF, as for the other fixtures. Used by `daily_capital_html_test.go`.
