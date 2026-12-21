# pi 시장·이벤트 수집기 통합 계획

pi에서 Python 컨테이너로 반복 실행하던 시장·이벤트 원천 수집을 fillwire의
상주 Go 작업으로 옮긴다. 한 수집 샘플을 종목군과 소비자 사이에서 재사용하고,
시장별 오프라인 품질 판정 뒤 해당 Dagu 잡을 내린다. pi 부하 평균 약 9,
일일 Python 컨테이너 약 6,000건 중 분 단위 잡 세 개가 약 60%라는
2026-12-04 운영 기록이 출발점이다.

## 1. 작업별 소유권, 주기, 원천

기준은 fillwire `1d375ef`, auto_trader `50a157428`의 `deploy/dagu`, 그리고
hk 8375 부록이다. 시각은 별도 표기가 없으면 KST, 평일/장중 실행은 시장 달력을
따른다. **병합**은 라이브러리 또는 명시한 실행 경로가 있다는 뜻이다. 표는
운영 활성화를 주장하지 않는다. 괄호의 예산은 아래 공급자 표를 가리킨다.
저장 대상이 비시세인 작업의 Go 소유 범위는 원천 읽기와 정규화된 배달까지다.

hk 8377의 사용 인벤토리는 확인한 AT main에 아직 없다. **아래 각 행의
Go 포트·상주 주기는 해당 잡(혼합 잡이면 데이터셋/표면)의 판정이 `KEEP`일
때만 실행한다.** 판정 전에는 신규 폴을 배치하지 않는다. 판정에는 실제
board 페이지, Factortrail/AT MCP 도구, AT 의사결정 경로를 구체적으로
기록한다.

- `KEEP`은 실시간 결정 입력, 사후에 재현할 수 없는 관측 또는 지속 이력
  계약이 있는 범위다. 실제 독자가 쓰는 종목·표면·시간만 유지한다.
- `ON-DEMAND`는 board/MCP가 요청할 때만 쓰며 이력이 불필요한 범위다.
  차트는 `chart-api`, 최신 순위·뉴스·리포트 같은 요청은 AT의 요청 API를
  사용한다. DB/캐시 우선, 동일 요청 합치기, 공급자별 같은 한도, 시간 초과
  시 마지막 값과 수신시각을 적용한다. 상주 폴러나 데이터셋 포트를 만들지
  않는다. 요청 시 복구할 수 없는 이력이 있으면 그 부분만 `KEEP` 증거를 남긴다.
- `RETIRE`는 활성 독자가 없는 경우다. 연구 스크립트만 읽는 데이터셋에는
  Go 포트와 pi 스케줄을 추가하지 않는다. 필요한 연구 재수집은 기존 Python을
  desktop에서 명시적으로 실행한다. 정리 시 보존할 과거 자료를 확인한다.

| Python Dagu 잡 | 현재 → 목표 주기 | fillwire 소유자와 상태 | 원천·예산 및 분할 | 사용 판정·포트 조건 |
| --- | --- | --- | --- | --- |
| `at-upbit-1m` | 매분 → 체결 연속, 1분 마감 + 2초부터 확정, 목록 5분 | `upbit-minute` 병합, 상주 연결과 coverage 적재 필요 | Upbit WS/REST (U), KRW 마켓별, 증권사 풀 없음 | `KEEP` 확인 후 포트 |
| `at-session-minutes-kr` | 08:00–20:10 5분 → WS 마감마다, REST 갭·나머지 종목 1–5분 | `[kis_book_tape].minute_bars`와 `market-tap -kr-writer` 병합, 풀 배선 필요 | KRX KIS→KB·Kiwoom·NH, NXT KIS→NH 후보 (K/B/I/H) | `KEEP` 확인 후 포트 |
| `at-session-minutes-us` | 04–19시 ET 5분 및 주간장(저장소 cron은 전후 요일 포함 20–03시 ET도 점검) → 각 창의 WS 지원분 연속, REST 1–5분 | `market-tap` US writer/주간장 병합, 통합 세션·풀 배선 필요 | US 정규장 KIS·Toss (K/T), 주간장 KIS BAQ/BAY/BAA; Toss 통합 주간장 표면은 별도 보전 | `KEEP` 확인 후 포트 |
| `at-futures-minutes` (`at-futures-minutes-day`, `at-futures-minutes-night`) | 주간 08:40–15:50, 야간 17:55–익일 06:10 일부 창 5분 → 분 마감마다, REST 1–5분 | `[kis_futures]` 마감 봉 병합, research writer·야간 갭 경로 필요 | KIS WS/REST (K), 거래일·세션·계약별 | `KEEP` 확인 후 포트 |
| `at-batch2-daily-candles-kr` | 평일 16:30·익영업일 아침 07:10 cron → 기존 창 유지 + 마감 뒤 확인 재시도 | `daily-candles sync -market kr` 병합, 상주 타이머 필요 | KIS KRX 수정주가 (K), KB·Kiwoom은 동일 venue·수정 기준의 일봉 검증 후 분할 (B/I) | `KEEP` 확인 후 포트 |
| `at-batch2-daily-candles-us` | 화–토 07:00 KST (월–금 22:00 UTC) → 달력상 ET 마감 + 30분, 미국 거래 세션 날짜의 익일 07:00 KST에 재시도 | `daily-candles sync -market us` 병합, 상주 타이머 필요 | KIS·Toss 해시 분할 및 실패 시 Yahoo (K/T/Y) | `KEEP` 확인 후 포트 |
| `at-batch2-daily-candles-crypto` | 매일 09:00 → 09:02, 실패분만 09:10 재시도 | `daily-candles sync -market crypto` 병합, 상주 타이머 필요 | Upbit 일봉 (U), 마켓별 | `KEEP` 확인 후 포트 |
| `at-binance-usdm-daily` | 매일(부록) → 09:02, 실패분만 09:10 재시도 | `daily-candles sync -market binance-usdm` 병합, 타이머와 오프라인 비교 보강 필요 | Binance USD-M Demo (F), 심볼별; 운영 시리즈와 분리 | `KEEP` 확인 후 포트 |
| `at-intraday-movers` | KRX·NXT 전후장 5분 → 정규장 2분, NXT·장후 5분 | `kr-movers` 수집·기록·shadow 비교 경로 구현, 실측 parity와 운영 인계 필요 | Naver Finance·KIS 순위 (N/K), 원천별 순위 유지 | 한 거래일 비교 후 별도 인계 |
| `at-us-intraday-movers` | 04:00–20:10 ET 지정 창 5분 → 정규장 2분, 그 밖의 기존 창 5분 | 이벤트 스케줄러의 US 순위 수집 추가 | Alpaca·KIS·Toss (A/K/T·W), 원천·세션별 | `KEEP` 확인 후 포트 |
| `at-kr-news-timing` | 07:00–20:00 5분 → 검색 API 2분, Finance 표면 5분 | 이벤트 스케줄러의 KR 뉴스 수집 추가 | Naver 검색·Finance (S/N), 질의군별 | `KEEP` 확인 후 포트 |
| `at-naver-disclosures` | 07:30–20:00 5분 → 기존 창 5분 | 이벤트 스케줄러의 Naver 공시 수집 추가 | Naver Finance (N), 페이지 커서 | `KEEP` 확인 후 포트 |
| `at-crypto-notices` | 24시간 5분 → 24시간 2분, 정책·부하 확인 후 적용 | 이벤트 스케줄러의 거래소 공지 수집 추가 — 골격·`crypto_notices` Go 구현(hk 9599, 기본 꺼짐; [event-scheduler.md](event-scheduler.md); `at_marketdata_writer`의 `market_events` UPDATE·`market_event_revisions` SELECT/INSERT/sequence grant 대기 ESC) | Upbit·Bithumb 공지 (P), 거래소별 커서 | `KEEP` 확인 후 포트 |
| `official-events` (`official-events-kr-0700`, `official-events-kr-1830`, `official-events-us`, `official-events-crypto`) | KR 07:00/18:30, US 07:30, 코인 06:30 → 동일한 재조회 창과 체크포인트 | 이벤트 스케줄러 공식 이벤트 수집 추가 | DART·SEC·Finnhub·Upbit/Bithumb (D/E/J/P), 출처별 커서 | `KEEP` 확인 후 포트 |
| `at-batch1-dart-0700`, `at-batch1-dart-1830` | 매일 07:00/18:30 → 기존 재조회 + 평일 07:00–20:00 5분 증분 | 같은 DART 수집기 추가, 중복 조회 공유 | DART (D), 기간·페이지별 | `KEEP` 확인 후 포트 |
| `at-batch1-market-events-daily` (인접 DART 호출) | 매일 15:41 → 같은 창 | DART 결과 재사용, Finnhub 실적 원천 수집 추가 | DART·Finnhub (D/J), 출처별 | `KEEP` 확인 후 포트 |
| `at-kr-trading-flags-intraday`, `at-kr-trading-flags-daily` | 09–15시 10분 + 07:00 → 5분 + 07:00 | 이벤트 스케줄러의 거래 상태 수집 추가 | 장중 Naver 어댑터, 일일 KIS 마스터 (N/K); 시장별 | `KEEP` 확인 후 포트 |
| `at-krx-official-daily` | 화–토 08:30·10:30 → 같은 두 창, 불완전 시장만 재시도 | 이벤트 스케줄러의 공식 일별 통계 수집 추가 | KRX Open API (X), KOSPI/KOSDAQ·거래일별 | `KEEP` 확인 후 포트 |
| `at-kr-market-daily`, `at-kr-market-daily-intraday`, `at-kr-market-daily-confirm` | 15:40/18:30, 08:00–20:00 2분, 10:05 → 기존 세 창 유지, 공통 요청 재사용 | 이벤트 스케줄러의 KR 시장 스냅샷 수집 추가 | Naver Finance (N), 시장·관측 종류별 | `KEEP` 확인 후 포트 |
| `at-toss-rankings-capture` | 운영 주기 미확인 → hk 8378의 cron·시간대 확인 후 유지 창 확정 | 이벤트 스케줄러의 순위 스냅샷 추가 | Toss 순위 (T 또는 W), 확인된 공개 표면별 | `KEEP`이면 포트, 요청 독자만이면 `ON-DEMAND` |
| `at-naver-capture-*` | 운영 주기 미확인 → hk 8378의 표면별 cron·시간대 확인 후 유지 창 확정 | 이벤트 스케줄러의 Naver 원문 캡처 추가, 표면별 계약 확인 필요 | Naver Finance (N), 표면별 | `KEEP`이면 포트, 요청 독자만이면 `ON-DEMAND` |
| `at-rsi-5m` | 08:02–20:12 지정 창 5분 → 동일한 Python 계산 | AT Python 유지, fillwire 분봉 읽기 | DB, 외부 호출 없음 | Go 포트 없음, AT 작업은 `KEEP` 범위만 |
| `at-economic-calendar-hourly` | 06–23시 정각 → 같은 창 | 이벤트 스케줄러의 캘린더 수집 추가 | TradingView (V), 날짜·국가별 | `KEEP`이면 포트, 요청 독자만이면 `ON-DEMAND` |
| `at-benzinga-*` (`at-benzinga-calendars-intraday`, `at-benzinga-calendars-premarket`, `at-benzinga-news-quantified-intraday`, `at-benzinga-news-quantified-premarket`, `at-benzinga-short-interest`, `at-benzinga-call-summaries-daily`, `at-benzinga-pro-capture`) | 캘린더·정량 뉴스 평일 07:30 및 09–16시 30분 ET, 공매도 08:00 ET, 요약 07:15 ET → 같은 창. Pro는 ET 개장 전·직후 기존 창 | 이벤트 스케줄러의 API 원천 수집 추가. Pro 인증 브라우저 캡처는 AT/desktop Python 유지 | Benzinga API·Pro (Z), 제품·엔드포인트별 | `KEEP`이면 포트, 요청 독자만이면 `ON-DEMAND` |
| `at-fnguide-consensus` | 평일 16:40 → 같은 창 | 이벤트 스케줄러의 컨센서스 원문 수집 추가, AT 적재 | FnGuide (G), 종목·페이지별 | `KEEP`이면 포트, 요청 독자만이면 `ON-DEMAND` |
| `at-kis-ksd-dividends` | 매일 06:15 → 같은 창과 7일 역조회 | 이벤트 스케줄러의 KSD 일정 수집 추가 | KIS 예탁원 정보 (K), 이벤트 종류·기간별 | `KEEP` 확인 후 포트 |
| `at-naver-research` | 매일 07:00–20:00 30분 → 동일, 새 ID만 상세 조회 | 이벤트 스케줄러의 리포트 메타데이터 수집 추가, AT 적재 | Naver Finance (N), 카테고리별 | `KEEP`이면 포트, 요청 독자만이면 `ON-DEMAND` |
| 종목 universe/마스터 (`at-batch2-kr-symbol-universe`, `at-batch2-us-symbol-universe`, `at-batch2-upbit-symbol-universe`, `at-batch1-toss-symbol-master`) | 각각 07:10, 21:30, 06:15, 월–금 07:20 → 같은 게시 창 + 장중 변경 관측 | 스케줄러의 마스터 수집 추가, AT는 정식 등록·갱신 소유 | KIS 파일·Toss·Upbit 및 기존 US/KR 원천 (K/T/U/Y), 시장·공급자별 | `KEEP` 확인 후 포트 |
| `at-perp-xvenue-snapshot` | 매시간(부록) → 연구 실행 요청 시 같은 기준시각 | 연구용 Python 캡처·비교 유지. 운영 독자가 확인된 표면만 스케줄러 후보 | Binance USD-M·OKX·Bitget (F/Q), venue·상품별 | 연구 전용 부분은 Go 포트 없음 |
| `data-plane-kr`, `data-plane-us`, `data-plane-crypto` | 매일, 저장소 제안은 각각 18:00 KST·23:00 UTC·00:20 UTC → 기존 파티션 마감 | Python 연구 파티션·수정주가 vintage·manifest/health 유지. 운영용으로 이미 수집한 시세·마스터만 재사용 | KIS·Toss·Yahoo·Upbit·Binance Spot·거래소 마스터 (K/T/Y/U/F), 시장·거래일별 | 연구 전용 부분은 Go 포트 없음 |
| `at-toss-fill-poll` | 월 09:00–토 10:55 지정 창 5분 → WS 즉시 + 재접속/시작 시 REST, 안정기 5분 간격 복구 확인 | `[toss_ws]` 기록 병합, 체결 변환·HTTP 전달·갭 복구 추가 | Toss 개인 주문 WS·이력 (T), 계좌·주문별, 캔들 풀 밖 | `KEEP` 확인 후 조회 포트 |
| `at-scoring-holdings-kr`, `at-scoring-holdings-us`, `at-scoring-holdings-upbit`, `account_value_snapshot` / `at-account-value-snapshot` | scoring 실제 cron KR 07:15, US 07:45 ET, Upbit 08:35, 평가액 매일 07:40 → 기존 실행 창과 읽기 마감 유지 | 읽기 전용 Go goroutine 가능. AT Python 계산·적재 유지, 중복 조회 공유는 계약 필요 | KIS·Toss 계좌 조회, Upbit 잔고 (K/T/U), 계좌·제품별 | `KEEP` 확인 후 조회 포트 |
| `at-terminal-reconcile` | 매일 10:40/20:40 → 같음 | 읽기 전용 이력 수집 goroutine 가능. AT 만료·취소 판정과 커밋 유지 | KIS KR/US·Toss 이력 (K/T), 계좌·브로커별 | `KEEP` 확인 후 조회 포트 |
| `at-batch2-execution-ledger-reconcile` | 매시 15/45분 → 같음 | 읽기 전용 이력 수집 goroutine 가능. AT 체결 대사·원장 서비스 유지 | KIS KR/US·Upbit 이력 (K/U); Toss 별도 poll/복구 계열 (T), 계좌·브로커별 | `KEEP` 확인 후 조회 포트 |
| P4 15분 runner (TREND, Binance USD-M) | 15분 → AT 상주 15분, 기존 4시간 마감·exit 평가 슬롯 유지 | fillwire는 USD-M 시세만 공급. 평가·상태·실주문은 AT 상주 루프 후보 | Binance USD-M 시세 (F), AT 내부 게이트·실행 | Go 포트 없음, AT 실행은 `KEEP` 범위 |

`at-toss-rankings-capture`, `at-naver-capture-*`, `at-perp-xvenue-snapshot`,
`at-binance-usdm-daily`의 운영 YAML은 위 AT 커밋의 추적 파일에서 확인되지
않았다. hk 8378이 pi 등록 목록에서 Toss 순위·Naver 캡처의 표면별 잡
이름·cron·시간대·입력·소비자와 유지 주기를 확인하면 재생 기준을 고정한다.
나머지 두 잡도 실제 등록을 확인한 뒤 인수한다.
`data-plane-*`은 추적 README에서 OCI 배포 제안으로 표기한다. 실제 등록이
있는 곳에서만 잡을 수정한다.

### KR movers 인수 게이트

`internal/krmovers`와 `fillwire kr-movers collect`가 `at-intraday-movers`의 Go 기록 경로다.
기본 모드는 `dry`이며, `shadow`는 비교용 JSONL만 쓰고 `write`는 명시적으로 선택해야
`public.invest_momentum_event_runs`와 `public.invest_momentum_event_snapshots`에 기록한다.
Python Dagu 등록이나 AT 스키마·grant는 이 경로가 바꾸지 않는다. AT가 소유한 역할과 표를
그대로 사용한다.

수집 표면은 KST 거래일의 NXT pre 08:00–08:50, 정규 KRX 09:00–15:30, NXT post와
KRX after 16:00–20:00이다. 정규 세 표면은 Naver의 상승·하락·거래대금 순위, NXT와
NXT post 두 표면은 Naver 우선이며 지원하지 않는 400/404에만 KIS 국내 순위로 대체한다.
KRX after는 Naver의 상승·하락·거래대금 세 표면을 기록한다. 각 surface의 run status,
닫힌 실패 사유, AT 키와 충돌 규칙, 최초 수신시각 및 축소된 `raw_payload` 계약을 유지한다.

`at-intraday-movers`를 중지하기 전에 다음을 별도로 완료한다.

1. 재조회할 수 없는 ranking의 Python·Go 병행 비교는 최대 12개 예정 slot 또는 60분 중
   먼저 닿는 범위까지만 수행한다. 두 경로가 같은 slot에서 각자 원천을 읽고, 원천별
   호출 예산에 양쪽 조회와 재시도를 함께 차감한다. 이 bounded window는 한 거래일
   전체 parity를 뜻하지 않는다.
2. `shadow` JSONL을 `fillwire kr-movers compare`로 AT의 해당 기간 행과 대조한다.
   이 명령의 paired verdict는 surface status 동등성, symbol-set Jaccard 0.9 이상,
   top-10 symbol overlap 9 이상만 강제한다. `rank_equal`, `rank_max_diff`,
   `change_rate_equal`, `trade_value_equal`, `market_cap_equal`은 보고 지표이며 verdict에
   포함되지 않고, `price`와 `volume`은 비교하지 않는다. 따라서 exit 0은 parity 승인이
   아니다. bounded-window 승인용 보고서는 manifest의 각 예정 slot × surface를 shadow와 AT의
   `invest_momentum_event_runs` 양쪽에서 확인하고, 누락·중복·예상 밖 기록이 0개인지,
   status와 reason이 일치하는지 검증해야 한다. 그 뒤 `invest_momentum_event_snapshots`의
   모든 row key와 rank, price, change amount/rate, volume, trade value, market cap, name,
   source, first-receipt 존재 및 slim raw payload를 직접 대조한다. 빈/error surface도
   runs 행으로 비교하며 snapshot 행 부재만으로 상태를 추정하지 않는다. NXT fallback
   출처와 시간 경계도 확인해 이 체크리스트와 비교 보고서를 함께 보존한다.
3. AT에 Go write가 활성화되어 있고 Go 자체 수집분으로 세 개의 연속 예정 slot이 실제
   AT 행에 저장된 것을 확인하기 전에는 Python Dagu 잡을 중지하지 않는다. 관측은
   point-in-time ranking이라 cursor나 backfill이 없다. 어느 경로의 slot이 빠졌거나
   Go 저장 검증을 못 하면 Python을 유지한다. Python 중지와 Go 단독 운영은 bounded-window
   비교가 아니라 이 세 번 연속 Go-owned commit 증거가 준비된 뒤 디자인 세션이 별도
   cutover 절차로 결정한다. 이 PR은 스케줄을 바꾸거나 write 모드를 활성화하지 않는다.

이 저장소에는 실제 AT run과 snapshot 행의 비교 fixture가 없어 bounded-window 실측 parity도
아직 검증되지 않았다. 허용된 로컬 증거는 fakes·fixture 기반 경계, 정규화, SQL idempotency
및 shadow/compare 테스트다. bounded-window 대조는 AT의 읽기 가능한 복제본과 양쪽 기록
경로가 준비된 인수 창에서 수행하고 결과를 cutover 결정에 첨부한다.

### 공급자별 공표 한도와 초기 수집 예산

예산은 pi의 **합산 수집 상한**이다. 확인한 계약 한도와 아래 값 중 작은 값을
적용하고, 타 프로세스 사용량을 먼저 뺀다. 미공개 표면의 숫자는 내부 상한이다.
허용 경로 또는 적용 한도가 불명확한 어댑터의 운영 예산은 확인 전 0이다.

| 키·공급자 | 공식 한도 또는 확인 범위 | pi 초기 수집 예산 |
| --- | --- | --- |
| K · KIS | 신규 고객 유량 공지와 계정별 적용치 확인. 저장소 `20/s`는 기존 설정값. WS 공식 등록 상한은 이 설계에서 미확인. [REST·웹소켓 유량 공지](https://apiportal.koreainvestment.com/community/10000000-0000-0011-0000-000000000001/post/d0d1a83f-6f8d-4437-9700-6d26702fd989), [API 문서](https://apiportal.koreainvestment.com/apiservice) | 승인된 REST 몫 안에서 최대 5회/초(가령 분봉·복구 3, 일봉·이벤트 2), 확인 전 증설 0. WS는 기존 공유 `registration_limit` 1–40 및 고정 슬롯 예약 적용 |
| T · Toss Open API | 클라이언트×그룹 단위. 초당 차트 20, `MARKET_DATA` 15, `RANKING`·`ASSET`·`ORDER_HISTORY` 각 5, `ACCOUNT`·`STOCK_ALL` 각 1. 실제 적용치는 헤더로 확인. [공식 유량 안내](https://openapi.tossinvest.com/openapi-docs/overview.md#rate-limits) | 차트 합계 2회/초(분봉·일봉·read-through 합산). 기타 승인된 조회 그룹 각 1회/초부터, 개인 잔고·이력 작업 몫 합산. 순위 인수의 독립 조회 2회/슬롯은 `RANKING` 그룹의 기존 예산 안에서만 허용 |
| B · KB | 공개 가이드·`IVS11560`에서 이 키에 적용될 숫자 미확인. [가이드](https://openapi.kbsec.com/guide_b2c), [API 목록](https://openapi.kbsec.com/apidoc_b2c) | 확인 후 최대 1회/초, 초기 운영 0 |
| H · NH PLUG | 공개 소개에서 적용 숫자 미확인. 현재 Go 어댑터는 mock 호스트만 허용. [NH 안내](https://www.nhplug.com/about-openapi) | mock 시간 필드·조회 검증 최대 1회/초. 운영 0, 실서버 허용과 별도 대조 뒤 재산정 |
| I · Kiwoom | 국내 조회 계좌·토큰 기준 5회/초, TR별 상세 한도 적용. [서비스 안내](https://openapi.kiwoom.com/intro?dummyVal=0) | 계약상 1회/초 전체, 각 TR 2초에 1회. 대량 수집 승인 및 게이트 전 운영 0. [내부 예산 계약](source-pool.md#sources) |
| U · Upbit 시세 | IP별 `candle`, `market`, `ticker` 각각 10회/초. `candle`에 분·일봉 합산. [요청 수 제한](https://docs.upbit.com/kr/reference/rate-limits) | `candle` 5회/초(분봉·복구 4, 일봉 1), `market`·`ticker` 각각 1회/초. Exchange `default` 공식 포켓당 30회/초, 보유·대사용 초기 포켓별 1회/초 합산 |
| F · Binance | Spot과 USD-M의 `exchangeInfo.rateLimits` 및 사용량 헤더 사용. USD-M 공식 응답 예시는 2,400 weight/분, kline 페이지 크기에 따라 1/2/5/10 weight. [Spot](https://developers.binance.com/en/docs/products/spot/rest-api), [USD-M](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data) | 상품별 IP 한도의 25% 이내에서 최대 300 weight/분씩. USD-M 펀딩 등 별도 제한도 같이 차감 |
| S · Naver 뉴스 검색 | 검색 API 25,000회/일. [검색 API 한도](https://developers.naver.com/products/intro/plan) | 5,000회/일과 1회/초를 동시에 적용 |
| N · Naver Finance | 뉴스 검색 할당량의 적용 대상과 다른 웹 표면. 공개 호출 한도 미확인. [Naver Finance](https://finance.naver.com/) | 허용 표면 호스트당 2초에 1회, 동시 1. 조건부 요청·캐시 사용. 인수 조회는 이 상한과 슬롯 마감 안에서 각각 실행 |
| D · DART | `020`은 일반적으로 20,000건 이상에서 발생하며 키 설정에 따라 다름. [OpenDART 공시검색](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001) | 2,000회/일, 1회/초. `020` 시 해당 키 수집 중단 |
| E · SEC | EDGAR 자동 조회 전체 10회/초, 여러 호스트 요청 합산. [SEC 공지](https://www.sec.gov/filergroup/announcements-old/new-rate-control-limits) | 전체 2회/초 이내, 연락처를 포함한 식별 헤더 사용 |
| X · KRX | 키당 10,000회/일. [KRX Open API 약관](https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO002.jsp) | 키당 1,000회/일, 1회/초. KOSPI·KOSDAQ 완전성 확인에 필요한 요청 우선 |
| P · 거래소 공지 | 공개 공지 웹 표면의 숫자 미확인. 시세 API 한도를 공지에 적용하지 않는다. [Upbit](https://upbit.com/service_center/notice), [Bithumb](https://feed.bithumb.com/notice) | 허용 호스트별 동시 1, 2초에 최대 1요청, 전체 피드는 주기당 한 번부터 |
| A · Alpaca | 피드·구독 플랜별 상이, 스크리너의 키 적용치 확인. [시세 플랜](https://docs.alpaca.markets/docs/about-market-data-api), [Movers](https://docs.alpaca.markets/reference/movers-1) | 확인 후 스크리너 1회/초, 20회/분 이하 |
| J · Finnhub | 상품별 키 한도 적용. [플랜](https://finnhub.io/pricing) | 승인된 플랜 이하 1회/초, 10회/분 |
| Z · Benzinga | 제품과 계약별 키 할당량 확인. [API 문서](https://docs.benzinga.com/home) | 확인 후 API 전체 1회/초, 동시 1. Pro 캡처는 기존 경로·주기 유지 |
| G · FnGuide | 공개 페이지 호출 수 미확인. [Company Guide](https://wcomp.fnguide.com/) | 기존 Python 상한 이내 1회/초, 동시 1부터 |
| V · TradingView | 현행 캘린더 표면의 공개 호출 수 미확인. [경제 캘린더](https://www.tradingview.com/economic-calendar/) | 허용 확인 뒤 1개 주기 실행, 동시 1, 요청 간 2초 |
| W · Toss 웹 순위 | Open API 그룹 숫자의 적용 범위 밖. [Toss 증권](https://www.tossinvest.com/), [공식 Open API 안내](https://home.tossinvest.com/ko/open-api) | 허용 표면별 5분 1회부터, 동시 1. 인수 조회 2회는 허용 근거와 별도 표면 예산이 확인될 때만 적용. 공식 API 표면이면 T 적용 |
| Y · 공개 일봉·마스터 | Yahoo 차트 및 Nasdaq 파일의 고정 숫자 미확인. KIS 정적 파일은 포털 게시 시각 제공. [Yahoo 약관](https://legal.yahoo.com/us/en/yahoo/terms/otos/index.html), [Nasdaq 심볼 파일](https://www.nasdaqtrader.com/Trader.aspx?id=SymbolDirDefs), [KIS 마스터](https://apiportal.koreainvestment.com/apiservice) | 허용 확인 뒤 Yahoo 1회/초, 마스터는 게시 창당 파일 1회, 조건부 요청 |
| Q · OKX·Bitget | 상품·경로·IP 단위 상이. [OKX 시장 데이터](https://www.okx.com/docs-v5/en/#rest-api-market-data), [Bitget 선물 시장 데이터](https://www.bitget.com/api-doc/contract/market/Get-Ticker) | 각 경로의 공표치의 25% 이내, 호스트 전체 1회/초부터 |

## 2. pi 프로세스와 쓰기 경계

- **기존 `fillwire serve` (제안 상한 384 MiB, `GOMEMLIMIT=280MiB`)**
  `[kis]` 세션과 hub 위에 `[kis_quotes]`, `[kis_futures]`, `[kis_book_tape]`
  및 기존 스트림을 둔다. 원시 프레임을 복제 구독하지 않고 fan-out한다.
  `[toss_ws]`도 여기서 한 연결로 유지한다. 수신 루프에서 DB/HTTP 응답을
  기다리지 않고 제한된 큐로 전달한다. 소비자 지연과 재시작 시 복구 위치를 기록한다.
- **기존 quote collector (제안 상한 384 MiB, `GOMEMLIMIT=280MiB`)**
  `market-tap`의 읽기·기록 로직을 재사용하는 하나의 상주 프로세스에 KR/US/선물
  REST 복구, Upbit·Binance 확정 봉, 일봉 타이머, 이벤트 폴 스케줄러, 차트
  read-through를 배선한다. 현재 `market-tap`은 KR/US writer 동시 구성이 불가하므로
  기존 플래그를 여러 프로세스로 켜는 대신 모듈을 분리해 한 프로세스에서 호출한다.
  짧은 타이머와 무거운 페이지 스캔은 큐와 동시성 한도를 분리한다.
- 예제 유닛은 각각 256 MiB다. 합계 768 MiB는 8 GiB 호스트의 제안 상한이다. 배포 중에는 기존
  유닛과 신규 유닛의 중복 기동을 피한다. 피크 동안 RSS, 재시작, 큐 깊이,
  수신 지연, 메모리 이벤트를 관측한다. 종목 확대 전에 일반 부하에서 RSS가 상한의
  75% 아래인지 확인하고, 초과하면 큐·배치·동시성부터 줄인다. Redis와
  Postgres는 프로세스 메모리와 별도로 관측한다. 테이프 미러는 운영 결정의
  `max_len=5000`을 사용한다.
- **공유 한도**는 기존 `internal/ratebudget`을 사용해 공급자·앱/계좌 또는 IP·
  API 그룹의 실제 한도 단위로 관리한다. quote collector 한 곳이 시장 REST
  요청과 재시도·페이지를 모두 차감한다. `serve`와 AT가 같은 키를 계속 쓸 때는
  합계가 한도를 넘지 않도록 서비스별 고정 몫을 먼저 배정한다. 겹치는 quota의
  소비자를 한곳으로 모으기 전까지 미사용 몫을 자동 차용하지 않는다. 토큰은
  gatewayd에서 읽고, 주문/계좌 경로가 쓰는 몫을 먼저 보호한다. 429·
  `Retry-After`·잔량 헤더에 따라 그룹을 멈추고 제한된 재시도로 재개한다.
- **Postgres 적재 로그인**은 fillwire 전체에서 `at_marketdata_writer` 권한을
  가진 동일한 전용 로그인 한 개를 쓴다. 시세 테이블별 SELECT/INSERT로
  제한하고 연결 수 합계는 4부터 시작한다. 마감 봉, 최초 수신, 출처·거래소·
  세션을 보존하고 `ON CONFLICT DO NOTHING`을 사용한다. 신규 GRANT·스키마·
  정정 정책은 AT 마이그레이션이 소유한다. Upbit 보유 종목 선택에 쓰는 기존
  범위 제한 read login은 그대로 분리한다. Upbit coverage 및 선물 쓰기
  범위는 실제 배포된 권한과 소비 계약이 확인될 때까지 켜지 않는다.
- **AT 소유 작업**에는 RSI 및 파생 분석, 원장·주문·제안·계좌·저널,
  정식 종목 등록, 이벤트/뉴스/리포트 및 리서치 전용 테이블의 적재·갱신이 포함된다.
  Go 이벤트 수집은 디스크 상한을 둔 재전송 큐를 거쳐 기존 AT 서비스 또는
  도메인별로 추가할 좁은 입력 계약에 전달한다. 큐는 ACK 뒤 커서를 확정하고,
  재시도 때 같은 출처·원천 ID·리비전을 보내며, AT가 기존 검증·멱등·
  권한을 적용한다. 비시세 Python 쓰기는 AT의 기존 서비스나 상주 소비자에
  남긴다. 대형 오프라인 분석은 desktop read-only 경로를 사용한다.
- 계좌·원장 관측은 공개 시세와 다른 큐, 권한, 보존 기간을 쓴다. Toss
  `personal:order`는 부분/완전 체결을 AT의
  `POST /trading/api/execution-ledger/fills/ingest`로 보낸다(하드룰 16).
  누적 체결량이나 주문 ACK만으로 체결 ID·수량·수수료를 만들어 내지 않는다.
  증거가 불충분하면 AT 대사 경로가 확정한다. AT의 기존 멱등키와 소스 검증,
  커밋·승인·킬 스위치를 보존한다. 계좌 스냅샷과 terminal 상태는 체결 ingest에
  보내지 않고 각 AT 서비스가 처리한다. P4와 다른 실주문 경로의 Go 재작성은
  범위 밖이다. 컨테이너 기동 절감은 기존 AT runner 상주화로 얻을 수 있다.

## 3. 오프라인 품질 비교와 전환

각 후보는 저장된 원문, 확정 REST 참조, Python 결과, 버전이 붙은
달력·종목군 목록으로 재생한다. 자료에 수신 시각과 요청 창을 함께 보존하고,
재생에서는 원래 시계를 사용해 적재 가능 시각을 비교한다. 실제 전환 직후의
지연은 운영 지표에서도 확인한다. 분봉은 최소 정상 거래일 3개와 휴장/조기 마감
또는 시간대 전환 사례, 재접속 중간 봉과 원천 장애를 담는다. 일봉은 최근 예상
거래일 5개와 다음 날 재조회 창을 포함한다. 이벤트는 정상일 및 갱신·페이지
누락·빈 응답 사례를 담고, 잦지 않은 원천은 저장된 분기 이벤트도 사용한다.

최소 기준은 다음과 같다. 측정 창·종목·오차 예외를 실행 전에 고정한다.

- 커버리지는 거래일·거래소·세션별 실제 대상 × 기대 슬롯에서 센다. 분봉은
  마감 후 10분에 거래가 확인된 슬롯의 99.9% 이상, 필수 종목·세션 조합은
  모두 겹쳐야 한다. 무체결·휴장·신규상장을 원천 증거로 분리하고, 양쪽 모두
  없는 슬롯도 분모에 둔다. 일봉은 정산 재시도 창까지 기대 확정 봉 100%다.
- 정확성은 같은 venue·session·수정 여부의 거래소 확정 REST를 기준으로
  가격 틱·수량을 대조한다. 거래소 참조를 얻기 어려운 표면은 동일 세션의
  지정 브로커 원천과 대조하고 참조 한계를 보고한다. 설명되지 않는 차이,
  열린 봉, 혼합 세션, 중복 키는 0건이다. Python 수치는 개선 전 기준선이다.
- 첫 기록의 마감 후 지연은 WS p95 10초 이하, REST 1분 레인 p95 90초 이하,
  기존 5분을 유지하는 레인 p95 6분 이하이며 기존 p95보다 악화되지 않아야
  한다. 일봉은 첫 예정 수집 창 시작 후 15분 이내 p95, 시장별 재시도 창까지
  완결한다. 이벤트는 원천에 보인 뒤 두 번의 목표 폴 주기 안에 p95로 도착한다.
- 정상 수집과 별도로 연결 끊김·재시작·페이지 실패를 재생한다. 복구 가능한
  참조 키 100%를 다음 두 폴 주기 또는 정해둔 재조회 창까지 회복한다.
  KIS 최신 페이지보다 오래된 국내 분봉은 과거를 읽을 수 있는 승인 원천이나
  저장본이 필요하다. 복구 불가 창은 지표와 경보에 남기고 대상 창의 전환을 보류한다.

비교 명령의 파일 이름과 시각은 예시다. 아래 `collection-compare`는 이
계획에서 추가할 명령이다. `manifest.json`에 기대 창·대상·참조 출처 및
갭 주입 내역을 넣고, `go.jsonl`과 `ref.jsonl`을 같은 정규화 형식으로
읽는다. 기존 도구의 DB 비교는 AT 읽기 전용 로컬 복제본에서 보조로 실행하며,
운영 DB 및 브로커 호출 없이 동일 파일을 판정할 수 있도록 필요한 입력 옵션을
추가한다.

```sh
# 기존 KR/US 도구, 파일 입력
kr-minute-compare -from 2026-12-01 -to 2026-12-03 -calendar calendar.json \
  -symbols 005930,000660 -venues KRX,NTX -fillwire-jsonl kr.jsonl -python-jsonl python-kr.jsonl
market-tap compare -shadow us.jsonl -python python-us.jsonl \
  -from 2026-12-01T09:00:00Z -to 2026-12-02T01:00:00Z
fillwire binance-bars compare -shadow ws.jsonl -ref reference.jsonl \
  -from 2026-12-01T04:00:00Z -to 2026-12-01T05:00:00Z -venues spot,usdm_futures -symbols BTCUSDT

# 추가할 파일 입력 및 판정. CASE는 아래 표의 비교 키
fillwire collection-compare -case "$CASE" -manifest manifest.json -candidate go.jsonl -reference ref.jsonl
```

| 비교 키·명령 | 합격 조건과 개별 인계 | 전환 후 정리할 Dagu |
| --- | --- | --- |
| `upbit-minute` 추가. 기존 `python3 scripts/compare-upbit-minute.py upbit.jsonl --from 2026-12-01T00:00:00Z --until 2026-12-01T01:00:00Z --market KRW-BTC`에서 보조 대조 | 기존 Python의 DB 입력을 파일로도 받을 수 있게 한다. REST 확정 분봉·quiet 분·갭 판정, `upbit_minute_collection_coverage` 및 squeeze-shadow 소비까지 비교 후 write | `at-upbit-1m` |
| `kr-minute`, `us-minute` 판정 + 위 기존 명령 | KR KRX/NXT를 개별 합격시킨다. US 정규·전후장·US_DAY의 실제 대상/세션을 따로 합격시킨다. KIS US_DAY와 Toss 통합 피드를 합쳐 커버리지를 부풀리지 않는다. 대체 경로 없는 세션이 있으면 그 잡은 유지 | `at-session-minutes-kr`, `at-session-minutes-us`, 시장별 |
| `futures-minute` 추가 | 주간·야간의 거래일 귀속, 롤오버 전후 계약, 공식 마감/휴장 및 재접속 갭 통과 뒤 research writer 인계 | `at-futures-minutes-day`, `at-futures-minutes-night`, 각각 |
| `daily-kr`, `daily-us`, `daily-crypto` 파일 판정. 기존 `fillwire daily-candles compare -market us -shadow us-daily.jsonl -calendar calendar.json -dsn-env AT_READ_DSN` 등은 복제본 대조 | KR 16:30 실행은 D-1까지, 익일 07:10에서 D 수록, US 조기 마감·DST, Upbit 09:00 경계·열린 행 충돌을 재생한다. 열린 행/정정이 INSERT를 막으면 AT 정정 경로부터 검증한다 | `at-batch2-daily-candles-kr`, `at-batch2-daily-candles-us`, `at-batch2-daily-candles-crypto`, 각각 |
| `daily-binance-usdm` 추가, 분봉은 기존 `binance-bars compare`와 `binance-minute` 판정 | 일봉 기존 compare의 Demo 대상 목록·세션 판정을 보강한다. Demo 일봉은 Demo REST 및 후보 점수 입력과 대조한다. 운영 Spot·USD-M 분봉은 독립 비교, 일봉 전환을 분봉으로 대체하지 않는다 | `at-binance-usdm-daily`만. 부록에는 Binance 분봉 삭제 대상 없음 |
| `movers-kr`, `movers-us`, `rankings-toss`, `capture-naver` 추가 | 시장·표면별 필수 스냅샷 100%, 원천 스냅샷과 순위·심볼 일치, 시간 경계와 누락 복구를 확인한 뒤 해당 AT 입력 소비자 전환 | `at-intraday-movers`, `at-us-intraday-movers`, `at-toss-rankings-capture`, 검증된 `at-naver-capture-*` 각각 |
| `naver-news`, `naver-disclosure`, `crypto-notice`, `official-events`, `dart` 추가 | 수집창에서 참조가 반환한 ID 100%, 출처·원천 시각·정정 버전 일치, 중복 0건. 공식 일일 재조회 및 Finnhub 실적까지 확인 후 해당 AT 소비자를 인계 | `at-kr-news-timing`, `at-naver-disclosures`, `at-crypto-notices`, `official-events-*`, `at-batch1-dart-0700`, `at-batch1-dart-1830`, `at-batch1-market-events-daily` 각각 |
| `kr-flags`, `krx-official`, `kr-market-daily` 추가 | 장중 거래 상태 변경·해제, 시장별 공식 행 수·합계·확정/미확정 및 장후 재시도, 잠정/확정 키를 검증하고 AT 적재 경로 전환 | `at-kr-trading-flags-intraday`, `at-kr-trading-flags-daily`, `at-krx-official-daily`, `at-kr-market-daily` 3종 각각 |
| `economic-calendar`, `benzinga-api`, `fnguide`, `ksd`, `naver-research` 추가 | 필수 ID·필드 100%, 분류·리비전·거래일·시간대 일치, 페이지 재시도 후 AT 소비 확인. 요금제별 데이터와 라이선스 범위 유지 | `at-economic-calendar-hourly`, 표의 Benzinga API 잡 6개, `at-fnguide-consensus`, `at-kis-ksd-dividends`, `at-naver-research`. `at-benzinga-pro-capture` 유지 |
| `symbol-master`, `perp-xvenue`, `data-plane-input` 추가 | 신규/상폐·코드 재사용·시장 분류, 파생상품 계약/기준시각, 파티션별 manifest와 원천·수정 여부를 재생. 신규 마스터 소비 및 연구 결과 확인 | `KEEP`으로 판정된 universe/마스터 잡만 인수. 연구 전용 `at-perp-xvenue-snapshot`과 `data-plane-*`은 Go 전환 없이 pi 정기 실행 여부를 8377 판정으로 정리 |
| `toss-fills` 추가 | 계좌·주문·체결 ID, 수량·수수료·수신/적재 시각을 WS와 확정 이력으로 대조. 부분 체결 여러 건, 재접속 중 체결, 응답 유실·중복 재생 후 누락/중복 0건과 AT ingest ACK 확인 | `at-toss-fill-poll`, AT 서비스의 REST 복구가 상주 경로에서 입증된 뒤 |
| `holdings`, `terminal-reconcile`, `ledger-reconcile` 추가 | 계좌별 시점·페이지·현금/수량·통화, 만료/취소 상태 및 원장 미결·체결 근거를 같은 캡처로 대조. 차이·중복 0건, 입력 실패 시 AT 커밋 동작을 기존과 동일하게 검증 | `at-scoring-holdings-kr`, `at-scoring-holdings-us`, `at-scoring-holdings-upbit`, `at-account-value-snapshot`, `at-terminal-reconcile`, `at-batch2-execution-ledger-reconcile`는 해당 AT 상주 소비 전환 뒤 교체. AT 저장·대사 경로 존속 |
| `p4-schedule` 추가, AT 오프라인 시계·기존 실행 로그 재생 | 같은 15분 슬롯, 4시간 봉 마감·exit 평가·재시작 동작, 한 슬롯당 한 실행과 기존 차단/주문 의도 일치. 주문 송신 없이 검증 | 현재 P4 TREND 15분 배치 트리거만, AT 상주 루프가 인수한 뒤. 평가 watchdog 유지 |

이 절의 상주 writer·잡 인계는 `KEEP`에 적용한다. `ON-DEMAND`는 실제
board/MCP 요청을 캐시 적중·미적중·공급자 오류로 재생해 신선도와 지연을
확인한 뒤 스케줄을 정지한다. `RETIRE`는 인벤토리의 독자 대조와 보존 자료
확인 뒤 스케줄을 정리한다.

파일 판정 뒤 설정과 커서를 백업한다. 확정 REST 등으로 재조회 가능한
작업은 Python 스케줄을 정지하고 실행 종료를 확인한 뒤 Go writer 또는
AT 소비자를 활성화한다. 마지막 커서부터 인수 창을 재조회한다.

순위처럼 **재조회할 수 없는 관측**은 Python과 Go가 같은 예정 슬롯에 원천을
각자 호출한다. 병행은 최대 12슬롯 또는 60분 중 먼저 닿는 한도까지 진행하며,
원천별 한도에서 두 경로의 페이지·재시도를 모두 차감한다. 두 독립 조회를
슬롯 마감 전에 수용할 권한과 여유가 확인되지 않으면 Python이 계속 수집한다.

- 두 수집기는 원문·디스크 큐·ACK·체크포인트를 각각 보존한다. AT 입력 서비스는
  `(출처, 표면, 예정 슬롯)`으로 스냅샷 한 건을 저장한다. 두 번째 캡처는
  본문이 달라도 중복으로 ACK한다. AT는 각 캡처의 생산자(`python`·`go`)와
  실제로 저장한 캡처의 생산자·ID를 구분해 남긴다. ACK 유실 시 동일 키로
  재전송하고 기존 저장 영수증을 확인한다.
- Python 중지는 **Go 자체 캡처**가 연속 3슬롯에서 원문·영속 ACK·체크포인트를
  갖고 AT 저장 행이 확인되며, 그 3슬롯 안의 최소 1건이 **Go 원문으로
  정식 AT 적재 경로에서 커밋된 행**일 때만 허용한다. 저장 영수증의
  캡처 ID·생산자를 정식 행과 대조한다. 중복 ACK는 Go 수신 증거로만
  인정한다. Python만 포착했거나 증거가 불완전한 슬롯은 연속 횟수를
  0으로 되돌린다. 기한까지 조건을 충족하지 못하면 Go 후보를 끄고
  Python 스케줄을 유지한다. Python 중지 전후에도 Go는 같은 수집
  동작과 주기를 유지한다. 롤백은 Python 스케줄을 다시 켜고 이미 캡처된
  원문만 재생한다.
- 오프라인 인수 재생은 ① 전송 직전·직후 Go 종료와 Go ACK 미완료 시
  Python 캡처·AT 행 1건·Go 연속 횟수 초기화, ② Python 실패 시 Go 캡처와
  AT 행 1건 및 Go 횟수 증가, ③ 양쪽 성공 시 AT 행 1건·양측 ACK 및
  생산자 기록, ④ Python 단독 성공 시 스케줄 유지, ⑤ Go 연속 3슬롯과
  Go 정식 커밋 증거 확인 후 Python 중지와 다음 슬롯의 Go 단독 포착을
  확인한다. ⑥ Python이 세 슬롯 모두 먼저 저장하고 Go는 중복 ACK만 받는
  경우 Python이 계속 실행되어야 한다. 같은 Go 원문을 동일 스키마·제약을
  쓰는 오프라인 AT의 빈 슬롯에 넣어 INSERT 실패를 재현하고, 그 동안
  Go 생산자의 정식 저장 영수증이 생기지 않는지 확인한다.
- 연속 스트림은 기존 구독과 Go 수신을 짧게 병행하고, 공통 체크포인트 뒤
  Go의 다음 프레임 수신과 영속 저장이 확인된 후 기존 경로를 해제한다.
  병행 구독 예산을 확보할 수 없는 표면은 기존 수집을 유지한다.

첫 인수 창의 신선도·ACK·gap을 확인하고 정지한 잡 정의와 전용 Python
수집 코드를 정리한다. 장애 복원에는 큐에 실제로 보존한 원문만 동일 키로
재생한다. 정정·재조회는 AT 소유 경로를 사용한다. `at-rsi-5m`은 분봉
전환 뒤 동일 입력 창을 읽고 점수를 계산하는지 확인한다.

## 4. 수집 품질과 부하 개선

- 거래소·정규 세션 키가 붙은 공통 대상 스냅샷에 고정 종목, 보유 종목, 거래대금
  상위, 장중 급등락과 승격 TTL을 합친다. KIS 세션 하나에서 주식 체결을
  분봉·시세·tape에 전달한다. `fills`, `books`, 선물·안전 여유를 먼저
  예약하고, 남은 등록을 핵심 종목에, 나머지를 REST에 배정한다.
  [공유 구독 계약](kis-book-tape.md)
- `sourcepool`의 단위는 시장·venue·session이고 배분 항목은 종목×겹치지
  않는 시간 창이다. 정상 수집은 종목, 큰 복구는 거래일로 나눈다. `Runner`의
  잔여 한도 가중치와 실패 재배분을 쓰고, 미완료 창을 다음 원천과 체크포인트에
  넘긴다. KIS를 기준으로 공급자·호스트·풀별 최소 60개 중첩 분에서
  원주가 OHLC 틱·거래량 전부 일치, 참조 누락·오류 0건을 통과시킨다.
  Kiwoom Stage 2 승인, KB 종목 분류 및 gatewayd 제공자, NH mock 시간 형식과
  실서버 별도 허용이 선행한다. Toss는 현재 Go 계약상 US 정규장만 분할한다.
  NXT, US_DAY, 선물은 해당 세션 데이터가 증명된 후보만 확장한다.
  회전 교차 검사에서 3회 연속 불일치하면 해당 원천을 풀에서 빼고 복구한다.
  [풀 계약](source-pool.md)
- 일봉의 정산 창과 분봉 소켓 마감을 기준으로 REST는 처음부터 긴 범위를
  스캔하기보다 비어 있는 창부터 채운다. 슬롯 용량은 `예산 × 주기 ÷ 종목당
  예상 페이지`를 상한으로 잡고, 재시도 여유를 뺀 뒤 승격 수를 결정한다.
  차트 API는 동일 키 요청을 합치고 DB 우선 조회 후 시장의 기존 limiter로
  빈 구간을 보충한다. 호가나 신고가 순위의 포착 주기를 줄일 때도 원천·세션
  범위를 유지한다. [차트 API](chart-api.md)
- 이벤트 폴 스케줄러는 하나의 goroutine이 달력, 다음 실행 시각 및 작업별
  watermark를 관리하고, 제한된 worker가 요청한다. DART·Naver 공시,
  뉴스·코인 공지, KRX 공식 일별, 거래 플래그와 movers에 같은 재실행 규칙을
  적용한다. source 쿼리·페이지가 같으면 한 요청으로 합치고, 서로 다른
  원천 이벤트는 고유 출처를 갖고 도착한다. 빈 정상 응답은 성공한 관측으로,
  실패·제한은 재시도할 창으로 체크포인트에 기록한다. 연속 결손은 짧은
  이벤트 폴을 막지 않도록 별도 복구 큐로 넘긴다.

## 5. 구현·인수 티켓 순서

번호는 제안 순서다. 각 항목은 독립 PR 한 개이며, 뒤에 적은 수용 증거로
완료를 판단한다. 설계 세션은 hk 8377의 `KEEP` 범위만 구현 티켓에 넣고,
`ON-DEMAND`는 요청 경로 검증, `RETIRE`는 잡 정리 항목으로 넘긴다.

| 순서 | 저장소 / 제안 grade·tier | PR 결과와 수용 증거 |
| --- | --- | --- |
| 1 | fillwire · A+ / T2 | 상주 모듈·한도·공통 파일 비교 골격. 동일 키 예산 합산, 큐 상한·재시작, 달력/기대 키 분모·주입 갭을 고정 fixture로 검증 |
| 2 | auto_trader · A / T2 | Upbit coverage 및 기존 소비 계약과 writer 권한을 확인하고 필요한 grant만 이관. 동일 창 소비 결과 검증 |
| 3 | fillwire · A+ / T2 | Upbit 마감 봉과 coverage 상주화 및 오프라인 통과. `at-upbit-1m` 인수·롤백 증거, 중복 폴 제거 |
| 4 | fillwire · A+ / T2 | KR KIS 세션 fan-out·REST gap 및 KR Dagu 인수. hk 8206의 기존 rollout과 조정 |
| 5 | fillwire · A+ / T2 | US 정규/전후/주간 세션의 창 보전, 시장별 비교와 US Dagu 인수 |
| 6 | fillwire · A+ / T2 | 선물 주·야간 writer 및 계약/거래일 복구. 권한이 빠져 있으면 AT 마이그레이션 항목 2의 범위와 별도 PR로 선행 |
| 7 | fillwire · A+ / T2 | KR·US·Upbit 일봉 상주 타이머, 시장별 인수·열린 행 검증 |
| 8 | fillwire · A+ / T2 | Binance Demo 일봉과 운영 Spot/USD-M 분봉 상주화·한도 분리. Demo 일봉만 해당 Dagu 정리 |
| 9 | fillwire · A+ / T2 | Toss US 정규장 풀 및 chart read-through 공유 예산. sourcepool 오프라인 통과와 장애 재할당 확인 |
| 10 | fillwire · A+ / T2 | KB·Kiwoom KR 풀 배선. gatewayd, KB 분류, Kiwoom Stage 2, 공급자별 통과까지 개별 비활성화 |
| 11 | fillwire · A+ / T2 | NH mock 계약 확인과 별도 허용 후 KRX/NXT 전환 후보. 운영 호스트 검증 전 운영 분담 0 |
| 12 | auto_trader · A+ / T2 | 이벤트·마스터 인수 계약, 슬롯별 멱등 스냅샷·생산자별 영속 ACK·정식 저장 영수증과 기존 AT 권한 검증 |
| 13 | fillwire · A / T2 | 이벤트 스케줄러의 Naver 뉴스·공시/DART/SEC/Finnhub/거래소 공지. 중복 요청 통합과 일일 재조회 인수 |
| 14 | fillwire · A / T2 | KR/US movers·KR 거래 플래그·KRX/시장 스냅샷과 독립 캡처 인수 재생. Toss 순위와 Naver 캡처는 hk 8378에 cron·시간대·유지 주기가 기록된 뒤 포함 |
| 15 | fillwire · A / T2 | Benzinga API·경제 캘린더·FnGuide·KSD·Naver 리포트 입력을 이벤트 스케줄러로 이동 |
| 16 | fillwire · A / T2 | 운영 `KEEP` 마스터 입력 인수. 연구 파일은 이미 수집하는 시세가 있는 경우 재사용하고 AT 파티션/health 결과를 대조 |
| 17 | auto_trader · A+ / T2 | Toss 체결 HTTP ingest 계약 확인. 기존 멱등 식별자와 재접속 REST 증거의 승인 경로를 고정하고, 필요한 경우에만 서비스 입력 확장 |
| 18 | fillwire · A+ / T2 | Toss WS 정상 체결을 AT ingest로 전달, 재접속 이력과 ACK 재전송 검증 뒤 `at-toss-fill-poll` 인수 |
| 19 | auto_trader · A+ / T2 | 보유·평가액과 terminal/full reconcile의 상주 AT 소비 경로. 읽기 증거 계약과 기존 커밋 게이트를 fixture로 검증 |
| 20 | fillwire · A+ / T2 | 계좌·주문 이력 읽기 전용 goroutine. 계약에 맞는 종목·계좌별 snapshot 전송과 공유 예산 검증 후 AT 잡 교체 |
| 21 | auto_trader · A+ / T2 | P4 TREND 15분 트리거만 기존 AT 서비스 안에서 상주화. 같은 슬롯·의도·차단 및 기존 주문 라우팅 검증 |
| 22 | auto_trader · A / T2 | 시장·도메인별 인수 증거가 있는 기존 Dagu 정의와 전용 fetch 코드 정리. 활성 배치의 타이머·watchdog·적재 소비자를 함께 대조 |

현황 근거는 [serve 배치](serve-cutover.md), [KR writer](kr-minute-writer.md),
[Upbit writer](upbit-minute.md), [US REST](market-tap.md), [일봉](daily-candles.md),
[Binance 분봉](binance-bars.md), [Toss 주문 WS](toss-ws-shadow.md) 및
[AT 원장 계약](https://github.com/mgh3326/auto_trader/blob/50a157428/docs/agent-contracts/broker-and-ledger-contracts.md)이다.
