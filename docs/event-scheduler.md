# 이벤트 스케줄러 (`event-scheduler`)

hk 9599. auto_trader에서 Python 컨테이너로 반복 실행하던 시장·이벤트 수집을
fillwire Go 상주 수집기로 옮기는 첫 조각입니다. 상주 루프·소스별 주기·공급자
예산·체크포인트·writer 역할·상태 엔드포인트를 `cmd/event-scheduler`와
`internal/eventscheduler`에 두고, 첫 소스로 암호화폐 거래소 공지
(`crypto_notices`)를 구현했습니다. **모든 소스는 설정에서 기본 꺼짐이고**,
기본 설정으로는 어떤 HTTP 요청도, DB 쓰기도 하지 않습니다.

## 왜 별도 `cmd/event-scheduler`인가

기존 상주 바이너리(`fillwire serve`, `market-tap`, `chart-api`)는 KIS/시세
스트림·WS 수명주기나 API 서버에 강하게 묶여 있습니다. 이벤트 스케줄러는
시세 소켓과 무관하게 자기 소스 목록·주기·체크포인트·writer 연결을 갖고
독립적으로 재시작/비활성화되어야 하므로 별도 명령으로 둡니다. `internal/eventscheduler`의
소스 계약(`Spec{Name, Interval, Source}`)은 다음 소스(hk 9602, 9603)를
같은 루프와 체크포인트 스키마에 추가할 수 있게 작습니다. hk 9602에서 US
장중 movers의 Alpaca·Benzinga 소스를 추가했습니다.

## 구성 요소

| 요소 | 위치 | 내용 |
| --- | --- | --- |
| 명령 | `cmd/event-scheduler` | 기본 실행 `event-scheduler -config FILE`, `event-scheduler compare …` |
| 프레임워크 | `internal/eventscheduler` | 소스별 ticker 루프(단일 비행), 체크포인트 Store, `/healthz`, 설정 검증 |
| 체크포인트 스키마 | `internal/eventscheduler/migrations/20261221000100_event_scheduler.sql` | Goose 마이그레이션. fillwire 소유 스키마 `fillwire_scheduler.checkpoints` |
| 첫 소스 | `internal/cryptonotices` | Upbit·Bithumb 공지 정규화·리비전·writer·비교 |
| KR 거래 상태 플래그 | `internal/krtradingflags` | KIS master·Naver status 파서·writer·비교 (hk 9632) |
| Toss 심볼 master | `internal/tosssymbolmaster` | KR·US 활성 유니버스의 Toss 종목 정보·시세 조회, AT master 갱신, market-cap gap-fill |
| KRX 공식 일별 통계 | `internal/krxofficialdaily` | KRX Open API 읽기·엄격한 행 검증·기본 dry-run·같은 트랜잭션 기록 |
| FnGuide 컨센서스 | `internal/fnguide` | CompanyInfo 파서·정확한 십진수 사실·append-only writer·비교 (hk 9671) |
| 기록자 역할 | `at_marketdata_writer` | 시세 writer 계약(hk 7488)과 같은 전용 로그인. 모든 연결이 `SET ROLE` 후 `current_user`를 확인하고 아니면 기동 거부 |
| 공급자 예산 | `internal/ratebudget` | 호스트별 `0.5 req/s`, burst 1, `ResearchShare=1`. Upbit `api-manager.upbit.com`, Bithumb `api.bithumb.com`, Bithumb `feed-api.bithumb.com` 각각 별도 공급자 키 |

체크포인트는 AT 테이블이 아니라 fillwire가 소유한 `fillwire_scheduler.checkpoints`
(`source` PK, `cursor jsonb`, `last_attempt_at`, `last_success_at`, `last_error`,
`consecutive_failures`, `updated_at`)에 씁니다. `checkpoint_dsn_env`의 fillwire
로그인으로 연결하며 이 연결에는 `SET ROLE`을 하지 않습니다. `cursor`는 소스가
정한 JSON 객체이고, 성공/실패 모두 마지막으로 받은 커서를 남기며 실패는
`consecutive_failures`를 올리고 `last_error`에 닫힌 코드를 남깁니다. 체크포인트를
읽지 못하면 그 주기는 소스를 폴하지 않고 실패로 기록합니다.

## 설정

```toml
# 기본값: 소스는 꺼짐. 값이 없으면 아래 기본값을 씁니다.
health_listen = "127.0.0.1:8793"
writer_dsn_env = "AT_MARKETDATA_WRITER_DSN"          # at_marketdata_writer DSN 환경변수 이름
writer_role = "at_marketdata_writer"
checkpoint_dsn_env = "FILLWIRE_EVENT_SCHEDULER_DSN"  # fillwire_scheduler 스키마 DSN 환경변수 이름
kr_targets_url = "https://at.example/trading/api/research-minutes/targets?market=kr"
kr_targets_token_env = "RESEARCH_MINUTES_INGEST_TOKEN"
kr_targets_token_header = "X-Research-Minutes-Ingest-Token"

[sources.crypto_notices]
enabled = false     # 기본 false. true일 때만 수집
interval = "5m"     # 최소 30s. 목표 2m는 정책·부하 확인 뒤 조정
pages = 5           # 1..20 (auto_trader 기본 5) Upbit 조회 페이지 상한

[sources.us_movers]
enabled = false     # 기본 false. true일 때만 Alpaca·Benzinga 순위를 수집
interval = "2m"     # 정규장 주기; pre/post는 5m, XNYS 조기 폐장 반영
calendar_file = "market-calendar.json" # marketminute calendar JSON

[sources.kr_news]
enabled = false
interval = "5m"

[sources.kr_trading_flags_kis_master]
enabled = false     # 기본 false. 평일 07:00–07:59 KST 일 기준값
interval = "5m"     # 폴링 주기. 5분을 넘게 설정해도 5분으로 낮춤(창 안 재시도 보장)

[sources.kr_trading_flags_naver_intraday]
enabled = false     # 기본 false. 평일 09:00–15:59 KST 10분 간격 보조
interval = "10m"
page_size = 500     # 1..1000, Naver status pageSize

[sources.kr_investor_flow]
enabled = false     # 기본 false. 평일 18:10 KST Naver 투자자 추세 수집
write = false       # 기본 false. true일 때만 investor_flow_snapshots upsert

[sources.fnguide_consensus]
enabled = false     # 기본 false. 평일 16:40 KST FnGuide CompanyInfo 수집
write = false       # 기본 false. true일 때만 financial data append-only 기록

[sources.krx_official_daily]
enabled = false     # 기본 false. true일 때 KRX Open API 조회
write = false       # 기본 false. true여야 AT 테이블에 insert-only 기록

[sources.toss_symbol_master]
enabled = false     # 기본 false. 평일 07:20 KST 수집
write = false       # 기본 false. true일 때만 AT 종목 master와 valuation을 갱신
gatewayd_url = "https://gatewayd.example" # Toss read token을 제공하는 gatewayd
gatewayd_token_env = "GATEWAYD_FETCH_TOKEN" # gatewayd bearer 값이 담긴 환경변수 이름
```

알 수 없는 키, 잘못된 타입, 30초 미만 주기, 1..20 밖 `pages`, 1..1000 밖 `page_size`는 설정 거부(종료 코드 78)입니다.
`[sources.crypto_notices] enabled = true`로 켠 경우에만 DSN 두 개를 요구하고
writer/체크포인트 연결을 엽니다. 꺼 둔 상태에서는 DSN이 없어도 상태 포트만 열고
`/healthz`를 제공합니다.

US movers를 켜면 `calendar_file`이 필요합니다. 수집기는 04:00–20:00 ET의
XNYS 세션에서만 요청하며 정규장은 `interval`(기본 2분), pre/post는 5분
간격으로 체크포인트 루프를 조정합니다. 주말·휴장일·세션 밖에서는 공급자
요청과 행 쓰기를 하지 않습니다. 장중 행은 AT 소유의 기존
`public.invest_momentum_event_runs`와 `public.invest_momentum_event_snapshots`
에 넣으며 스키마나 grant를 바꾸지 않습니다.

이 소스는 hk 9602 결정에 따라 Alpaca와 Benzinga만 연결합니다. Alpaca는
`ALPACA_DATA_API_KEY_ID`/`ALPACA_DATA_API_SECRET_KEY` 쌍을 먼저 쓰고 둘 다
없을 때 `ALPACA_PAPER_API_KEY`/`ALPACA_PAPER_API_SECRET` 쌍으로 대체합니다.
첫 쌍이 일부만 설정되면 대체하지 않고 `source_unavailable`을 기록합니다.
Benzinga는 `BENZINGA_API_KEY`를 읽습니다. 값은 출력하거나 로그에 쓰지
않습니다. 키가 없으면 해당 소스·면을 `error`/`source_unavailable`로 남기며
빈 순위로 취급하지 않습니다.

표면은 `us:alpaca_screener:<session>:<side>`(up/down/active)와
`us:benzinga_market_movers:<session>:<side>`(up/down)입니다. 거래일은 ET
날짜, 시장은 `us`, 거래 유형과 market_type은 `US`입니다. 제공하지 않은
값은 NULL과 닫힌 `field_reasons` 사유로 남깁니다. 거래대금은 공급자 값이
없으면 같은 행의 가격×거래량을 정확한 십진수로 계산하고
`raw_payload.trade_value_basis`로 근거를 표시합니다. 자산 분류는
`us_symbol_universe`에서만 유도합니다. 행과 run 상태는 기존 writer의 단일
트랜잭션·충돌 시 no-op 규칙을 사용합니다.

이 PR에는 한 세션 전체를 채운 독립 후보 DB와 Python 기준 DB가 없으므로
실제 세션 비교 결과를 만들지 않았습니다. 비교 전환은 독립된 DB 스냅샷을
사용해야 합니다. 동일 테이블을 한 번만 읽으면 작성 주체를 구분할 수 없어
그 결과는 전환 증거가 아닙니다. 본 PR은 Dagu 등록을 변경하지 않습니다.

### 한국 네이버 뉴스

`[sources.kr_news]`는 기본 꺼짐이고 기본 주기는 `5m`입니다. 켜면
`GET /trading/api/research-minutes/targets?market=kr`에서
대상 종목을 읽습니다. `RESEARCH_MINUTES_INGEST_TOKEN`을
`X-Research-Minutes-Ingest-Token` 헤더로 전달합니다. API가 holdings, watch,
당일 최초 수집 종목의 우선순위와 상한 30을 계산합니다.

`kr_news`는 Naver `mainnews` feed 및 대상 종목별 item news를 저장합니다. 집계 기사는
활성 `kr_symbol_universe` 회사명을 longest-match해 연결합니다. AT writer role의
기존 테이블 전체 `SELECT` 권한을 사용합니다. 기사 행은 `news_articles`, 심볼
연결은 `symbol_news_relevance`와 `news_article_related_symbols`에 저장합니다.
최초 수신 시각은 첫 INSERT에서만 설정하고, `revised_at`은 실제 내용이 바뀔 때만
갱신합니다. 한국 시각의 원문 발행 값과 UTC 값, 정밀도를 보존합니다.

`event-scheduler compare-news`는 뉴스 행과 링크를 비교하고 접수 시차를 보고합니다. JSON의
`links_judged_only_in_reference`는 기준 DB에서 `confirmed` 또는 `excluded`로 판정됐고 후보 DB에서
`pending`인 링크 수입니다. 이 링크 상태 차이는 parity 차이로 세지 않습니다. 다른 상태 불일치는
`symbol_news_relevance` 차이로 보고합니다. `first_received_at_lag`와 `first_seen_at_lag`는 양쪽에
값이 있는 대응 행의 후보 시각에서 기준 시각을 뺀 초 단위 시차 요약(`count`, `min_seconds`,
`p50_seconds`, `p95_seconds`, `max_seconds`)이며, 값이 없으면 해당 블록을 생략합니다.

별도의 읽기 전용 비교 role은
`news_articles` 전체와 `symbol_news_relevance`의 `article_id, market, symbol, feed_source,
status, first_seen_at, hints`, `news_article_related_symbols`의 `article_id, market,
symbol, display_name, source, matched_term, score, rank, relation_type, raw,
relation_evidence, created_at`
열을 읽을 수 있어야 합니다. Naver 뉴스의 전환 증거는 별도 Python 기준 DB와 Go 후보 DB의
전체 KST 날짜 비교입니다.
예: `event-scheduler compare-news -from 2026-12-21T00:00:00+09:00 -to 2026-12-22T00:00:00+09:00 -python-dsn-env PYTHON_NEWS_DSN -go-dsn-env GO_NEWS_DSN -role news_compare_reader`.
두 피드의 윈도우 내 관측이 모두 있어야 coverage가 complete입니다. `n.news.naver.com`의 정규 URL 중복은 `canonical_duplicates`에 표시되고 parity를 통과하지 못합니다.

### 네이버 종목별 공시 (hk 9635)

`[sources.naver_disclosures]`는 기본 꺼짐입니다. 켜면 KR 뉴스와 같은
`kr_targets_url` 및 토큰으로 대상 종목을 읽고, 평일 07:30–20:00 KST에
5분 간격으로 공시를 조회합니다. 요청은 공유 Naver 게이트에서 0.5초 간격으로
제한되며, 다른 소스와 함께 사용할 때는 두 요청 중 더 긴 간격을 적용합니다.

종목별 체크포인트의 `head`는 완료한 스캔의 최신 접수 시각입니다.
첫 조회 전에만 DB의 최신 접수 시각을 기준으로 삼습니다. 최초 삽입 전에는
이 기준 시각을 먼저 기록합니다. 기존 행이 없는 종목의 첫 조회가 목록 끝에
도달하면, 삽입 직후 체크포인트 저장이 실패해 재시작할 때도 목록 끝까지
다시 읽습니다. 최초 조회가 5페이지를 모두 채워 이력을 잘랐을 때만 가장
오래된 접수 시각을 복구 기준으로 기록합니다. 재시작 시 그 시각보다 오래된
행은 제외하고, 같은 시각의 행은 포함합니다. 앞선 주기에 빈 목록으로 확인한
종목은 이후 5페이지 한도에 닿으면 공백을 열고 목록 끝까지 복구를 시도합니다.

체크포인트 연결과 공시 writer 연결을 같은 순서로 잠급니다. 체크포인트
연결이 끊겨도 기존 writer가 끝날 때까지 다른 주기는 시작하지 않습니다.
두 DSN은 PostgreSQL에 직접 연결하거나 세션 단위 풀을 사용해야 합니다.

평상시에는 `head`보다 엄격히 오래된 행이나 20행 미만 페이지까지 최대 5페이지를
읽습니다. 상한에 닿으면 이전 `head`를 공백의 시작점으로 보존합니다.
기존 행이 없는 종목에서 5페이지를 채우면 `history_truncated`를 기록합니다.

공백은 마지막 시도로부터 60분을 초과하면 첫 페이지부터 최대 25페이지로
재시도합니다. 깊은 스캔이 실패하면 기존 공백을 유지하며, 60분 동안
평상시 스캔을 계속합니다. 한 주기에는 총 400페이지를 요청하고, 남은 종목을 다음 주기
맨 앞에 배치합니다. 대상에서 빠진 종목은 조회하지 않으며, 체크포인트는
공백 유무와 관계없이 계속 보관합니다. 다시 대상에 포함되면 저장된
기준 시각부터 수집을 재개합니다.
실패한 종목의 스캔은 롤백하고 다음 종목을
처리합니다. 성공한 종목의 행을 먼저 커밋한 뒤 체크포인트를 갱신합니다.

공시 행은 `public.market_events`에 삽입하며, 같은 제공자 키의 기존 행과
`first_received_at`은 그대로 보존합니다. DART 접수번호는 동일 종목과 KST 날짜,
NFKC 및 공백을 정규화한 제목이 저장된 DART 공시 한 건과 일치할 때만 기록합니다.
`/healthz`의 `last_summary`에는 `open_gaps`, `unresolved_gaps`,
`symbols_deferred_by_budget`, `symbol_errors`와 해당 주기의
`gap_unresolved`, `history_truncated`, `failed_symbols` 목록이 표시됩니다.

섀도 실행 후 서로 다른 AT 기준 DB와 Go 후보 DB를 읽기 전용 역할로 비교합니다.
역할에는 `market_events`와 `market_event_revisions`의 조회 권한이 필요합니다.
비교 구간은 각 행의 최초 수신 시각 기준이며, 양쪽의 구간 내 관측이 있어야
coverage가 complete입니다.

```sh
event-scheduler compare-naver-disclosures \
  -from 2026-12-21T00:00:00+09:00 -to 2026-12-22T00:00:00+09:00 \
  -python-dsn-env PYTHON_EVENTS_DSN -go-dsn-env GO_EVENTS_DSN -role events_compare_reader
```


### Toss KR·US 심볼 master와 market cap

`[sources.toss_symbol_master]`는 AT의 Toss 심볼 master 동기화 동작을
fillwire로 옮긴 소스입니다. 평일 07:20 KST에 활성
`kr_symbol_universe`와 `us_symbol_universe` 심볼을 각각 200개씩 나눠
`GET /api/v1/stocks`와 `GET /api/v1/prices`로 조회합니다. gatewayd 토큰은
기존 Toss read 경로로 가져옵니다. 이 요청은 Toss `STOCK`(최대 5 TPS)과
`MARKET_DATA`(최대 15 TPS) 그룹을 각각 4 TPS·10 TPS로 제한합니다.
마스터 갱신 열은 AT의 Toss master 서비스와 같고, US
`is_common_stock`은 NULL일 때만 Toss의 `is_common_share` 값으로 채웁니다.

`enabled`와 `write`는 기본 `false`입니다. 꺼져 있으면 provider 요청과 DB 연결을
만들지 않습니다. `enabled = true`만 두면 상태 수집은 하지만 쓰지 않으며,
`write = true`를 함께 켜야 AT writer role로 master와 valuation을 갱신합니다.
쓰기 시작 전에 `at_marketdata_writer` role, `public` schema, KR·US universe의
필요한 SELECT/UPDATE 열, valuation의 SELECT/INSERT/UPDATE/DELETE 열 권한과
id sequence의 USAGE를 검사합니다. 필요한 권한이 없으면 provider 요청 전에
시작을 거부합니다.

market cap은 `shares_outstanding × lastPrice`를 정확한 십진수로 계산합니다.
같은 market/date/symbol에 다른 source 행이 이미 있으면 해당 Toss valuation을
건너뜁니다. 적격 Toss 행을 upsert한 뒤 같은 market/symbol/source의 더 오래된
Toss 행만 삭제해 최신 행 하나를 유지합니다. master 갱신과 market-cap 쓰기는
`write`가 명시된 경우에만 실행됩니다. scheduler cursor에는 마지막 수집 KST
날짜를 저장해 재시작 후 같은 날 중복 실행을 막습니다.

픽스처 parity 검사는 다음 명령으로 실행합니다.

```sh
GOMAXPROCS=4 go test -p 2 ./internal/tosssymbolmaster -run TestPollMatchesPythonParityFixture -v
```

독립 Python 기준 DB와 Go 후보 DB가 없어 실제 DB 비교는 `UNVERIFIED`입니다.
이 PR은 Dagu 등록, 배포, write mode 활성화를 변경하지 않습니다.

### 한국 투자자 수급 snapshot

`[sources.kr_investor_flow]`는 AT의 `at-batch1-kr-investor-flow`와 같은
`investor_flow_snapshots` 행을 Naver Finance `/api/stock/{symbol}/trend`에서
가져옵니다. 평일 18:10 KST에 활성 `kr_symbol_universe` 전체를 대상으로 최근
5개 거래일을 요청하고 AT와 같은 100종목 batch 안에서 순위를 계산합니다.
Naver Finance 공통 gate의 단일 동시 요청·2초 시작 간격을 지킵니다. 이 소스와
KR 뉴스가 같은 gate를 공유하므로 한 번의 전체 조회는 최소 2초 × 활성 종목 수가
걸립니다(예: 종목 2,000개면 약 67분 이상, 뉴스 요청이 끼면 그만큼 더 깁니다).
이 poll에는 slot 시간 제한이 없고, 실패하거나 행이 0개인 poll은 daily recovery
window 6시간 안에서 재시도됩니다. 실패하거나 유효 행이 없는 종목은 쓰지 않고
`last_summary.missing_symbols`에 보고합니다. 성공한 다른 종목 행은 기록할 수
있습니다.

`enabled`와 `write`는 모두 기본 `false`입니다. 설정에 `enabled = true`만 있으면
수집과 상태 요약은 실행되지만 AT snapshot 테이블에는 쓰지 않습니다. 쓰기는
`write = true`도 명시했을 때만 시작합니다. 쓰기는 AT의 `at_marketdata_writer`로
연결해 `investor_flow_snapshots`의 hk 9645 허용 열만 사용합니다. 충돌 키는
`(market, symbol, snapshot_date, source)`이며 source는 `naver_finance`입니다.
충돌 시 AT와 같이 NULL인 신규 nullable 값은 기존 값을 보존하고 제공된 값과
`updated_at`을 갱신합니다. `close`는 Naver provider close 그대로 저장합니다.
dry-run과 write 모드는 별도 daily checkpoint 이름을 써서 dry-run 완료가 같은 날
write 실행을 건너뛰게 하지 않습니다. 활성 종목이 있어도 행을 하나도 만들지 못한
poll은 summary와 함께 실패로 기록되어 recovery window 안에서 재시도됩니다.

오프라인 fixture 검사는 `GOMAXPROCS=4 go test -p 2 ./internal/investorflow`로
실행합니다. `event-scheduler kr-investor-flow-dry-run -config FILE`은 전체 종목의
행과 누락 종목을 JSON으로 출력하며 저장하지 않습니다. Naver는 최근 5거래일만
돌려주므로 dry-run은 과거 거래일을 나중에 다시 만들 수 없습니다. 비교 날짜는
출력의 `captured_at` 시각에 그 거래일이 최근 5거래일 안에 있었던 날짜로만
고르고, 출력 JSON과 비교 결과를 함께 보관합니다. 예를 들어 어떤 거래일은 그
거래일 이후 최근 5거래일 안에서 capture한 출력으로만 비교할 수 있으며, 그 뒤에
다시 실행하면 후보 행이 0개여서 `coverage=inconclusive`가 됩니다. 보관된 provider
응답으로 과거 거래일을 재생하는 경로는 이 소스에 없습니다. 비교 창은 KST 날짜
경계로 해석하며 UTC 경계를 넣어도 같은 KST 거래일을 선택합니다.

```sh
event-scheduler kr-investor-flow-dry-run -config FILE > investor-flow.json
```

AT에 보관된 행과 비교하려면 출력 JSON의 날짜 중 하나를 아래 창에 넣습니다.

```sh
event-scheduler compare-investor-flow \
  -from YYYY-MM-DDT00:00:00+09:00 -to NEXT-DAYT00:00:00+09:00 \
  -dry-run-file investor-flow.json -python-dsn-env AT_COMPARE_DSN \
  -role investor_flow_compare_reader
```

비교 role에는 `investor_flow_snapshots` SELECT 권한이 필요합니다. 비교는 키와
수급·시장·순위·연속일 필드의 행 수, 누락, 추가, 값 변경을 출력합니다. 양쪽 중
하나라도 행이 없으면 `coverage=inconclusive`를 출력하고 성공 종료하지 않습니다. 독립된
Python 기준 DB와 Go 후보 DB의 같은 창을 사용해 오프라인 비교를 한 뒤에만
Python DAG 중지를 검토합니다.

### FnGuide 컨센서스·재무제표 snapshot

`[sources.fnguide_consensus]`는 AT의 `at-fnguide-consensus`와 같은 대상을
평일 16:40 KST에 수집합니다. 유니버스는 활성 `kr_symbol_universe` 가운데
`exchange IN ('KOSPI','KOSDAQ')`, `security_type='STOCK'`, 6자리 숫자 코드입니다.
비숫자 코드는 수집하지 않고 `universe_excluded_non_numeric`으로 보고합니다.

공급자 요청은 `https://wcomp.fnguide.com/CompanyInfo/{Consensus|Invest|Finance}?cmp_cd=<6자리>`
만 허용합니다. 리다이렉트는 따라가지 않고 `redirect_refused`로 기록하며,
동시 요청은 최대 2, 요청 시작 간격은 약 1초입니다. 재시도는 timeout, transport,
5xx만 하고 4xx와 3xx는 즉시 실패합니다. 페이지마다 pacing과 재시도를 포함한
60초 마감을 두고, transport/timeout이 연속 5건이면 남은 수집을 중단합니다.
실패한 페이지는 저장하지 않습니다. write mode에서 일부 페이지만 실패하면 그날 수집을
완료로 기록하지 않고 `collection_incomplete`로 실패시키며, 스케줄러는 6시간 복구 창
안에서 같은 slot을 다시 시도합니다. write mode는 그날 저장된 page-day 키를 먼저 읽고
누락된 페이지만 요청합니다. 요청 대상이 모두 저장되어 있으면 공급자 호출 없이 완료합니다.

파서는 embedded JavaScript chart object와 flat consensus/report object만 읽고
원본 HTML이나 embedded JSON을 저장하지 않습니다. 숫자는 페이지의 정확한 십진수
문자열만 값으로 인정하고 빈 칸은 NULL과 `missing`, 형식이 맞지 않는 값은 NULL과
`unparsable`로 둡니다. 절대 0으로 만들지 않습니다. 페이지 상태와 사유는
`parsed`, `no_values`와 `all_consensus_values_null`, `no_consensus_rows`,
`no_mapped_values`, `no_embedded_blocks`, `no_values_present`로 닫혀 있으며,
다른 종목 페이지와 로그인/누락 페이지는 `code_mismatch`, `login_or_missing`으로
거부합니다.

`enabled`와 `write`는 모두 기본 `false`입니다. `enabled = true`만 있으면 읽기
전용 수집과 상태 요약은 하지만 financial data 테이블에 쓰지 않습니다.
`write = true`일 때만 시작 시 `at_marketdata_writer`의 필요한 열별 INSERT/SELECT와
ID sequence USAGE를 확인하고, 부족하면 기동을 거부합니다. 이름을 지정한
`ON CONFLICT`에 필요한 SELECT 열은 `collection_observations`의
`source,dataset,page,symbol,observed_date` (`RETURNING`에 `id`도 필요),
`consensus_estimates`의 `source,symbol,metric,lookback,observed_date,revision_seq`,
`analyst_reports`의 `source,symbol,report_hash`입니다. 같은 날 같은
페이지의 `collection_observations` 키가 이미 있으면 그 페이지는 아무 행도 추가하지
않습니다. 첫 기록은 실제 fetch 시각을 남기고, statement revision은 관측일에
유효한 값과 달라진 경우에만 넣습니다. accepted page의 모든 statement fact는
변경 여부와 무관하게 confirmation을 받고 consensus estimate는 관측일별 한 행,
broker report는 natural hash로 한 번만 기록합니다. `*_rows_written` 수는 PostgreSQL이
실제로 insert한 행 수이며 `ON CONFLICT DO NOTHING`으로 건너뛴 행은 세지 않습니다.
dry-run과 write 모드는 별도 daily checkpoint 이름을 씁니다.

수동 캡처는 쓰기 플래그가 없는 아래 명령만 제공합니다. 출력은 scheduler summary이며
종료 코드는 정상 0, 일부 페이지 실패 3, 아무 페이지도 읽지 못하거나 수집 중단 1입니다.

```sh
event-scheduler fnguide-consensus-dry-run -config FILE > fnguide-summary.json
```

비교는 같은 KST 관측일 창의 독립된 Python 기준 DB와 Go 후보 DB를 읽습니다.
창 안의 `collection_observations`, `financial_statement_values`,
`financial_statement_confirmations`, `consensus_estimates`는 `source='fnguide'`로
한정하고, observation 연결이 없는 `analyst_reports`는 같은 source의 전체 natural-key
집합을 비교합니다. 창 안 confirmation이 가리키는 statement revision은 원래 관측일이
창보다 앞서도 그 값과 metadata를 payload에 포함해 비교합니다. numeric payload는 scale만
다른 같은 값(`100.0`과 `100.00`)을 반올림 없이 같은 canonical text로 비교합니다.
surrogate id와 `first_received_at`/`created_at` 같은 수신 시계는 비교 payload에서
제외하므로 독립 실행의 시각 차이가 차이로 보고되지 않습니다.

```sh
event-scheduler compare-fnguide-consensus \
  -from YYYY-MM-DDT00:00:00+09:00 -to NEXT-DAYT00:00:00+09:00 \
  -python-dsn-env AT_COMPARE_DSN -go-dsn-env FILLWIRE_CANDIDATE_DSN \
  -role fnguide_compare_reader -expected-universe expected-universe.json
```

비교 role에는 위 다섯 테이블의 SELECT 권한이 필요합니다.
`-expected-universe`는 수집 전에 결정한 날짜별 종목 목록을 담은 JSON 객체입니다
(예: `{"2026-12-21":["005930","000660"]}`). 창 안 평일마다 해당 날짜의 전체 유니버스를
기록합니다. 두 DB 모두 각 예상 종목의 세 페이지 관측을 가지고 있어야 coverage가 완전합니다.
파일이나 평일 목록이 없거나 양쪽 중 한쪽이라도 예상 관측이 누락되면
`coverage=inconclusive`이고 parity는 false입니다. 종료 코드는
parity 0, 차이·inconclusive 3, DB 읽기 실패 1, 사용법 2, 설정·역할·동일 DB 78입니다.
Python 기준과 Go 후보의 live compare는 아직 검증되지 않았습니다.

### 상태 엔드포인트

`GET /healthz`는 JSON입니다.

```json
{"sources":{"crypto_notices":{"enabled":true,"state":"running","last_attempt_at":"…","last_success_at":"…","last_error":"","consecutive_failures":0,"cursor":{…},"last_summary":{…}}}}
```

* `state`: `disabled`, `starting`, `running`, `stopped`.
* 활성 소스의 루프가 `running`이 아니면 HTTP 503, 아니면 200. 비활성 소스는 200에 영향 없음.
* `last_error`는 닫힌 코드(`http_5xx`, `http_4xx`, `quota`, `redirect_refused`,
  `timeout`, `transport`, `not_json`, `invalid_json`, `bad_response`,
  `host_allowlist`, `rate_limited`, `store`, `revision_conflict`,
  `checkpoint_lease`, `checkpoint_load`, `checkpoint_save`, `mostly_unmapped`, `baseline_missed`,
  `shape`, `invalid_row`, `bad_cursor`, `bad_request`, `not_configured`, `error`).
* 비밀·DSN·URL·키는 로그와 상태에 넣지 않습니다.

## 첫 소스: 암호화폐 거래소 공지

auto_trader `scripts/collect_crypto_notices.py`와
`app/services/market_events/crypto_notices.py`(brief 기준 `auto_trader@d0b3d3d4322`,
현재 계약 절 `Crypto exchange notices (hk 6787)`)의 행 규칙을 그대로 옮겼습니다.

### 요청

| 공급자 | URL | 요청 |
| --- | --- | --- |
| Upbit | `https://api-manager.upbit.com/api/v1/announcements` | `os=web`, `per_page=20`, `page=N`, `category=all`, `Referer: https://upbit.com/` |
| Bithumb 시장 목록 | `https://api.bithumb.com/v1/market/all` | 없음 |
| Bithumb 공지 | `https://feed-api.bithumb.com/v1/notices` | `count=20` (302를 주는 `api.bithumb.com` 공지 주소는 쓰지 않음, hk 7193) |

고정 HTTPS 호스트 allowlist, 리다이렉트 거부(`3xx`는 `redirect_refused`),
`Content-Type`의 media type이 정확히 `application/json`일 것, JSON 파싱
오류는 계약 오류(`CryptoNoticeContractError`)입니다. HTTP 15초 제한, 요청마다
`ratebudget`에서 호스트별 토큰을 먼저 잡고 결과(상태 코드·오류·`Retry-After`)를
`Observe`로 되돌립니다. 429/5xx/전송 오류는 `ratebudget` 회로·닫힘 창에
반영되고, 다음 주기나 다음 페이지 시도에서 대기합니다.

### 행 의미 (AT와 동일)

| 열 | 값 |
| --- | --- |
| `source` / `source_event_id` | `upbit_notice` + Upbit `id`; `bithumb_notice` + Bithumb `pc_url` 경로의 공지 번호 |
| `category`, `market` | `crypto_exchange_notice`, `crypto` |
| `title` | 제목 strip |
| `symbol` | 제목의 유일한 명시 괄호 ticker `\(([A-Z0-9][A-Z0-9]{0,14})\)`가 Upbit universe(`public.upbit_symbol_universe.base_currency` 전체) 또는 Bithumb 공개 market list의 base ticker에 정확히 존재할 때만 그 값. 아니면 NULL |
| `event_date` | 제공자 생성 시각의 KST 날짜 |
| `release_time_utc`, `release_time_local` | 제공자 생성 시각(UTC)과 KST 벽시계(`timestamp without time zone`) |
| `source_timezone`, `time_hint`, `status` | `Asia/Seoul`, `unknown`, `released` |
| `provider_created_at/raw` | Upbit `first_listed_at`, Bithumb `published_at`(아시아/서울 해석)과 원문 |
| `provider_updated_at/raw` | Upbit은 `listed_at`이 `first_listed_at`과 다를 때만. Bithumb은 `modified_at`(없거나 null이면 NULL) |
| `first_received_at`, `fetched_at` | 제공자 응답을 받은 뒤의 우리 시계. `first_received_at`은 최초 INSERT에만 쓰이고 리비전에서 바뀌지 않음 |
| `source_url` | Upbit `https://upbit.com/service_center/notice?id=<id>`, Bithumb `pc_url` |
| `raw_payload_json` | 제공자 원 행 + Upbit `categories`(목록)·`notice_kind`, Bithumb `notice_kind`. 민감 키 이름은 `[REDACTED]` |

`notice_kind`는 `classify_notice_kind`와 같은 순서·구절의 닫힌 규칙으로만
정합니다(`delisting`, `warning_release`, `warning_designation`,
`deposit_withdrawal_suspend`, `deposit_withdrawal_resume`, `listing`; `마켓추가`
카테고리는 `listing`; 그 밖은 `other`).

### 수집·리비전 규칙

* Upbit는 `fixed_notices`를 페이지 경계와 별도로 ID 중복 제거 후 처리하고,
  일반 페이지의 **모든 행**을 저장 여부와 무관하게 처리합니다(저장된 ID 뒤의 새 공지도
  놓치지 않음). 일반 행에 새 ID가 하나도 없으면 더 오래된 페이지를 멈춥니다.
  상한 때문에 전체 창에 닿지 못하면 실패가 아니라 `truncated`, `page_cap`,
  `older_history_uncollected`로 보고합니다. Upbit `total_pages`가 bool/소수/음수이면 계약 오류입니다.
* Bithumb은 `count=20`의 20행을 모두 살펴 저장 ID 뒤의 수정도 확인합니다.
  저장 ID를 만나면 `stopped_at_known_id=1`이지만 순회는 계속합니다. 저장 ID 없이
  20행을 모두 받으면 가능한 누락 범위로 `truncated`, `page_cap=20`,
  `older_history_uncollected`를 보고합니다.
* 업체별로 begin·업체별 설정(Upbit universe 조회 포함)·수집·commit·실패 처리를 하나의
  provider 시도로 묶고, 성공 시 커밋, 어느 오류든 롤백합니다. 한 업체 실패(Upbit universe
  조회 실패 포함)가 다른 업체 수집을 막지 않으며, 실패한 업체의 `inserted`/`revised`/
  `stale_observations`는 0으로 보고하고 커서의 그 업체 `last_error`를 남깁니다.
  `fetched` 등은 진행분을 남기고, 주기 context가 살아 있으면 다음 업체를 항상 시도합니다.
* 호스트 대기(`ratebudget` refusal)는 한 요청당 최대 `MaxPacingWait`(10초)까지만
  기다립니다. 정상 2초 페이싱은 통과하고, 429 `Retry-After` 같은 더 긴 cooldown은
  기다리지 않고 그 provider에 `rate_limited` 실패로 보고한 뒤 다음 주기에 재개하며,
  limiter의 원래 cooldown은 그대로 유지됩니다. 그래서 Upbit cooldown이 Bithumb 수집을
  멈추지 않습니다.
* 쓰기는 `pg_advisory_xact_lock`(auto_trader `lock_revision_identity`:
  `blake2b-8("source\0category\0market\0source_event_id")`, 부호 있는 big-endian) 아래에서
  합니다.
  1. 최신 `market_event_revisions`의 `observed_at`이 이번 관측보다 **엄격히 늦으면** `stale`로 아무것도 쓰지 않습니다.
  2. 최신 리비전의 `content_hash`가 같으면 `unchanged`로 아무것도 쓰지 않습니다.
     해시는 auto_trader와 같이 **원 제공자 행**(categories/notice_kind를 더하기 전)을
     `json.dumps(sort_keys=True, separators=(",",":"), ensure_ascii=True)`로 직렬화한 SHA-256입니다.
     그래서 양쪽 writer가 같은 원 행을 주면 같은 해시를 봅니다.
  3. 아니면 `market_event_revisions`에 다음 `revision_seq`(최초 1)로 append합니다.
     `ON CONFLICT DO NOTHING RETURNING id`가 0행이면 `revision_conflict`로 실패합니다(현재 행을 갱신하지 않음).
  4. `public.market_events`에 provider 키 `(source, category, market, source_event_id)`로 INSERT하고,
     충돌 시 현재 행을 갱신합니다. 갱신 열은 `title`, `release_time_*`, `source_timezone`,
     `time_hint`, `status`, `source_url`, `raw_payload_json`, `fetched_at`, `provider_created_*`,
     `provider_updated_*`, `event_date`, `updated_at=now()`이며 `first_received_at`은 넣지 않습니다.
     `symbol`은 새 값이 있을 때 갱신, 제목에서 ticker가 사라졌거나 서로 다른 ticker가 여러 개면 NULL로
     지우고, 괄호 ticker가 있으나 universe에 없으면 기존 symbol을 유지합니다.
     최초 행이면 `inserted`, 기존 행을 갱신했으면 `revised`입니다.
* 체크포인트 커서는 업체별 `newest_source_event_id`·`newest_event_at`·`last_success_at`·`last_error`를
  기록합니다. 정지 표지는 AT와 같이 DB의 저장 ID 집합이라 재시작해도 안전합니다.

### 쓰기 권한 — AT hk 9607

auto_trader `at_marketdata_writer` 권한은 hk 7715가
`public.market_events`의 `SELECT, INSERT`와 `market_events_id_seq` `USAGE`만 주었고,
암호화폐 공지의 리비전 규칙에 필요한 나머지를 **ESC `fw9599-event-scheduler-decision-1`로
요청**했습니다. 설계 세션 답 A로 AT migration **hk 9607**이 접수·머지·pi에 적용됐습니다:

1. `public.market_events`의 열 단위 `UPDATE`: `title`, `event_date`, `symbol`,
   `release_time_utc`, `release_time_local`, `source_timezone`, `time_hint`, `status`,
   `source_url`, `raw_payload_json`, `fetched_at`, `provider_created_at`,
   `provider_created_raw`, `provider_updated_at`, `provider_updated_raw`, `updated_at`
2. `public.market_event_revisions`의 `SELECT, INSERT`와
   `public.market_event_revisions_id_seq`의 `USAGE`

`first_received_at`은 INSERT에만 쓰고 UPDATE SET에 넣지 않습니다. 쓰기 모드 기본값은
hk 9607 적용 뒤에도 **꺼짐**이며, 권한이 없는 환경에서는 계속 `store` 오류로
fail-closed됩니다(CI 통합 테스트가 hk 7715 권한만 있는 경우를 검증합니다).

`public.upbit_symbol_universe`의 `SELECT`는 hk 7488에서 이미 있습니다.
`public.market_event_revisions`는 모든 역할에서 UPDATE/DELETE/TRUNCATE를 거부하는
append-only 트리거가 있으므로 writer에도 INSERT/SELECT만 주어야 합니다.
**`public.market_event_ingestion_partitions`는 쓰지 않습니다.** auto_trader의 crypto
notices는 `PARTITIONED_SOURCES`/`EXPECTED_SOURCES`에 없고 `collect_crypto_notices`도
파티션 행을 만들지 않습니다. "파티션도 AT와 같이"라는 문구는 이 사실의 확인으로
처리했고, 파티션을 새로 쓰면 AT freshness/coverage 의미가 바뀌므로 하지 않습니다.
권한이 없는 환경의 `write`는 `store` 오류로 fail-closed되고 아무 행도 남기지 않습니다
(CI 통합 테스트가 이 경로를 검증합니다).

## KR 거래 상태 플래그 (hk 9632)

auto_trader `scripts/sync_kr_trading_flags.py`와
`app/services/kr_trading_flags/{kis_master,naver_status,store,sync,vocabulary}.py`
(auto_trader `origin/main` `037ced1`, 계약 절 `KR 관리·시장경고·정리매매·거래정지
플래그 (hk 6503)`)의 행 규칙을 `internal/krtradingflags`로 옮겼습니다.
두 소스 모두 기본 꺼짐이고, 켜지 않으면 공급자 요청도 DB 쓰기도 없습니다.

| 소스 이름 | 원천 | 주기 |
| --- | --- | --- |
| `kr_trading_flags_kis_master` | KIS 종목정보 zip `kospi_code.mst.zip`·`kosdaq_code.mst.zip` | 평일 07:00–07:59 KST 일 기준값 |
| `kr_trading_flags_naver_intraday` | Naver 관리·거래정지·경보 status 목록 | 평일 09:00–15:59 KST, `interval`(기본 10m) |

* **일정 게이트.** `kr_trading_flags_kis_master`는 평일 07:00–07:59 KST 안에서
  KST 날짜당 한 번 실행합니다. 07:00 전이면 `before_window`, 주말은
  `non_trading_day`, 같은 날 이미 성공했으면(체크포인트 커서 `last_success_date`)
  `already_ran_today`로 건너뜁니다. 폴링 간격은 기본 5분이고 설정값이 5분을
  넘어도 5분으로 낮추므로(`interval = "1h"`인 기존 설정 포함), 07:05처럼 일시적
  실패가 나도 같은 시간대 안에서(예: 07:10) 다시 시도합니다. 기준값의
  `observed_at`은 폴을 시작한 시각(다운로드 전)이라 느린 다운로드도 아침 순서를
  지킵니다. 창 안에서 실패하면 커서 날짜가 남지 않아 다음 폴에서 다시 시도하고,
  07:59 뒤에는 공급자 요청을 하지 않습니다: 그 날 이미 성공했으면
  `after_window`로 건너뛰고, 완료하지 못했으면 `baseline_missed` 오류로 남겨
  누락을 health에 드러냅니다(창 밖 재시도·캐치업은 없음). 기준값 창이 Naver
  창(09:00)보다 먼저 끝나므로 기준값의 `observed_at`은 언제나 같은 날 장중
  관측보다 이전이고, 쓰기 가드가 아침 기준값으로 장중 상태를 덮지 않습니다.
  `kr_trading_flags_naver_intraday`는 평일 09:00–15:59 KST 밖이면
  `outside_window`로 건너뜁니다. 건너뛴 폴은 공급자 요청과 DB 쓰기를 하지 않고,
  스케줄러에서 `eventscheduler.Skip`으로 보고되어 체크포인트를 쓰지 않으며
  `last_success_at`·`last_error`·`consecutive_failures`를 그대로 둡니다(마지막
  실제 성공/실패만 남고 `last_attempt_at`·`last_summary`만 갱신).
* **테이블·어휘.** `public.kr_symbol_trading_flags`(PK `(symbol, category)`,
  auto_trader 추가형 마이그레이션 `20261125_hk6503_kr_trading_flags`)를 그대로
  씁니다. 카테고리 `management`·`market_alert`·`delisting_trade`·`trading_halt`,
  상태 `designated|none|unmapped`, `none|caution|warning|risk|unmapped`,
  `in_progress|none|unmapped`, `halted|none|unmapped`, 소스 `kis_master`·
  `naver_intraday`의 닫힌 어휘입니다. 매핑되지 않는 코드는 `raw_code`로 보존하고
  추측하지 않습니다. 행이 없으면 unknown이며 `none`이 아닙니다.
* **KIS master tail.** 개행을 뗀 줄의 tail 마지막 227(KOSPI)/221(KOSDAQ) 자를
  공개 스펙 `open-trading-api` `stocks_info/kis_{kospi,kosdaq}_code_mst.py`의
  오프셋(관리 62/57, 시장경고 63/58, 정리매매 61/56, 거래정지 60/55)으로 읽습니다.
  파일은 cp949이지만 읽는 심볼 머리(9열)와 플래그 tail은 ASCII라서 원시 바이트를
  끝에서 자르는 것이 cp949 문자 자르기와 같습니다. 228/222로 자르면 모든 플래그가
  한 칸 앞에서 읽힙니다(AT PR #2584 리뷰 지적).
* **Naver 목록.** `GET https://stock.naver.com/api/domestic/market/stock/default`
  (`tradeType=KRX`, `marketType=ALL`, `orderType=statusTag`, `pageSize`).
  리다이렉트 거부, 15초 제한, `internal/ratebudget`의 `naver_finance` 예산
  (`0.5 req/s`, burst 1, `ResearchShare=1`, 엔드포인트
  `STATUS|/api/domestic/market/stock/default`). 응답은 항목 배열 또는
  `{"stocks": [...]}`이며, 목록에 없는 종목은 "해제"의 증거가 아니므로 아무것도
  쓰지 않고 지우지도 않습니다.
* **쓰기 가드(SQL).** `internal/krtradingflags/store.go`의 `UpsertSQL`이
  auto_trader `store.upsert_flag_observations`와 같은 조건을 겁니다. 새
  `observed_at`(같은 시각 포함)만 기존 행을 덮고, `unmapped`은 매핑된 상태를
  절대 덮지 않으며, `updated_at`은 갱신 시 `now()`입니다. 같은
  `(symbol, category)`가 여러 번 오면 소스 순서의 마지막 관측만 남깁니다. 쓰기는
  한 트랜잭션이며 1000행 단위로 나눠 실행하고, 어떤 오류든 전체를 롤백합니다.
  `DELETE`는 없습니다.
* **거부 가드.** KIS master는 한 카테고리의 관측이 20행 이상이고 그중 50% 초과가
  `unmapped`이면 쓰기 전에 `mostly_unmapped` 오류로 거부합니다(드라이런에서도
  같은 가드를 적용). KOSPI·KOSDAQ 각각에서 쓸 수 있는 심볼 행이 하나도 없으면
  (빈 멤버이거나 전부 잘못된 심볼 행) `bad_response`로 거부하고 쓰지 않으며
  날짜 커서도 진행하지 않습니다. 두 zip 다운로드와 파싱이 끝난 뒤에만 쓰므로
  가져오기 실패는 아무것도 남기지 않습니다.
* **수동 레버와 드라이런.**
  `event-scheduler kr-trading-flags -source kis-master|naver-intraday [-write] [-config FILE] [-page-size N]`.
  기본은 드라이런이며 쓸 행(`rows`)과 요약을 JSON으로 출력하고 DB를 열지
  않습니다. 빈 응답(예: 빈 Naver 목록)의 드라이런도 `"rows": []`를 출력합니다
  (쓰기 요약은 `"rows": null`). `-write`만 `-config`(기본
  `event-scheduler.toml`)의 `writer_dsn_env`·`writer_role`로
  `at_marketdata_writer` 연결을 열어 가드된 upsert를 실행합니다. KIS master의
  `-write`는 평일 07:00–07:59 KST 안에서만 허용하고(밖이면 종료 코드 1, 설정을
  읽기 전에 거부) 같은 날 장중 관측을 덮지 않습니다. 드라이런은 언제든 쓸 수
  있습니다. 설정 파일·DSN·역할 문제는 78, 가져오기·형식·가드 오류는 1, 사용법
  오류는 2입니다.
* **권한 — AT hk 9631(머지 가정).** 쓰기는 `at_marketdata_writer`로 하며,
  `public.kr_symbol_trading_flags`의 `SELECT`, `INSERT`와 `state`, `raw_code`,
  `reason_code`, `effective_date`, `source`, `observed_at`, `updated_at` 열의
  `UPDATE`가 필요합니다. 권한이 없으면 `store` 오류로 fail-closed되고 트랜잭션
  전체가 롤백됩니다(CI 통합 테스트가 `SELECT, INSERT`만 있는 경우를 검증).
* **비교 — `event-scheduler compare-flags`.**
  ```sh
  # 드라이런 행 vs auto_trader 저장 행.
  # 드라이런은 실행 시각(time.Now())을 observed_at으로 찍으므로, 비교 창
  # [from, to)은 반드시 그 드라이런의 observed_at을 포함해야 합니다. 아래는
  # 캡처의 observed_at에서 ±5분 창을 계산해 넘기는 명령입니다.
  # 과거 세션 창을 비교하려면 그 세션 안에서 저장해 둔 드라이런 출력을 쓰거나
  # Go writer로 채운 후보 DB를 비교합니다.
  event-scheduler kr-trading-flags -source naver-intraday > /tmp/naver-dry.json
  bounds=$(python3 -c 'import json,sys,datetime as d
  t=d.datetime.strptime(json.load(open(sys.argv[1]))["observed_at"][:19],"%Y-%m-%dT%H:%M:%S")
  print((t-d.timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),(t+d.timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ"))' /tmp/naver-dry.json)
  FROM=${bounds% *}; TO=${bounds#* }
  event-scheduler compare-flags \
    -from "$FROM" -to "$TO" \
    -python-dsn-env AT_READ_DSN -dry-run-file /tmp/naver-dry.json -role READ_ONLY_ROLE

  # 후보 DB(Go writer로 채운 DB) vs auto_trader 기준 DB (한 세션 창)
  event-scheduler compare-flags \
    -from 2026-12-20T22:00:00Z -to 2026-12-21T07:00:00Z \
    -python-dsn-env AT_READ_DSN -go-dsn-env FILLWIRE_CANDIDATE_DSN
  ```
  창 `[from, to)`은 `observed_at`으로 행을 고릅니다(테이블은 키당 최신 행만
  보존하므로 창 안에 마지막 관측이 있는 행만 보입니다). 비교는 요청한
  `-sources`(또는 드라이런에서 유도한 소스)의 행만 대상으로 합니다: 소스 필터를
  창 필터보다 먼저 적용해 키 집합, 행 수, `python_only`/`go_only`, 차이 모두
  요청한 소스 안에서만 계산하므로 단일 소스 비교가 다른 소스 행을 불일치로
  보고하지 않습니다. 창 밖의 요청 소스 행은 버리지 않고
  `reference_outside_window`·`candidate_outside_window`로 보고하며, 0이 아니면
  compare-flags가 stderr에도 경고를 출력합니다. 드라이런 요약의 `observed_at`은
  `candidate_capture_at`으로 보고하고 창 밖이면
  `candidate_capture_outside_window`가 true가 되며 stderr에도 경고합니다(행이
  0개인 빈 캡처도 이 타임스탬프로 진단하고, 창 안의 정상 빈 캡처는 후보 행 0의
  보통 coverage 미달로 남습니다). 현재 DB 읽기는 창 안 행만 읽으므로 DB 쪽 창 밖
  행 집계는 후속 hk 9639에서 보강합니다. 공통 키에 대해 `state`, `raw_code`,
  `reason_code`, `effective_date`, `source`를 비교하고, `observed_at`은 실행마다
  다른 수신 시계라 값으로 비교하지 않습니다. 보고서는 `reference_rows`,
  `candidate_rows`, `reference_outside_window`, `candidate_outside_window`,
  `candidate_capture_at`, `candidate_capture_outside_window`, `python_only`,
  `go_only`, `differences`, 소스별 `coverage`(양쪽 모두 창 안 행 1개 이상),
  `coverage_complete`, `inconclusive`, `parity`입니다. 차이가 없어도 coverage가
  비면 `inconclusive`이며 `parity`는 false입니다. 같은 DB를 양쪽에 주면
  `ErrSameDatabase`로 거부합니다(종료 코드 78). 종료 코드는 0 parity,
  3 차이·inconclusive, 1 DB 읽기 실패, 2 사용법, 78 설정·DSN·역할·동일 DB입니다.
  `-role` 기본값은 `at_marketdata_writer`이며 읽기 전용 역할이 따로 있으면 그
  이름을, DSN 로그인이 이미 읽기 전용이면 `-role ""`을 줍니다.
  `-dry-run-file`을 주고 `-sources`를 생략하면 드라이런 행의 소스 집합을 쓰고,
  행이 0개인 빈 캡처이면 드라이런 요약의 `source`를 씁니다.
* **기준 파일과 골든.** auto_trader 픽스처 `tests/fixtures/kr_trading_flags/naver_management_sample.json`을
  `internal/krtradingflags/testdata/`로 옮겼고, 같은 디렉터리의
  `gen_goldens.py`가 KIS master 폭 표로 `kospi_code.mst.zip`·`kosdaq_code.mst.zip`
  픽스처를 만들고 auto_trader 파서로 `kis_master_golden.json`·`naver_golden.json`을
  생성합니다. Go 시험은 이 골든과 정확히 같은 관측을 냅니다.
* **테스트.** `internal/krtradingflags`(파서·가드·쓰기 검증·소스 일정·클라이언트·비교),
  `internal/eventscheduler`(설정), `cmd/event-scheduler`(CLI 종료 코드, 기본 꺼짐이
  DSN을 요구하지 않음, 드라이런이 쓰지 않음). PostgreSQL 시험은 CI의 일회용
  서비스에서만 돕니다(`KR_TRADING_FLAGS_CI_ADMIN_DSN`,
  `KR_TRADING_FLAGS_CI_WRITER_DSN`): 가드, Naver 목록에 없는 종목 비삭제,
  UPDATE 권한 누락 시 fail-closed, 두 DB 비교·드라이런 비교·동일 DB 거부.
* **범위 밖.** Dagu 등록·중지, write 모드 활성화, 배포, AT 스키마·grant 변경,
  다른 소스. 이 PR은 Dagu를 건드리지 않습니다.

## 오프라인 비교: `event-scheduler compare`

```sh
event-scheduler compare \
  -from 2026-12-21T00:00:00Z -to 2026-12-22T00:00:00Z \
  -python-dsn-env AT_READ_DSN -go-dsn-env FILLWIRE_SHADOW_DSN
```

* 각 DB는 **READ ONLY `REPEATABLE READ` 트랜잭션 하나**에서 읽어 `market_events`와
  `market_event_revisions`가 같은 스냅샷을 봅니다.
* 창 `[from, to)`은 **키 선택**입니다. 각 DB에서 `first_received_at`이 창 안인 이벤트 키와
  `observed_at`이 창 안인 리비전 키를 모으고, 두 DB의 키 합집합에 대해 현재 이벤트 행과
  **전체 리비전 이력**을 각 스냅샷에서 읽습니다. 그래서 창 전에 처음 본 공지에 창 중
  추가된 리비전을 Go가 놓친 경우도 합집합 키로 비교에 잡힙니다.
* 기본 소스는 `upbit_notice,bithumb_notice`, 카테고리 `crypto_exchange_notice`, 시장 `crypto`이며
  `-sources`, `-category`, `-market`, `-role`(기본 `at_marketdata_writer`), `-timeout`으로 바꿀 수 있습니다.
* `market_events`에는 writer를 구분하는 열이 없고 두 writer가 같은 키·같은 행을
  쓰므로, **한 DB만으로는 어느 쪽이 쓴 행인지 구분할 수 없습니다.** 비교는 서로 다른 두
  PostgreSQL DB를 받습니다: Python 기준 DB/스냅샷(예: AT 읽기 전용 복제본)과 **별도 후보
  DB**(또는 스냅샷을 복원한 DB)로, 후자는 자체 `public.market_events`·
  `public.market_event_revisions` 테이블과 writer 권한을 가져야 합니다. 쿼리가
  `public.*`로 스키마를 명시하므로 같은 DB의 `search_path`를 shadow schema로 바꾸는 방식은
  기준 DB의 `public`을 다시 읽어 가짜 parity가 됩니다. 같은 DB를 양쪽에 주면 같은 행을
  비교한 자동 parity가 되므로 cutover 근거로 쓰지 않습니다.
* **coverage gate.** 보고 JSON의 `coverage`는 요청한 거래소별로 기준/후보 각각의
  창 안 실제 관측 수(`reference_events`, `reference_revisions`, `candidate_events`,
  `candidate_revisions`, `complete`)를 적고, `coverage_complete`는 모든 요청 거래소가
  양쪽에서 창 안 이벤트 또는 리비전을 최소 하나 관측했을 때만 true입니다.
  `parity`는 차이가 없고 `coverage_complete`일 때만 true이며, 차이는 없는데 coverage가
  비면 `inconclusive: true`, `parity: false`입니다. 빈 창의 `Compare(nil, nil)`은
  cutover 근거가 아닙니다.
* 그 밖의 보고 JSON: `window`, `sources`, `reference_rows`, `candidate_rows`,
  `python_only`(Python에만 있는 이벤트·리비전 행), `go_only`(Go에만 있는 행),
  `differences`(공통 키 행의 열·리비전 열 차이), `parity`, `coverage_complete`, `inconclusive`.
  비교 열은 제목·심볼·날짜·시각(UTC/KST)·timezone·hint·status·URL·provider 시각/원문·
  `raw_payload_json`·리비전 `revision_seq`/`content_hash`/provider 시각/
  `raw_payload_json`입니다. `raw_payload_json`은 PostgreSQL JSONB 동등성으로 비교합니다:
  객체 키 순서 무관, 배열 순서 유지, 숫자는 `UseNumber` + 정확한 10진 유리수 비교
  (`1`=`1.0`, `1e2`=`100`, `1.00000000000000001`≠`1.00000000000000002`,
  `9007199254740993`≠`9007199254740992`). 이 비교는 Python 호환 `content_hash` serializer와
  별개입니다. 실제 수신 시계(`first_received_at`, `fetched_at`, `observed_at`)는
  실행마다 다르므로 값 차이로 세지 않고 존재 여부(NULL 여부)만 봅니다.
* 종료 코드: 0 parity(coverage 포함), 3 차이 또는 `inconclusive` 보고, 1 DB 읽기 실패,
  2 사용법, 78 설정/DSN/역할 거부.

## 실행·전환 런북

### 컨테이너 배포

게시된 `ghcr.io/mgh3326/fillwire@sha256:<digest>` 이미지에는
`/usr/local/bin/event-scheduler`가 들어 있습니다. 이 명령은 이미지의 기본
entrypoint를 바꾸지 않으므로 `--entrypoint /usr/local/bin/event-scheduler`로
실행합니다. `deploy/systemd/event-scheduler.service.example`은 digest pin 파일,
`--network host`, 읽기 전용 TOML·calendar mount와 `Restart=on-failure` 예시입니다.
`deploy/systemd/event-scheduler.toml.example`은 모든 source를 꺼 둡니다.

체크포인트 스키마를 처음 적용하거나 기존 설치를 확인하려면 같은 이미지로 실행합니다.
Infisical wrapper가 `FILLWIRE_EVENT_SCHEDULER_DSN`을 자식 프로세스에 전달하며,
명령줄에는 DSN 값을 넣지 않습니다.

```sh
docker run --rm --network host \
  -e FILLWIRE_EVENT_SCHEDULER_DSN \
  --entrypoint /usr/local/bin/event-scheduler \
  ghcr.io/mgh3326/fillwire@sha256:<digest> migrate
```

`migrate`는 포함된 Goose up migration을 트랜잭션으로 적용하고
`fillwire_scheduler.event_scheduler_schema_version` 안에 버전을 기록합니다. 반복 실행은 이미 적용됨을
알리고 변경하지 않습니다. 운영 유닛은 `-e FILLWIRE_EVENT_SCHEDULER_DSN`처럼 이름만
전달합니다. 호스트 측 Infisical wrapper가 환경을 채우며, 비밀값을 unit이나 TOML에
기록하지 않습니다. 앱 기본 health 주소는 `127.0.0.1:8793`입니다. Pi에서는 chart-api가
이미 `8793`을 사용하므로 예시 설정은 `127.0.0.1:8794`로 덮어씁니다. 이 unit의 health는
`http://127.0.0.1:8794/healthz`에서 확인합니다.
`WantedBy=multi-user.target`로 활성화한 unit은 호스트 재부팅 때 시작하고, 프로세스가
실패하면 5초 뒤 재시작합니다.

1. **마이그레이션.** 게시 이미지의 `event-scheduler migrate`를 실행해
   `internal/eventscheduler/migrations/20261221000100_event_scheduler.sql`을 fillwire 소유
   스키마로 적용합니다. DSN은 fillwire 자체 로그인(`checkpoint_dsn_env`)입니다.
   shadow 실행은 격리된 체크포인트 store/schema를 씁니다.
2. **권한.** AT hk 9607이 적용된 환경이며, 쓰기 모드 기본값은 계속 꺼짐(`enabled = false`)입니다.
   권한이 없으면 `store` 오류로 fail-closed됩니다.
3. **후보 DB와 shadow DSN 검증(켜기 전).** 별도 후보 PostgreSQL DB 또는 스냅샷 복원 DB를
   만들고 자체 `public.market_events`·`public.market_event_revisions` 테이블과 writer 권한을
   부여합니다. Go의 `writer_dsn_env`(`AT_MARKETDATA_WRITER_DSN` 등)와 격리된 체크포인트 DSN이
   그 후보 DB를 가리키는지 확인합니다. 아직 `enabled = false`인 채 기동해
   `127.0.0.1:8794/healthz`가 200이고
   `crypto_notices`가 `disabled`인지 확인합니다. **writer DSN을 검증하기 전에는 폴링을 켜지 않습니다.**
4. **shadow 켜기.** Python DAG는 계속 돌린 채 `[sources.crypto_notices] enabled = true`,
   `interval`(기본 `5m`, 목표 `2m`는 부하 확인 뒤), `pages`(기본 5)로 후보 DB에만 수집합니다.
   Upbit·Bithumb DSN은 환경변수 이름으로만 받습니다.
5. **비교.** Python 기준 DB/스냅샷과 Go 후보 DB에 `compare`를 돌려, 모든 요청 거래소가
   양쪽에서 창 안 관측을 가진 (`coverage_complete`) 한 세션 창 이상에서 `parity: true`를
   확인합니다. coverage가 비면 `inconclusive`로 cutover 근거가 아닙니다. parity와 소유자
   cutover 결정 뒤 shadow 인스턴스를 멈추고, 프로덕션 writer DSN 전환은 별도의 통제된
   단계로 수행한 뒤 Python DAG 중지를 결정합니다(이 PR은 Dagu를 건드리지 않음).
6. **되돌리기.** 설정 파일만 바꾸면 실행 중 프로세스는 다시 읽지 않으므로, 활성 Go
   프로세스를 멈추고 `enabled = false` 설정으로 재시작한 뒤 `/healthz`에서 `crypto_notices`가
   `disabled`인지 확인합니다. 이미 쓴 행은 지우지 않습니다.

종료 코드: 0 정상 종료, 1 실행 중 리스너/연결 오류, 2 사용법, 78 설정·DSN·역할 거부.
기본값에서 모든 소스가 꺼져 있으면 상태 포트만 열고 대기합니다(요청·DB 쓰기 없음).

### KR 시장 일일 수집 전환 (hk 9654)

쓰기 모드에서 슬롯 중복 확인에 필요한 `kr_market_breadth`의 `SELECT` 권한이
없으면 breadth 요청과 저장을 건너뜁니다. 일일 투자자·예수금 수집과 저장은 계속하며,
`/healthz`에는 `kr_market_daily_breadth`가 비활성 상태와 사유로 표시됩니다.

AT 일일 잡은 hk 9652 권한 적용 후 스케줄러를 재시작하고, `/healthz`에서
`kr_market_daily_breadth` 비활성 항목이 사라진 것을 확인하고 운영 대조까지 마친 뒤
종료합니다. 권한은 시작할 때 확인하며 놓친 breadth는 소급 수집할 수 없습니다.
전환 중 두 잡이 함께 실행되면 투자자·예수금 행은 충돌 시 기존 행을 보존합니다.

## 시험

```sh
GOMAXPROCS=4 go test -p 2 -count=1 ./internal/eventscheduler ./internal/cryptonotices ./internal/krtradingflags ./cmd/event-scheduler
```

* 기록한 픽스처 `internal/cryptonotices/testdata/{upbit_page,upbit_category_all_page,bithumb_notices}.json`은
  auto_trader `tests/fixtures/crypto_notices`에서 옮겼습니다. 정규화·ticker·kind·Python 호환
  canonical JSON 해시·리비전/오래된 관측/stale·심볼 지우기·clock 샘플링·페이지 상한/절단·
  provider 격리(Upbit universe 실패·긴 cooldown 뒤 Bithumb 커밋/커서)·소스 오류·커서·
  JSONB 정확 10진 비교·coverage/inconclusive gate·compare·설정·health·체크포인트 가짜 스토어 시험이 있습니다.
* PostgreSQL 시험은 CI의 일회용 서비스에서만 돕니다(로컬 DB 서버 금지):
  * `internal/cryptonotices`: `CRYPTO_NOTICES_CI_ADMIN_DSN`, `CRYPTO_NOTICES_CI_WRITER_DSN`.
    스키마 사본은 auto_trader 모델에서 옮긴 `testdata/{market_events,market_event_revisions}.sql`입니다.
    부여된 권한으로 INSERT/리비전/stale/심볼/compare 로더(리비전 순서·리비전-only 창·빈 창·거래소별 coverage 누락 포함)를
    증명하고, hk 7715 권한만 있을 때와 revision append 뒤 market_events UPDATE 권한만 없을 때의
    fail-closed/롤백(두 테이블 0행)을 증명합니다.
  * `internal/eventscheduler`: `FILLWIRE_EVENT_SCHEDULER_CI_DSN`. `fillwire_scheduler` 마이그레이션 up/down과
    체크포인트 Load/SaveSuccess/SaveFailure, PostgreSQL `jsonb` 동등성·`9007199254740993` 숫자 왕복을 증명합니다.
  * `internal/krtradingflags`: `KR_TRADING_FLAGS_CI_ADMIN_DSN`, `KR_TRADING_FLAGS_CI_WRITER_DSN`.
    스키마 사본은 auto_trader 마이그레이션에서 옮긴 `testdata/kr_symbol_trading_flags.sql`입니다.
    hk 9631 권한(열 단위 UPDATE 포함)으로 가드(새 관측만 덮음·오래된 관측 무시·unmapped 비덮음·
    매핑 없는 unmapped 저장·행 없음=unknown)와 Naver 목록에 없는 종목 비삭제를 증명하고,
    `SELECT, INSERT`만 있을 때 충돌 UPDATE가 거부되어 트랜잭션 전체가 롤백되는 것을 증명합니다.
    두 스크래치 DB의 compare-flags parity·차이·동일 DB 거부와 드라이런 파일 비교도 증명합니다.
* CI `upbit-minute-schema` job에 위 시험들을 추가했습니다.

## 범위 밖

다른 소스(hk 9602, 9603), Dagu 변경·등록, 배포, 운영 DB 쓰기. auto_trader 스키마/역할
변경은 AT 마이그레이션이 소유합니다. KR 거래 상태 플래그 소스의 write 모드 활성화와
Dagu 전환은 이 PR이 하지 않습니다(hk 9632).

### DART 일일 공시와 Finnhub 미국 실적

`sources.dart_daily`와 `sources.finnhub_earnings`는 기본 꺼짐입니다. 운영에서
`enabled = true`와 `write = true`를 함께 설정하기 전에 AT의 hk 9645
(`market_event_values`, `market_event_ingestion_partitions`, ID 시퀀스 권한)와
hk 9648 (`market_events` 열별 UPDATE 권한과 hk 9607 비공지 행 갱신 가드
확장)을 적용해야 합니다. 스케줄러는 `at_marketdata_writer`의 권한과 활성 가드에서
`dart`, `finnhub` 지원을 시작 시 읽기 전용으로 확인합니다.

가드 검사 계약(hk 9648이 지켜야 하는 형태)은 다음과 같습니다. 활성 트리거의 함수
본문을 아래 조회로 읽습니다. 행이 없으면 거부합니다.

```sql
SELECT p.prosrc FROM pg_catalog.pg_trigger t
JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid
WHERE t.tgrelid=pg_catalog.to_regclass('public.market_events')
AND t.tgname='trg_market_events_writer_notice_source_guard' AND t.tgenabled IN ('O','A')
AND (t.tgtype & 19)=19;
```

본문은 주석을 버리고 SQL 토큰으로 읽습니다. `OLD.source NOT IN`은 정확히 한 번만
나와야 하고 다음 형태여야 합니다. 목록에는 일반 문자열 리터럴만 씁니다.

```sql
AND (OLD.source NOT IN ('upbit_notice', 'bithumb_notice', 'dart', 'finnhub')
     OR NEW.source IS DISTINCT FROM OLD.source) THEN RAISE EXCEPTION
```

`dart`·`finnhub`의 열 제한은 `OLD.source IN (...)` 조건의 별도 문장으로 씁니다. 이
검사는 출처 목록만 증명하며, 함수의 다른 문장이 행을 거부하지 않는다는 것은 AT
마이그레이션 시험이 증명해야 합니다.

DART의 07:00 KST 실행은 전일·당일, 18:30 KST 실행은 당일을 처리합니다.
두 시각의 재시도 및 재시작 복구는 각 슬롯의 15분 창에 한정됩니다. 이 창을
지났거나 접수 시각 수집이 끝내 `pending`으로 남은 날짜는 아래 "DART 수동 복구"
절차로 복구합니다.

Finnhub는 15:41 KST에 오늘 −7일부터 +60일까지를 확인하며 이미 성공한 날짜는
건너뜁니다. 성공 처리한 빈 미래 날짜를 포함해 Finnhub 파티션을 저장소에서 다시
채울 때는 기존 AT Python CLI에 `--force`를 사용합니다. Go의 수동
`event-scheduler market-events -force`는 대조용 전체 창을 출력하며 DB에
쓰지 않습니다. 스케줄 전환 뒤에도 이 두 AT 수동 복구 경로를 유지합니다.

#### DART 수동 복구

AT 수동 재실행이 성공해도 접수 시각이 저장됐다는 뜻은 아닙니다. 상세 조회가 빈
자본 공시는 AT가 저장된 `raw_payload_json`을 그대로 두므로(`preserve_dart_detail`),
날짜만 있던 `rcept_dt`는 시각을 받아 와도 날짜만 남고 파티션은 `succeeded`가 됩니다.
그래서 재실행 뒤에는 항상 저장된 값을 확인합니다. 예시 날짜는 2026-11-24입니다.

1. AT 저장소에서 해당 날짜 범위를 다시 수집합니다. 저장된 상세는 유지됩니다.

   ```sh
   uv run python -m scripts.ingest_market_events \
     --source dart --category disclosure --market kr \
     --from-date 2026-11-24 --to-date 2026-11-24
   ```

2. 접수 시각이 없는 행을 조회합니다. 0행이면 끝입니다.

   ```sql
   SELECT source_event_id, raw_payload_json->>'rcept_dt' AS rcept_dt, title
   FROM public.market_events
   WHERE source = 'dart' AND left(source_event_id, 8) BETWEEN '20261124' AND '20261124'
     AND coalesce(raw_payload_json->>'rcept_dt', '') !~ '[T ][0-9]{2}:[0-9]{2}'
   ORDER BY source_event_id;
   ```

3. 남은 행의 시각은 Go 수동 실행에서 읽습니다. 이 명령은 DB에 쓰지 않고 OpenDART
   요청 예산은 씁니다. `dart_daily`가 켜진 설정 파일과 `OPENDART_API_KEY`가 필요합니다.
   그 날짜의 18:30 슬롯을 씁니다.

   ```sh
   event-scheduler market-events -source dart -slot 2026-11-24T18:30:00+09:00 \
     -config event-scheduler.toml > dart-2026-11-24.json
   jq -r '.partitions[].filings[]?.event | [.source_event_id, .raw_payload_json.rcept_dt] | @tsv' \
     dart-2026-11-24.json
   ```

4. 출력에 시각(`YYYY-MM-DD HH:MM:00`)이 있는 행만, AT 수집기가 쓰는 DB 역할로 한
   건씩 고칩니다. `rcept_dt`만 바꾸고 날짜 정밀도 발행 값은 비웁니다. 각 문장은
   `UPDATE 1`이어야 합니다. 시각이 없는 행은 추정해 넣지 말고 나중에 3번부터 다시
   합니다.

   ```sql
   UPDATE public.market_events SET
     raw_payload_json = jsonb_set(raw_payload_json, '{rcept_dt}', to_jsonb('2026-11-24 09:15:00'::text)),
     published_date = CASE WHEN published_precision = 'date' THEN NULL ELSE published_date END,
     published_offset = CASE WHEN published_precision = 'date' THEN NULL ELSE published_offset END,
     published_precision = nullif(published_precision, 'date'),
     updated_at = now()
   WHERE source = 'dart' AND source_event_id = '20261124000001'
     AND coalesce(raw_payload_json->>'rcept_dt', '') !~ '[T ][0-9]{2}:[0-9]{2}';
   ```

5. 2번 조회를 다시 실행해 고친 행이 빠졌는지 확인합니다.

### KIS KSD 배당과 기업 일정

`sources.kis_ksd`는 기본 꺼짐입니다. `enabled = true`인 경우 매일 06:15 KST에
당일 포함 최근 8일의 배당과 기업 일정 11종을 조회합니다. 라이브 KIS 앱 키와
시크릿은 `KIS_APP_KEY`, `KIS_APP_SECRET`을 사용합니다. `KIS_TOKEN_REDIS_URL`이
가리키는 캐시에서 기존 라이브 토큰 키 `kis:access_token`을 읽습니다.

DB 적재는 `write = true`를 함께 설정한 경우에만 실행됩니다. 시작 시
`at_marketdata_writer`의 열별 권한, `market_event_values`의 DELETE 권한,
활성 UPDATE 가드의 `kis_ksd` 허용을 확인하고, `market_event_values`의
`trg_market_event_values_writer_ksd_delete_guard` BEFORE DELETE 트리거가
활성이며 함수 본문이 주석이 아닌 코드에서 `kis_ksd`를 명명하는지도
확인합니다. 어느 확인이든 실패하면 쓰기는 거부됩니다. 재수집은 같은
이벤트의 `first_received_at`을 보존하고 이번 응답에서 사라진 지표를
제거합니다.

아래 명령은 KIS 조회 결과를 파일로 저장한 뒤 AT가 적재한 행과 비교합니다.
`sources.kis_ksd.enabled = true`인 설정을 사용합니다. 조회 JSON의
`ksd_results`에는 종류별 `malformed`, `skipped_unscheduled`, `truncated_windows`가
기록됩니다. 집계한 `malformed`가 5건을 초과하면 실행이 실패합니다.

```sh
event-scheduler market-events -source kis_ksd -slot 2026-12-22T06:15:00+09:00 \
  -config event-scheduler.toml > kis-ksd.json
event-scheduler compare-market-events -dry-run-file kis-ksd.json -python-dsn-env AT_REFERENCE_DSN
```
