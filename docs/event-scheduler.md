# 이벤트 스케줄러 (`event-scheduler`)

hk 9599. auto_trader에서 Python 컨테이너로 반복 실행하던 시장·이벤트 수집을
fillwire Go 상주 수집기로 옮기는 첫 조각입니다. 상주 루프·소스별 주기·공급자
예산·체크포인트·writer 역할·상태 엔드포인트를 `cmd/event-scheduler`와
`internal/eventscheduler`에 두고, 암호화폐 거래소 공지
(`crypto_notices`), KR 뉴스 (`kr_news`), KRX 공식 일별 통계
(`krx_official_daily`) 등 소스를 구현했습니다. **모든 소스는 설정에서 기본 꺼짐이고**,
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
| KRX 공식 일별 통계 | `internal/krxofficialdaily` | KRX Open API 읽기·엄격한 행 검증·기본 dry-run·같은 트랜잭션 기록 |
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

[sources.krx_official_daily]
enabled = false     # 기본 false. true일 때 KRX Open API를 조회
write = false       # 기본 false. true여야 AT 테이블에 insert-only 기록

```

알 수 없는 키, 잘못된 타입, 30초 미만 주기, 1..20 밖 `pages`는 설정 거부(종료 코드 78)입니다.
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

`event-scheduler compare-news`는 뉴스 행과 링크만 비교합니다. 별도의 읽기 전용 비교 role은
`news_articles` 전체와 `symbol_news_relevance`의 `article_id, market, symbol, feed_source,
status, first_seen_at, hints`, `news_article_related_symbols`의 `article_id, market,
symbol, display_name, source, matched_term, score, rank, relation_type, raw,
relation_evidence, created_at`
열을 읽을 수 있어야 합니다. Naver 뉴스의 전환 증거는 별도 Python 기준 DB와 Go 후보 DB의
전체 KST 날짜 비교입니다.
예: `event-scheduler compare-news -from 2026-12-21T00:00:00+09:00 -to 2026-12-22T00:00:00+09:00 -python-dsn-env PYTHON_NEWS_DSN -go-dsn-env GO_NEWS_DSN -role news_compare_reader`.
두 피드의 윈도우 내 관측이 모두 있어야 coverage가 complete입니다. `n.news.naver.com`의 정규 URL 중복은 `canonical_duplicates`에 표시되고 parity를 통과하지 못합니다.
종목별 공시 수집과 재개 가능한 페이지 frontier는 hk 9635에서 별도로 다룹니다.

### KRX 공식 일별 통계

`krx_official_daily`는 화–토 08:30·10:30 KST에 전날 날짜로 KOSPI
`sto/stk_bydd_trd`와 KOSDAQ `sto/ksq_bydd_trd`를 조회합니다. 두 요청은
HTTPS의 정확한 호스트 `data-dbg.krx.co.kr`에만 보내고 redirect를 거부합니다.
`KRX_OPENAPI_AUTH_KEY` 값은 `AUTH_KEY` 헤더로만 전달하며 출력하지 않습니다.
`BAS_DD`가 요청 날짜와 다르거나 `ISU_CD`가 `^[0-9A-Z]{6}$`가 아니면 그
행을 거부합니다. 숫자는 쉼표를 제거해 정확한 10진 문자열로 보존하며
missing/empty/unparsable/negative 값은 0 대신 NULL과 `field_reasons`로 남깁니다.

기본 설정은 요청과 DB 쓰기를 하지 않습니다. `enabled = true`만 켜면 두
시각에 공급자를 조회해 행 수와 거부 수를 로그에 출력하는 dry-run입니다.
별도 `write = true`가 있어야 `public.krx_official_daily`를 기록합니다.
빈 `OutBlock_1`은 `not_published_yet`, 행이 있으나 한 시장의 모든 행이
거부되면 `all_rows_rejected`로 실패하며 어떤 테이블도 기록하지 않습니다.
쓰기 모드는 `(symbol, session_date)`에 `ON CONFLICT DO NOTHING`을 사용해
최초 수신 행을 보존하고, 수신 KST 날짜가 세션 날짜보다 뒤인 경우에만
시장별 `row_count`/`rejected_count` 완료 증거를 같은 트랜잭션에 넣습니다.
hk 8568의 일봉 대사는 커밋 뒤에도 AT 소유로 남으며 이 소스는 실행하지 않습니다.

AT의 2026-11-25 KOSPI/KOSDAQ 캡처와 hk 6959 합성 알파벳 종목 fixture를
`internal/krxofficialdaily/testdata`에 옮겼습니다. 실제 저장 행과의 한 세션
비교는 승인된 AT 읽기 전용 복제본과 KRX provider key가 준비된 설계 세션에서
수행합니다. 이 PR은 라이브 비교를 주장하지 않습니다.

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
  `checkpoint_load`, `checkpoint_save`, `error`).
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

1. **마이그레이션.** `internal/eventscheduler/migrations/20261221000100_event_scheduler.sql`을
   fillwire 소유 스키마로 적용합니다. DSN은 fillwire 자체 로그인(`checkpoint_dsn_env`)입니다.
   shadow 실행은 격리된 체크포인트 store/schema를 씁니다.
2. **권한.** AT hk 9607이 적용된 환경이며, 쓰기 모드 기본값은 계속 꺼짐(`enabled = false`)입니다.
   권한이 없으면 `store` 오류로 fail-closed됩니다.
3. **후보 DB와 shadow DSN 검증(켜기 전).** 별도 후보 PostgreSQL DB 또는 스냅샷 복원 DB를
   만들고 자체 `public.market_events`·`public.market_event_revisions` 테이블과 writer 권한을
   부여합니다. Go의 `writer_dsn_env`(`AT_MARKETDATA_WRITER_DSN` 등)와 격리된 체크포인트 DSN이
   그 후보 DB를 가리키는지 확인합니다. 아직 `enabled = false`인 채 기동해 `/healthz`가 200이고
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

## 시험

```sh
GOMAXPROCS=4 go test -p 2 -count=1 ./internal/eventscheduler ./internal/cryptonotices ./cmd/event-scheduler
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
* CI `upbit-minute-schema` job에 두 시험을 추가했습니다.

## 범위 밖

다른 소스(hk 9602, 9603), Dagu 변경·등록, 배포, 운영 DB 쓰기. auto_trader 스키마/역할
변경은 AT 마이그레이션이 소유합니다.
