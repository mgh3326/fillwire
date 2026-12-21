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
같은 루프와 체크포인트 스키마에 추가할 수 있게 작습니다.

## 구성 요소

| 요소 | 위치 | 내용 |
| --- | --- | --- |
| 명령 | `cmd/event-scheduler` | 기본 실행 `event-scheduler -config FILE`, `event-scheduler compare …` |
| 프레임워크 | `internal/eventscheduler` | 소스별 ticker 루프(단일 비행), 체크포인트 Store, `/healthz`, 설정 검증 |
| 체크포인트 스키마 | `internal/eventscheduler/migrations/20261221000100_event_scheduler.sql` | Goose 마이그레이션. fillwire 소유 스키마 `fillwire_scheduler.checkpoints` |
| 첫 소스 | `internal/cryptonotices` | Upbit·Bithumb 공지 정규화·리비전·writer·비교 |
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

[sources.crypto_notices]
enabled = false     # 기본 false. true일 때만 수집
interval = "5m"     # 최소 30s. 목표 2m는 정책·부하 확인 뒤 조정
pages = 5           # 1..20 (auto_trader 기본 5) Upbit 조회 페이지 상한
```

알 수 없는 키, 잘못된 타입, 30초 미만 주기, 1..20 밖 `pages`는 설정 거부(종료 코드 78)입니다.
`[sources.crypto_notices] enabled = true`로 켠 경우에만 DSN 두 개를 요구하고
writer/체크포인트 연결을 엽니다. 꺼 둔 상태에서는 DSN이 없어도 상태 포트만 열고
`/healthz`를 제공합니다.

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
* 업체별로 트랜잭션 하나를 열고 성공 시 커밋, 어느 오류든 롤백합니다. 한 업체
  실패가 다른 업체 수집을 막지 않으며, 실패한 업체의 `inserted`/`revised`/
  `stale_observations`는 0으로 보고합니다. `fetched` 등은 진행분을 남깁니다.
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

* 두 DB에서 같은 수신 시각 창 `[from, to)`의 `market_events` 행(
  `first_received_at` 기준)과 그 행들의 모든 `market_event_revisions`를 READ ONLY로 읽습니다.
  기본 소스는 `upbit_notice,bithumb_notice`, 카테고리 `crypto_exchange_notice`, 시장 `crypto`이며
  `-sources`, `-category`, `-market`, `-role`(기본 `at_marketdata_writer`), `-timeout`으로 바꿀 수 있습니다.
* `market_events`에는 writer를 구분하는 열이 없고 두 writer가 같은 키·같은 행을
  쓰므로, **한 DB만으로는 어느 쪽이 쓴 행인지 구분할 수 없습니다.** 그래서 비교는
  Python 기준 DB/스냅샷(예: AT 읽기 전용 로컬 복제본)과 Go 후보 DB/스냅샷(예: Go가
  별도 스키마·DB에 쓴 결과)을 각각 DSN으로 받습니다. 같은 DB를 양쪽에 주면 자동으로 parity가 됩니다.
* 보고 JSON: `window`, `sources`, `reference_rows`, `candidate_rows`,
  `python_only`(Python에만 있는 이벤트·리비전 행), `go_only`(Go에만 있는 행),
  `differences`(공통 키 행의 열·리비전 열 차이), `parity`.
  비교 열은 제목·심볼·날짜·시각(UTC/KST)·timezone·hint·status·URL·provider 시각/원문·
  `raw_payload_json`(JSON 의미 비교)·리비전 `revision_seq`/`content_hash`/provider 시각/
  `raw_payload_json`입니다. 실제 수신 시계(`first_received_at`, `fetched_at`, `observed_at`)는
  실행마다 다르므로 값 차이로 세지 않고 존재 여부(NULL 여부)만 봅니다.
* 종료 코드: 0 parity, 3 차이 보고, 1 DB 읽기 실패, 2 사용법, 78 설정/DSN/역할 거부.

## 실행·전환 런북

1. **마이그레이션.** `internal/eventscheduler/migrations/20261221000100_event_scheduler.sql`을
   fillwire 소유 스키마로 적용합니다. DSN은 fillwire 자체 로그인(`checkpoint_dsn_env`)입니다.
2. **권한.** AT hk 9607이 적용된 환경에서 `AT_MARKETDATA_WRITER_DSN`으로 writer를 켭니다.
   기본값은 꺼짐이며 권한이 없으면 `store` 오류로 멈춥니다.
3. **첫 실행은 끈 채.** 기본 설정(`enabled = false`)으로 기동해 `/healthz`가 200이고
   `crypto_notices`가 `disabled`인지 확인합니다.
4. **켜기.** `[sources.crypto_notices] enabled = true`, `interval`(기본 `5m`, 목표 `2m`는 부하 확인 뒤),
   `pages`(기본 5)를 정합니다. Upbit·Bithumb DSN은 환경변수 이름으로만 받습니다.
5. **비교.** Python DAG는 그대로 둔 채 Go를 별도 DB/스냅샷에 돌려 `compare`로
   한 세션 창 이상 parity를 확인한 뒤 설계 세션이 Python DAG 중지를 결정합니다(이 PR은 Dagu를 건드리지 않음).
6. **되돌리기.** `enabled = false`로 끄면 요청·쓰기가 멈춥니다. 이미 쓴 행은 지우지 않습니다.

종료 코드: 0 정상 종료, 1 실행 중 리스너/연결 오류, 2 사용법, 78 설정·DSN·역할 거부.
기본값에서 모든 소스가 꺼져 있으면 상태 포트만 열고 대기합니다(요청·DB 쓰기 없음).

## 시험

```sh
GOMAXPROCS=4 go test -p 2 -count=1 ./internal/eventscheduler ./internal/cryptonotices ./cmd/event-scheduler
```

* 기록한 픽스처 `internal/cryptonotices/testdata/{upbit_page,upbit_category_all_page,bithumb_notices}.json`은
  auto_trader `tests/fixtures/crypto_notices`에서 옮겼습니다. 정규화·ticker·kind·Python 호환
  canonical JSON 해시·리비전/오래된 관측/stale·심볼 지우기·clock 샘플링·페이지 상한/절단·
  업체 독립 커밋·소스 오류·커서·compare·설정·health·체크포인트 가짜 스토어 시험이 있습니다.
* PostgreSQL 시험은 CI의 일회용 서비스에서만 돕니다(로컬 DB 서버 금지):
  * `internal/cryptonotices`: `CRYPTO_NOTICES_CI_ADMIN_DSN`, `CRYPTO_NOTICES_CI_WRITER_DSN`.
    스키마 사본은 auto_trader 모델에서 옮긴 `testdata/{market_events,market_event_revisions}.sql`입니다.
    부여된 권한으로 INSERT/리비전/stale/심볼/compare 로더를 증명하고, hk 7715 권한만 있을 때 fail-closed를 증명합니다.
  * `internal/eventscheduler`: `FILLWIRE_EVENT_SCHEDULER_CI_DSN`. `fillwire_scheduler` 마이그레이션 up/down과
    체크포인트 Load/SaveSuccess/SaveFailure를 증명합니다.
* CI `upbit-minute-schema` job에 두 시험을 추가했습니다.

## 범위 밖

다른 소스(hk 9602, 9603), Dagu 변경·등록, 배포, 운영 DB 쓰기. auto_trader 스키마/역할
변경은 AT 마이그레이션이 소유합니다.
