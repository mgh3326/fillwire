# KIS REST 분봉 shadow 폴러 (`market-tap`)

hk 6344 / 설계 `docs/design/6321-go-quote-collector.md` §3.1·§8. `market-tap` 은 KIS 국내
(`FHKST03010200`, 시장 `J`=KRX·`NX`=NTX)와 해외(`HHDFS76950200`) **분봉 GET 만** 호출하는
shadow 폴러입니다. 결과는 JSONL 파일과 Redis Stream 에 쓰고, `-db-writer` 를 켤 때만 US 봉을
`public.us_candles_1m` 에 씁니다([아래](#publicus_candles_1m-writer-기본-off), 기본 off).
KR 분봉을 `public.kr_candles_1m` 에 쓰는 기록기(`-kr-writer`, 기본 off)는
[kr-minute-writer.md](kr-minute-writer.md) 를 보세요. 한 프로세스는 한 시장의 기록기만 돌립니다.
주문·정정·취소·원장 경로와 KIS 토큰 발급 경로를 링크하지 않습니다.

기본값은 **비활성화** 입니다. `-enabled` 없이 실행하면 아무 요청도 보내지 않고 0으로
끝납니다.

## 실행

```sh
market-tap \
  -enabled \
  -targets /etc/fillwire/market-tap-targets.json \
  -calendar /etc/fillwire/market-tap-calendar.json \
  -out /var/lib/fillwire/market-tap/bars.jsonl \
  -token-redis rediss://redis.example.invalid:6380/0 \
  -once
```

| 플래그 | 기본값 | 의미 |
|---|---|---|
| `-enabled` | off | 켜지 않으면 아무 것도 하지 않음 |
| `-targets` | — | auto_trader `build_targets` 결과를 옮긴 대상 목록 JSON |
| `-calendar` | — | 거래일 달력 JSON(휴장일·미국 조기 마감) |
| `-out` | — | JSONL 추가 기록 경로 |
| `-redis` | — | Redis Stream 기록 URL (`minute:kis:<venue>:<symbol>`, `MAXLEN ~ 100000`) |
| `-once` | false | 한 번만 폴링(없으면 `-interval`, 기본 5분) |
| `-us-day-market` | off | KIS 미국 주간거래 분봉 원천을 추가([아래](#미국-주간거래us_day-원천-기본-off)). 달력에 `us_day_market` 창이 없으면 exit 78 |
| `-workers` | 4 | 동시 분봉 GET 수 |
| `-host` | KIS 실전 | REST 호스트. `https://` 또는 loopback `http://` 만 허용(그 외 exit 78). 모의는 `https://openapivts.koreainvestment.com:29443` |
| `-provider` / `-account-ref` | `kis` / `live` | `internal/ratebudget` 키. 같은 브로커의 두 번째 키는 기동 거부(exit 78) |
| `-rate` / `-burst` | 20 / 20 | provider 전역 토큰 버킷(KIS 실전 한도) |
| `-endpoint-rate` / `-endpoint-burst` | 20 / 20 | endpoint 버킷 |
| `-research-share` | 0.25 | 전역 버킷 중 이 프로세스의 고정 몫 |
| `-token-source` | `redis` | `redis`(공유 캐시 읽기) 또는 `gatewayd-fetch`(gatewayd `/fetch`) |
| `-token-key` | `kis:access_token` | Redis 토큰 키(모의는 `kis_mock:<host>:<app-key 지문>:access_token`) |
| `-token-redis` | — | JSONL 만 쓸 때 토큰을 읽을 Redis URL. 비우면 `-redis` 를 씀 |
| `-gatewayd-url` / `-gatewayd-token-env` / `-gatewayd-provider` | — | `gatewayd-fetch` 설정. provider는 `kis-live`/`kis-mock` |
| `-app-key-env` / `-app-secret-env` | `KIS_APP_KEY` / `KIS_APP_SECRET` | KIS REST 헤더에 쓸 자격증명의 환경변수 이름. 값은 로그에 남지 않음 |
| `-kr-discovery` 외 | off | KR 기록기 전용. 1분마다 KIS 등락률 순위(`FHPST01700000`, KRX·NXT)를 읽어 ±3% 를 넘은 종목을 기록기 대상 뒤에 붙이고, 승격·강등 기록을 `-kr-discovery-dir` 에 시작마다 새 JSONL 로 씀. [kr-discovery.md](kr-discovery.md) |
| `-kr-writer` 외 | `off` | KR 분봉 DB 기록기. `-kr-writer` 를 켜면 `-out`/`-redis` 없이도 실행되고 `-kr-targets-url` 을 쓸 수 있음. `-db-writer`·`-targets-url`·`-us-day-market` 과 함께 쓰지 않음. [kr-minute-writer.md](kr-minute-writer.md) |

AT 대상 응답을 쓴 폴은 `target_snapshot` 에 `computed_at` 과 `age_seconds` 를 기록합니다.
캐시 시각이 없으면 정렬된 심볼 목록의 `symbols_sha256` 과 `fetched_at` 을 기록합니다.

종료 코드: `0` 정상, `1` 실행 실패, `2` 명령줄 오류, `78` 설정 거부. KIS 자격증명
환경변수가 비어 있으면 기동을 거부합니다.

## 토큰

`-token-source redis` 는 auto_trader/gatewayd 가 Redis 에 게시한 access token 을
`internal/kisread` 계약으로 **읽기만** 합니다. JSONL 만 쓰는 실행은 `-token-redis` 로 토큰 캐시를 지정합니다(이 경우 Redis Stream sink 는 꺼집니다). `-token-source gatewayd-fetch` 는 gatewayd 의
`POST /v1/tokens/{provider}/fetch` 만 호출하고 토큰을 메모리에 둡니다. 어느 쪽도 발급·갱신·
잠금·쓰기를 하지 않습니다. 만료 응답(`EGW00123`/`EGW00121`)을 받으면 토큰 원본을 한 번 다시
읽고 GET 을 한 번만 재시도합니다.

## 달력

Go 는 auto_trader 의 `exchange_calendars` 데이터를 재현하지 않습니다. `-calendar` 파일에
같은 달력의 **휴장일 전부**와 미국 조기 마감을 넣습니다. 주말은 자동 휴장이고, 그 밖의
평일은 파일에 없으면 열린 세션으로 봅니다. 따라서 파일에서 빠진 휴장일은 `UNKNOWN` 이
아니라 세션으로 표기되므로, 운영자는 auto_trader 달력의 휴장일을 빠짐없이 옮겨야 합니다.

```json
{
  "kr_closed": ["2026-12-25"],
  "us_closed": ["2026-11-26"],
  "us_early_close": {"2026-11-27": "13:00"}
}
```

알 수 없는 키, 잘못된 날짜·시각은 기동 거부(exit 78)입니다.

## 대상 목록

Go 는 종목을 고르지 않습니다. auto_trader 의 `build_targets` 결과를 다음 모양으로 옮깁니다.

```json
{"targets": [
  {"market": "kr", "symbol": "005930", "venue": "KRX"},
  {"market": "kr", "symbol": "005930", "venue": "NTX"},
  {"market": "us", "symbol": "NVDA", "venue": "NASD"}
]}
```

KR venue 는 `KRX`/`NTX`, US venue 는 `NASD`/`NYSE`/`AMEX` 만 허용합니다. 주간거래 코드
(`BAQ`/`BAY`/`BAA`)는 대상 목록에 넣지 않습니다(넣으면 exit 78).

## 미국 주간거래(US_DAY) 원천 (기본 off)

hk 6347 / 설계 §4.4. `-us-day-market` 을 켜면 대상 목록의 US 종목마다 주간거래 분봉을
한 번 더 읽습니다.

### 공식 근거

KIS 공식 샘플 저장소 `koreainvestment/open-trading-api`, 커밋
`b0a0d33b7e5f863a8f3c6790f50adb840829c806` (2026-11-27 확인).

| 확인한 것 | 값 | URL |
|---|---|---|
| TR·경로 | `HHDFS76950200` `/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice` (정규장 해외 분봉과 같음) | [inquire_time_itemchartprice.py](https://github.com/koreainvestment/open-trading-api/blob/b0a0d33b7e5f863a8f3c6790f50adb840829c806/examples_llm/overseas_stock/inquire_time_itemchartprice/inquire_time_itemchartprice.py#L97) |
| 주간거래 거래소 코드 `EXCD` | `BAY` 뉴욕, `BAQ` 나스닥, `BAA` 아멕스. 주간거래는 최대 1일치 분봉 | [같은 파일 51행](https://github.com/koreainvestment/open-trading-api/blob/b0a0d33b7e5f863a8f3c6790f50adb840829c806/examples_llm/overseas_stock/inquire_time_itemchartprice/inquire_time_itemchartprice.py#L51) |
| 한국 일자·시각 필드 | `kymd`·`khms` | [chk_inquire_time_itemchartprice.py](https://github.com/koreainvestment/open-trading-api/blob/b0a0d33b7e5f863a8f3c6790f50adb840829c806/examples_llm/overseas_stock/inquire_time_itemchartprice/chk_inquire_time_itemchartprice.py#L35-L38) |

확인하지 못한 것:

- **실제 API 응답은 측정하지 않았습니다.** 위 값은 공식 샘플에서 확인한 것이며, 이
  저장소에서 KIS 를 호출해 본 적이 없습니다. 켠 뒤 첫 세션에서 응답을 확인해야 합니다.
- 주간거래 봉의 라벨이 **시작** 분이라는 것은 같은 TR 의 정규장 규칙에서 가정한
  것입니다.
- 주간거래 시간은 공식 샘플끼리 다릅니다
  ([10:00~16:00](https://github.com/koreainvestment/open-trading-api/blob/b0a0d33b7e5f863a8f3c6790f50adb840829c806/examples_user/overseas_stock/overseas_stock_functions_ws.py#L218),
  [10:00~18:00](https://github.com/koreainvestment/open-trading-api/blob/b0a0d33b7e5f863a8f3c6790f50adb840829c806/legacy/Sample01/kis_ovrseastk.py#L656), KST).
  그래서 코드에 시간을 박지 않고 달력 파일의 창을 씁니다.

### 달력의 주간거래 창

```json
{
  "us_closed": ["2026-11-26"],
  "us_day_market": [
    {"start": "2026-11-30T10:00:00+09:00", "end": "2026-11-30T16:00:00+09:00"}
  ]
}
```

위 시각은 형식 예시입니다. auto_trader 가 쓰는 Toss `market-calendar/US` 의 `dayMarket`
창(hk 6322)을 옮깁니다. 시작 포함·끝 제외이고 RFC3339(오프셋 필수), 창 하나는 24시간
이하, 겹치면 안 됩니다.

주간거래의 열림·닫힘은 **이 창으로만** 정합니다. `us_closed`·조기 마감·정규장 마감은
주간거래에 적용하지 않습니다. 파일은 기동 때 한 번 읽으므로 창을 갱신하면 다시
시작해야 합니다.

폴 보고의 `us_day_market`:

| 필드 | 값 |
|---|---|
| `state` | `open`(창 안), `closed`(창 사이), `uncovered`(파일의 첫 창 이전·마지막 창 이후: 닫혔는지 알 수 없음. 파일을 갱신하세요) |
| `targets` | 대상 목록에서 만든 주간거래 대상 수 |
| `read` | 이번 폴에서 읽었는지. 창 안이거나, 창이 끝난 뒤 `max(15분, -interval × 2)` 이내 |
| `rows` | 이번 폴에서 쓴 주간거래 행 수 |

### 행

- `venue` 는 `BAQ`/`BAY`/`BAA` 이고 `source` 는 `KIS` 입니다. 정규장 venue 봉과 키·Redis
  Stream(`minute:kis:BAQ:<symbol>`)을 공유하지 않습니다.
- `time_utc` 는 `kymd`·`khms`(KST)에서, `session_date` 는 기존 20:00 ET 롤오버 규칙으로
  정합니다. 창 안에서 시작한 봉은 `US_DAY`, 밖은 `UNKNOWN` 입니다.
- JSONL·Redis 출력의 venue 는 위 코드 그대로입니다. `public.us_candles_1m` 에는
  [US 분봉 writer](#publicus_candles_1m-writer-기본-off) 가 `KIS_DAY` 로 바꿔 씁니다(auto_trader hk 7037).

### 한도와 실패

주간거래 읽기는 정규장 대상을 다 쓴 뒤에 돌고, provider 전역 버킷을 함께 씁니다.
endpoint 버킷과 회로는 따로(`HHDFS76950200.US_DAY|…`)이며 `Isolated` 라서 provider 회로
판정에 들어가지 않습니다.

- 패스는 먼저 대상 하나를 단독으로 읽어 반개방 회로의 probe 로 쓰고, 나머지는 그 결과를
  본 뒤 병렬로 읽습니다. probe 대상은 패스마다 목록 순으로 돌아가므로, 항상 실패하는
  종목 하나가 probe 를 계속 붙잡지 않습니다.
- 회로가 아직 열린 창(남은 대기 시간이 있는 `circuit_open`)인 대상은 기다리지 않고
  `circuit_open` 으로 보고한 뒤 건너뜁니다. 대기 시간이 0 인 거절은 건너뛰지 않고 기다렸다가
  다시 시도합니다.
- 주간거래 패스는 `DayMarketBudget`(기본 30초) 안에 끝냅니다. 시작하지 못하거나 대기가 예산을
  넘는 대상은 `day_budget` 으로 보고하며, 정규장 다음 폴이 그만큼 밀리지 않습니다.
- 정규장 행은 주간거래 패스 전과 종료(오류 포함) 시 sink 를 flush 해서 버퍼에 남지 않습니다.

끄려면 `-us-day-market` 을 뺍니다. `us_day_market` 키를 모르는 이전 이미지는 그 키가 있는
달력을 거부하므로(exit 78), 이미지를 되돌릴 때는 달력의 키도 지웁니다.

## public.us_candles_1m writer (기본 off)

hk 7493 / 결정 `decision/2026-11-30/at-market-data-to-fillwire`. `-db-writer` 를 켜면 이
폴러의 **US 봉만** auto_trader 의 운영 분봉 저장소 `public.us_candles_1m`(hk 8715) 형태로 만듭니다. KR 봉은 이
writer 로 가지 않습니다(`other_market` 로 셈). 코드는 `internal/usminute` 입니다.

| 모드 | 동작 |
|---|---|
| `off` (기본) | 아무 것도 하지 않음 |
| `dry` | 행을 만들고 수만 보고(`would_write`) |
| `shadow` | `-db-shadow-out` JSONL 에 넣을 행을 추가 기록. DB 연결 없음 |
| `write` | DSN 으로 직접 `INSERT`. `-db-shadow-out` 을 주면 같은 행을 JSONL 에도 기록 |

```sh
FILLWIRE_MARKETDATA_DSN='postgres://fillwire_marketdata:…@db…/at?sslmode=verify-full' \
market-tap -enabled -us-day-market \
  -targets-url https://auto-trader…/trading/api/research-minutes/targets \
  -targets-token-env RESEARCH_MINUTES_INGEST_TOKEN -us-venues-db \
  -calendar /etc/fillwire/market-tap-calendar.json \
  -db-writer shadow -db-shadow-out /var/lib/fillwire/market-tap/us_candles_1m.jsonl \
  -token-redis rediss://…
```

| 플래그 | 기본값 | 의미 |
|---|---|---|
| `-db-writer` | `off` | `off`/`dry`/`shadow`/`write` |
| `-db-shadow-out` | — | shadow 필수, write 선택. `dry`·`off` 에서 주면 거부 |
| `-db-dsn-env` | `FILLWIRE_MARKETDATA_DSN` | DSN 을 담은 환경변수 이름. 값은 로그에 남지 않음 |
| `-db-role` | `at_marketdata_writer` | 풀의 연결마다 `SET ROLE` 로 이 그룹 권한으로 바꾸고 `current_user` 를 확인. 실패하면 기동 거부(exit 78) |
| `-targets-url` | — | auto_trader `GET …/research-minutes/targets?market=us` 를 폴마다 읽음(`-targets` 와 둘 중 하나) |
| `-targets-token-env` / `-targets-token-header` | — / `X-Research-Minutes-Ingest-Token` | targets API 의 machine token |
| `-us-venues` | — | `{"NVDA":"NASD","BRK.B":"NYSE"}` (us_symbol_universe 추출) |
| `-us-venues-db` | off | `us_symbol_universe` 의 활성 행에서 거래소를 읽음. 역할에 그 표 SELECT 가 필요 |

targets API 는 종목만 주므로 거래소는 `-us-venues` 또는 `-us-venues-db` 중 정확히 하나로
정합니다(Python `resolve_us_exchanges` 와 같은 표, `is_active` 행만, NASD/NYSE/AMEX 만).
거래소를 모르는 종목은 경고로 보고하고 읽지 않습니다. targets 읽기에 실패하면 직전 목록을
유지합니다.

DSN 의 사용자는 auto_trader hk 7488 계약대로 NOLOGIN 그룹 `at_marketdata_writer` 를 상속하는
전용 LOGIN(위 예의 `fillwire_marketdata`)입니다. writer 는 연결마다 `SET ROLE
at_marketdata_writer` 를 실행해 그 그룹의 권한만으로 동작합니다. 그룹 구성원이 아니면
`SET ROLE` 이 거부되어 기동하지 않습니다. `compare` 는 `-db-role ''` 로 이 단계를 건너뛸 수
있습니다.

`-once` 실행은 targets 읽기가 실패했거나 마지막 flush 뒤에도 쓰지 못한 행(`retry_pending`)이
남거나 거부된 봉(`refused`)이 있으면 exit 1 입니다. 재시도 대기열은 메모리에만 있으므로 프로세스가 끝나면 사라집니다. DSN 은 loopback·유닉스 소켓이 아니면 `sslmode=require`/`verify-ca`/`verify-full`
이어야 합니다.

### 행 규칙 (auto_trader Python writer 와 동일)

hk 7488 계약·스키마 스냅샷이 나오기 전까지 auto_trader origin/main `e6f8cd27b` 의
`session_minutes_collector` US 경로를 그대로 따릅니다
(`internal/usminute/testdata/at_schema_us_candles_1m.json`).

- 열: `time, session_date, symbol, exchange, session_segment, source, open, high, low,
  close, volume, value, retrieved_at, batch_id`(`exchange` 는 아래의 venue 값, shadow JSONL 키는
  `time_utc`·`venue`). `INSERT … ON CONFLICT (time, symbol, exchange) DO UPDATE`(hk 8715 브리지와 같은
  절)는 저장 행에 진짜 수신 근거가 없을 때만(`batch_id` 가 NULL·backfill·promote) 근거 컬럼과
  `receipt_ohlcv` 를 한 번 붙입니다(`inserted` 로 셈). 최초 수신이 있는 행은 바뀌지 않고 DELETE 는
  없습니다. auto_trader hk 8857 의 컬럼 UPDATE 권한이 먼저 적용돼야 하며, 없으면 모든 insert 가
  실패합니다.
- `retrieved_at` 은 그 봉을 담은 KIS 응답을 받은 시각, `batch_id` 는 폴마다
  `fillwire-minutes-us-YYYYMMDDTHHMMSSZ-<8hex>` (Python 은 `session-minutes-us-…`).
- 마감 봉만: `time_utc + 1분 + 10초 <= 요청 직전 시각`(폴러), 그리고 writer 가
  수신 시각으로 다시 확인합니다.
- `session_date` 는 20:00 ET 롤오버, `session_segment` 는 위 행 규칙의 값입니다.
- venue: 정규 `NASD`/`NYSE`/`AMEX`. KIS 주간거래(`BAQ`/`BAY`/`BAA`)는 **`KIS_DAY`**,
  `source=KIS`, `value` 는 KIS `eamt`, 달력 주간거래 창 안이면 `US_DAY` 밖이면 `UNKNOWN`
  (auto_trader hk 7037·`minute_ingest.decide_bar`). `TOSS_INTEGRATED` 는 Python 의 Toss
  피드(`source=TOSS`, `value` NULL) 전용이라 이 writer 는 쓰지 않습니다. 키가 겹치면 한
  출처의 수신이 버려지기 때문입니다.
- 정규 venue 에 `US_DAY`, `KIS_DAY` 에 정규 라벨, 다른 출처, 값 없는 봉, 날짜 불일치,
  2000-01-01 이전 시작은 거부하고 `refused` 로 셉니다. `KIS_DAY` 봉은 `decide_bar` 처럼 가격이
  양수가 아니거나 OHLC 가 맞지 않거나 거래량·거래대금이 음수이면 거부합니다.
- 종목은 DB 점 표기(`BRK/B`·`brk-b` → `BRK.B`)로 씁니다. 정적 `-targets` 의 표기와 무관하게
  auto_trader 와 같은 키가 됩니다.
- 쓰기는 symbol × venue 묶음마다 한 트랜잭션입니다. 표가 거부한 행은 그 행만 버리고
  ([아래](#분봉-db-writer-거부된-봉과-권한-hk-9721)), 그 밖의 이유로 실패한 묶음은 `write_errors`(SQLSTATE
  종류만, 메시지 없음)로 보고하고 다음 flush 에 다시 넣습니다(최대 20000행). 폴러의 값 지문 중복 제거로
  같은 봉을 다시 내보내지 않으므로 이 재시도가 없으면 재시작 전까지 빠집니다.

폴 보고 뒤에 `market-tap us_candles_1m` 로그로 `rows`, `inserted`, `already_present`,
`refused`, `refusals`, `other_market`, `by_venue`, `write_errors`, `retry_pending`, `missing_privileges` 를
남깁니다.

Python 수집기와의 차이(비교 도구에 gap 으로 나타남):

- 새로 승격된 mover 의 이전 페이지 backfill(hk 6510 `keyb` 페이징)은 하지 않습니다. 한
  폴은 대상마다 최신 한 페이지(120개)만 읽습니다.
- Python 은 `eamt` 를 `int()` 로 읽어 소수가 있는 페이지 전체를 실패로 버립니다. 이
  writer 는 그 값을 그대로 씁니다.
- Python 의 가격은 float 를 거친 `Decimal` 이라 `231.15`, 이 writer 는 KIS 문자열
  `231.1500` 을 그대로 넘깁니다. NUMERIC 값으로는 같습니다.

### 회전된 JSONL로 기간 비교

`-out`, `-db-shadow-out`, `-kr-writer-out` 은 각각 한 프로세스가 맡습니다. 다음 행을
쓰기 전에 UTC 날짜가 바뀌었거나 그 행을 추가하면 활성 파일이 128 MiB를 넘을 때 파일을
회전합니다. 기존 활성 파일의 날짜는 첫 행의 `time_utc`에서 UTC로 계산하며, 읽을 수 없으면
파일의 수정 시각을 사용합니다. 보관 이름은 `<path>.<YYYYMMDD>`, 같은 날짜의 다음 파일은
`<path>.<YYYYMMDD>.1`, `<path>.<YYYYMMDD>.2` 순입니다. 심볼릭 링크로 설정한 경로는
링크 대상 파일 옆에 보관됩니다. 개행 없이 끝난 활성 파일도 다음 행을 쓰기 전에 원본 그대로
보관합니다.

비교 기간의 행을 담을 수 있는 보관 파일을 UTC 날짜와 **숫자** 접미사 순서로 나열하고,
해당하는 활성 파일의 스냅샷을 마지막에 붙입니다. 날짜 접미사는 파일의 날짜이므로 행의
거래일 범위는 비교 명령의 기간 옵션으로 지정합니다. 마지막 행이 모두 개행으로 끝나면
`cat`으로 합칩니다. 개행이 없는 정상 행도 보존하려면 확인한 파일 목록을
`awk '1'`에 순서대로 넘겨 각 행 끝에 개행을 붙입니다.

```sh
awk '1' us_candles_1m.jsonl.20261201 us_candles_1m.jsonl.20261201.1 \
  us_candles_1m.jsonl.snapshot > us-period.jsonl
market-tap compare -shadow us-period.jsonl -python python-period.jsonl \
  -from 2026-12-01T09:00:00Z -to 2026-12-02T01:00:00Z
```

개행 없이 끝난 조각은 합치기 전에 해당 파일을 비교기에 개별 입력으로 확인합니다.
`truncated_tail`로 집계된 경우에만 `sed '$d' <part> > <clean-copy>`로 마지막 조각이
제외된 복사본을 만들어 목록에 넣습니다. 정상 행은 `awk '1'`에서 보존합니다. 형식·스키마
오류는 읽기 실패로 드러납니다. 비교 보고서의 `truncated_tail`은 두 입력에서 건너뛴 미완성
마지막 행의 합입니다.

### 비교 도구

```sh
market-tap compare -shadow us_candles_1m.jsonl -db-dsn-env FILLWIRE_MARKETDATA_DSN \
  [-from 2026-12-01T09:00:00Z -to 2026-12-02T01:00:00Z]
```

shadow JSONL(과 표에 이미 있는 `fillwire-minutes-us-` 행)을 같은 종목·시간 창의 Python
행(`session-minutes-us-`·`minutes-ingest-us-`)과 비교해 JSON 으로 출력합니다. 창을 안 주면
fillwire 행의 첫 분~마지막 분이고, 비었거나 거꾸로 된 창은 거부합니다(exit 2). `-python FILE` 로 DB 대신 JSONL 을 줄 수 있습니다.

- venue 별: 같은 키의 `equal`/`mismatched`(OHLCV·value 는 수치 비교, 라벨·날짜·출처는
  문자열), `only_fillwire`/`only_python` 과 예시, 수신 지연(`retrieved_at − (time_utc+1분)`)
  p50/p90/p99/max, fillwire 가 먼저 받은 키 수
- `cross_source_day_market`: 둘 다 `US_DAY` 인 fillwire `KIS_DAY` 와 Python `TOSS_INTEGRATED`
  의 같은 분 대조(다른 피드라 판정하지 않음)
- `internal_gaps`: 각 writer 의 종목·venue·세션일 안에서 빠진 분 수(체결 없는 분 포함, 정보용)
- 정규 venue 에서 두 writer 의 키가 하나도 겹치지 않으면 `ok: false`, `inconclusive: true` 로 출력하고
  종료 코드 `3` 을 반환합니다. 키가 하나라도 겹치면 `inconclusive` 는 생략되고 `ok` 는 겹친 키의 값 일치 여부를 뜻합니다.

종료 코드 `0` 일치, `3` 같은 키에 다른 값 또는 비교 불충분, `2` 사용법, `78` 설정 거부. 표에 두 writer 가
같은 키를 쓰면 먼저 쓴 쪽만 남으므로, 값 비교는 fillwire 를 `shadow` 로 돌리는 동안 합니다.

## 분봉 DB writer: 거부된 봉과 권한 (hk 9721)

KR 기록기(`-kr-writer`, [kr-minute-writer.md](kr-minute-writer.md))와 US 기록기(`-db-writer`)에 같이
적용됩니다.

### 거부된 봉은 그 봉만 버립니다

- **행 거부**는 PostgreSQL 의 SQLSTATE 클래스 `22`(데이터 예외)·`23`(제약 위반)입니다. 평소에는 읽기(KR)나
  symbol × venue 묶음(US) 하나를 savepoint 없이 지금까지와 같은 문장으로 씁니다. 행 거부가 나면 롤백하고
  새 트랜잭션에서 봉마다 `SAVEPOINT` 를 두고 다시 씁니다. 거부된 봉만 빠지고 나머지는 커밋됩니다. KR 은
  봉의 insert 와 경매 정정이 같은 savepoint 를 씁니다. 전부 거부돼도 빈 결과를 커밋하며 오류가 아닙니다.
- US 는 거부된 행과 같은 key(시각·종목·거래소)의 뒤 수신본(정정본)이 같은 묶음에 있으면 수신 순서대로
  다음 것을 씁니다.
- **그 밖의 실패**(`42501`, `40xxx`, `53xxx`, `55xxx`, `57xxx`, `08xxx`, 시간 초과, 연결 오류, 커밋 실패)는
  지금까지처럼 읽기·묶음 전체의 실패입니다. 두 번째 시도 중에 나도 같습니다. `refused` 로도 `inserted` 로도 세지
  않습니다. 커밋 중 연결이 끊기면 결과는 알 수 없습니다. PostgreSQL 이 이미 커밋했을 수 있어 행이 남고, 다음
  시도에서 `already_present` 로 보고될 수 있습니다.
- KR live 읽기 실패는 다음 읽기에서 다시 시도합니다. US live 쓰기 실패는 메모리 재시도 대기열에 넣어
  다음 flush 에서 다시 씁니다. 대기열이 가득 차면 오래된 행부터 버리고 `retry_dropped` 로 셉니다.
- US backfill 의 `WriteBackfill` 실패는 live 재시도 대기열에 넣지 않고 폴러에 반환해 `backfill_write_failed` 를
  올립니다. 실패한 backfill 쓰기는 완료로 표시되지 않고, 세션이 유효하고 종목이 여전히 대상에 남아 있는 동안
  대기 상태로 남아 다음 backfill walk 에서 다시 시도합니다.
- KR 검사(guard)도 봉 단위입니다. 라벨·출처·분 정렬·세션 날짜·가격·거래량·거래대금이 어긋난 봉은
  `dry`·`shadow`·`write` 에서 그 봉만 거부합니다. 종목 형식이 틀렸거나 venue 를 모르거나 한 읽기에 종목·
  venue 가 섞이면 읽기 전체를 거절합니다. US 의 행 검사에서 거부된 봉도 같은 필드로 보고합니다.
- 거부된 봉의 재시도: KR 은 "기록함"으로 표시하지 않으므로 그 봉이 페이지에 남아 있는 동안 다시
  시도합니다. backfill 읽기는 확인 처리해 복구를 반복하지 않습니다. US 는 재시도 대기열에 넣지 않습니다.

### 보고

`market-tap kr writer` 의 `result` 와 `market-tap us_candles_1m` 보고의 필드:

| 필드 | 값 |
|---|---|
| `refused` | 그 폴에서 거부된 봉 수(US 보고에서는 0이면 생략). `already_present` 에는 넣지 않음. KR 에서 같은 봉을 다시 시도해 또 거부되면 다시 셈 |
| `refusals` | 최대 20건의 `{symbol, venue, minute, class}`. `class` 는 `check_violation`, `not_null_violation`, `sqlstate_<코드>`, `guard` 중 하나. 가격과 DB 메시지는 싣지 않음 |
| `missing_privileges` | 쓰기 권한이 모자랄 때만. 예: `public.kr_candles_1m UPDATE(receipt_ohlcv)` |

거부된 봉은 WARN 로그로도 남깁니다(폴당 최대 20줄). 웹소켓 기록기는 봉 하나가 읽기 하나라서 거부되면
`write_errors` 를 올리고 `last_write_error` 를 `refused` 로 둔 뒤 로그를 남깁니다.

`-once` 실행은 봉이 하나라도 거부되면 exit 1 입니다(KR·US, `dry`·`shadow` 의 검사 거부 포함).

### 쓰기 권한 확인 (`write` 모드)

풀을 열고 역할을 바꾼 뒤 `has_table_privilege`/`has_column_privilege` 로 확인합니다.

- 대상 표 스키마의 `USAGE`. 없으면 `schema public USAGE` 만 보고하고, 표 권한은 그 뒤 확인에서 봅니다.
- insert 대상 컬럼의 `INSERT`(표 단위 권한도 인정), upsert `SET` 컬럼의 `UPDATE`(auto_trader hk 8857), PostgreSQL 이 읽는 컬럼의
  `SELECT`(충돌 `WHERE`, 충돌 대상, `EXCLUDED` 컬럼).
- KR 은 `public.kr_auction_minute_revisions` 의 insert 컬럼 `INSERT`·충돌 대상 `SELECT` 와, 정정 쿼리가
  `public.kr_candles_1m` 에서 읽는 컬럼의 `SELECT`.

모자라면 표와 권한을 적은 ERROR 로그 한 줄을 남기고 폴 보고에 `missing_privileges` 를 넣습니다. 프로세스는
멈추지 않고, JSONL/Redis 출력과 쓰기 시도는 계속됩니다. 모자라는 동안에는 폴 시작마다 다시 확인하고,
권한이 주어지면 필드가 사라집니다. 확인 쿼리 자체가 실패하면 WARN(`privilege_check_failed`)만 남기고
권한 부족으로 보지 않으며 다음 폴에서 다시 확인합니다. 웹소켓 기록기는 기동 때 한 번 확인해 로그만
남깁니다.

## 행 규칙 (Python 과 동일)

- 봉은 거래소 현지 시각(주간거래 venue 는 KST)의 **시작** 분으로 표기되고, 형성 중 봉도 응답에 포함됩니다.
  `봉 시작 + 1분 + 10초 <= 요청 직전 시각` 일 때만 기록합니다.
- KR `value` 는 일 누적 거래대금입니다. 직전 같은 KST 날짜 행과의 차이, 또는 venue 첫
  분(KRX 09:00, NTX 08:00)의 누적값 자체일 때만 거래대금을 기록하고, 그 밖에는 `null`
  입니다. 누적값이 감소한 행, 그 다음 행, 값을 읽지 못한 행, 버려진 행 다음 행도
  `null` 입니다. 행은 버리지 않습니다.
- US `value` 는 분당 값이므로 그대로 기록합니다.
- 같은 대상·분·값 지문으로 이미 기록한 봉은 다음 폴링에서 다시 쓰지 않고, 값이 바뀐 봉은 한 번 다시 씁니다.
  KIS 가 같은 꼬리 페이지를 돌려주므로 이 중복 제거가 없으면 JSONL 이 무한히 커지고 분당 거래대금이
  두 번 집계됩니다.

`session_segment` 는 `KRX_REGULAR`, `KRX_AFTER`, `NXT_PRE`, `NXT_OVERLAP`,
  `NXT_POST`, `US_PRE`, `US_REGULAR`, `US_POST`, `US_DAY`(주간거래 원천), 또는 `UNKNOWN` 입니다. 주말·휴장일로 표시된
  날과 창 밖 시간대는 `UNKNOWN` 입니다.

행 한 줄의 키 순서는
`time_utc, session_date, symbol, venue, session_segment, source, open, high, low, close,
volume, value` 이고, 10진 필드는 정확한 문자열, `value` 는 증명되지 않으면 `null` 입니다.
이 직렬화는 auto_trader 의 `bars_from_frame`·`session_segment_of` 출력과 바이트 단위로
비교합니다(`internal/marketminute/testdata/bars/`). Redis 에는 `null` 필드가 없으므로
`value` 키를 생략합니다.

## ratebudget

`internal/ratebudget` 의 계층 버킷을 씁니다. 요청마다 provider 전역 버킷과
`TR_ID|path` endpoint 버킷을 모두 통과해야 하고, 거절은 `rate_limited`/`circuit_open`/
`budget_cut` 중 하나로 보고한 뒤 `RetryAfter` 만큼 기다렸다가 다시 시도합니다. 429 또는
KIS `EGW00201` 은 endpoint 버킷을 닫고, 5xx·전송 실패는 회로 실패로 기록합니다. 별도의
limiter 는 두지 않습니다. 주간거래 대상의 `circuit_open` 은 재시도하지 않습니다(위 절).

## 검증

```sh
go test ./internal/marketminute ./internal/markettapcmd ./internal/ratebudget ./internal/usminute ./cmd/market-tap
```

`cmd/market-tap/noorder_test.go` 는 링크된 패키지(`go-kis` 주문 패키지, `internal/exec*`,
`internal/kislive`, `internal/kismockedge`, `internal/gatewayd`, `internal/reader`)와
바이너리의 주문 심볼·주문 경로/TR 을 검사합니다. `internal/usminute` 의 픽스처 테스트는
KIS 응답 모양의 픽스처를 실제 client·poller·writer 로 돌린 행을, 같은 픽스처를 auto_trader
의 `KISClient.inquire_overseas_minute_chart` → `bars_from_frame`(정규)과
`minute_ingest.decide_bar`(KIS_DAY)에 넣어 만든 `testdata/python_rows.jsonl` 과 열 단위로
비교합니다(`testdata/generate_python_rows.py`). `internal/marketminute` 골든 테스트는
Python 함수가 만든 행과 세션 라벨을 바이트 단위로 비교합니다.
