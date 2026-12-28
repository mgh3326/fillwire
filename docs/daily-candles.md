# 일봉 적재기 (`fillwire daily-candles`)

hk 7495, Binance USD-M 레인은 hk 7644. 근거 결정:
- `decision/2026-11-30/at-market-data-to-fillwire` §1–10: 시세 적재를 fillwire 로 옮김. §9 에
  따라 전환 기준은 "Python 과 동일"이 아니라 시장별 품질입니다.
- `decision/2026-11-30/fillwire-toss-rest-allowed`: Toss REST 시세 읽기 허용.

auto_trader 의 Dagu 일봉 동기화(`at-batch2-daily-candles-kr`·`-us`·`-crypto`)를 대체하고, 같은
표(`public.kr_candles_1d`·`us_candles_1d`·`crypto_candles_1d`)에 씁니다. 출발점은 auto_trader
origin/main `e6f8cd27b8dad5f0c5b61d4ad971673b9ba15db2` 의
`app/services/daily_candles/sync_service.py` 규칙입니다.

기본값은 **비활성화** 입니다. `-mode` 를 주지 않으면(`off`) 아무 요청도 보내지 않고 0 으로
끝납니다. 주문·원장 경로와 토큰 발급 경로를 링크하지 않습니다
(`cmd/daily-candles/noorder_test.go`).

## 원천과 규칙

| 시장 | 원천 | 규칙 |
|---|---|---|
| KR | KIS `FHKST03010100`(시장 `J`, 수정주가) **만** | 실행 시각의 **KST 날짜와 같거나 뒤인 봉은 버림**(아직 거래 중). 16:30 실행은 D-1 까지, 다음 날 07:10 실행이 D 를 씀. venue 는 `KRX` 만. Python 은 KIS 실패 시 Toss 로 대체하지만, Toss KR 일봉은 KRX+NXT 통합값이라 KRX 일봉과 다르므로 쓰지 않음(hk 7495 운영자 범위) |
| US | 레인 `[kis]`, Toss 를 켜면 `[kis, toss]`. 첫 레인은 `sha256(symbol)[:8] mod 레인 수`, 오류·빈 응답이면 다음 레인, 끝으로 Yahoo | **한 실행에서 종목당 원천 하나**. 라벨 `kis`·`toss_fallback`(Toss 레인은 배정 레인이어도 이 라벨)·`yahoo_fallback`. 100 종목 단위 동시 수집, KIS 10 동시·10/s, Toss 15 동시(요청은 아래 ratebudget), Yahoo 5 동시 |
| binance-usdm | Binance USD-M `GET /fapi/v1/klines`(Futures Demo 공개 호스트) | 아래 "Binance USD-M 레인" |
| crypto | Upbit `/v1/candles/days` | 닫힌 버킷만(KST 09:00 경계). 경계는 요청 **전에** 정하고 열린 버킷의 시작을 `to`(배타)로 보냄. 그래서 09:00 직전 요청의 응답이 09:00 뒤에 끝나도 열린 날은 들어오지 않고, 열린 봉이 요청 개수를 차지하지도 않음. `source=upbit`, `is_closed=TRUE`, `crypto_instruments.id` 로 저장. 파티션은 `KRW-`/`USDT-` 시장 코드에서만 유도. 요청은 초당 8 개로 Upbit 캔들 그룹 한도(IP 당 초당 10 회) 안에서 간격을 두고, 재시도도 같은 간격을 지킴. 429 는 `Retry-After`(없으면 지터 백오프 창)만큼 기다려 종목당 최대 3 회 다시 시도하고, 그래도 실패하면 그 종목만 `rate_limited` 실패로 보고 |

공통 규칙:
- 봉 시각은 봉 날짜의 00:00 UTC 입니다.
- 숫자는 `repr(float)` 텍스트(예 `71200.0`)로 보냅니다. auto_trader `numeric_bind` 와 같은 값이고,
  저장되는 numeric 의 자릿수도 같습니다.
- `value` 가 없는 원천(KIS 해외, Toss, Yahoo)은 `close*volume`(float 곱) 입니다.
- 값이 빈 문자열인 숫자 필드는 기본값으로 바꾸지 않습니다. 그 원천이 실패하고 다음 레인으로
  넘어갑니다.
- 한 실행은 한 시장만 다루며, 다른 시장의 대상은 거부합니다.

종료 코드: `0` 전부 성공, `3` 일부 실패(attention), `1` 작업 실패(전부 실패, DB 연결 끊김 등).
작업 실패는 요약 `status` 도 `failed` 입니다. 설정 거부는 `78`.

### Binance USD-M 레인 (`-market binance-usdm`, hk 7644)

auto_trader `scripts/collect_binance_usdm_daily.py`(hk 7584, auto_trader `1794ede52`의
`app/services/brokers/binance/usdm_daily_klines.py`·`app/services/candidate_scoring/usdm_daily.py`)가
쓰는 행과 같은 행을 씁니다. 후보 점수(hk 7457)가 `crypto_candles_1d` 에서 읽는 행입니다.

- **호스트:** 수집기가 고정한 Futures Demo 공개 데이터 호스트 `https://demo-fapi.binance.com` **만**
  씁니다(`-usdm-host` 는 이 값 또는 테스트용 loopback `http://` 만 허용, 하위 도메인·포트·경로 거부).
  키·서명 없이 GET 세 개만 보냅니다: `/fapi/v1/exchangeInfo`, `/fapi/v1/ticker/24hr`, `/fapi/v1/klines`.
  주문·계정·서명 경로는 없습니다(`binance_usdm_test.go` 가 소스와 요청을 검사).
  수집기와 같이, 데모 시리즈가 운영 USD-M 시리즈와 같은지는 여기서 검증하지 않습니다.
- **종목:** 기본(`-universe exchange`)은 exchangeInfo 의 `TRADING`·`PERPETUAL`·`quoteAsset=USDT`
  종목 중 24시간 `quoteVolume` 상위 `-max-symbols`(기본 200)개. 거래대금이 없거나 읽을 수 없는
  종목은 뒤로, 같으면 이름순. 거래대금은 float 가 아닌 정확한 십진수로 비교합니다(Decimal).
  `-universe none -targets` 는 수집기의 `--symbols` 입니다(ticker 를 읽지 않음). exchangeInfo 에 없는
  종목은 `not_tradable_usdt_perpetual` 실패. 대상 파일의 기호는 대문자여야 합니다(수집기는 대문자로
  바꿈). exchangeInfo·ticker 읽기 실패는 작업 실패입니다.
- **봉:** `interval=1d&limit=<-horizon>`(기본 100, 1–100). 진행 중인 날도 개수에 들어가고 응답 뒤에
  버립니다. 닫힌 봉 기준은 `close_time <= 실행 시작 시각`(UTC 00:00 경계)이며, 진행 중인 행은 숫자를
  읽기 **전에** 버립니다. 열린 시각이 UTC 00:00 에 맞지 않거나 `close < open`, 8 칸 미만, 숫자가
  아니거나 음수·비유한이면 그 종목 실패(짧은 시리즈를 쓰지 않음). 닫힌 봉이 없는 종목은 실패가
  아니고 아무것도 쓰지 않습니다. kline 요청은 초당 10 개(수집기의 0.1 초 간격).
- **행:** `crypto_candles_1d`, `open`..`close`, `base_volume`=5번 칸, `quote_volume`=7번 칸(거래대금),
  숫자는 `repr(float(Decimal(text)))`, `is_closed=TRUE`, `source=binance_usdm_demo_klines`, 봉 시각은
  봉 날짜 00:00 UTC. INSERT 문은 Upbit crypto 와 바이트까지 같습니다(`testdata/insert_binance-usdm.sql`).
- **종목 행:** write 모드에서 닫힌 봉이 있는 종목마다 수집기의 `_ensure_instrument` 를 그대로
  보냅니다: `INSERT INTO public.crypto_instruments (venue, product, venue_symbol, base_asset,
  quote_asset, status) VALUES ('binance', 'usdm_futures', <symbol>, <baseAsset>, 'USDT', 'active')
  ON CONFLICT (venue, product, venue_symbol) DO NOTHING` 뒤 같은 키로 `id` 를 읽습니다. 이미 있는 행의
  메타데이터는 바꾸지 않습니다. `at_marketdata_writer` 는 `crypto_instruments` SELECT·INSERT 와
  id 시퀀스 USAGE 를 가집니다(hk 7488). AT writer contract(`docs/contracts/market-data-writer.md`)는
  "Binance 등 조회 전용 경로는 식별자를 못 찾으면 보고하고 건너뜀"이라 적고 있어, 이 레인의 시드와
  다릅니다. hk 7644 브리프가 수집기의 시드 형태를 따르라고 했으므로 시드하며, 계약 문서 갱신은
  AT 쪽 후속입니다.

수집기와 다른 점: 종료 코드는 이 명령의 규칙(일부 실패 `3`, 수집기는 `1`), 실패 분류는 닫힌 어휘
(`HTTPStatusError`→`fetch_error`, `ValueError`→`malformed_response`), 쓰기는 아래 INSERT 전용(수집기
저장소의 두 번째 문장인 변경·정산 확인은 없음. 그 문장이 바꿨을 기존 봉, 즉 값이 다르고 원천이
다르거나 열린 행인 봉은 요약 `write.python_would_change` 로 셈), 종목별로 커밋(수집기는 한 트랜잭션), `-universe exchange` 에
`-targets` 를 주면 합집합.

### Toss REST (US 레인)

`decision/2026-11-30/fillwire-toss-rest-allowed` 에 따라 `GET https://openapi.tossinvest.com/api/v1/candles`
(1d, 수정주가)만 호출합니다.
- **토큰:** 기존 토큰 매니저에서 읽기만 합니다. Redis 캐시(`toss:oauth:<16 hex>:access_token`)
  또는 gatewayd `/fetch` 를 쓰고, 발급·갱신은 하지 않습니다.
- **호출 한도:** fillwire `ratebudget` 의 Toss `MARKET_DATA_CHART` 그룹 예산 안에서만 호출합니다
  (`-toss-rate`, `-toss-share`). 429 를 받으면 그 엔드포인트를 닫고, 연속 실패하면 회로를
  엽니다.
- **불변식 테스트:** `internal/quote/contract_test.go` 를 "Toss 호스트 금지"에서 다음 세 가지로
  바꿨습니다.
  - Toss REST 호스트는 허용 목록 파일(`internal/dailycandle/toss.go`)에만 둡니다.
  - 그 파일의 경로는 GET 시세 경로 허용 목록(`/api/v1/candles`)만 쓰고, GET 이 아닌 메서드는
    없습니다.
  - 토큰 발급(`/oauth*`, client credentials)과 계좌·주문 경로는 어디에도 없습니다.

## 쓰기: INSERT 전용

DB 역할 `at_marketdata_writer`(auto_trader hk 7488, SELECT·INSERT 만)로 씁니다.

- `INSERT ... ON CONFLICT (키) DO NOTHING`, `ingested_at = first_received_at = statement_timestamp()`.
  데이터 변경 CTE 없이 평범한 INSERT 로 씁니다(하이퍼테이블).
- UPDATE 권한이 없으므로 저장된 봉을 바꾸거나 `*_revisions` 를 쓰지 않습니다. 충돌한 봉은
  저장된 행과 비교해 요약 `write` 에 남깁니다: `existing_same`, `existing_differs`, 그리고
  `python_would_change`(Python 원천 우선순위였다면 바꿨을 수).
- `crypto_instruments` 에 행이 없는 Upbit KRW 종목(`upbit_krw`)은 쓰기 모드에서 봉이 하나 이상
  있을 때만 시드합니다: `venue` upbit, `product` spot, `venue_symbol` 마켓 코드(예: `KRW-DIA`),
  `base_asset` `KRW-` 뒤(`DIA`), `quote_asset` KRW, `status` active.
  `INSERT ... ON CONFLICT (venue, product, venue_symbol) DO NOTHING` 뒤 같은 키로 id 를 읽고,
  그 뒤에 그 종목의 봉을 씁니다. 기존 행은 바꾸지 않으며 다시 시드하지 않습니다.
  시드로 만든 행 수는 요약 `write.instruments_seeded` 에 남깁니다(Binance USD-M 시드는 이 수에 들어가지 않습니다).
  드라이·그림자 모드는 데이터베이스에 닿지 않으므로 시드하지 않습니다.
  KRW 가 아닌 종목이나 행이 없는 채로 남는 종목은 `instrument_not_seeded` 종목 실패입니다.
  시드 문장이 거부되면(권한, 제약) 그 종목만 실패(`fetch_error`)이고 다른 종목은 계속합니다.
- 한 종목의 문장 오류(제약 위반, 권한)는 그 종목 실패, 연결·풀·종료 오류는 작업 실패입니다.

SQL 원문은 `internal/dailycandle/testdata/insert_{kr,us,crypto}.sql` 에 고정되어 있습니다. 열
이름·형식·키·NOT NULL 열은 테스트가 auto_trader 의 시세 스키마 계약
`contracts/market-data/v1/tables.json`(hk 7488)과 대조합니다.

## 실행

```sh
# 그림자: DB 에 쓰지 않고 JSONL 만. 요약 JSON 의 out_file 을 받아 둔다.
fillwire daily-candles sync -market us -mode shadow -out /var/lib/fillwire/daily \
  -toss-token-source gatewayd-fetch -gatewayd-url https://gatewayd.example.invalid -gatewayd-token-env GATEWAYD_FETCH_TOKEN
# 품질 보고 (그 실행의 파일)
fillwire daily-candles compare -market us -shadow <out_file> -calendar /etc/fillwire/calendar.json
```

| 플래그 | 기본값 | 의미 |
|---|---|---|
| `-market` | — | `kr`·`us`·`crypto`·`binance-usdm` 중 하나 |
| `-mode` | `off` | `dry`(수집·요약만), `shadow`(JSONL), `write`(DB INSERT) |
| `-out` | — | 이미 있는 **디렉터리**. 실행마다 `<market>-<run_id>.jsonl` 한 파일을 씀(shadow 에서 필수) |
| `-dsn-env` | `FILLWIRE_MARKETDATA_DSN` | DB DSN 환경변수 이름. 값은 출력하지 않음 |
| `-universe` | `db`(binance-usdm 은 `exchange`) | `db`: 시장의 universe 표 활성 행. `exchange`(binance-usdm 만): 24시간 거래대금 상위 `-max-symbols` 개. `none`: `-targets` 만 |
| `-targets` | — | `{"targets":[{"market","symbol","partition"}]}`. universe 에 합집합(보유 종목 등) |
| `-horizon` | 10(binance-usdm 100) | 종목당 봉 수, 1–400. binance-usdm 은 klines `limit`(진행 중인 날 포함), 1–100 |
| `-max-symbols` | 200 | binance-usdm `-universe exchange` 의 종목 수 |
| `-usdm-host` | `https://demo-fapi.binance.com` | 이 값 또는 loopback `http://` 만 허용 |
| `-kis-host` / `-kis-rate` | 실전 / 10 | KIS REST 호스트와 프로세스 요청 한도 |
| `-app-key-env` / `-app-secret-env` | `KIS_APP_KEY` / `KIS_APP_SECRET` | KR·US 에 필요 |
| (KIS 토큰) | gatewayd `/fetch` 만 | KR·US 에 `-gatewayd-url`·`-gatewayd-token-env` 필요. KIS 가 토큰을 거부하면 gatewayd 가 재발급하므로(`failed_token_sha256`) 거부된 토큰을 다시 보내지 않음. Redis 캐시 모드는 없음(hk 7495 7차 범위 축소) |
| `-toss-token-source` / `-toss-token-key` | `none` / — | `none` 이면 US Toss 레인 끔. `redis`(캐시 키) 또는 `gatewayd-fetch` |
| `-toss-rate` / `-toss-share` | 5 / 1 | Toss `MARKET_DATA_CHART` 그룹 초당 요청과 이 프로세스 몫((0,1]). 병행 기간에 Python 과 같은 그룹을 쓰면 몫을 줄임 |
| `-redis-url-env` | `REDIS_URL` | `-toss-token-source redis` 의 Toss 토큰 캐시 Redis URL 환경변수 이름 |
| `-gatewayd-url` / `-gatewayd-token-env` | — | gatewayd 설정. KIS(`kis-live`)는 항상, Toss(`toss`)는 `-toss-token-source gatewayd-fetch` 일 때 |
| `-upbit-host` / `-yahoo-host` | 공식 호스트 | `https://` 또는 loopback `http://` 만 허용. Toss 주소는 설정할 수 없음(공유 Toss 토큰이 다른 곳으로 가지 않도록 `openapi.tossinvest.com` 고정) |

**요약:** 표준 출력에 JSON 한 줄로 나옵니다. `run_id`, `out_file`, `status`, `targets_total`,
`fallback_count`, `failed_symbols`, `failed_count`, `rows_fetched`, `rows_kept`, `source_counts`,
`write` 를 담고, US 는 `lane_counts`·`lane_fallbacks`, KR 은 `in_progress_dropped` 를 더합니다.
`error_class` 는 닫힌 어휘(`fetch_error`, `rate_limited`, `token_unavailable`,
`malformed_response`, `no_data`, `instrument_not_seeded`, `database_unavailable`, …)입니다.
US 에서 모든 원천이 오류 없이 빈 결과를 반환한 종목은 `skipped` 에 포함되며 실패로 세지 않습니다.

**JSONL:** 실행마다 자기 파일 하나를 씁니다.
- `O_EXCL` 로 `<market>-<run_id>.jsonl.partial` 을 만들고 다음 순서로 씁니다.
  1. 봉 줄(`run_id` 포함)
  2. 시도한 대상·실패 종목 청크 줄(`run_targets`·`run_failures`, 줄마다 500 개 이하)
  3. 닫는 **실행 기록**(`"kind":"run"`: 상태, 작업 오류, 대상·실패 수)
- 마지막에 fsync 하고 `.jsonl` 로 이름을 바꿔 게시합니다. 요약의 `out_file` 이 그 경로입니다.
- 두 실행이 파일이나 위치를 공유하지 않습니다. 중간에 죽은 실행은 `.partial` 만 남기고,
  `compare` 는 `.partial` 을 거부합니다.
- DB 연결이나 universe 읽기에 실패한 실행도 실패 기록으로 게시합니다.

## 품질 보고 (`compare`)

결정 §9 의 전환 기준을 실행 하나 단위로 보고합니다. 무엇이 있어야 하는지는 남은 행이 아니라
실행 기록과 거래소 달력으로 정합니다.
- **입력:** `-shadow` 는 게시된 실행 파일 하나(요약의 `out_file`)입니다. 실행이 둘 이상이거나
  닫는 기록이 없거나 청크 수가 맞지 않는 파일은 거부합니다. `-run-id` 를 주면 파일의 실행과
  같아야 합니다.
- **달력:** `-calendar` 는 kr·us 에 필수입니다. market-tap 과 같은 운영자 달력 파일을 씁니다
  (`kr_closed`, `us_closed`, `us_early_close`). crypto 는 매일이 세션입니다.
- **저장 쪽:** 그 실행이 **시도한 모든 대상**을 읽습니다. crypto 는 열린 행(`is_closed=false`)
  까지 읽습니다.
- **범위:** `-from` 기본값은 실행 봉의 최소 날짜입니다. `-to` 기본값은 실행 봉의 최대 날짜와
  **기대 마지막 세션** 중 늦은 쪽입니다. 기대 마지막 세션은 실행 시작 시각에서 달력으로 계산합니다:
  - KR: 실행 KST 날짜 전의 마지막 거래일
  - US: 정규장 마감이 실행 시작 이전인 마지막 세션
  - crypto: 마지막으로 닫힌 Upbit 일

  그래서 최신 세션을 놓친 실행이 범위를 앞당겨 숨기지 못합니다. 거꾸로 된 범위는 실패합니다.

보고 항목:
- **세션:** 범위 안, 기대 마지막 세션까지의 달력 거래일입니다(crypto 는 닫힌 날 전부). 양쪽
  모두 없는 날도 기대 봉으로 남아 `fillwire_missing_by_date` 에 잡힙니다.
- **커버리지:** `coverage.expected` 는 대상 × 세션 수입니다. 여기에 다음을 보고합니다.
  - `fillwire_missing`·`stored_missing` 과 날짜별 수. 예를 들어 US 2026-11-27(반일장)이 저장
    쪽에 없으면 `stored_missing_by_date["2026-11-27"]` 로 나옵니다.
  - `recovered_by_fillwire`: fillwire INSERT 가 채울 수 있는 저장 쪽 빈 곳.
  - `blocked_by_open_row`: crypto 키를 열린 행이 차지해 INSERT 로 채울 수 없는 빈 곳.
- **정확성:** 둘 다 가진(닫힌) 봉의 일치 정도입니다. `exact_text` 는 숫자 텍스트까지 같음,
  `numeric_equal` 은 자릿수만 다름, `float_equal` 은 numeric_bind 이전에 저장된 행입니다. 그 밖에
  `value_mismatch` 와 필드별 수, `source_differs` 를 보고합니다. 차이마다 `fillwire_confirmed`
  (fillwire 가 마감 후 가져왔는지)를 적습니다. 저장 쪽의 확정 여부는 `first_received_at` 으로
  알 수 없으므로 `stored_confirmed: "unknown"` 입니다. Python 정산 확인 리비전 읽기는 hk 7488
  권한 이후의 후속 작업입니다.
- **지연:** `latency_fillwire`·`latency_stored` 는 마감 후 초입니다. 마감은 KR 20:00 KST, US 그
  날의 달력 마감(조기 마감일은 13:00 ET), crypto 다음 UTC 자정입니다.
  `stored_received_after_settle` 은 지연 사실일 뿐 확정이 아닙니다.

**판정:** Python 행과의 차이는 보고만 하고 실패로 치지 않습니다. `quality_ok`(종료 `0`)는
다음 세 가지를 모두 만족할 때입니다.
- 실행 상태가 `ok`
- 실패 대상 없음
- `-expect-empty` 로 뺀 대상(신규 상장 등)을 제외하고 기대 봉이 fillwire 에 모두 있음, 그리고
  기대 봉이 1 개 이상

아니면 `3`(`problems` 에 이유), 비교 불가는 `1` 입니다.

## 전환 순서

결정 §4·§10 에 따라 시장별로 진행합니다.

1. hk 7488 역할·권한 배포를 확인합니다. crypto universe 를 DB 에서 읽으려면
   `public.upbit_symbol_universe` SELECT 가 필요합니다(초안 7488 권한에 없음). 그 전에는
   `-universe none -targets` 로 대상을 줍니다.
2. **그림자:** Python DAG 를 유지한 채 같은 일정으로 `-mode shadow` 를 돌립니다. **그 회차의**
   `out_file` 로 `compare -shadow <out_file> -calendar ...` 를 실행합니다. 요약이나 그 파일이
   없으면 품질 확인 실패로 봅니다. `quality_ok`, 커버리지, 지연, 정확성 차이를 기록합니다.
3. **병행 쓰기:** 쓰기는 비대칭입니다. fillwire 는 충돌하면 아무것도 바꾸지 않습니다. Python 은
   INSERT 뒤에 값 변경·정산 확인 문장을 실행하므로, fillwire 가 먼저 쓴 봉도 바꾸고 리비전을
   남길 수 있습니다. 그래서 fillwire 쓰기 실행을 **Python 실행이 끝난 뒤**로 잡습니다(예: KR
   16:50, 다음 날 07:30). 그러면:
   - 요약 `write.existing_same`·`existing_differs` 가 Python 관측과의 독립 대조가 됩니다.
   - `write.inserted` 는 Python 이 그 회차에 쓰지 않은 봉(독립 관측 없음)이고, 이것이 쓰기
     시점의 누락 복구 증거입니다. 같은 회차 `compare` 는 fillwire 가 쓴 뒤의 표를 읽으므로
     정확성 증거가 아닙니다. 그 compare 는 커버리지·지연·`blocked_by_open_row` 를 주며,
     `recovered_by_fillwire` 는 0 이어야 합니다.
   - 그 회차 창의 `public.*_candles_1d_revisions`(`batch_id` 가 `daily-sync-` 로 시작)를 함께
     봅니다.
4. 품질이 확인되면 그 시장의 Python 수집기·Dagu 잡·코드를 정리합니다(결정 §10). crypto 는
   `blocked_by_open_row` 가 0 이거나 그 행을 고친 뒤여야 합니다. 열린 행은 fillwire 의 INSERT 로
   대체되지 않습니다.

Dagu 예시(일정은 기존 AT DAG, 이미지·env·달력 파일 경로는 자리표시자). 출력 파일은 컨테이너
밖에 남아야 `compare` 가 읽으므로 호스트 디렉터리를 같은 경로로 마운트합니다. 이미지는
distroless `nonroot`(uid/gid 65532)로 실행되고 `-out` 디렉터리는 미리 있어야 하므로, 먼저 만들어
둡니다. compare 단계에는 sync 요약의 `out_file` 을 넘깁니다.

```sh
sudo install -d -o 65532 -g 65532 -m 0750 /var/lib/fillwire/daily
```

KR·US 는 KIS 토큰을 gatewayd `/fetch`(provider `kis-live`)에서만 받습니다. 그래서 KR·US 명령에는
`-gatewayd-url` 과 `-gatewayd-token-env` 가 꼭 있어야 하고, 없으면 수집 전에 78 로 끝납니다.
`--env-file` 은 값만 넣고 플래그는 넣지 못합니다. env 파일(`/etc/fillwire/daily-candles.env`,
값은 Infisical)에 넣는 항목은 다음과 같습니다(이름은 자리표시자).

`docker run --env-file` 은 `=` 뒤 줄 끝까지를 값으로 넣으므로(줄 안 `#` 도 값의 일부), 설명은
반드시 따로 된 `#` 줄에 둡니다.

```sh
# at_marketdata_writer DSN (universe 읽기·write 모드)
FILLWIRE_MARKETDATA_DSN=...
# KIS REST 헤더
KIS_APP_KEY=...
KIS_APP_SECRET=...
# gatewayd /v1/tokens/kis-live/fetch 호출 자격증명 (-gatewayd-token-env 가 이 이름을 가리킴)
GATEWAYD_FETCH_TOKEN=...
```

```yaml
# at-batch2-daily-candles-kr 대체: 16:30 KST 월–금, 익일 07:10 KST 화–토
schedule:
  - "CRON_TZ=UTC 30 7 * * 1-5"
  - "CRON_TZ=Asia/Seoul 10 7 * * 2-6"
max_active_runs: 1
steps:
  - name: sync
    script: |
      rc=0
      # 요약은 셸 변수로 받아 이 단계의 Dagu 로그에 남긴다(공유 /tmp 파일을 쓰지 않음).
      summary=$(docker run --rm --network host --env-file /etc/fillwire/daily-candles.env \
        --volume /var/lib/fillwire/daily:/var/lib/fillwire/daily \
        "$(cat /var/lib/fillwire/daily-candles.image)" \
        daily-candles sync -market kr -mode shadow -out /var/lib/fillwire/daily \
          -gatewayd-url https://gatewayd.example.invalid -gatewayd-token-env GATEWAYD_FETCH_TOKEN) || rc=$?
      printf '%s\n' "$summary"
      if [ "$rc" -eq 3 ]; then logger -t fillwire-daily "market=kr status=attention" || true; exit 0; fi
      exit "$rc"
    timeout_sec: 1800
```

exit 3(일부 실패)은 attention 으로 남기고 성공 처리합니다. 실패한 대상은 실행 기록에 남으므로
`compare` 가 `failed_targets` 로 보고하고 `3` 으로 끝납니다. US 는 `CRON_TZ=UTC 0 22 * * 1-5`
(07:00 KST)에 같은 gatewayd 플래그로 돌립니다. Toss 레인을 쓰면 `-toss-token-source gatewayd-fetch`
를 더합니다. crypto 는 `CRON_TZ=UTC 0 0 * * *`(09:00 KST)이고, KIS·gatewayd 플래그가 필요 없습니다.
binance-usdm 은 지금의 Dagu 브리지와 같은 09:10 KST(`CRON_TZ=UTC 10 0 * * *`)에
`daily-candles sync -market binance-usdm -mode shadow -out /var/lib/fillwire/daily` 로 돌리고, KIS·gatewayd·
universe DSN 이 필요 없습니다(shadow·dry 는 DB 를 열지 않음). `compare -market binance-usdm` 은 달력 없이
매 UTC 일을 세션으로 봅니다. 쓰기 전환 순서는 다른 시장과 같습니다: AT 수집기가 끝난 뒤 쓰기를
돌려 `write.existing_same`·`existing_differs` 로 대조한 다음, 수집기와 브리지를 정리합니다(설계 세션).

## Python 과 다른 점 (결정 §9: 같을 필요 없음)

- KR 에 Toss 대체가 없습니다(위 표).
- 보유 종목 합집합: fillwire 는 계좌를 읽지 않으므로 `-targets` 로 줍니다.
- UPDATE·리비전·정산 확인·instrument 시드가 없습니다(위 "쓰기").
- Yahoo:
  - 휴장일 목록 없이 평일 16:00 ET 마감으로 마지막 닫힌 세션을 고릅니다. 휴장일에는 Yahoo
    행이 없어 결과가 같고, 조기 마감일 13:00–16:00 ET 사이 실행만 다릅니다.
  - yfinance 의 쿠키·crumb 절차는 하지 않습니다.
  - 개발 호스트에서는 Yahoo 가 429 로 응답했으므로, Yahoo 대체는 운영에서 품질 보고로
    확인합니다.

## 검증

`internal/dailycandle/testdata/gen_goldens.py` 는 auto_trader 의 실제 변환 코드에 같은 픽스처를
넣어 `goldens.json` 을 만듭니다. Go 테스트는 봉 시각·숫자 텍스트·원천을 바이트 단위로
대조합니다. Upbit 픽스처는 실제 공개 응답(2026-11-30) 녹화이고, KIS·Toss 는 문서화된 응답
형식, Yahoo 는 v8 chart 형식입니다.

Binance USD-M 은 `testdata/gen_usdm_goldens.py` 가 auto_trader `1794ede52` 의 수집기
(`collect_usdm_daily`, `store_usdm_daily`)를 문서 형식 픽스처(`usdm_*.json`)와 기록용 세션으로 돌려
`usdm_goldens.json` 을 만듭니다. Go 테스트는 선택 종목 순서, 요청, 실패 종목, 봉 날짜, 그리고 수집기가
보낸 종목 시드 문장·값과 모든 봉의 모든 열(숫자는 값과 저장 자릿수)을 대조합니다.

```sh
GOMAXPROCS=4 go test -p 2 ./internal/dailycandle ./internal/dailycandlecmd ./cmd/daily-candles ./internal/quote
```
