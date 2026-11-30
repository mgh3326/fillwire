# 일봉 적재기 (`fillwire daily-candles`)

hk 7495 / 결정 `decision/2026-11-30/at-market-data-to-fillwire` §1–8. auto_trader 의 Dagu
일봉 동기화(`at-batch2-daily-candles-kr`·`-us`·`-crypto`, `scripts/sync_daily_candles.py` →
`app/services/daily_candles/sync_service.py`)를 대체합니다. 같은 표
(`public.kr_candles_1d`·`us_candles_1d`·`crypto_candles_1d`)에 같은 규칙으로 씁니다. 기준
구현은 auto_trader origin/main `e6f8cd27b8dad5f0c5b61d4ad971673b9ba15db2` 입니다.

기본값은 **비활성화** 입니다. `-mode` 를 주지 않으면(`off`) 아무 요청도 보내지 않고 0 으로
끝납니다. 주문·원장 경로와 토큰 발급 경로를 링크하지 않습니다
(`cmd/daily-candles/noorder_test.go`).

## 규칙 (Python 과 동일)

| 시장 | 원천 | 규칙 |
|---|---|---|
| KR | KIS `FHKST03010100`(시장 `J`, 수정주가), 실패·빈 응답이면 Toss 1d(`source=toss`) | 실행 시각의 **KST 날짜와 같거나 뒤인 봉은 버림**(아직 거래 중). 16:30 실행은 D-1 까지, 다음 날 07:10 실행이 D 를 씀. venue 는 `KRX` 만 |
| US | 레인 `[kis]` 또는 `[kis, toss]`. 첫 레인은 `sha256(symbol)[:8] mod 레인 수`, 오류·빈 응답이면 다음 레인, 끝으로 Yahoo | **한 실행에서 종목당 원천 하나**. 라벨 `kis`·`toss_fallback`(Toss 레인은 배정 레인이어도 이 라벨)·`yahoo_fallback`. 100 종목 단위 동시 수집, KIS 10 동시·10/s, Toss 15 동시·5/s, Yahoo 5 동시 |
| crypto | Upbit `/v1/candles/days` | 닫힌 버킷만(KST 09:00 경계). 경계는 요청 **전에** 정하고 열린 버킷의 시작을 `to`(배타)로 보내므로, 09:00 직전 요청의 응답이 09:00 뒤에 끝나도 열린 날은 들어오지 않고, 열린 봉이 요청 개수를 차지하지 않음, `source=upbit`, `is_closed=TRUE`, `crypto_instruments.id` 로 저장. 파티션은 `KRW-`/`USDT-` 시장 코드에서만 유도 |

공통: 봉 시각은 봉 날짜의 00:00 UTC, 숫자는 Python `numeric_bind(float(x))` 가 보내는 텍스트
(`repr(float)`, 예 `71200.0`)로 보내 저장되는 numeric 의 자릿수까지 같습니다. `value` 가 없는
원천(KIS 해외, Toss, Yahoo)은 `close*volume`(float 곱) 입니다. 한 실행은 한 시장만 다루며
다른 시장의 대상은 거부합니다. 종료 코드는 `sync_daily_candles.py` 와 같습니다: `0` 전부 성공,
`3` 일부 실패(attention), `1` 작업 실패(전부 실패, DB 연결 끊김 등). 설정 거부는 `78`.

## 쓰기: INSERT 전용

DB 역할 `at_marketdata_writer`(auto_trader hk 7488, SELECT·INSERT 만)로 씁니다.

- `INSERT ... ON CONFLICT (키) DO NOTHING`, `ingested_at = first_received_at = statement_timestamp()`.
  Python 의 첫 문장과 같습니다. 데이터 변경 CTE 없이 평범한 INSERT 로 씁니다(하이퍼테이블).
- Python 의 두 번째 문장(값이 바뀐 봉의 UPDATE + `*_revisions` 기록, 정산 확인)은 UPDATE 권한이
  필요해 **하지 않습니다**. 대신 충돌한 봉을 저장된 행과 비교해 요약의 `write` 에
  `existing_same`·`existing_differs`·`python_would_change`(Python 원천 우선순위라면 바꿨을 수)를
  남깁니다. 전환 전 이 수가 0 인지, 아니면 그 차이를 받아들일지 운영자가 판단합니다.
- `crypto_instruments` 에 없는 시장은 시드하지 않고 그 종목 실패(`instrument_not_seeded`)로
  남깁니다(INSERT 권한 없음). Python 은 실행마다 KRW 시장을 시드합니다.
- 한 종목의 문장 오류(제약 위반, 권한)는 그 종목 실패, 연결·풀·종료 오류는 작업 실패입니다.

SQL 원문은 `internal/dailycandle/testdata/insert_{kr,us,crypto}.sql` 에 고정되어 있고, 열
이름·형식·키는 `testdata/schema_snapshot.json`(AT 마이그레이션에서 옮긴 사본, hk 7488 의
`contracts/market-data/v1/tables.json` 이 나오면 교체)과 테스트로 대조합니다.

## 실행

```sh
# 그림자: DB 에 쓰지 않고 JSONL 만
fillwire daily-candles sync -market kr -mode shadow -out /var/lib/fillwire/daily/kr.jsonl
# 쓰기 (JSONL 도 남기려면 -out)
fillwire daily-candles sync -market kr -mode write -out /var/lib/fillwire/daily/kr.jsonl
# 비교
fillwire daily-candles compare -market kr -shadow /var/lib/fillwire/daily/kr.jsonl
```

| 플래그 | 기본값 | 의미 |
|---|---|---|
| `-market` | — | `kr`·`us`·`crypto` 중 하나 |
| `-mode` | `off` | `dry`(수집·요약만), `shadow`(JSONL), `write`(DB INSERT) |
| `-out` | — | 남긴 봉을 JSONL 로 추가. shadow 에서 필수 |
| `-dsn-env` | `FILLWIRE_MARKETDATA_DSN` | DB DSN 환경변수 이름. 값은 출력하지 않음 |
| `-universe` | `db` | `db`: 시장의 universe 표 활성 행. `none`: `-targets` 만 |
| `-targets` | — | `{"targets":[{"market","symbol","partition"}]}`. universe 에 합집합(보유 종목 대체) |
| `-horizon` | 10 | 종목당 봉 수(`DAILY_CANDLE_SYNC_BARS_*`), 1–400 |
| `-kis-host` / `-kis-rate` | 실전 / 10 | KIS REST 호스트와 프로세스 요청 한도 |
| `-app-key-env` / `-app-secret-env` | `KIS_APP_KEY` / `KIS_APP_SECRET` | KR·US 에 필요 |
| `-kis-token-source` / `-kis-token-key` | `redis` / `kis:access_token` | KIS 토큰을 Redis 또는 gatewayd `/fetch` 에서 **읽기만** |
| `-toss-token-source` / `-toss-token-key` | `none` / — | `none` 이면 KR 의 Toss 대체와 US 의 Toss 레인이 꺼짐(Python `toss_api_enabled=false` 와 같음). `redis`(`toss:oauth:<16 hex>:access_token`) 또는 `gatewayd-fetch` |
| `-redis-url-env` | `REDIS_URL` | 토큰 캐시 Redis URL 환경변수 이름 |
| `-gatewayd-url` / `-gatewayd-token-env` | — | `gatewayd-fetch` 설정(KIS `kis-live`, Toss `toss`) |
| `-upbit-host` / `-toss-host` / `-yahoo-host` | 공식 호스트 | `https://` 또는 loopback `http://` 만 허용 |

요약은 표준 출력에 JSON 한 줄입니다. Python 결과의 키(`status`, `targets_total`,
`fallback_count`, `failed_symbols`, `failed_count`, US 의 `lane_counts`·`lane_fallbacks`,
KR 의 `in_progress_dropped`)에 `rows_fetched`·`rows_kept`·`source_counts`·`write` 를 더합니다.
`failed_symbols` 의 `error_class` 는 닫힌 어휘(`fetch_error`, `rate_limited`,
`token_unavailable`, `malformed_response`, `no_data`, `instrument_not_seeded`, …)입니다.

## 비교 (`compare`)

`sync -out` 은 실행마다 봉 줄(`run_id` 포함) 뒤에 **실행 기록** 한 줄(`"kind":"run"`: 시도한
대상 전부, 실패 종목, 상태, 작업 오류)을 덧붙입니다. `compare` 는 한 실행만 비교합니다. 기본은
파일에서 그 시장의 마지막 완료 실행이고, `-run-id` 로 고를 수 있습니다. 같은 파일에 쌓인 예전
실행의 봉은 쓰지 않으므로 오래된 관측이 최신 차이를 가리지 않습니다. 실행 기록이 없는(중단된)
실행은 비교하지 않습니다. 저장 쪽은 그 실행이 **시도한 모든 대상**을 날짜 범위(`-from`/`-to`,
기본 그 실행 봉의 최소·최대 날짜; 봉이 없으면 둘 다 필요, 거꾸로 된 범위는 실패)에서 읽습니다.
따라서 실패했거나 봉이 0개인 대상의 저장 행도 `only_stored` 로 잡힙니다. 출력:

- `run_id`·`run_status`·`targets_total`·`failed_targets`·`targets_without_bars`
- `exact_text`(숫자 텍스트까지 같음), `numeric_equal`(자릿수만 다름), `float_equal`(numeric_bind
  이전에 저장된 float 이진 전개 행), `value_mismatch` 와 `mismatch_fields`
- `source_mismatch`
- `only_fillwire`(Python 의 빈 곳), `only_stored`(fillwire 의 빈 곳)
- `latency_stored`(저장 행의 `first_received_at`, 없으면 `ingested_at`)와 `latency_fillwire`
  (fillwire 의 요청 시작)의 마감 후 초. 마감은 Python 저장소 정의: KR 봉 날짜 20:00 KST, US
  16:00 ET(조기 마감 미반영), crypto 다음 UTC 자정
- `differences` 최대 50 건

종료 코드: `0` 일치(실행 상태 `ok`, 실패 대상 없음, 값·원천·빈 곳 차이 없음), `3` 차이 있음,
`1` 비교 불가. crypto 는 `is_closed = TRUE` 인 저장 행만 읽습니다(Python 읽기와 같음). 열린 행은
빈 곳으로 나옵니다.

## 전환 순서

결정 §4 에 따라 시장별로 진행합니다.

1. hk 7488 역할과 권한이 배포됐는지 확인합니다. crypto universe 를 DB 에서 읽으려면
   `public.upbit_symbol_universe` SELECT 가 필요합니다(초안 7488 권한에 없음). 그 전에는
   `-universe none -targets` 로 대상을 줍니다.
2. **그림자**: Python Dagu 를 유지한 채 같은 일정으로 `-mode shadow` 를 돌리고, Python 실행 뒤
   `compare` 로 `value_mismatch`·`source_mismatch`·양쪽 빈 곳을 확인합니다.
3. **병행 쓰기**: `-mode write -out ...` 로 바꿉니다. 두 쓰기는 **비대칭**입니다. fillwire 는
   충돌하면 아무것도 바꾸지 않습니다. Python 은 INSERT 뒤에 값 변경·정산 확인 문장을 실행합니다.
   그래서 fillwire 가 먼저 쓴 봉을 Python 이 바꾸고 리비전을 남길 수 있는데, 이때 fillwire 요약에는
   `inserted` 만 보입니다. fillwire 의 `existing_differs`·`python_would_change` 는 Python 이 먼저 쓴
   경우만 잡습니다. 이 단계에서는 매 실행 뒤에 다음 두 가지를 확인합니다.
   - Python 실행 뒤 `compare` (같은 실행의 JSONL 과 최종 저장 행)
   - 그 실행 창의 `public.*_candles_1d_revisions` (`batch_id` 가 `daily-sync-` 로 시작하는 행, `kind`
     별 수)
4. 두 확인이 깨끗하면 Python DAG 를 끕니다. 그 뒤로는 정산 확인 리비전과 값 변경 리비전이 쌓이지
   않는다는 점을 전환 기록에 남깁니다.

Dagu 예시(일정은 기존 AT DAG 그대로, 이미지와 env 파일 경로는 자리표시자):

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
      docker run --rm --network host --env-file /etc/fillwire/daily-candles.env \
        --volume /var/lib/fillwire/daily:/var/lib/fillwire/daily \
        "$(cat /var/lib/fillwire/daily-candles.image)" \
        daily-candles sync -market kr -mode shadow -out /var/lib/fillwire/daily/kr.jsonl || rc=$?
      if [ "$rc" -eq 3 ]; then logger -t fillwire-daily "market=kr status=attention" || true; exit 0; fi
      exit "$rc"
    timeout_sec: 1800
```

출력 파일은 컨테이너 밖에 남아야 `compare` 가 읽습니다. 그래서 호스트 디렉터리를 같은 경로로
마운트합니다. `-out` 은 상위 디렉터리를 만들지 않습니다. 이미지는 distroless `nonroot`(uid/gid
65532)로 실행되므로 먼저 만들어 둡니다.

```sh
sudo install -d -o 65532 -g 65532 -m 0750 /var/lib/fillwire/daily
```

exit 3(일부 실패)은 위처럼 attention 으로 남기고 성공 처리합니다. 실패한 대상은 실행 기록에
남으므로 `compare` 가 `failed_targets` 로 보고하고 0 이 아닌 값으로 끝납니다.

US 는 `CRON_TZ=UTC 0 22 * * 1-5`(07:00 KST 화–토), crypto 는 `CRON_TZ=UTC 0 0 * * *`
(09:00 KST) 입니다.

## Python 과 다른 점

- 보유 종목 합집합: Python 은 US(KIS 보유 + 수동 보유)와 crypto(Upbit 잔고)를 더합니다.
  fillwire 는 계좌를 읽지 않으므로 `-targets` 로 줍니다.
- UPDATE·리비전·정산 확인·instrument 시드 없음(위 "쓰기").
- Yahoo: 휴장일 목록 없이 평일 16:00 ET 마감으로 마지막 닫힌 세션을 고릅니다. 휴장일에는
  Yahoo 행이 없어 결과가 같고, 조기 마감일 13:00–16:00 ET 사이 실행만 다릅니다(예약 실행은
  22:00 UTC). yfinance 의 쿠키·crumb 절차는 하지 않습니다. 개발 호스트에서는 Yahoo 가 429 로
  응답해 실제 응답을 녹화하지 못했으므로 Yahoo 대체는 운영에서 `compare` 로 확인합니다.
- 속도 제한은 간격 방식(버스트 없음)이라 Python 의 슬라이딩 창보다 같거나 느립니다.

## 검증

`internal/dailycandle/testdata/gen_goldens.py` 가 auto_trader 의 실제 변환 코드
(`_build_domestic_daily_frame`, `_build_overseas_daily_frame`, `fetch_kr_daily_toss`, Upbit
`_fetch_candles_raw`+`_filter_closed_buckets`, `fetch_us_daily_yahoo_fallback`+
`_filter_closed_buckets_nyse`, `frame_to_rows`, `_drop_bars_not_yet_final`)에 같은 픽스처를
넣어 `goldens.json` 을 만듭니다. Go 테스트는 봉 시각·숫자 텍스트·원천을 바이트 단위로
대조합니다. Upbit 픽스처는 실제 공개 응답(2026-11-30) 녹화이고, KIS·Toss 는 문서화된 응답
형식, Yahoo 는 v8 chart 형식입니다.

```sh
GOMAXPROCS=4 go test -p 2 ./internal/dailycandle ./internal/dailycandlecmd ./cmd/daily-candles
```
