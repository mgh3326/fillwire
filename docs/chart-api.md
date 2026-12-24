# 차트 read-through API (`chart-api`, 기본 비활성화)

hk 7490 / 결정 `decision/2026-11-30/at-market-data-to-fillwire` §7. auto_trader 가 차트
봉을 요청하면 fillwire 가 DB 를 먼저 읽고, 빈 구간과 아직 저장되지 않은 최신 확정 봉은
REST 로 채워 쓰기 계약대로 기록한 뒤 봉마다 상태를 붙여 응답합니다. fillwire 가 응답하지
않으면 auto_trader 는 DB 를 직접 읽고 미수집으로 표시합니다(fail-soft, hk 7491).

어댑터는 Upbit 1분봉·1h·4h(KRW-)·일봉(KRW-/USDT-)과 Binance 현물 `<BASE>USDT` 1분봉·1h·4h·일봉
(hk 8838, hk 10378, hk 10409)입니다. Upbit와 Binance의 1h·4h는 `fill=wait`일 때 거래소의 1h·4h 봉으로
바로 답하며 아무 것도 저장하지 않습니다([Upbit](#upbit-1h4h-봉-hk-10409),
[Binance](#binance-1h4h-봉-hk-10378)). KR·US 주식은 시장별 플래그를 켜면 KIS
일봉을 조회합니다.

## 실행

```sh
FILLWIRE_CHART_API_TOKEN=... FILLWIRE_MARKETDATA_DSN=postgres://at_marketdata_writer@... \
fillwire chart-api serve -enabled -listen 127.0.0.1:8793 -write-mode dry
```

| 플래그 | 기본값 | 의미 |
|---|---|---|
| `-enabled` | off | 켜지 않으면 아무 것도 하지 않고 0 으로 끝남 |
| `-listen` | `127.0.0.1:8793` | loopback 주소만 허용(그 외 exit 78) |
| `-token-env` | `FILLWIRE_CHART_API_TOKEN` | bearer 토큰 환경변수. 16자 미만이면 exit 78 |
| `-dsn-env` | `FILLWIRE_MARKETDATA_DSN` | 시세 DB DSN 환경변수(역할 `at_marketdata_writer`, hk 7488) |
| `-history-dsn-env` | — | 연구 DB의 읽기 전용 DSN을 담은 환경변수 이름. 생략하면 연구 DB 조회를 끔 |
| `-no-db` | off | 운영 DB 없이 실행(dry·shadow 만). 연구 DB도 생략하면 모든 봉을 REST로 읽음 |
| `-write-mode` | `dry` | `dry`(쓰지 않음), `shadow`(`-shadow-out` JSONL 추가), `write`(DB INSERT) |
| `-write-minutes` | off | write 모드에서 Upbit 1분봉도 INSERT. auto_trader Python Upbit 1m 수집기를 끈 뒤에만 켭니다([아래](#upbit-1분봉-쓰기는-전환-뒤에만)). 끄면 write 모드에서도 1분봉은 dry |
| `-shadow-out` | — | shadow 모드 JSONL 경로 |
| `-max-wait` | 3s | 요청이 채우기를 기다리는 최대 시간. 넘으면 있는 봉 + `not_collected` 로 응답 |
| `-fill-timeout` | 20s | 채우기 하나의 최대 시간. 요청이 먼저 끝나도 채우기는 계속 돌며 기록함 |
| `-max-fills` | 8 | 동시 채우기 수. 넘으면 `busy` 로 즉시 응답 |
| `-upbit-rate` / `-upbit-burst` | 4 / 4 | 이 프로세스의 Upbit 캔들 요청 예산(IP 당 그룹 한도 10/s 를 다른 Upbit 리더와 나눠 씀) |
| `-upbit-base-url` | `https://api.upbit.com` | https 또는 loopback http 만 |
| `-binance-rate` / `-binance-burst` | 2 / 2 | 이 프로세스의 Binance klines 요청 예산. 1000봉 요청의 가중치는 5 이므로 기본값은 분당 최대 600(IP 당 6000/분 한도의 10%) |
| `-binance-base-url` | `https://api.binance.com` | https 또는 loopback http 만 |
| `-enable-kr` / `-enable-us` | off / off | 시장별 주식 일봉 활성화 |
| `-equity-calendar` | — | 주식 일봉 활성화 시 필요한 `marketminute` 세션 달력 JSON 경로 |
| `-kis-rate` / `-kis-burst` | 2 / 2 | KR·US 일봉이 공유하는 프로세스당 KIS 초당 요청 수 / 버킷 용량 |

KB 를 `-equity-gate` 소스로 사용할 때는 `KB_CHART_IP_ADDR` 와
`KB_CHART_MAC_ADDR` 환경 변수가 필요합니다. 두 값은 KB 요청의 `dataHeader` 에
전달되며, 하나라도 비어 있으면 서버가 시작 단계에서 환경 변수 이름을 안내하고
거부합니다.

종료 코드: `0` 정상, `1` 실행 실패(DB 연결 포함), `2` 명령줄 오류, `78` 설정 거부.
`GET /healthz` 는 토큰 없이 `{"state":"ok","write_mode":...}` 를 돌려줍니다.

### 데스크톱에서 과거 분봉 조회

서비스를 실행할 환경에 `FILLWIRE_CHART_API_TOKEN`, pi 운영 DB의 읽기 전용 DSN을 담은
`FILLWIRE_MARKETDATA_DSN`, 데스크톱 연구 DB의 읽기 전용 DSN을 담은 `RESEARCH_PG_DSN`을
주입합니다. 연구 DB 역할에는 분봉 writer와 같은 검색 경로(기본 `public`)와 세 분봉 테이블의 조회 권한이 필요합니다.

```sh
fillwire chart-api serve -enabled -listen 127.0.0.1:8793 -write-mode dry \
  -dsn-env FILLWIRE_MARKETDATA_DSN -history-dsn-env RESEARCH_PG_DSN
```

같은 실행 설정을 담은 systemd 사용자 유닛 예시입니다. 데스크톱 사용자 서비스 관리자가
위 환경변수를 주입하는 구성을 전제로 합니다.

```ini
[Unit]
Description=Fillwire chart API

[Service]
ExecStart=/usr/local/bin/fillwire chart-api serve -enabled -listen 127.0.0.1:8793 -write-mode dry -dsn-env FILLWIRE_MARKETDATA_DSN -history-dsn-env RESEARCH_PG_DSN
```

주식도 조회하려면 실행 명령에 `-enable-kr` 및/또는 `-enable-us`와
`-equity-calendar /var/lib/fillwire/market-calendar.json`을 추가하고 주식 어댑터 환경변수를
주입합니다.

## 요청과 응답

```
GET /v1/bars?market=crypto&venue=upbit&symbol=KRW-BTC&interval=1m&from=2026-11-30T03:00:00Z[&to=...]
Authorization: Bearer <token>
```

- `from` 필수, `to` 생략 시 지금까지. 둘 다 RFC3339(오프셋 필수), 봉 **시작** 시각 기준
  `[from, to)`. 아직 시작하지 않은 봉은 기대하지 않으므로 `to` 는 현재 봉 다음으로 잘립니다.
- `session`(선택): `market=us`의 1m·1h·4h 요청에서만 쓰는 세션 선택자입니다(`regular`·`pre`·`post`,
  [아래](#us-주식-1분봉-프리장애프터장-세션-hk-8994)). 다른 시장·간격에 값이 있으면(`regular` 포함) 400.
- `fill`(선택): `wait`(기본)·`none`만 받습니다. 값이 없거나(`fill=`) 두 번 주거나 다른 값이면 400
  `invalid_request`. `wait`(생략과 같음)은 빠진 봉을 채우고 `-max-wait` 동안 기다립니다.
  `none`은 DB(운영 → 연구)에 있는 봉만 답하며 채우기를 시작하지 않고, 큐에 넣지도, 이미 돌고
  있는 채우기를 기다리지도 않습니다. 기대 봉·상태·1h·4h 집계·세션 규칙·범위 상한은 그대로이고,
  빠진 봉은 확정 시각이 지났으면 `not_collected`(집계는 `incomplete`)입니다. 빠진 봉이 없으면
  `fill.state` 는 `none` 입니다. 기존 호출자는 `fill` 을 보내지 않으므로 바뀌지 않습니다.
  `write_mode` 는 그 시리즈의 모드이므로, 채우기가 저장될지는 이 값으로 알 수 있습니다.
- 한 요청 상한은 1m 기준 암호화폐·US 1440분, KR 2000분이며 1d는 1000봉입니다.
  1h·4h는 같은 분 예산을 사용합니다. 예를 들어 암호화폐는 최대 1h 24봉, 4h 6봉입니다.
  예외: `market=crypto`의 `venue=upbit`(KRW-)·`venue=binance` 1h·4h `fill=wait` 요청은 거래소의
  1h·4h 봉으로 바로 답하므로 최대 1000봉입니다. `fill=none`은 예외를 쓰지 않고 예전 분
  예산과 답을 유지합니다([Upbit](#upbit-1h4h-봉-hk-10409), [Binance](#binance-1h4h-봉-hk-10378)).
- 오류: 400 `invalid_request`, 401 `unauthorized`, 404 `unsupported_series`(시장·venue·간격
  조합 없음), 503 `store_unavailable`(DB 읽기 실패: 호출자는 DB 를 직접 읽고 미수집 표시).

```json
{"market":"crypto","venue":"upbit","symbol":"KRW-BTC","interval":"1m",
 "from":"...","to":"...","as_of":"...","write_mode":"dry",
 "fill":{"state":"ok","source":"upbit","span_from":"...","span_until":"...","inserted":0},
 "bars":[{"time":"2026-11-30T04:24:00Z","status":"confirmed","open":"81453000.00000000",
          "high":"...","low":"...","close":"...","volume":"...","value":"...",
          "source":"upbit_rest_recovery_1m","first_received_at":"...","stored":false}]}
```

기대하는 봉마다 한 항목이 있습니다. 값이 없으면 키는 있고 `null` 입니다. 가격·수량은
거래소가 보낸(또는 DB numeric 의) 10진 문자열 그대로입니다.

| `status` | 의미 |
|---|---|
| `incomplete` | 1h·4h 집계에서 기대 분봉 중 값이 빠짐. Upbit·Binance 1h·4h 거래소 봉 답에서는 아직 시작한 분이 기대보다 적음. 그 봉의 행이 없는 경우는 Binance 는 항상, Upbit 는 읽지 못한 구간(`partial`)만 |
| `confirmed` | 확정 봉. DB 행(`stored: true`) 또는 방금 읽은 확정 봉 |
| `forming` | 아직 확정 전(1m: 시작 + 62초 전, Upbit·Binance 1h·4h: 봉 시작 + 간격 + 2초 전, 1d: 다음 00:00 UTC 전). 거래소에 봉이 있으면 값 포함, 기록하지 않음 |
| `no_trade` | 확정 시각이 지났고 체결이 없음이 증명됨: Python 수집기의 `upbit_minute_collection_coverage` 구간, 또는 이번 REST 걸음이 빠짐없이 읽은 구간에 봉이 없음(Upbit 는 무체결 분·1h·4h 봉을 보내지 않음) |
| `not_collected` | 확정 시각이 지났지만 자료 없음: 채우기 실패·시간 초과·한도 거절·페이지 상한 밖 |

`fill.state`: `none`(빠진 봉 없음), `ok`, `partial`(페이지 상한 8쪽에서 멈춤), `timeout`
(요청이 기다리기를 그만둠; 채우기는 계속), `rate_limited`, `busy`, `error`, `unavailable`,
`skipped`(`fill=none` 이고 빠진 봉이 있었음; 채우기를 시작·대기하지 않았으므로 `span_from`·
`source`·`continuing` 은 없습니다).

`none` 과 `partial` 은 [빈 봉 기억](#빈-봉-기억-hk-10408)도 뜻합니다. `none` 은 빠진 봉이 없거나, 빠진
봉이 모두 "거래소에 봉 없음"으로 기억돼 있어 묻지 않은 경우입니다. `partial` 은 페이지 상한 외에,
요청 범위에 "아무 출처도 못 준" 기억 슬롯이 있는 경우이기도 합니다.

### 빈 봉 기억 (hk 10408)

거래소에 물어봤지만 봉이 없던 지난 슬롯(KRX 15:20~15:29, 체결이 드문 분, 달력이 모르는 휴장일,
출처가 닿지 않는 옛 US 날짜 등)은 잠시 다시 묻지 않습니다. 1m·1d 요청과 1분봉을 접는 1h·4h 요청에
적용합니다. 기억은 (시리즈, 슬롯) 단위로 프로세스 메모리에만 있고 표·파일·플래그가 없으며,
**재시작하면 모두 잊습니다**.

채우기 하나가 끝날 때(요청이 기다린 채우기, 요청보다 늦게 끝난 채우기, 대기열의 뒤이은 채우기 모두)
빠진 슬롯마다 다음과 같이 기록합니다. 시각은 서비스 시계 기준입니다.

| 채우기 결과 | 기억 | 기간 |
|---|---|---|
| 봉이 옴 | 기억하지 않음. 있던 항목은 지움 | — |
| 빠짐없이 읽은 구간에 봉이 없고, 확정된 지 24시간 이상 | 봉 없음 | 24시간 |
| 빠짐없이 읽은 구간에 봉이 없고, 확정된 지 24시간 미만 | 봉 없음 | 10분 |
| 모든 출처에 실제로 물었고 답했지만 아무도 못 줌(확정 슬롯, KR·US 1분봉 풀) | 출처 없음(실패한 구간과 함께) | 10분 |
| 확정 전 슬롯, 페이지 상한, 요청 예산, 429, 시간 초과, 취소, `busy`, 전송·해석 오류 | 기억하지 않음 | — |

- **응답**: 기억 슬롯은 빠진 봉에서 빼므로 거래소에는 실제로 모르는 첫 슬롯부터 마지막 슬롯까지만
  묻습니다. "봉 없음"은 무체결 분을 생략하는 어댑터(Upbit)면 `no_trade`, 그 외에는 `not_collected`
  이고, "출처 없음"은 `not_collected` 입니다. 상태 어휘와 응답 필드는 바뀌지 않습니다.
- **`fill.state`**: 빠진 봉이 모두 "봉 없음"이면 `none`, "출처 없음"이 하나라도 있으면 `partial`
  입니다. 둘 다 거래소 요청이 없고 `continuing` 은 false 이며 `source`·`span_from` 은 없습니다. 다른
  빠진 봉이 있으면 그 채우기가 `fill.state` 를 정하되, 범위에 "출처 없음"이 있으면 `none`·`ok` 는
  `partial` 이 됩니다.
- **"출처 없음"은 같은 읽기에만 적용합니다**: 출처가 구간의 먼 끝까지 닿지 못해 실패했을 수 있으므로,
  이번에 읽을 구간이 실패한 구간을 포함할 때만 묻지 않습니다. 더 늦게 시작하거나 더 일찍 끝나는 좁은
  요청은 다시 묻습니다. 뒤이은 채우기도 같은 규칙입니다.
- **지연 시세**: 시세가 늦는 출처(KB US, 15분)가 답한 pass 에서는 그 출처가 일부러 뺀 최근 분(채우기
  시작 시각에서 16분 10초 전 이후)을 기억하지 않습니다. 상태와 `fill.state` 는 그대로입니다.
- **저장 봉 우선**: 운영·연구 DB에 봉이 생기면 기억과 상관없이 저장된 봉으로 답합니다.
- **읽지 않는 경로**: `fill=none` 은 기억을 읽지 않아 답(`skipped` 포함)이 그대로입니다. Binance 1h·4h
  kline 경로는 기억을 읽지도 쓰지도 않습니다. shadow 의 `attempt` 줄은 실제로 채우기가 시도한 슬롯만
  남깁니다.
- **"출처 없음" 판정은 좁습니다**: 풀 보고가 항목별 원인을 말하지 않으므로, 빠진 출처가 모두 "구간에
  닿지 못함"(incomplete)으로 답했고 항목(날짜·세션)이 하나뿐이거나 출처가 하나일 때 못 준 첫 항목만
  기억합니다. 예산·시간 초과·오류가 섞이면 기억하지 않습니다. 따라서 출처가 하나일 때 여러 날 범위는
  요청마다 하루씩 기억합니다. 출처 자체의 쪽수 상한으로 닿지 못한 경우는 구분할 수 없어 10분
  기억합니다. 진행 중인 US 세션에서 KIS 최신 120행 쪽이 닿지 못한 앞쪽 분도 여기에 들 수 있습니다.
- **상한**: 모든 시리즈를 합쳐 200,000 슬롯입니다. 가득 차면 만료 항목부터, 그다음 마지막 기록이 가장
  오래된 시리즈를 통째로 버립니다.
- 거래소가 늦게 봉을 내놓으면 위 기간 동안은 보이지 않을 수 있습니다(다른 빠진 봉 때문에 그 구간을
  다시 읽어 봉이 오면 바로 답하고 항목을 지웁니다). `-write-mode dry` 에서는 받은 봉이 저장되지 않으므로
  다음 요청도 그 봉들은 다시 읽습니다.

### 연구 저장소와 1h·4h 집계

- 연구 저장소를 켜면 확정 분봉을 운영 DB → 연구 DB → REST 순서로 찾습니다. 연구 행은
  `confirmed`이며 DB에 저장된 `source`를 그대로 내보냅니다. 값이 있는 1m 항목에
  `store: "operational"`, `"history"`, `"rest"` 중 하나가 표시됩니다. 연구 DB에는 쓰지
  않습니다. 연구 DB 조회 실패는 `store_unavailable`입니다.
- 아래 규칙은 분봉을 접어 답하는 경우의 것입니다. Upbit KRW-·Binance의 1h·4h `fill=wait` 답은
  거래소의 1h·4h 봉을 씁니다.
- 1h·4h의 `[from, to)`는 집계 봉의 시작 시각으로 적용합니다. 선택한 봉은 그 구간에 속한
  분봉으로 계산합니다. 암호화폐는 UTC 정시 기준입니다. 주식은 각 세션 시작에 맞추고 마지막
  봉은 세션 마감에서 자릅니다. US 조기 마감과 NXT 세션 사이의 휴장 구간도 달력에 따릅니다.
- `minutes_expected`는 세션 경계를 반영한 전체 기대 분 수입니다. `minutes_present`는 가격
  값이 있는 분 수입니다. 가격이 없는 `no_trade` 분도 이 수에 포함되지 않습니다. 빠진 분이
  있으면 `incomplete`이며, 가격 값이 있는 분으로 OHLC를 계산합니다. 전부 빠지면 집계 값은
  `null`입니다. 포함된 분 중 거래대금이 미상인 분이 있으면 집계 거래대금도 `null`입니다.

## 규칙 (Python 과 동일)

hk 7488 쓰기 계약·스키마 스냅샷이 들어오기 전까지 auto_trader Python writer 를 그대로
따릅니다. 스냅샷이 들어오면 vendor 해서 CI 대조 검사로 바꿉니다.

- **1m** (`app/services/minute_candles/upbit_collector.py`, `repository.py insert_rows`):
  `public.crypto_candles_1m`, 키 `(instrument_id, time)`, `ON CONFLICT DO NOTHING`. 봉은
  시작 + 62초(`CANDLE_FINALIZATION_DELAY`) 이후, 채우기를 시작한 시각 기준으로 확정. 최초
  수신 시각은 페이지 수신 시각(`source_event_at`). 200개 페이지를 `to` 커서로 거꾸로 읽고
  채우기당 8쪽(`MAX_PAGES_PER_MARKET`). 범위 시작에 닿거나 짧은 페이지가 오면 그 구간을
  다 읽은 것으로 봅니다. KRW- 마켓만.
- **1d** (`daily_candles/sync_service.py`, `repository.py _build_insert_sql`,
  `get_last_closed_bucket_kst`): `public.crypto_candles_1d`, 봉 시각은 00:00 UTC(KST 09:00),
  다음 00:00 UTC 부터 확정, `source = "upbit"`, `ingested_at`·`first_received_at` 은
  `statement_timestamp()`. Python 의 변경 이력(revision) 문장은 UPDATE 라서 쓰기 역할이
  하지 않습니다: 이미 있는 봉은 그대로 둡니다. KRW-/USDT- 마켓.
- **종목 행**: `crypto_instruments (venue 'upbit', product 'spot')`. 없는 KRW- 종목은 Python
  과 같이 `ON CONFLICT DO NOTHING` 로 시드하고(hk 7488 `f7c8d749d` 가 이 역할에
  `crypto_instruments` INSERT 와 시퀀스 USAGE 를 줌), 그 외(USDT-)는 일봉 repository 처럼 거부합니다.
- **한 스냅샷 읽기**: 1분봉 행과 `upbit_minute_collection_coverage` 는 읽기 전용 REPEATABLE READ
  트랜잭션 하나에서 읽습니다. Python 수집기는 봉과 커버리지 영수증을 한 트랜잭션으로 커밋하므로,
  두 스냅샷으로 읽으면 그 사이 커밋이 봉 없는 영수증을 보여 체결된 분을 `no_trade` 로 답할 수
  있습니다. 이 역할에 커버리지 SELECT 가 없으면(hk 7488 은 주지 않음) 커버리지 없음으로 읽고
  그 분들은 REST 로 채웁니다.
- **출처 값**: 1m 채우기는 `upbit_rest_recovery_1m` 입니다. Python 1m 수집기는 자기 출처
  `upbit_rest_1m` 의 `max(time)` 에서 이어 읽으므로, 병행 운영 중 같은 출처로 쓰면 그
  체크포인트가 아직 걷지 않은 빈 구간을 건너뜁니다. 그래서 fillwire Upbit 1m writer(hk 7489)의
  REST 복구 출처와 같은 이름을 씁니다. 1d 는 체크포인트가 없어 Python 과 같은 `upbit` 입니다.
- 한 시리즈는 한 venue·한 간격입니다. 어댑터는 다른 시장·venue·간격을 받지 않습니다.
- 같은 (시리즈, 빠진 구간) 채우기는 동시에 하나만 돕니다(`ratebudget.Group`). 출처별 요청
  예산은 `internal/ratebudget` 의 provider 버킷이고, 거절 대기 시간이 요청의 남은 응답 시간
  (`-max-wait`)보다 길면 기다리지 않고 `rate_limited` 로 답합니다(채우기 자체의 `-fill-timeout`
  이 더 길어도). 429 는 endpoint 를 닫고, 418(Upbit IP 차단)도 한도 응답으로 봅니다. 그 응답을
  직접 받은 요청도 `rate_limited` 입니다.
- 응답 본문이 JSON 배열 하나가 아니면(`null`, 뒤에 붙은 자료) 잘못된 페이지로 거부하고 그 구간을
  다 읽은 것으로 보지 않습니다.

### Binance 현물 (hk 8838)

`market=crypto&venue=binance&symbol=BTCUSDT`, 간격 1m·1d. 공개 `GET /api/v3/klines` 만 쓰고(키 없음,
고정 호스트, 리다이렉트 안 따름) `startTime` 으로 앞으로 걸으며 페이지당 1000봉, 채우기당 3쪽입니다.

- **봉 시각·확정**: 봉 시각은 응답 행의 open time. 1m 은 시작 + 62초(쓰기 계약의 REST 여유), 1d 는
  다음 00:00 UTC 부터 확정. 거기에 더해 kline close time 이 페이지 수신 시각 전이어야 `closed` 이고,
  아니면 쓰지 않습니다. 값은 거래소 10진 문자열 그대로, `value` 는 quote asset volume.
- **빠진 봉**: Binance 는 무체결 분의 생략을 증명하지 않으므로 `no_trade` 로 답하지 않습니다. 확정
  시각이 지난 빠진 봉은 `not_collected`.
- **한도**: 429·418 은 그 채우기를 바로 멈추고(재시도 없음) `Retry-After`(없으면 60초) 동안 endpoint 를
  닫습니다. 그동안의 요청은 HTTP 호출 없이 `rate_limited` + `not_collected`.
- **저장**: `public.crypto_candles_1m`/`1d` 에 `crypto_instruments (venue 'binance', product 'spot')`
  로 INSERT(`ON CONFLICT DO NOTHING`). 출처는 1m `binance_rest_1m`(쓰기 계약의 REST 복구 태그), 1d
  `binance_rest_1d`(계약에 Binance 일봉 태그가 아직 없어 같은 규칙으로 붙인 이름). 최초 수신 시각은
  Upbit 와 같습니다(1m `source_event_at` = 페이지 수신 시각, 1d `first_received_at` = `statement_timestamp()`).
  **종목 행은 조회 전용**입니다(계약: "Binance and other lookup-only writer paths, report and skip
  unresolvable identity"): 행이 없으면 시드하지 않고 쓰기를 건너뛰며 응답의 `fill.write_error` 로
  알립니다. 봉 자체는 그대로 응답합니다. auto_trader 가 종목 행을 만들면 다음 요청부터 저장됩니다.
- Upbit 1m 의 Python 체크포인트 문제는 Binance 에 없어 write 모드에서 바로 씁니다(`-write-minutes` 불필요).

### Binance 1h·4h 봉 (hk 10378)

`market=crypto&venue=binance`의 1h·4h 요청은 `fill=wait`(기본)일 때 1분봉을 읽어 접지 않고,
같은 간격의 Binance kline 으로 바로 답합니다. 응답 스키마와 상태 어휘는 바뀌지 않습니다.

- **상한·범위**: 한 요청은 최대 1000봉이며 한 번의 `GET /api/v3/klines`(`interval=1h` 또는 `4h`,
  `limit=1000`)로 읽습니다. 1000봉을 넘는 범위는 400 `invalid_request`입니다. `[from, to)`는
  `aggregateBuckets`와 같은 UTC 격자에서 봉 시작 시각을 고르고 응답의 `from`/`to`도 그대로입니다.
- **출처와 상태**: `fill.source`는 `binance`, 응답 봉 `source`는 `binance_rest_1h`/`binance_rest_4h`,
  성공 시 `fill.state`는 `ok`입니다. 확정은 그 봉의 마지막 1분과 같은 시각, 즉 봉 시작 + 간격 +
  2초 뒤입니다. kline 행이 있는 확정 봉은 행 값으로 `confirmed`이고 `minutes_expected`·
  `minutes_present`는 60(1h)·240(4h)입니다. 아직 확정 전인 봉은 행 값을 싣고
  `minutes_present`는 지금까지 시작한 이 봉의 분 수(현재 분 포함)입니다. 그 수가
  `minutes_expected`보다 작으면 `incomplete`, 마지막 분과 확정 전까지는 `forming`입니다.
  응답 범위에 그 봉의 행이 없으면(상장 전 포함) `incomplete`이고 값이 없으며
  `minutes_present`는 0입니다.
- **저장하지 않음**: 1h·4h 봉 테이블은 없으므로 이 경로는 아무 것도 쓰지 않습니다. 응답은
  `write_mode: "dry"`, `fill.inserted` 0, `fill.continuing` false이고 writer·`RecordAttempt`를
  부르지 않으며, 1분봉 채우기나 뒤이을 채우기를 시작·대기열에 넣지 않습니다.
- **실패 규칙**: kline 요청이 실패하면(HTTP 429는 `rate_limited`, HTTP 5xx·잘못된 페이지는 `error`,
  대기 시간 초과는 `timeout`, 동시 채우기 슬롯 부족은 `busy`) `fill.state`와 `fill.error`가 그
  실패를 그대로 알리며 `none`·`ok`로 답하지 않습니다. 요청 범위가 오늘의 1440분 접기 예산 안이면
  분봉 채우기 없이 저장된 1분봉만 접어 답하고, 넘으면 모든 봉을 값 없는 `incomplete`
  (`minutes_present` 0)로 답합니다. 두 경우 모두 1분봉 요청이나 대기 중인 채우기는 없습니다.
- **대기·예산·합치기**: `fill=wait` 대기(`-max-wait`), 동시 채우기 슬롯, 공유 Binance 요청 예산,
  동일 요청 합치기는 다른 채우기와 같습니다.
- **`fill=none`**: 이 예외를 쓰지 않고 오늘의 경로(저장된 1분봉만 접기)와 오늘의 상한
  (암호화폐 1h 24봉·4h 6봉)을 그대로 유지합니다.

### Upbit 1h·4h 봉 (hk 10409)

`market=crypto&venue=upbit`의 KRW- 마켓 1h·4h 요청은 `fill=wait`(기본)일 때 1분봉을 읽어 접지 않고,
Upbit의 60분·240분 캔들로 바로 답합니다. 응답 스키마와 상태 어휘는 바뀌지 않습니다.

- **상한·출처**: 한 요청은 최대 1000봉이고 넘으면 400 `invalid_request`입니다.
  `GET /v1/candles/minutes/60`(1h) 또는 `/240`(4h)을 200행씩 `to` 커서로 거꾸로 읽습니다(1000봉이면
  5회). `fill.source`는 `upbit`, 응답 봉 `source`는 `upbit_rest_1h`/`upbit_rest_4h`입니다.
  `[from, to)`는 UTC 격자의 봉 시작 시각에 적용하며, Upbit 60·240분 캔들도 이 격자에서 시작합니다.
  `KRW-`가 아닌 마켓은 400입니다.
- **저장하지 않음**: 1h·4h 봉 테이블은 없으므로 이 경로는 저장된 봉을 읽지도 쓰지도 않습니다(아래
  실패 규칙의 분봉 접기만 예외적으로 읽음). 응답은 `write_mode: "dry"`, `fill.inserted` 0,
  `fill.continuing` false이고 writer·`RecordAttempt`를 부르지 않으며, 1분봉 채우기나 뒤이을 채우기를
  시작·대기열에 넣지 않습니다.
- **상태**: 확정은 봉 시작 + 간격 + 2초 뒤이며, 확정 여부는 채우기를 시작한 시각으로 판단합니다.

| 봉 | Upbit 응답 | 답 |
|---|---|---|
| 확정 | 행 있음 | `confirmed`, 행의 값, `minutes_expected` = `minutes_present` = 60 또는 240 |
| 확정 | 읽은 구간인데 행 없음 | `no_trade`, 값 없음, `minutes_present` 0 |
| 확정 전 | 행 있음 | 지금까지 시작한 분이 기대보다 적으면 `incomplete`, 마지막 분부터 확정 전까지 `forming` |
| 확정 전 | 읽은 구간인데 행 없음 | `forming`, 값 없음, `minutes_present` 0 |
| 무관 | 읽지 못한 구간 | `incomplete`, 값 없음, `minutes_present` 0 |

- **무체결**: Upbit는 체결이 없는 캔들을 보내지 않으므로, 빠짐없이 읽은 구간에 행이 없는 확정 봉은
  `no_trade`입니다(상장 전 봉 포함).
- **`minutes_present`의 뜻**: 확정 봉의 60·240은 "거래소의 봉 하나가 그 구간 전체를 덮는다"는 뜻이며
  체결이 있었던 분의 수가 아닙니다.
- **부분 답(`partial`)**: 오류 없이 걸음이 페이지 상한에서 멈춰 앞부분을 읽지 못하면, 읽은 구간은 위
  표대로 답하고 나머지는 `incomplete`이며 `fill.state`는 `partial`입니다. 정상 응답에서는 1000봉이 페이지
  상한(8쪽, 1600행) 안에 있습니다.
- **실패 규칙**: 요청이 실패하면(HTTP 429·418과 예산 거절은 `rate_limited`, 그 밖의 HTTP 오류·잘못된
  페이지·`unit`이 60/240이 아닌 행은 `error`, 대기 시간 초과는 `timeout`, 동시 채우기 슬롯 부족은
  `busy`) 앞 쪽들을 이미 읽었어도 그 값을 쓰지 않습니다. `fill.state`와 `fill.error`가 실패를 알리며,
  요청 범위가 1440분 접기 예산 안이면 분봉 채우기 없이 저장된 1분봉만 접어 답하고, 넘으면 모든 봉을 값
  없는 `incomplete`(`minutes_present` 0)로 답합니다.
- **예산·합치기**: 1분봉과 같은 Upbit 분 캔들 요청 예산(`-upbit-rate`/`-upbit-burst`)을 씁니다.
  `-max-wait` 대기, 동시 채우기 슬롯, 동일 요청 합치기는 다른 채우기와 같습니다.
- **`fill=none`**: 이 경로를 쓰지 않고 예전처럼 저장된 1분봉만 접으며, 상한도 예전 그대로(1h 24봉·4h
  6봉)입니다.

### KR 주식 어댑터 (hk 8840)

`market=kr&venue=KRX|NTX&symbol=005930`, 1m 은 KRX·NTX(NXT 의 DB 표기), 1d 는 KRX. 한 시리즈는 한
venue 하나이고 `internal/chartapi/krsrc` 어댑터는 다른 venue·시장·간격을 받지 않습니다(NXT 봉이
KRX 시리즈에, KRX 봉이 NXT 시리즈에 섞이지 않음). 코드는 6자리 영숫자 대문자.

- **1m 출처**: `internal/sourcepool` 의 풀(KRX 정규 `krx_regular`, NXT `nxt`) 하나만 읽습니다. KIS 가
  기준이고, 다른 출처(Kiwoom·NH·KB·Toss)는 equivalence 게이트가 그 풀에 `passed` 로 승인한 것만 씁니다.
  요청 한도는 fillwire 만 정합니다: 출처 예산이 모자라면 기다리거나(`MaxWait`) 그 출처의 남은 몫을 다른
  승인 출처로 옮기고, 아무 출처도 못 읽은 날은 `not_collected` 로 남깁니다(같은 요청 안에서 다시 돌지
  않음). 시간대별 감속과 auto_trader P2 pacing 플래그는 없습니다. 1d 는 기존 일봉 출처(KIS
  FHKST03010100, `dailycandle`)입니다.
- **기대 봉(세션)**: 세션 달력에 든 분만 슬롯입니다. KRX 는 정규장(달력의 정규 시작·끝: 새해 첫 거래일
  10:00 시작, `kr_sessions` 덮어쓰기 반영), NXT 는 08:00–08:50·09:00–15:20·15:40–20:00(`NXT_PRE`·
  `NXT_OVERLAP`·`NXT_POST`). 세션 밖 분(08:50–09:00, 15:20–15:40, 장 마감 뒤, 휴장일, 주말)
  은 응답에 나오지 않으므로 `not_collected` 가 아닙니다. KRX 시간외(`KRX_AFTER`)는 풀이 없어 기대하지
  않습니다. 1d 는 거래일마다 한 봉이고 KST 날짜가 지나야 확정입니다.
- **무체결 분**: KIS 등 출처가 무체결 분을 생략한다는 문서 규칙이 없으므로, 확정 시각이 지났는데 어느
  출처도 주지 않은 분은 `not_collected` 입니다(`no_trade` 로 답하거나 봉을 만들어 내지 않음).
- **저장(쓰기 계약, auto_trader hk 8715)**: 확정(시작 + 70초)된 봉만 `public.kr_candles_1m`(1d 는
  `public.kr_candles_1d`)에 `INSERT ... ON CONFLICT (time, symbol, venue) DO NOTHING` 으로 씁니다.
  진행 중 봉은 응답만 하고 쓰지 않습니다. `source` 는 봉을 읽은 출처 이름(테이블 CHECK 어휘: `KIWOOM`·
  `KIS`·`TOSS`·`UNKNOWN`)이고, 어휘 밖(NH·KB) 봉은 응답하되 저장하지 않고 `fill.write_error` 로
  알립니다. `retrieved_at` 은 페이지 수신 시각(봉 시작 + 70초 이후, 쓰기 시계보다 5초를 넘어 앞서지
  않음), `session_segment`·`session_date_kst` 는 세션 달력에서 나옵니다. `batch_id`: 봉 끝 뒤
  5분(`LiveReceiptWindow`) 안에 받은 첫 수신은 `fillwire-chart-kr-<UTC>-<8hex>`(`backfill`·`promote-`
  를 포함하지 않음), 그보다 늦은 과거 채움은 `fillwire-chart-backfill-kr-...` 라서 나중에 수집기의 진짜
  수신이 `DO UPDATE` 로 대체할 수 있고 영수증 인식 독자가 첫 수신으로 믿지 않습니다.
- **읽기**: 저장된 봉은 기본 열 값을 읽고, `backfill`·`promote-` 배치나 배치 없는 행의 `retrieved_at` 은
  첫 수신으로 내놓지 않습니다.

### US 주식 1분봉 프리장·애프터장 세션 (hk 8994)

`market=us&venue=NASD|NYSE|AMEX&interval=1m` 은 `session` 파라미터로 세션을 고릅니다. 세션은
시리즈 정체성의 일부라서(채우기 합치기 키 `market|venue|symbol|interval|session`, 로그 포함)
한 시리즈에 두 세션의 봉이 섞이지 않습니다.

| `session` | 시리즈 | 기대 봉(XNYS 달력, ET) | 풀 | 저장 `session_segment` |
|---|---|---|---|---|
| 생략 또는 `regular` | 정규장 | 09:30 ~ 정규 마감(조기 마감일은 그 시각) | `us_regular` | `US_REGULAR` |
| `pre` | 프리장 | 04:00 ~ 정규 개장 | `us_pre` | `US_PRE` |
| `post` | 애프터장 | 정규 마감 ~ 20:00(조기 마감일은 17:00) | `us_post` | `US_POST` |

- **정규장은 그대로**: `session` 을 생략한 요청과 `session=regular` 의 응답은 이전과 바이트 단위로
  같고(응답에 `session` 키도 없음), 저장 행도 바뀌지 않습니다. 응답 본문의 `session` 키는 `pre`·`post`
  일 때만 나옵니다.
- **400 `invalid_request`**: `regular`·`pre`·`post` 이외의 값, 그리고 `market=us`의 1m·1h·4h 이외의 모든
  요청(kr·crypto·US 1d)의 비어 있지 않은 `session`. 낮 시장 venue(`BAQ`·`BAY`·`BAA`)와 `session` 을
  함께 쓰면 404 `unsupported_series` 입니다(그 venue 는 세션 파라미터를 받지 않음).
- **풀**: `internal/sourcepool` 에 `us_pre`·`us_post` 풀을 더했습니다(venue `NASD`·`NYSE`·`AMEX`, 세그먼트
  `US_PRE`·`US_POST`만 인정). KIS 해외 분봉(`HHDFS76950200`, `PINC=1`)만 이 풀을 선언합니다. 후보 출처는
  equivalence 게이트 실행이 생기기 전까지 이 풀을 선언하지 않으므로 다른 출처로 채우지 않습니다.
- **기대 봉**: 세션 창 안의 분만 슬롯입니다. 휴장일·주말은 없고, 창 밖 분은 응답에 나오지 않습니다.
  채우기는 창 안의 구간만 요청하며(창 밖 분은 요청도 저장도 하지 않음), 확정된 분을 출처가 주지 않으면
  `not_collected` 입니다(`no_trade` 로 답하거나 봉을 만들지 않음).
- **저장**: 상장 거래소 venue(`NASD`·`NYSE`·`AMEX`)와 `session_segment` `US_PRE`/`US_POST` 로
  `public.us_candles_1m` 에 정규장과 같은 규칙(확정 시작 + 70초, 페이지 수신 시각의 첫 수신 영수증,
  `ON CONFLICT (time, symbol, exchange) DO NOTHING`)으로 씁니다. `pre`·`post` 시리즈는 KIS 봉만 받고,
  달력이 그 세션으로 라벨하지 않는 분은 쓰기를 거부합니다. 읽기도 `session_segment` 로 걸러, 같은 venue 의
  정규장·미표시 행이 이 시리즈의 답이 되지 않습니다.
- **한계(진행 중인 세션)**: 진행 중인 세션에서 요청 끝이 마지막 확정 분보다 뒤인 구간은 기존처럼 KIS
  해외 분봉의 최신 한 쪽(120행)만 읽으므로, 그보다 앞선 확정 분은 그 요청에서 `not_collected` 로 남을 수
  있습니다. 끝난 세션과 지난 날짜는 아래 지난 날 1분봉 채우기 경로로 읽습니다.

### 지난 날 주식 1분봉 채우기 (hk 9109)

운영 DB·연구 DB 어디에도 없는 확정 1분봉이 요청에 있으면, KR·US 모두 KIS 에서 요청한 날짜의 봉을
다시 읽습니다. 1h·4h 요청은 그 뒤의 1분봉을 같은 경로로 채운 뒤 집계합니다. 요청 상한(1m 기준 KR
2000분·US 1440분), `-max-wait`·`-fill-timeout`·`-max-fills`, 공유 KIS 예산과 P2 간격은 그대로
적용됩니다.

- **KR**: KIS 날짜 지정 분봉(`FHKST03010230`)을 날짜별로 그 날의 마지막 확정 분부터 시각 커서
  (`FID_INPUT_HOUR_1`)를 1분씩 뒤로 밀며 읽습니다(`minutebackfill.ReadKISWindow`). KIS 공식 예제
  기준 보관 범위는 최대 1년이며, 그보다 오래된 날짜는 요청을 보내지 않고 `not_collected` 로 남습니다.
- **US**: KIS 해외 분봉(`HHDFS76950200`)의 `KEYB` 커서(거래소 현지 시각 `YYYYMMDDHHMMSS`)로
  요청 구간의 마지막 확정 분부터 `NEXT=1`·`PINC=1` 페이지를 1분씩 뒤로 밀며 읽습니다. KIS 공식 해외
  분봉 샘플은 페이지당 120행·최대 약 1개월 범위를 안내하므로 그보다 오래되어 KIS 가 페이지를 주지 않는
  날짜는 `not_collected` 로 남고, 실제 보관 범위는 실행마다 관측합니다. 하루 최대 페이지 수(30쪽)와
  `-fill-timeout` 안에 도달하지 못한 날짜도 `not_collected` 로 남습니다.
- **쓰기**: `-write-mode dry` 는 이 봉들을 `stored=false` 로 응답만 하고 쓰지 않습니다(연구 저장소를 켠
  1m 응답에서는 `store=rest`). write 모드는 기존 주식 1분봉 쓰기 규칙(확정 시각·출처·첫 수신 시각)을
  그대로 따릅니다.

### 주식 일봉 등록 및 KIS 예산

`chart-api serve`는 `-enable-kr`로 KRX 일봉, `-enable-us`로 NASD·NYSE·AMEX 일봉을
등록합니다. 주식 1분봉의 serve 등록은 hk 8961에서 진행합니다.

설정에 쓰는 환경변수는 `KIS_APP_KEY`, `KIS_APP_SECRET`, `BACKFILL_TOKEN_REDIS_URL`,
`KIS_TOKEN_CACHE_KEY`(선택)입니다. 공유 캐시의 기본 키는 `kis:access_token`이며 갱신은
캐시 소유자가 담당합니다.

KR·US 일봉은 페이지와 재시도마다 공유 계정 예산을 사용합니다. 요청 전에 Redis의
`kis:p2:active`를 읽으며, 키가 있거나 읽기에 실패하면 KIS 호출 사이에 최소 1.1초
간격을 둡니다. HTTP 429의 Retry-After와 차단기는 해당 일봉 경로에 적용됩니다.
기본 쓰기 모드는 `dry`입니다.

pi에서 서비스 관리자가 환경변수를 주입하고 chart-api를 실행하는 systemd 예시입니다.

```ini
[Service]
ExecStart=/usr/local/bin/chart-api serve -enabled -listen 127.0.0.1:8793 -enable-kr -enable-us -equity-calendar /var/lib/fillwire/market-calendar.json -write-mode dry
```

### Upbit 1분봉 쓰기는 전환 뒤에만

Python Upbit 1m 수집기는 자기 출처 `upbit_rest_1m` 의 `MAX(time)` 에서 이어 읽고 같은 키
`(instrument_id, time)` 에 `ON CONFLICT DO NOTHING` 으로 씁니다. 이 API 가 다른 출처로 먼저 쓴
분은 그 체크포인트를 밀어 올리지 못하므로, 수집기가 1,600분(8쪽) 뒤처지면 같은 차 있는 창을
계속 다시 읽고 그 뒤 분을 수집하지 못할 수 있습니다(같은 출처로 쓰면 반대로 체크포인트가 빈
구간을 건너뜀). 그래서 write 모드도 기본은 일봉만 쓰고 1분봉은 dry 입니다. 결정 §4 순서대로
병행 비교(shadow)를 마치고 Python 수집기를 끈 뒤 `-write-minutes` 를 켭니다.

## shadow 비교

```sh
FILLWIRE_MARKETDATA_DSN=... fillwire chart-api compare -shadow /var/lib/fillwire/chart-shadow.jsonl
```

shadow JSONL 의 봉마다 같은 시각의 Python 행(1m `upbit_rest_1m`, 1d `upbit`)과 OHLCV·거래대금을
수치로 비교합니다(`81769000.00000000` = `81769000`). 시리즈별로 일치 수, 불일치 필드, 양쪽
빈 구간(`shadow_only`·`reference_only`), 봉 마감 뒤 최초 수신까지의 지연(p50/p95/max 초)을
JSON 으로 냅니다. 종료 코드 `0` 일치, `3` 차이 있음, `1` 실행 실패.

shadow 모드는 DB 에 없던 봉만 채우므로, 채우기마다 `{"kind":"attempt",...,"slots":[...]}` 줄로
거래소가 확실히 답한 확정 슬롯(봉 또는 커버된 무체결)을 함께 남깁니다. `reference_only` 는 이
슬롯에서만 셉니다: 이미 저장돼 있던 봉이나 채우기가 닿지 않은 슬롯은 shadow 의 빈 구간이 아닙니다.

## 검증

```sh
go test ./internal/chartapi/... ./internal/chartstore ./internal/chartapicmd ./cmd/chart-api
```

`internal/chartapi/upbitsrc/testdata` 는 2026-11-30 에 기록한 Upbit 공개 응답입니다(연속
두 페이지, 무체결 분이 많은 KRW-MOC, 일봉, 404). `internal/chartapi/binancesrc/testdata` 는
2026-12-13 에 기록한 Binance 공개 klines 응답입니다(1m 두 페이지, 1d, 400, 빈 구간). DB 경로는 가짜 querier 로 SQL 문장과
인자를 Python 문장과 대조합니다. 실제 DB 대조는 hk 7488 역할이 생긴 뒤 shadow → compare 로
합니다. `internal/chartapi/krsrc/testdata` 는 KIS 분봉 페이지 모양의 합성 고정 자료입니다(실서버 기록 아님, `PROVENANCE.md`). `cmd/chart-api/noorder_test.go` 는 주문·자격증명·토큰 발급 패키지가 링크되지 않음을
확인합니다.
