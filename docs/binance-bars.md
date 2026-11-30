# binance-bars: Binance 1분봉 적재 (hk 7494)

`fillwire binance-bars`(또는 `binance-bars` 단독 실행 파일)는 Binance 공개 시세에서
마감된 1분봉을 만들어 auto_trader의 `public.crypto_candles_1m`에 넣는다.
결정 문서 `decision/2026-11-30/at-market-data-to-fillwire` §1–8의 Binance 단계다.

- 실시간: 공개 웹소켓 `kline_1m`에서 Binance가 마감 표시(`k.x = true`)한 봉만 받는다.
- 공백 채우기: 시작 시, 재접속 시, `-sweep` 주기마다 REST `klines`로 빠진 분을 채운다.
  REST 봉은 시작 후 62초가 지나야 마감으로 본다(AT Upbit REST 수집기의
  `CANDLE_FINALIZATION_DELAY`). 채우는 범위는 언제나 `-backfill` 창(지금 − backfill
  이후) 안이다. 오래 끊겼다 돌아와도 그보다 오래된 분은 채우지 않는다.
- 체결이 없는 분(Binance가 `n = 0`, 거래량 0으로 보내는 이월 봉)은 쓰지 않는다. 체결 수가 0인데
  거래량이 있거나 체결 수가 없는(null) 봉은 무체결이 아니라 형식 오류로 보고 다시 요청한다.
- `-once`는 시작할 때 창(지금 − backfill ~ 최신 REST 마감 봉)을 고정하고, 풀리지 않은 분만 최대 3번
  다시 읽는다. 창의 모든 분이 쓰였거나 저장돼 있거나 무체결로 확인되지 않으면 남은 구간(거래소·종목·
  시각)을 적은 오류로 1을 반환한다.
- 받아 온 체결 봉은 저장소가 받아들일 때까지 보관하고 다시 쓴다. 그 사이 REST가 그 분을 빼고
  답하거나 최상위 `null`을 보내도 그 분을 무체결로 치지 않는다(`null`은 형식 오류다).
  hk 7488 writer contract의 "no-trade minutes absent" 규칙이다. 형식이 틀린 REST 행은
  그 행만 건너뛰고, 페이지 진행은 원본 행 기준이라 뒤 분의 복구가 막히지 않는다.
- 기본값은 꺼짐이다. `-enabled`가 없으면 아무것도 읽거나 쓰지 않는다.

## 거래소 분리

현물과 USD-M 선물은 처음부터 끝까지 다른 거래소로 다룬다. 같은 `BTCUSDT`라도 섞이지 않는다.

| | 현물 `spot` | USD-M 선물 `usdm_futures` |
|---|---|---|
| 웹소켓 | `wss://stream.binance.com:9443/stream` | `wss://fstream.binance.com/market/stream` |
| REST | `https://api.binance.com/api/v3/klines` | `https://fapi.binance.com/fapi/v1/klines` |
| `crypto_instruments.product` | `spot` | `usdm_futures` |
| `source` (웹소켓) | `binance_sdk_ws` | `binance_usdm_ws` |
| `source` (REST) | `binance_rest_1m` | `binance_usdm_rest_1m` |

USD-M 시세 스트림은 `/market` 경로로 옮겨졌다. 예전 `/stream` 경로는 연결은 되지만
kline 프레임을 보내지 않는다(2026-11-30 확인). 각 연결은 자기 거래소 호스트·경로만
허용하고, 구독하지 않은 종목의 프레임은 버린다.

## 행 계약

AT `app/services/brokers/binance/ingest.py`(`BinanceCandleIngester`)와
`app/services/minute_candles/repository.py`(`insert_rows`)를 그대로 따른다
(auto_trader origin/main `e6f8cd27b`).

- `instrument_id`: `crypto_instruments`에서 `(venue='binance', product, venue_symbol)`로 찾는다.
  행이 없는 종목은 건너뛰고 경고만 남긴다. fillwire는 종목 행을 만들지 않는다.
- `time` = 봉 시작, `source_event_at` = Binance 봉 마감 시각(`k.T`, 59.999초).
- `open`·`high`·`low`·`close`·`base_volume`·`quote_volume`은 Binance가 보낸 십진 문자열을
  그대로 `numeric`으로 넣는다. `trade_count` = `n`, `is_closed` = TRUE.
- `vwap`과 `taker_buy_*_volume`은 Python 적재기처럼 NULL이다.
- `ingested_at`은 서버 기본값(`now()`)에 맡긴다. `INSERT ... ON CONFLICT (instrument_id, time) DO NOTHING`
  이므로 처음 들어간 행과 그 시각이 보존된다(최초 수신 시각). 이 표에는 `first_received_at`
  열이 없다.
- 암호화폐는 24시간 시장이라 세션 라벨 열이 없다.

위 네 source 값은 hk 7488 writer contract(`docs/contracts/market-data-writer.md`)의
Binance 표와 같다.

## 모드

| `-mode` | 동작 |
|---|---|
| `dry` (기본) | 봉 수만 센다. 파일·DB를 열지 않는다. |
| `shadow` | `-out` JSONL에 한 줄씩 추가한다. `received_at`(fillwire 최초 보유 시각)을 함께 남긴다. |
| `write` | `-dsn-env`(기본 `AT_MARKETDATA_WRITER_DSN`)의 DSN으로 `crypto_candles_1m`에 넣는다. |

`write`는 시작 시 로그인 계정이 `at_marketdata_writer` 구성원이고 INSERT 권한이 있으며
UPDATE·DELETE 권한은 없는지 확인한다. 아니면 78로 끝난다. DSN 값은 로그에 쓰지 않는다.
`write`는 `has_any_column_privilege`로 열 단위 UPDATE도 보고, TRUNCATE 권한도 거부한다.
시작할 때 종목별로 `-backfill`(기본 1h) 창 안에 이미 저장된 분(어느 source든)을 읽고,
창 안의 나머지 분을 모두 채운다. 최신 저장 봉 뒤만 보지 않으므로 그 앞의 구멍(쓰기 실패 후
재시작 등)도 메운다. DB 쓰기가 실패한 봉은 쓴 것으로 표시하지 않으므로 다음 sweep이 REST로
다시 읽어 넣는다. `shadow`는 배치를 한 번에 덧붙이고, 쓰기가 한 번이라도 실패하면 더 쓰지 않고
종료한다(1). 다시 시작할 때 파일 끝의 잘린 줄을 잘라 내고 이어 쓴다. 줄바꿈만 빠진 완전한 행은
지우지 않고 줄바꿈을 붙인다. `-out` 파일에는 배타 잠금(`flock`)을 걸어, 같은 파일에 두 번째
프로세스가 붙으면 78로 거부한다. 형식이 틀린 REST 행의 분은 빈 분으로 치지 않고 다음 sweep에서
다시 요청한다.

## 감시 종목

기본은 `BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT`(P4 유니버스, `usdm_live_pilot/readiness.py` `UNIVERSE`)이며
모든 거래소에 적용한다. `-symbols`로 바꿀 수 있다. `-watchlist`는
`public.operator_watchlist_current`의 `market='binance'` 행을 현물에 더한다(읽기 전용,
hk 7488 역할에 SELECT가 있다). 읽지 못하면 경고 후 고정 종목으로 계속한다.

## 실행

```bash
fillwire binance-bars run -enabled                                   # dry, 양쪽 거래소
fillwire binance-bars run -enabled -mode shadow -out binance.jsonl   # 그림자
fillwire binance-bars run -enabled -mode shadow -out b.jsonl -once   # REST로 한 번 채우고 종료
AT_MARKETDATA_WRITER_DSN=... fillwire binance-bars run -enabled -mode write
```

## 전환 순서 (병행 비교)

검증 동안 `crypto_candles_1m`에 쓰는 쪽은 **하나뿐**이어야 한다.

- 같은 표에 둘이 쓰면 출처를 가를 수 없다. 현물 웹소켓 행은 Python과 fillwire가 모두
  `binance_sdk_ws`이므로 `-ref-sources binance_sdk_ws`가 fillwire 자신의 행을 고를 수 있다.
- Python `MinuteCandlesRepository.upsert_rows`는 source가 다르면 마감 봉도 덮어쓴다
  (`ON CONFLICT ... DO UPDATE ... WHERE NOT (같은 source)`). 늦게 온 Python 웹소켓 봉이
  fillwire REST 행을 바꾸고 `ingested_at`을 다시 찍는다.

그래서 순서는 다음과 같다.

1. Python 적재기가 표의 유일한 writer인 동안 fillwire는 `-mode shadow`로만 돈다.
2. `compare -shadow <파일> -dsn-env <읽기 DSN>`로 같은 분·같은 날을 비교한다. DB 쪽 행은
   Python만 썼으므로 출처가 독립적이다.
3. 동등성이 확인되면 Python 적재기를 **먼저 끄고**, 그 뒤 `-mode write`를 켠다.
   둘이 동시에 쓰는 구간을 두지 않는다.

AT의 Python Binance 적재기는 현재 실행 진입점이 없다(AT data-plane inventory #20).
DB에 Python 행이 없으면 2단계는 REST `-once` 그림자 파일을 `-ref`로 써서 비교한다.

## 비교 도구

같은 분·같은 날에 대해 fillwire 그림자 행과 Python(또는 다른) 행을 비교한다.

```bash
fillwire binance-bars compare -shadow binance.jsonl -dsn-env AT_READ_DSN -day 2026-11-30 \
  -ref-sources binance_sdk_ws
fillwire binance-bars compare -shadow ws.jsonl -ref rest.jsonl -from 2026-11-30T04:00:00Z -to 2026-11-30T05:00:00Z
```

보고서는 예상 감시 집합(`-venues` × `-symbols`, 기본은 양쪽 거래소 × 기본 종목), 그림자 파일의
계열, 참조 파일의 계열을 합친 범위를 다룬다. 그림자에 빠진 계열도 나온다. 창은 `[from, to)` 그대로
적용하고, 공백은 `from` 이후 첫 정각 분부터 센다. 같은 분이 여러 번 있으면 양쪽 모두 첫 행만 쓴다.
종목·거래소별로 OHLCV·거래대금·체결 수 일치(값 비교라 `1.50`과 `1.5`는 같다), 한쪽에만
있는 분, 양쪽의 공백 구간, 마감 후 지연(fillwire `received_at`, 참조 쪽 `ingested_at`의
p50·p95·max)을 JSON으로 낸다. OHLCV가 하나라도 다르거나, 양쪽에 모두 있는 분이 하나도 없어 아무것도 비교하지
못했으면(`inconclusive`) 종료 코드 1이다.
