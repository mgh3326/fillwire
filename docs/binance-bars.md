# binance-bars: Binance 1분봉 적재 (hk 7494)

`fillwire binance-bars`(또는 `binance-bars` 단독 실행 파일)는 Binance 공개 시세에서
마감된 1분봉을 만들어 auto_trader의 `public.crypto_candles_1m`에 넣는다.
결정 문서 `decision/2026-11-30/at-market-data-to-fillwire` §1–8의 Binance 단계다.

- 공개 웹소켓 `kline_1m`에서 Binance가 마감 표시(`k.x = true`)한 봉만 받는다.
- **REST 누락 복구는 이 명령에 없다.** 재접속·장애로 스트림이 놓친 분은 채우지 않는다.
  분 단위 증거로 복구하는 REST 경로는 후속 hk 7526에서 따로 넣는다. 그 전까지 놓친 분은
  `compare`의 공백 구간으로 드러난다.
- 체결이 없는 분(Binance가 `n = 0`, 거래량 0으로 보내는 마감 봉)은 쓰지 않는다
  (hk 7488 writer contract의 "no-trade minutes absent"). 체결 수가 0인데 거래량이 있거나
  체결 수가 없는 프레임은 형식 오류로 세고 버린다.
- 쓰기에 실패한 봉은 버리지 않는다. 보관해 두고 `-retry`(기본 30초)마다 다시 쓰며, 종료 시에도
  한 번 더 쓴다. 종료 때도 쓰지 못하면 1로 끝난다. 스트림이 받았지만 종료 직전에 넘기지 못한 봉도
  보관 대상이다.
- 쓰기 루프는 하나이며 거래소 순서대로 차례로 쓴다. 최대 500행(INSERT 한 번) 단위로 나누어 쓰고,
  단위가 커밋되는 즉시 완료로 표시해 보관 목록에서 뺀다. 밀린 봉이 많아도 이미 들어간 단위를 다시
  보내지 않는다. 한 단위가 실패해도 나머지 단위(다른 거래소 포함)는 계속 쓴다. 평소 쓰기에는 시간
  제한이 없다. 종료 시 마지막 쓰기는 `-drain-timeout`(기본 8초, 감독 프로세스의 종료 유예보다 짧게)
  안에서 끝내고, 남은 봉이 있으면 그 수를 적은 오류로 1을 반환한다. 잠긴 키 때문에 종료가 멈추지 않는다.
  DB 연결 정리는 1초까지만 기다린다(pgx의 취소 요청은 네트워크가 멈추면 15초까지 걸릴 수 있다). 그래서
  종료 전체는 `-drain-timeout` + 1초(기본 9초)이며, 이 값이 감독 프로세스의 종료 유예보다 짧아야 한다.
  한 거래소의 키가 잠겨 쓰기가 오래 막히면 그동안 다른 거래소 쓰기도 기다린다. 거래소별 독립 쓰기
  루프는 후속 hk 7532에서 다룬다.
- 기본값은 꺼짐이다. `-enabled`가 없으면 아무것도 읽거나 쓰지 않는다.

## 거래소 분리

현물과 USD-M 선물은 처음부터 끝까지 다른 거래소로 다룬다. 같은 `BTCUSDT`라도 섞이지 않는다.

| | 현물 `spot` | USD-M 선물 `usdm_futures` |
|---|---|---|
| 웹소켓 | `wss://stream.binance.com:9443/stream` | `wss://fstream.binance.com/market/stream` |
| `crypto_instruments.product` | `spot` | `usdm_futures` |
| `source` | `binance_sdk_ws` | `binance_usdm_ws` |

USD-M 시세 스트림은 `/market` 경로로 옮겨졌다. 예전 `/stream` 경로는 연결은 되지만
kline 프레임을 보내지 않는다(2026-11-30 확인). 각 연결은 자기 거래소 호스트·경로만
허용하고, 구독하지 않은 종목의 프레임은 버린다.

## 행 계약

AT `app/services/brokers/binance/ingest.py`(`BinanceCandleIngester`)와
`app/services/minute_candles/repository.py`(`insert_rows`)를 그대로 따른다
(auto_trader origin/main `e6f8cd27b`).

- `instrument_id`: `crypto_instruments`에서 `(venue='binance', product, venue_symbol)`로 찾는다.
  행이 없는 종목은 건너뛰고 경고만 남긴다. fillwire는 종목 행을 만들지 않는다. 종목 행은 시작할 때
  한 번만 읽으므로, 나중에 종목(예: USD-M)을 넣었다면 **재시작해야** 그 종목을 받는다. 건너뛴 종목은
  시작 경고와 종료 요약(`skipped_symbols`)에 나온다.
- `time` = 봉 시작, `source_event_at` = Binance 봉 마감 시각(`k.T`, 59.999초).
- `open`·`high`·`low`·`close`·`base_volume`·`quote_volume`은 Binance가 보낸 십진 문자열을
  그대로 `numeric`으로 넣는다. `trade_count` = `n`, `is_closed` = TRUE.
- `vwap`과 `taker_buy_*_volume`은 Python 적재기처럼 NULL이다.
- `ingested_at`은 서버 기본값(`now()`)에 맡긴다. `INSERT ... ON CONFLICT (instrument_id, time) DO NOTHING`
  이므로 처음 들어간 행과 그 시각이 보존된다(최초 수신 시각). 이 표에는 `first_received_at`
  열이 없다.
- 암호화폐는 24시간 시장이라 세션 라벨 열이 없다.

위 source 값은 hk 7488 writer contract(`docs/contracts/market-data-writer.md`)의 Binance 표의
웹소켓 값과 같다. REST 값(`binance_rest_1m`, `binance_usdm_rest_1m`)은 hk 7526에서 쓴다.

## 모드

| `-mode` | 동작 |
|---|---|
| `dry` (기본) | 봉 수만 센다. 파일·DB를 열지 않는다. |
| `shadow` | `-out` JSONL에 한 줄씩 추가한다. `received_at`(fillwire 최초 보유 시각)을 함께 남긴다. |
| `write` | `-dsn-env`(기본 `AT_MARKETDATA_WRITER_DSN`)의 DSN으로 `crypto_candles_1m`에 넣는다. |

`write`는 시작 시 로그인 계정이 `at_marketdata_writer` 구성원이고 INSERT 권한이 있으며
UPDATE·DELETE 권한은 없는지 확인한다. 아니면 78로 끝난다. DSN 값은 로그에 쓰지 않는다.
`write`는 `has_any_column_privilege`로 열 단위 UPDATE도 보고, TRUNCATE 권한도 거부한다.
`ON CONFLICT`와 `RETURNING`이 읽는 `instrument_id`·`time` 열의 SELECT 권한(표 또는 열 단위)이 없어도 78로 끝난다.
`shadow`는 배치를 한 번에 덧붙이고, 쓰기가 한 번이라도 실패하면 더 쓰지 않고 종료한다(1).
다시 시작할 때 파일 끝의 잘린 줄을 잘라 내고 이어 쓴다. 줄바꿈만 빠진 완전한 행은 지우지 않고
줄바꿈을 붙인다. `-out` 파일에는 배타 잠금(`flock`)을 걸어, 같은 파일에 두 번째 프로세스가
붙으면 78로 거부한다.
이미 있는 `-out` 파일이 비어 있지 않은데 첫 줄이 그림자 행이 아니면(다른 파일을 가리킨 경우) 손대지
않고 78로 거부한다. 잘린 꼬리 복구는 이 writer가 만든 파일에만 한다.

## 감시 종목

기본은 `BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT`(P4 유니버스, `usdm_live_pilot/readiness.py` `UNIVERSE`)이며
모든 거래소에 적용한다. `-symbols`로 바꿀 수 있다. `-watchlist`는
`public.operator_watchlist_current`의 `market='binance'` 행을 현물에 더한다(읽기 전용,
hk 7488 역할에 SELECT가 있다). 읽지 못하면 경고 후 고정 종목으로 계속한다.

## 실행

```bash
fillwire binance-bars run -enabled                                   # dry, 양쪽 거래소
fillwire binance-bars run -enabled -mode shadow -out binance.jsonl   # 그림자
AT_MARKETDATA_WRITER_DSN=... fillwire binance-bars run -enabled -mode write
```

## 전환 순서 (병행 비교)

검증 동안 `crypto_candles_1m`에 쓰는 쪽은 **하나뿐**이어야 한다.

- 같은 표에 둘이 쓰면 출처를 가를 수 없다. 현물 웹소켓 행은 Python과 fillwire가 모두
  `binance_sdk_ws`이므로 `-ref-sources binance_sdk_ws`가 fillwire 자신의 행을 고를 수 있다.
- Python `MinuteCandlesRepository.upsert_rows`는 source가 다르면 마감 봉도 덮어쓴다
  (`ON CONFLICT ... DO UPDATE ... WHERE NOT (같은 source)`). 늦게 온 Python 웹소켓 봉이
  fillwire 행을 바꾸고 `ingested_at`을 다시 찍는다.

그래서 순서는 다음과 같다.

1. Python 적재기가 표의 유일한 writer인 동안 fillwire는 `-mode shadow`로만 돈다.
2. `compare -shadow <파일> -dsn-env <읽기 DSN>`로 같은 분·같은 날을 비교한다. DB 쪽 행은
   Python만 썼으므로 출처가 독립적이다. Python 웹소켓 적재기는 **현물만** 쓰므로 이 비교는
   `-venues spot`으로 한다. USD-M은 Python 행이 없으니 거래소 REST 확정값 같은 독립 기준을 따로
   만들어(hk 7508) USD-M만 비교한 뒤에 켠다. 기대한 계열 중 하나라도 겹치는 분이 없으면 비교가 실패한다.
3. 동등성이 확인되면 Python 적재기를 **먼저 끄고**, 그 뒤 `-mode write`를 켠다.
   둘이 동시에 쓰는 구간을 두지 않는다.

AT의 Python Binance 적재기는 현재 실행 진입점이 없다(AT data-plane inventory #20).
DB에 Python 행이 없으면 2단계는 다른 기준(예: 거래소 REST 확정값으로 만든 파일, hk 7508)을
`-ref`로 써서 비교한다.

## 비교 도구

같은 분·같은 날에 대해 fillwire 그림자 행과 Python(또는 다른) 행을 비교한다.

```bash
fillwire binance-bars compare -shadow binance.jsonl -dsn-env AT_READ_DSN -day 2026-11-30 \
  -venues spot -ref-sources binance_sdk_ws
fillwire binance-bars compare -shadow ws.jsonl -ref reference.jsonl -from 2026-11-30T04:00:00Z -to 2026-11-30T05:00:00Z
```

보고서는 예상 감시 집합(`-venues` × `-symbols`, 기본은 양쪽 거래소 × 기본 종목), 그림자 파일의
계열, 참조 파일의 계열을 합친 범위를 다룬다. 그림자에 빠진 계열도 나온다. 창은 `[from, to)` 그대로
적용하고, 공백은 `from` 이후 첫 정각 분부터 센다. 같은 분이 여러 번 있으면 양쪽 모두 첫 행만 쓴다.
종목·거래소별로 OHLCV·거래대금·체결 수 일치(값 비교라 `1.50`과 `1.5`는 같다), 한쪽에만
있는 분, 양쪽의 공백 구간, 마감 후 지연(fillwire `received_at`, 참조 쪽 `ingested_at`의
p50·p95·max)을 JSON으로 낸다. OHLCV가 하나라도 다르거나, 기대 감시 집합(`-venues` × `-symbols`)의
계열 중 하나라도 양쪽에 겹치는 분이 없으면(`missing_required_series`), 또는 아무것도 비교하지
못했으면(`inconclusive`) 종료 코드 1이다. 한 거래소가 맞아도 다른 거래소의 빈 비교를 덮지 못한다.
