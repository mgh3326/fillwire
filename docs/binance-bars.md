# binance-bars: Binance 1분봉 적재 (hk 7494)

`fillwire binance-bars`(또는 `binance-bars` 단독 실행 파일)는 Binance 공개 시세에서
마감된 1분봉을 만들어 auto_trader의 `public.crypto_candles_1m`에 넣는다.
결정 문서 `decision/2026-11-30/at-market-data-to-fillwire` §1–8의 Binance 단계다.

- 실시간: 공개 웹소켓 `kline_1m`에서 Binance가 마감 표시(`k.x = true`)한 봉만 받는다.
- 공백 채우기: 시작 시, 재접속 시, `-sweep` 주기마다 REST `klines`로 빠진 분을 채운다.
  REST 봉은 시작 후 62초가 지나야 마감으로 본다(AT Upbit REST 수집기의
  `CANDLE_FINALIZATION_DELAY`). 한 번의 채우기는 1000봉 × 10페이지가 상한이며
  남은 구간은 다음 sweep이 이어 채운다.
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

현물 웹소켓의 `binance_sdk_ws` 외의 source 값과 USD-M 행은 Python 쪽에 대응 적재기가 없어
새로 정했다. hk 7488 writer contract가 다른 값을 정하면 그 값으로 맞춘다.

## 모드

| `-mode` | 동작 |
|---|---|
| `dry` (기본) | 봉 수만 센다. 파일·DB를 열지 않는다. |
| `shadow` | `-out` JSONL에 한 줄씩 추가한다. `received_at`(fillwire 최초 보유 시각)을 함께 남긴다. |
| `write` | `-dsn-env`(기본 `AT_MARKETDATA_WRITER_DSN`)의 DSN으로 `crypto_candles_1m`에 넣는다. |

`write`는 시작 시 로그인 계정이 `at_marketdata_writer` 구성원이고 INSERT 권한이 있으며
UPDATE·DELETE 권한은 없는지 확인한다. 아니면 78로 끝난다. DSN 값은 로그에 쓰지 않는다.
시작 위치는 종목별로 표의 최신 봉(어느 source든) 다음 분이며, `-backfill`(기본 1h)보다
오래된 공백은 채우지 않는다. DB 쓰기가 실패한 봉은 쓴 것으로 표시하지 않으므로 다음 sweep이
REST로 다시 읽어 넣는다.

## 감시 종목

기본은 `BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT`(P4 유니버스, `usdm_live_pilot/readiness.py` `UNIVERSE`)이며
모든 거래소에 적용한다. `-symbols`로 바꿀 수 있다. `-watchlist`는
`public.operator_watchlist_current`의 `market='binance'` 행을 현물에 더한다(읽기 전용).
hk 7488 초안의 권한 목록에는 이 뷰의 SELECT가 없으므로, 읽지 못하면 경고 후 고정 종목으로 계속한다.

## 실행

```bash
fillwire binance-bars run -enabled                                   # dry, 양쪽 거래소
fillwire binance-bars run -enabled -mode shadow -out binance.jsonl   # 그림자
fillwire binance-bars run -enabled -mode shadow -out b.jsonl -once   # REST로 한 번 채우고 종료
AT_MARKETDATA_WRITER_DSN=... fillwire binance-bars run -enabled -mode write
```

## 비교 도구

같은 분·같은 날에 대해 fillwire 그림자 행과 Python(또는 다른) 행을 비교한다.

```bash
fillwire binance-bars compare -shadow binance.jsonl -dsn-env AT_READ_DSN -day 2026-11-30 \
  -ref-sources binance_sdk_ws
fillwire binance-bars compare -shadow ws.jsonl -ref rest.jsonl -from 2026-11-30T04:00:00Z -to 2026-11-30T05:00:00Z
```

종목·거래소별로 OHLCV·거래대금·체결 수 일치(값 비교라 `1.50`과 `1.5`는 같다), 한쪽에만
있는 분, 양쪽의 공백 구간, 마감 후 지연(fillwire `received_at`, 참조 쪽 `ingested_at`의
p50·p95·max)을 JSON으로 낸다. OHLCV가 하나라도 다르면 종료 코드 1이다.
