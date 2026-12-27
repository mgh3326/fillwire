# Toss 주문 웹소켓 기록과 보유 갱신

`fillwire` 실행 시 기본값은 비활성화입니다. 활성화하려면 다음 표를 추가합니다. `account_seq`에는 Toss 계좌 목록의 숫자 `accountSeq`를 문자열로 넣습니다. 기존 `[kis.gatewayd]`의 URL과 `Authorization`용 `token_env`를 사용하며, gatewayd 소비자에 `toss` 제공자 접근 권한이 필요합니다.

```toml
[toss_ws]
enabled = true
account_seq = "3"
directory = "var/toss-ws"
```

리더는 `personal:order` 하나를 선언하며 연결을 한 개만 유지합니다. 계좌당 두 개를 초과하면 Toss가 가장 오래된 연결을 종료합니다. 예기치 않은 종료에서 `possible connection eviction` 로그를 확인하고, 동일 계좌의 다른 웹소켓 클라이언트 수를 확인합니다. `account-not-found`로 리더가 중지되면 설정한 계좌가 본인 소유의 활성 종합매매 계좌인지 확인합니다.

기록은 `<directory>/toss-order/<UTC 날짜>/<account_seq>.jsonl`에 추가됩니다. 실행 중 날짜가 바뀌어 닫힌 파일은 gzip으로 압축됩니다. 종료 시 닫힌 파일은 압축하지 않습니다. 세션마다 접속 직후 `resync_needed` 한 줄을 쓰고, 구독 확인 후 받은 유효한 주문 이벤트를 `order` 줄에 추가합니다. 각 줄에는 UTC `received_at`, `session_id`, `topic`이 들어가며 주문 줄에는 검증한 `data`와 원본 프레임 `raw`도 들어갑니다. 계좌 주문 내역을 담으므로 기존 개인 주문 기록과 같은 접근 정책을 적용합니다.

## 주문 이벤트로 보유 갱신

AT의 `POST /trading/api/holdings/refresh`가 배포되고 `HOLDINGS_REFRESH_ENABLED`가 켜진 뒤에 각 스트림의 기존 설정 표에 `refresh_holdings = true`를 추가합니다. 이 옵션은 기본적으로 꺼져 있습니다. 전송기는 `[ingest]`의 URL에서 동일한 origin을 사용하고 `token_env`와 `token_header`를 재사용합니다. 이 설정을 사용하는 스트림은 `[ingest].url`과 `[ingest].token_env`가 필요합니다. `token_env`는 AT의 execution-ledger ingest 토큰을 주입한 환경 변수 이름입니다. `token_header`를 생략하면 `X-Execution-Ledger-Ingest-Token`을 사용합니다. Binance의 `BINANCE_FILLS_AT_ORIGIN`과 `BINANCE_FILLS_INGEST_TOKEN`은 기존 Binance 체결 전송용입니다. `fillwire serve`는 설정 오류를 `/healthz`의 `order_refresh` 실패로 표시하며 스트림 기록을 계속합니다.

| 설정 표 | 갱신 이벤트 | 키 |
| --- | --- | --- |
| `[toss_ws]` | `PARTIAL_FILL`, `FILL`, `CANCELED`, `REPLACED` | `toss_live:kr` 또는 `toss_live:us` |
| `[upbit_fills]` | `myOrder`의 `trade`, `done`, `cancel` | `upbit:crypto` |
| `[binance_fills]` | 현물 `executionReport`, USD-M `ORDER_TRADE_UPDATE`의 체결 또는 종결 상태 | `binance_spot:crypto`, `binance_usdm:crypto_futures` |

Toss는 숫자로 시작하는 6자리 영숫자 KRX 코드를 `kr`로 분류하고 그 외 티커를 `us`로 분류합니다. 종결 상태에는 `FILLED`, `CANCELED`, `REJECTED`, `EXPIRED`, `EXPIRED_IN_MATCH`가 포함됩니다. KIS 체결은 AT가 ingest에서 갱신을 표시합니다.

신호는 `reason = "order_event"`와 `event_ref = "<주문 ID>:<이벤트>"`를 담습니다. 프로세스는 계좌 모드와 시장으로 구성된 키마다 2초에 한 번만 주문 신호를 보냅니다. 첫 신호를 보낸 뒤 2초 안에 추가 이벤트를 받으면, 창이 끝날 때 최신 이벤트를 담아 한 번 더 보냅니다. 전송 제한 시간은 1.5초입니다. 실패는 기록하며, HTTP 404 메시지는 프로세스당 시간당 한 번으로 제한합니다.

## 완료된 Toss 주문 부기

`[toss_ws]`에 `book_finished_orders = true`를 설정하면 기록에 성공한 `FILL` 및 `CANCELED` 이벤트마다 `POST /trading/api/execution-ledger/toss/orders/done`을 호출합니다. 요청에는 수신한 주문 ID와 이벤트만 담습니다. 이 옵션은 기본적으로 꺼져 있으며 `refresh_holdings`와 독립적으로 작동합니다. `[ingest].url` 및 `[ingest].token_env`가 필요하고, `fillwire serve`에서 설정이 유효하지 않으면 `/healthz`의 `order_refresh` 실패로 표시하면서 주문 기록은 계속합니다.

## 주기 검증

`fillwire run`과 `fillwire serve`에서 다음 표를 설정할 수 있습니다. 거래일 파일은 fillwire 분봉과 같은 `kr_closed`, `us_closed` 형식입니다. 휴장일 목록을 최신으로 유지해야 합니다.

```toml
[holdings_refresh]
enabled = false
calendar_file = "var/exchange-calendar.json"
```

`enabled = true`이면 한국은 XKRX 거래일 08:00 이상 20:00 미만 KST, 미국은 XNYS 거래일 04:00 이상 20:00 미만 ET에 해당 시장의 `kis_live`와 `toss_live`에 5분 간격으로 보냅니다. 미국의 조기 폐장일에도 이 검증 창을 사용합니다. `upbit:crypto`, `binance_spot:crypto`, `binance_usdm:crypto_futures`는 거래일과 관계없이 15분 간격입니다. 신호는 `reason = "periodic"`을 담습니다.

## REST 폴러와 비교

같은 계좌의 WS 기록과 REST 폴러 관측을 준비합니다. 명령은 `<directory>/toss-order/<UTC 날짜>/<account_seq>.jsonl[.gz]`를 찾아 읽습니다. 각 레코드의 `received_at`으로 시작 시각을 포함하고 종료 시각을 제외합니다. 해당 계좌와 범위에서 WS 기록을 찾지 못하면 오류로 종료합니다.

```sh
fillwire toss-ws-compare \
  --directory var/toss-ws --account-seq 3 \
  --from 2026-12-21T00:00:00Z --to 2026-12-22T00:00:00Z \
  --rest toss-rest-observations.jsonl
```

REST 입력에는 관측 한 건마다 주문 ID, 시간대가 포함된 관측 시각, 십진 문자열 누적 체결 수량이 필요합니다. gzip 파일도 읽을 수 있습니다.

```json
{"order_id":"order-123","observed_at":"2026-12-21T00:00:03Z","filled_quantity":"2.00"}
```

`at-toss-fill-poll`의 AT 작업 `toss_live.poll_fills_periodic`은 주문을 발견한 뒤 `toss_reconcile_orders_impl`을 실행합니다. 주문별 관측 시각이 들어 있는 작업 실행 기록을 내보낼 수 있으면 그 시각과 누적 수량을 위 필드로 변환합니다. AT의 `review.execution_ledger`에도 이 reconcile 경로가 기록한 체결이 남습니다. 폴러 계좌와 일치하는 범위를 확인한 AT 측 내보내기에서는 다음과 같이 같은 형식으로 투영할 수 있습니다.

```sql
SELECT json_build_object(
    'order_id', broker_order_id,
    'observed_at', to_char(created_at AT TIME ZONE 'UTC',
                           'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
    'filled_quantity', raw_payload_json->>'broker_cumulative_filled_qty'
)
FROM review.execution_ledger
WHERE broker = 'toss'
  AND account_mode = 'live'
  AND source = 'reconciler'
  AND raw_payload_json->>'source' = 'toss_reconcile_orders'
  AND raw_payload_json->>'broker_cumulative_filled_qty' IS NOT NULL
  AND created_at >= TIMESTAMPTZ '2026-12-21T00:00:00Z'
  AND created_at <  TIMESTAMPTZ '2026-12-22T00:00:00Z'
ORDER BY created_at, id;
```

원장 `created_at`은 reconcile 행 생성 시각으로, REST 최초 관측을 대신할 때 기록 지연을 포함합니다. 이 원장은 수동 및 다른 주기 reconcile과 공유되므로 폴러만의 이력을 구분할 수 없습니다. 원장의 `filled_at`은 브로커 시각이고 `filled_qty`는 해당 체결의 증가량입니다. 스케줄 실행 기록에 주문별 시각이 없고 원장 내보내기도 확보할 수 없다면 `--rest` 없이 실행합니다. 명령은 `rest_status: unavailable`과 읽은 WS 관측을 출력하며 한쪽에만 보인 주문으로 집계하지 않습니다. 읽을 수 있는 빈 REST 파일은 관측이 없는 입력으로 처리합니다.

결과 JSON에는 주문마다 범위 내 최초 양수 체결 관측 시각과 각 경로의 마지막 누적 수량이 들어갑니다. 일치 여부는 십진 값으로 비교하므로 `2.00`과 `2`는 같습니다. 요약에는 일치·불일치·한쪽에만 보인 주문 수와 양쪽 관측이 존재하는 주문의 중앙값 및 최근접 순위 p95가 들어갑니다. `ws_lead_ms`는 REST에서 WS를 뺀 값입니다. 양수는 WS가 먼저 관측했다는 뜻입니다. 폴러가 여러 부분 체결을 한 번에 보거나 범위에 마지막 체결이 포함되지 않으면 누적 수량이 다를 수 있습니다.

WS 수신 여부는 해당 계좌의 `order` 레코드로만 판정합니다. 같은 `session_id`의 첫 번째와 마지막 `order` 레코드 사이(양 끝 포함, 주문 상태 무관, 범위 밖 레코드 제외)를 검증된 구간으로 봅니다. REST에만 보인 주문의 최초 관측 시각이 어느 세션의 검증된 구간 안에 있으면 `rest_only`, 아니면 `ws_unverified`로 분류하고 `summary.ws_unverified`에 셉니다. `resync_needed`만 있는 범위도 보고서를 만들지만 검증된 구간은 생기지 않으므로 REST에만 보인 주문은 모두 `ws_unverified`입니다. 해당 범위에 레코드가 없으면 오류로 종료합니다.

압축하지 않은 WS `.jsonl` 파일의 마지막 줄에 줄바꿈이 없고 유효한 JSON이 아니면, 기록 중인 파일의 미완성 줄로 보고 건너뜁니다. 이때 보고서의 `ws_notice`에 해당 파일 경로와 기록 범위가 불완전할 수 있다는 안내가 들어갑니다. 줄바꿈이 없는 마지막 줄이라도 유효한 JSON이면 그대로 사용합니다. 줄바꿈으로 끝나는 잘못된 줄, `.jsonl.gz` 파일의 잘못된 줄, REST 내보내기 파일의 잘못된 줄은 모두 오류입니다.

`session_id`와 `resync_needed`는 재접속 구간을 확인하는 데 쓸 수 있습니다. 직전 연결의 정확한 종료 시각은 로그에서 확인합니다. 연결 종료 중 이벤트는 재전송되지 않습니다.

[Toss Open API 개요](https://openapi.tossinvest.com/openapi-docs/overview.md#웹소켓-연동) · [AsyncAPI Connection / Order Event](https://openapi.tossinvest.com/openapi-docs/latest/asyncapi.json)

## 인증 실패 시 기록 중단

HTTP 401 또는 `auth-revoked`를 받으면 백오프 후 gatewayd `/fetch`로 현재 토큰을 조회합니다. 거부된 토큰과 SHA-256이 다르면 조회한 토큰으로 재접속합니다. 해시가 같으면 거부된 해시를 한 번 보내며, gatewayd가 발급 잠금 안에서 다시 비교해 필요할 때만 토큰을 교체합니다. 조회나 교체가 실패하거나 같은 토큰을 받으면 리더가 중단되고 ERROR가 기록됩니다. 새 토큰으로 재접속을 시도한 시점부터 10분 이내에 다시 인증이 거부되면 `auth_revoked_stop` 줄을 기록하고 리더를 중단합니다. ERROR 로그에도 새 토큰의 인증 거부 원인이 남습니다.
