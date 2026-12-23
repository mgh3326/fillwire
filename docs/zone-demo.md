# 구역 모의 주문 (`zone-demo`)

`zone-demo`는 factortrail이 매시간 출력하는 가격 구역 보고서(규칙
`zone-fvg-1h-long-v1`)를 읽어, 판단은 `internal/zoneplan`, 주문과 저널은
`internal/zoneorders`로 처리합니다. 모든 주문은 **Binance Spot Demo(가상
자금)**의 LIMIT GTC 현물 주문입니다. 실계좌로는 아무것도 보내지 않습니다.

## 플래그

| 플래그 | 뜻 |
|---|---|
| `-signal <파일>` | 구역 보고서 파일. 필수 |
| `-state <디렉터리>` | 저널과 결과를 두는, **이미 있는** 디렉터리. 필수 |
| `-send` | 주문을 보냅니다. 없으면 드라이런 |

자격 증명은 환경 변수에서만 읽습니다(`binancespotdemo.New`):
`BINANCE_SPOT_DEMO_API_KEY`와 `BINANCE_SPOT_DEMO_API_SECRET`, 둘 다 없으면
`BINANCE_DEMO_API_KEY`와 `BINANCE_DEMO_API_SECRET`. 드라이런에도 필요하며, 값은
로그에 남지 않습니다.

종료 코드는 잘못된 플래그 2, 자격 증명 누락 78, 실행 중 실패 1, SIGTERM·SIGINT
0입니다. 신호를 받으면 새 작업을 시작하지 않고, 진행 중인 작업(주문 하나의
전송·조회·취소)만 끝낸 뒤 저널을 닫고 끝납니다. 저널에 적었지만 아직 보내지 않은
주문은 보내지 않고 `not_sent`로 남깁니다.

## 드라이런

```sh
zone-demo -signal zones.json -state ./state
```

한 번만 돌고 0으로 끝납니다. 신호·필터·호가를 읽고 구역마다 JSON 한 줄(세 개의
매수 `buys` 또는 거절 사유 `refusal`)을 출력합니다. 진입 중인 구역이 없다고
가정하며, 저널을 열거나 만들지 않고, 파일을 쓰지 않고, 주문을 보내지 않습니다.
같은 실행에서 먼저 진입으로 판정한 구역은 뒤의 구역 판정에 반영됩니다.

## 파일

### 신호 파일 (`-signal`)

JSON 객체 하나이며 `rule`, `as_of`, `dry_run`, `symbols[]`를 읽습니다. 각
`symbols[]`는 `symbol`, `open[]`, `skipped`, `error`이고, `open[]`의 항목은
`formed_open`, `confirmed_at`, `expires_at`, `top`, `mid`, `bottom`, `stop`,
`t1`(십진 문자열), `eligible`, `state`, `touch_open`(없어도 됨)입니다. 다른
필드는 무시합니다.

- 매 주기(5초)마다 다시 읽습니다.
- 파싱되지 않거나, `rule`이 다르거나, `dry_run`이 `true`인 파일은 통째로
  거부합니다. 없거나 거부된 동안에는 마지막으로 읽은 정상 보고서를 계속 쓰며,
  보고서가 90분보다 오래되면 새 진입이 없습니다. 이미 진입한 구역은 계속
  관리합니다. 재시작하면 마지막 보고서는 기억하지 않습니다.
- `error`나 `skipped`가 있는 심볼은 구역이 없는 것으로 봅니다. 값이 잘못된 구역
  하나는 그 구역만 건너뛰고 로그에 남깁니다.

### 상태 디렉터리 (`-state`)

| 파일 | 내용 |
|---|---|
| `orders.jsonl` | 주문 저널(`zoneorders`). 재시작에 필요한 모든 것. 지우거나 고치지 않습니다 |
| `results.json` | 구역별 결과. 바뀐 것이 있는 주기 뒤와 최소 1분마다 임시 파일을 만들어 이름을 바꿉니다 |
| `PAUSE` | 있으면 새 진입만 멈춥니다(운영자가 만듭니다) |

구역 이름은 `<심볼>/<formed_open의 UTC RFC3339>`입니다. 저널의 노트는
`admitted`(구역 값, 매수 3개, 목표, 시각), `target/<n>`(목표가 바뀔 때마다; 가장
큰 n이 현재), `mark/t1`·`mark/half`·`mark/exit`, `finished`(시각, 못 판 수량),
`declined`(최종 거절 사유)입니다.

`results.json`은 `updated_at`, `signal_as_of`, `paused`와 구역 목록(최근 진입이
먼저)입니다. 구역마다 이름·심볼·상태(`entered`/`finished`)·진입/종료 시각, 구역
가격과 매수, 현재 `t1`, 마크, 주문과 체결(시각·가격·수량·수수료와 자산),
`bought`·`sold`·`average_buy`·`average_sell`·`gross`·`commissions`·`net`·
`planned_loss`·`r`(net ÷ planned_loss)이 있습니다. 모르는 값은 `0`이 아니라
`null`이며(`planned_loss`가 0 이하이면 `r`도 `null`), 유한 소수가 아닌 값은 소수점
8자리로 반올림합니다. 수수료가 USDT·해당 코인이 아닌 자산이면 `commissions`와
`net`은 `null`입니다. 파일 권한은 0600입니다.

### 로그

표준 출력에 JSON 한 줄씩: 바뀐 거절 사유, 진입, `wait`가 아닌 각 단계, 오류.
결과 파일 쓰기 실패는 로그만 남기고 계속 돕니다.

## 이미지에서 실행

이미지의 기본 entrypoint는 `fillwire`이므로 `--entrypoint`를 지정합니다. 이미지는
`nonroot`(uid 65532)로 실행되므로 상태 디렉터리는 그 uid가 쓸 수 있어야 하고,
`results.json`을 다른 계정에서 읽으려면 권한이 필요합니다. 신호 파일은 **파일이
아니라 그 디렉터리를** 마운트합니다(파일 하나만 마운트하면 이름 바꾸기로 교체된
새 파일이 보이지 않습니다). 진행 중인 작업은 호출 하나가 최대 15초이고 취소는
호출이 여러 번이므로 `--stop-timeout`을 넉넉히 둡니다. 그 전에 강제 종료되어도
저널에 남은 내용으로 이어갑니다.

```sh
docker run --rm --stop-timeout 30 \
  --env-file /etc/fillwire/zone-demo.env \
  -v /var/lib/fillwire/zone-signal:/signal:ro \
  -v /var/lib/fillwire/zone-demo:/state \
  --entrypoint /usr/local/bin/zone-demo "$IMAGE" \
  -signal /signal/zones.json -state /state -send
```

`-send`를 빼면 같은 입력의 드라이런입니다. `--env-file`에는 위의 자격 증명 두 줄만
넣습니다. 상태 디렉터리 하나를 두 프로세스가 함께 쓸 수 없습니다. 두 번째는
저널 잠금 때문에 1로 끝납니다.

## 새 진입 멈추기

```sh
touch /var/lib/fillwire/zone-demo/PAUSE   # 새 진입만 멈춤
rm /var/lib/fillwire/zone-demo/PAUSE      # 다시 허용
```

진입 중인 구역의 목표·손절·만기·매도는 계속 동작합니다. 전부 멈추려면 프로세스를
종료합니다. 열려 있는 주문과 보유분은 거래소에 그대로 남고, 다시 시작하기
전까지는 손절도 동작하지 않습니다.

## 재시작하면

`orders.jsonl`만으로 이어갑니다.

- 진입 노트만 있고 주문이 없는 구역은 주문을 보냅니다.
- 보냈는지 알 수 없는 주문(`uncertain`, 답을 기록하기 전에 죽은 주문 포함)은
  같은 주문을 다시 보내지 않고, 먼저 거래소에서 확인합니다. 5분이 지나고 그
  주문의 체결이 없으면 없는 것으로 보고 다음 시도를 새 id로 냅니다.
- 저장한 목표와 마크는 그대로 쓰며, 같은 주문을 두 번 보내지 않습니다.
- 보고서의 `as_of` 전에 낸 주문의 체결을 `as_of` 뒤로 아직 읽지 못한 구역(재시작
  직후, 거래소 멈춤, 조회 실패, 확인되지 않은 주문)은 그 보고서로 목표를 바꾸지
  않습니다.
- 마지막으로 읽은 신호 보고서는 기억하지 않으므로, 신호 파일이 정상으로
  읽히기 전에는 새 진입과 목표 갱신이 없습니다.

## 오류와 멈춤

- 거래소가 `Stop`(HTTP 401·403·418·429)을 답하면 `Retry-After`만큼, 최소
  60초(401·403은 최소 5분) 동안 모든 거래소 호출을 멈추고 그 뒤에 계속합니다.
- 저널에 쓰지 못하거나, 저널을 읽을 수 없거나, 다른 프로세스가 잠그고 있으면
  1로 끝납니다.
- 그 밖의 한 구역 오류는 로그에 남기고 다른 구역은 계속 진행합니다.
- 필터는 시작할 때와 매시간 읽습니다. 나중의 실패는 이전 값을 유지하고, 처음
  읽기 실패는 1로 끝납니다.
