# kis_book_tape — KIS 호가·체결 기록기 (opt-in)

`[kis_book_tape]`는 KIS 웹소켓의 국내 호가(`H0STASP0`)·체결(`H0STCNT0`)과
NXT 호가(`H0NXASP0`), 해외(미국) 호가(`HDFSASP0`)·체결(`HDFSCNT0`) 프레임을 UTC 일별 JSONL
증거 파일로 기록하는 serve 모듈입니다. 기본값은 꺼짐이며 주문 경로가
없습니다.

## 출력

- `<directory>/kis-book/<UTC 날짜>/<kr|us>.jsonl`
- `<directory>/kis-trade/<UTC 날짜>/<kr|us>.jsonl`
- UTC 날짜가 바뀌면 이전 파일을 fsync하고 gzip으로 닫습니다(Upbit 기록기와
  동일). 늦게 처리된 행은 현재 열린 파일에 추가하고 원래 수신 시각을
  보존합니다.
- 프레임 줄은 수신 시각(로컬 시계), 제공자 시각 필드 원문(`hour`,
  `xymd`/`xhms`/`kymd`/`khms`/`tymd`), `session`(`live`/`mock`),
  `venue`, 심볼(US는 DB 기준 점 표기, 예: `BRK.B`), `tr`, `raw` 프레임을
  담습니다.
- `redis_mirror = true`면 각 줄을 `kistape:kis-book:kr` 같은 스트림에도
  `XADD`합니다(`max_len` 상한 적용).

## 연속성 마커

- `kind: "resync"`는 구독 범위(`market`, `venue`, `symbol`)의 경계입니다.
  시작·재시작·예정된 재구독에서 구독이 승인되면 해당 구독의 첫 프레임보다 앞에
  `reason: "attach"`를 기록합니다. 웹소켓 연결이 끊기면 손실 시각을
  `reason: "disconnect"`로 기록하고, 새 소켓에서 해당 구독의 ACK를
  확인하면 `reason: "reconnect"`를 기록합니다. 파일 쓰기가 밀리면 프레임
  사이에 쌓인 경계는 구독별로 묶습니다. 첫 경계와 최근 구독 시작 및 상태
  변경을 보존하고, 이미 큐에 들어간 프레임 앞의 경계는 이후 경계로 교체하지 않습니다.
- `kind: "gap"`, `reason: "queue_drop"`은 기록 큐 포화로 버린 행을
  스트림·시장·거래소별로 묶은 마커입니다. 다음 행이 큐에
  들어가거나 쓰기 루프가 큐를 비우면 기록합니다. `dropped_rows`는 행 수,
  `first_dropped_receipt_ns`와 `last_dropped_receipt_ns`는 손실 범위의
  양 끝을 포함하는 Unix 나노초 정수이며, `received_at`은 마지막 손실의 수신
  시각입니다. `symbols`가 없으면 해당 거래소 전체, `venue`도 비어 있으면
  해당 스트림·시장 전체에 적용됩니다.
- `kind: "heartbeat"`는 활성 호가 구독(`market`, `venue`, `tr`, `symbol`)별로
  5초마다 해당 파일의 쓰기 루프에서 생성합니다. 연결이 끊겼거나 해당
  구독이 새 소켓에서 확인되지 않았으면 하트비트를 생략합니다.
  `received_at`은 생성 시각이고,
  `last_book_receipt_at`은 구독에서 관측한 가장 최근 호가 수신 시각입니다.
  큐에서 버린 호가도 이 시각에 반영되며, 호가 수신 전에는 필드를 생략합니다.
  `sequence`는 프로세스 안에서 증가하고 여러 구독이 공유하므로 한 구독만
  볼 때는 번호가 건너뛸 수 있습니다.

UTC 날짜 D의 호가 구간을 판정할 때는 D와 D+1 파일을 함께 읽고 파일 이름
대신 행의 `received_at`과 나노초 드롭 범위를 사용합니다. 판정 단위는
같은 구독의 연속한 두 하트비트 사이입니다. 두 하트비트가 구간 양 끝을
덮고, 예상 주기를 충족하며, 그 사이에 적용되는 `resync` 시각이나
`gap` 범위가 없어야 연속입니다. 하트비트가 빠졌거나 경계가 구간과
겹치면 해당 구간은 기록 공백입니다. 쓰기 실패는 해당 시장·스트림
파일의 쓰기 루프에서 재시도하므로 다른 파일은 계속 기록할 수 있습니다.
공백이나 이전 형식 파일에 마커를 소급 기록하지 않습니다.

## 세션 공유와 구독 예산

이 레인은 두 번째 웹소켓을 열지 않습니다. `[kis]` 세션의 `kis_session`이
이미 소유한 연결 위에 구독만 추가합니다. `registration_limit`은 **필수**이며
1..40으로 제한됩니다(KIS 세션당 실시간 등록의 공식 상한은 미확인 —
`[unverified]`).

이 모듈이 켜지면 `registration_limit`이 세션 전체의 공유 구독 예산이 됩니다:

1. 고정 소비자가 먼저 예약합니다 — 체결통보 `fills`, `[books]`가 켜져 있으면
   `books`, 그리고 안전 여유 2건.
2. `[kis_quotes]` 승격 종목과 `[kis_futures]`는 같은 예산에서 슬롯을
   받습니다(기존 동작).
3. 기록기는 우선순위 0으로만 등록을 얻으므로 기존 구독을 밀어낼 수 없습니다.
   슬롯이 부족한 등록은 `budget_cut`으로 거절되고 건너뜁니다(로그와
   `refused` 카운터에 남음). 예를 들어 한 종목은 호가·체결 두 등록이
   필요한데 슬롯이 하나면 호가만 등록됩니다.

따라서 상한 설정은 `fills + books + 안전 + 승격 종목 수×2 + 선물옵션
고정 등록 수 + 기록 종목 수×2 + NXT 대상 수` 이상이어야 모든 등록이 들어갑니다.
serve 시작 시 이 예산을 한 번에 확보해 두므로(futures 활성·실서버일 때
선물옵션 등록분도 예약) 나중에 뜨는 레인이 이미 기록 중인 구독을 강등해
밀어내지 않습니다.

NXT 호가는 평일 08:00–08:50 및 15:40–20:00 KST에 대상당 슬롯
하나를 더 사용합니다(종료 시각 제외). 우선순위는 -1이며 나머지 기록
구독보다 낮습니다. 예산이 부족한 NXT 구독은 다음 창에서 다시 시도하고,
창이 닫히면 등록을 해제해 슬롯을 돌려줍니다. NXT 호가는 같은
`kis-book/<UTC 날짜>/kr.jsonl`에 `venue: "NXT"`로 기록합니다.
[공식 KIS 샘플](https://github.com/koreainvestment/open-trading-api/blob/f098dc73cd418042d74f3c09c8dc6b80ee50f6a0/examples_llm/domestic_stock/asking_price_nxt/asking_price_nxt.py)은
`H0NXASP0`와 65개 필드의 순서를 정의하지만, 운영에서 받은 실제 프레임은
레코드당 62개 필드입니다(2026-12-01 확인). 기록기는 62개와 65개를 모두 받고
그 밖의 개수는 `frame_error`로 남깁니다. 두 형식 모두 앞 45개 필드(종목,
시각, 시간 구분, 매도·매수 호가 각 10개, 매도·매수 잔량 각 10개, 총 매도·매수
잔량)가 KRX와 같은 위치이고, 나머지 필드는 해석하지 않고 `raw`에 그대로
둡니다. 가격과 잔량이 모두 0이고 예상체결가만 있는 장전 프레임도 KRX와 같이
빈 호가의 `book` 줄로 기록합니다.

## 대상 목록

`targets_file` 또는 `targets_url` 중 정확히 하나를 설정합니다.

- `targets_file`: 로컬 JSON 파일
  `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX","nxt_eligible":true},
  {"market":"us","symbol":"BRK.B","venue":"NYSE"}]}`. KR 심볼은 6자리,
  `venue`는 `KRX`이며 `nxt_eligible: true`인 종목에 NXT 호가도 추가합니다. US 심볼은 DB 점 표기를 쓰며 실시간
  키(`DNYSBRK/B`처럼 `D`+venue+KIS 표기)로 변환됩니다.
- `targets_url`: auto_trader의 research-minutes 대상 엔드포인트
  `/trading/api/research-minutes/targets?market=kr`와 `?market=us`를 각각
  조회합니다. `https`이거나 loopback `http`만 허용하고 리다이렉트는
  따르지 않습니다(토큰 헤더가 타 호스트로 새지 않게).
  - `token_env`(필수): `RESEARCH_MINUTES_INGEST_TOKEN`이 담긴 환경변수
    이름. 이 환경변수가 비어 있으면 모듈이 시작을 거부합니다.
  - `token_header`(선택, 기본 `X-Research-Minutes-Ingest-Token`): 인증
    헤더 이름. 서버의 `RESEARCH_MINUTES_INGEST_HEADER` 설정과 맞춥니다.
  - `us_venues_file`(선택): 엔드포인트는 심볼 목록만 주고 venue를 주지
    않으므로, US 종목의 거래소를 심볼→venue JSON 맵으로 받습니다
    (`{"NVDA":"NASD","BRK.B":"NYSE"}`, venue는 `NASD|NYSE|AMEX`). 맵에
    없는 US 심볼은 경고를 남기고 건너뜁니다. KR 종목은 `KRX`로 고정됩니다.
  - 응답은 실제 `targets_report` 스키마(`targeted_symbols` 배열)와 정적
    파일과 같은 `targets` 배열 둘 다 받습니다. `targeted_symbols`와 함께
    제공되는 `nxt_eligible` 종목 배열을 사용합니다. 잘못된 스키마는 설정 오류로
    간주해 영구 실패하고, 전송/5xx 오류만 재시도합니다.

## 설정

```toml
[kis_book_tape]
enabled = true
registration_limit = 40           # [unverified], 필수, 1..40
targets_file = "/etc/fillwire/kis-book-tape-targets.json"
# targets_url = "https://auto-trader.example/trading/api/research-minutes/targets"
# token_env = "RESEARCH_MINUTES_INGEST_TOKEN"   # targets_url 사용 시 필수
# token_header = "X-Research-Minutes-Ingest-Token"  # 기본값과 다를 때만
# us_venues_file = "/etc/fillwire/us-symbol-venues.json"  # US 종목 venue 맵
directory = "/var/lib/fillwire/recordings"
redis_mirror = false              # 선택. [redis].url 필요
max_len = 100000                  # mirror 스트림 상한
buffer = 1024                     # 시장·스트림별 기록 큐의 프레임 행 상한
```

알 수 없는 키(예: 자격증명)가 있으면 설정이 거부됩니다. 이 모듈은 승인 키를
발급하지 않으며 세션의 기존 gatewayd/cache 경로를 그대로 씁니다.

## 켜기·끄기

- 이 모듈은 `fillwire serve` 안에서만 돕니다. systemd 예시는 기존
  `deploy/systemd/fillwire-serve.service.example`과 설정 예시는
  `deploy/systemd/serve.toml.example`의 `[kis_book_tape]` 절을
  보세요(별도 유닛을 두면 세션이 두 개 열려 예산 공유가 깨집니다).
- 켜기: 위 표를 채우고 `enabled = true`로 두고 serve를 재시작합니다. 대상
  목록이 비었거나 거부되면 이 모듈만 시작에 실패하고 다른 레인은 그대로
  뜹니다.
- 끄기: `enabled = false`(또는 표 삭제) 후 재시작. 등록 해제는 종료 시
  수행되며 다른 구독을 방해하지 않습니다.

## 상태

1분마다 `written`/`dropped`/`refused`/`reconnects`와 종목 수를 로그에 남기고,
등록된 스트림이 5분 이상 조용하면 `stale` 경고를 냅니다.

## 웹소켓 분봉 (hk 7492, 기본 off)

`minute_bars` 키를 켜면 기록기가 받는 `H0STCNT0` 체결로 KRX 분봉을 만들어 `research.kr_candles_1m` 에
씁니다(`dry`/`shadow`/`write`). 누적 거래량 사슬로 완성이 증명된 봉만 쓰며, 설정과 규칙은
[kr-minute-writer.md](kr-minute-writer.md) 를 보세요.

## 동시호가 예상체결 (hk 7544, 기본 off)

`auction` 키를 켜면 기록기의 KR 대상과 그 우선주의 예상체결(`H0STANC0` KRX, `H0NXANC0` NXT)을 KRX 개장·마감
동시호가 창 동안만 같은 세션·공유 구독 예산으로 구독해 `research.kr_auction_observations` 에 씁니다
(`dry`/`shadow`/`write`). 창이 끝나면 구독을 모두 해제하고 예산을 돌려줍니다. 설정과 규칙은
[kr-auction-writer.md](kr-auction-writer.md) 를 보세요.
