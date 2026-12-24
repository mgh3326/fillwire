# kis_book_tape — KIS 호가·체결 기록기 (opt-in)

`[kis_book_tape]`는 KIS 웹소켓의 국내 호가(`H0STASP0`)·체결(`H0STCNT0`)과
NXT 호가(`H0NXASP0`), 해외(미국) 호가(`HDFSASP0`)·체결(`HDFSCNT0`) 프레임을 UTC 일별 JSONL
증거 파일로 기록하는 serve 모듈입니다. 기본값은 꺼짐이며 주문 경로가
없습니다.

## 출력

- `<directory>/kis-book/<UTC 날짜>/<kr|us>.jsonl`
- `<directory>/kis-trade/<UTC 날짜>/<kr|us>.jsonl`
- UTC 날짜가 바뀌면 이전 파일을 fsync하고 gzip으로 닫습니다(Upbit 기록기와
  동일).
- 각 줄은 수신 시각(로컬 시계), 제공자 시각 필드 원문(`hour`,
  `xymd`/`xhms`/`kymd`/`khms`/`tymd`), `session`(`live`/`mock`),
  `venue`, 심볼(US는 DB 기준 점 표기, 예: `BRK.B`), `tr`, `raw` 프레임을
  담습니다.
- 재연결 시 각 열린 스트림 파일에 `resync` 줄을 남깁니다. 공백은
  back-fill하지 않습니다.
- `redis_mirror = true`면 각 줄을 `kistape:kis-book:kr` 같은 스트림에도
  `XADD`합니다(`max_len` 상한 적용). 국내 호가는 `book:kis:<symbol>`에도
  발행합니다([아래](#bookkissymbol-호가-발행)).

## `book:kis:<symbol>` 호가 발행

`redis_mirror = true`면 파싱한 국내 호가 레코드(`H0STASP0`, `H0NXASP0`)를
`stratrun`의 KIS 호가 리더가 읽는 `book:kis:<symbol>` 스트림에
`XADD MAXLEN ~ max_len`으로도 발행합니다. 상한은 종목별 스트림마다
적용됩니다. 구독을 추가하지 않으며 공유 구독 예산은 그대로입니다.

필드는 `[books]` 생산자의 형식([book-feed.md](book-feed.md): `symbol`,
`ts_exchange`, `ts_received`, `source=ws`, 매수·매도 5단계 가격·잔량)에 두 필드를
더한 것입니다.

| 필드 | 값 |
|---|---|
| `venue` | `KRX`(`H0STASP0`) 또는 `NXT`(`H0NXASP0`) |
| `session` | 테이프 줄과 같은 KIS 접속 종류 `live`/`mock` |

- 이 형식이 담을 수 없는 호가(한쪽이라도 가격 있는 단계가 5개 미만이거나 교차한
  호가. 장전의 빈 호가, 상·하한가의 한쪽 빈 호가 포함)는 발행하지 않습니다.
  프레임은 JSONL과 `kistape:` 미러에 그대로 남습니다.
- 체결(`H0STCNT0`)과 미국 호가는 `book:kis:`에 발행하지 않습니다.
- KRX와 NXT 호가는 같은 스트림에 섞입니다. 읽는 쪽은 `venue`를 확인해야 합니다.
  `stratrun`은 NXT 호가를 `NXT` venue로 읽어 KRX 판단에 쓰지 않고,
  `execmock -live-book`은 최신 항목이 NXT면 호가가 없는 것으로 봅니다. 둘 다 이
  변경이 포함된 빌드여야 합니다.
- 미러와 같은 작업자·큐를 씁니다. 큐가 넘치면 발행도 빠지고
  (`mirror_dropped`), Redis 오류는 경고만 남기며 JSONL 기록에 영향이 없습니다.
- 같은 종목에 `[books]`도 켜면 두 생산자가 같은 스트림에 쓰고 `[books]`의
  `MAXLEN ~ 10000`도 그 스트림에 적용됩니다.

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

NXT 호가는 평일 08:00–08:50 및 15:40–20:00 KST에 구독합니다(종료 시각 제외).
빈 슬롯이 있으면 우선순위 -1로 NXT 호가를 추가하고 KRX 체결 구독도 유지합니다.
빈 슬롯이 없으면 NXT 대상 종목의 KRX 체결(`H0STCNT0`) 구독을 해제한 뒤
그 자리에 같은 종목의 NXT 호가(`H0NXASP0`)를 구독합니다. 빌린 슬롯은
KRX 체결의 우선순위 0을 유지해 시가 예상체결 구독에 밀리지 않습니다. 빌릴 체결 슬롯이
없으면 `budget_cut`으로 거절됩니다. 대여 중에는 해당 종목의 KRX 체결이
`kis-trade`와 Redis 미러에 기록되지 않습니다. KRX 호가와 다른 레인의 구독은
유지합니다. 창이 닫히면 NXT 호가를 먼저 해제하고, 빌린 KRX 체결을 대상 순서대로
예산 안에서 복구합니다. `minute_bars`가 켜져 있으면 체결 슬롯은 장전 창에서만
빌립니다. 장후에는 빈 슬롯으로만 NXT 호가를 구독합니다. NXT 호가는
`kis-book/<UTC 날짜>/kr.jsonl`에 `venue: "NXT"`로 기록합니다.
`nxt_calendar`에 `market-tap` 달력 파일 경로를 지정하면 휴장일에는 NXT를
구독하지 않고, 해당 날짜의 KRX 정규장 시각을 기준으로 특별일 창을 적용합니다.
연초 첫 거래일과 수능일에는 NXT 장전 창이 없으며, 수능일 장후 창은 정규장
마감 10분 뒤부터 시작합니다. 키를 생략하거나 파일을 읽지 못하면 요일 기준
창을 사용합니다. 파일 오류는 한 번 기록하고 기록기는 계속 실행합니다.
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
  - `refresh_interval`(선택, 기본 `"5m"`, 최소 `"1m"`): 세션이 실행되는 동안
    양쪽 시장의 목록을 다시 조회하는 간격입니다. 조회와 검증에 성공하면 빠진
    호가·체결 구독을 먼저 해제한 뒤 공유 예산 안에서 새 구독을 추가합니다.
    실패하거나 전체 목록이 비어 있으면 마지막으로 확인한 목록과 구독을 유지합니다.
    갱신 로그의 추가·해제 수는 심볼 수가 아닌 구독 수입니다.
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
    간주해 시작을 거부하고, 전송/5xx 오류는 재시도합니다. 세션 중에는
    갱신 실패를 기록하고 다음 주기에 다시 조회합니다.

## 설정

```toml
[kis_book_tape]
enabled = true
registration_limit = 40           # [unverified], 필수, 1..40
targets_file = "/etc/fillwire/kis-book-tape-targets.json"
# targets_url = "https://auto-trader.example/trading/api/research-minutes/targets"
# refresh_interval = "5m"        # targets_url 전용, 최소 "1m"
# token_env = "RESEARCH_MINUTES_INGEST_TOKEN"   # targets_url 사용 시 필수
# token_header = "X-Research-Minutes-Ingest-Token"  # 기본값과 다를 때만
# us_venues_file = "/etc/fillwire/us-symbol-venues.json"  # US 종목 venue 맵
directory = "/var/lib/fillwire/recordings"
redis_mirror = false              # 선택. [redis].url 필요. book:kis:<symbol> 발행 포함
max_len = 100000                  # mirror·book:kis 스트림 각각의 상한
buffer = 1024                     # 기록 큐 상한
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

`minute_bars` 키를 켜면 기록기가 받는 `H0STCNT0` 체결로 KRX 분봉을 만들어 `public.kr_candles_1m` 에
씁니다(`dry`/`shadow`/`write`). 누적 거래량 사슬로 완성이 증명된 봉만 쓰며, 설정과 규칙은
[kr-minute-writer.md](kr-minute-writer.md) 를 보세요.

## 동시호가 예상체결 (hk 7544, 기본 off)

`auction` 키를 켜면 기록기의 KR 대상과 그 우선주의 예상체결(`H0STANC0` KRX, `H0NXANC0` NXT)을 KRX 개장·마감
동시호가 창 동안만 같은 세션·공유 구독 예산으로 구독해 `public.kr_auction_observations` 에 씁니다
(`dry`/`shadow`/`write`). 창이 끝나면 구독을 모두 해제하고 예산을 돌려줍니다. 설정과 규칙은
[kr-auction-writer.md](kr-auction-writer.md) 를 보세요.
