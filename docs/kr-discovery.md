# KR 급등락 종목 발굴 (`market-tap -kr-discovery`, hk 7713)

장중에 ±3% 를 넘게 움직인 종목을 1분마다 찾아 **KR 분봉 기록기 대상**과 **KIS 호가·체결 기록기
구독**에 넣습니다. 고정 대상(auto_trader `research-minutes/targets`, 기록기 `targets_file`)은 그대로 두고,
발굴 종목은 그 뒤에, 공유 구독 예산의 가장 낮은 우선순위로만 들어갑니다. 기본 꺼짐이며 주문·DB 스키마
변경이 없습니다.

## 왜

2026-12-01 기록(pi, 읽기 전용): Toss 가 +5% 알림을 낸 두산에너빌리티(NXT 프리 08:09), 대한조선, 삼성SDI,
두산로보틱스, KB금융 중 AT 경로는

- 08:01–08:56 session-minutes 대상이 매 실행 같은 43종목이었고,
- NXT 프리 movers 면이 돌지 않았고, KR 장중 movers 는 09:02 부터 KRX up/down/priceTop 만 읽었고,
- 순위 페이지 밖의 +5% 종목(대한조선, 두산로보틱스)은 하루 종일 대상이 되지 못했고,
- 두산에너빌리티의 08:12 NXT 봉은 09:10:37 에 도착했습니다.
- 호가 기록기는 고정 11종목만 구독합니다.

## 원천: KIS 등락률 순위 `FHPST01700000`

| 항목 | 값 |
|---|---|
| TR·경로 | `FHPST01700000`, `GET /uapi/domestic-stock/v1/ranking/fluctuation` (국내주식 등락률 순위 [v1_국내주식-088]) |
| 근거 | KIS 공식 샘플 `koreainvestment/open-trading-api@f098dc7` [`fluctuation.py`](https://github.com/koreainvestment/open-trading-api/blob/f098dc73cd418042d74f3c09c8dc6b80ee50f6a0/examples_llm/domestic_stock/fluctuation/fluctuation.py), 열 이름은 [`chk_fluctuation.py`](https://github.com/koreainvestment/open-trading-api/blob/f098dc73cd418042d74f3c09c8dc6b80ee50f6a0/examples_llm/domestic_stock/fluctuation/chk_fluctuation.py) `COLUMN_MAPPING` |
| 질의 값 | auto_trader 운영 코드 `KISClient.fluctuation_rank`(`app/services/brokers/kis/domestic_market_data.py`)와 같음: 화면 `20170`, 종목 `0000`, 정렬 `0` 상승·`3` 하락, 나머지 `0`/빈 값. 가격대만 `FID_INPUT_PRICE_1/2` 로 나눔 |
| 시장 | KRX `J`, NXT `NX` |

**왜 KIS 이고 Naver 가 아닌가.** 이 저장소가 시세를 읽는 출처는 결정
`decision/2026-11-30/at-market-data-to-fillwire` §1 의 목록(KIS, Toss, NH, KB, Upbit, Binance)이고
([source-pool.md](source-pool.md) 의 출처 표도 같음), KIS REST 는 [market-tap.md](market-tap.md) 의
토큰(읽기 전용)·`internal/ratebudget`·호스트 검증 경로가 이미 있습니다. Naver(`stock.naver.com` 의 비공개
JSON)는 fillwire 에 클라이언트도 허용도 없고, auto_trader 도 NXT 순위에서 Naver 가 400/404 를 낼 때 KIS `NX`
로 넘어갑니다(auto_trader hk 7092). 그래서 이 루프는 KIS 만 읽습니다. 다른 KIS 경로와 마찬가지로 `RankClient`
는 경로 하나·TR 하나·GET 만 보내고, 리다이렉트를 따르지 않고, 토큰을 발급하지 않습니다.

**확인하지 못한 것 (`[unverified]`):**

- 공식 샘플의 docstring 은 `J:KRX, NX:NXT` 라고 쓰지만 같은 파일의 인자 검사는 `J/W/Q` 만 받습니다.
  `NX` 응답은 첫 실가동에서 확인해야 합니다. 패스 줄의 면별 `status` 가 그 증거입니다(아래).
- 한 응답이 한 페이지(auto_trader 사용에서 30행)라서 기본으로 가격대 4개(`0–5000`, `5000–20000`,
  `20000–100000`, `100000–`)로 나눠 읽습니다. KIS 가 가격 범위를 포함 경계로 적용하는지는 확인하지 않았고,
  두 가격대에 겹친 종목은 한 번만 셉니다. 가격대를 무시하는 응답이면 면마다 같은 종목이 나오므로 기록으로
  알 수 있습니다.
- NX 행의 `전일 대비` 는 NXT 기준가에 대한 값입니다. Nextrade 는 KRX 전일 종가를 기준가로 쓰므로 두 시장
  모두 KRX 전일 종가 대비가 됩니다(실응답 미확인).
- 픽스처는 공식 샘플의 25개 열 모양에 값만 합성한 것입니다
  (`internal/krdiscovery/testdata/PROVENANCE.md`). 첫 실가동 응답으로 교체합니다.

## 언제 읽는가 (KST, 거래일만)

| 시간 | 시장 | 기록의 `window` |
|---|---|---|
| 08:00–08:50 | NXT | `nxt_pre` |
| 09:00–15:20 | KRX, NXT | `regular` |
| 15:20–15:30 | KRX | `regular` |
| 15:40–20:00 | NXT | `after` |
| 16:00–20:00 | KRX(시간외) | `after` |

KRX 시간외 창은 KR 기록기의 `KRX_AFTER` 라벨(`internal/marketminute` krSegment, 16:00–20:00)과 같습니다.
주말과 `-calendar` 의 `kr_closed` 날은 읽지 않습니다. 매 분 :02 초에 한 패스를 돌고, 패스마다 시장 수 ×
상승·하락 × 가격대 수만큼 GET 합니다(정규장 기본 16건/분). 기본 `-research-share 0.25` 에서 이
프로세스의 몫은 초당 5건이므로 한 패스가 약 3초를 쓰고, 그동안 분봉 폴의 읽기는 같은 몫을 기다립니다
(로그의 `refusals.rate_limited`). 요청은 market-tap 의 provider 전역 버킷을 함께
쓰고, 순위 endpoint 는 자기 버킷·회로를 따로 가지며 `Isolated` 라서 분봉 읽기의 provider 회로를 열지
않습니다. 한 패스는 40초 안에 끝납니다. 토큰 조회와 HTTP 를 포함한 모든 읽기가 이 기한을 공유하고, 기한을 넘긴 면은
`budget` 오류로 남습니다. 다음 패스는 이번 패스가 시작한 분의 다음 분 :02 초에 돌므로 느린 패스가 주기를
밀지 않습니다. 응답 헤더 `tr_cont` 가 `M`(또는 `F`)이면 공식 샘플처럼 요청 `tr_cont: N` 으로 다음 페이지를 읽고
(면당 최대 10페이지, 페이지마다 예산 차감), 다음 페이지를 읽지 못한 면은 오류로 남되 이미 읽은 행은 씁니다.
모든 면의 첫 페이지를 먼저 읽고 다음 페이지는 면마다 한 장씩 돌아가며 읽으므로, 앞쪽의 느리거나 긴 면이 뒤쪽 면의
기한을 다 쓰지 못합니다. KIS 가 질의를
거절한 응답(rt_cd≠0, 한도 초과·토큰 만료 제외)은 회로 실패로 세지 않습니다. 매 분 거절되는 시장 하나가
다른 시장의 읽기를 늦추지 않게 하기 위해서입니다.

## 승격 규칙

- 행마다 `전일 종가 = 현재가 − 전일 대비`(부호 `prdy_vrss_sign` 적용), `시가 = 현재가 − 시가 대비`
  (`oprc_vrss_prpr_sign`)를 계산하고, `전일 종가 대비`와 `세션 시가 대비` 변화율을 구합니다. 시가 대비가
  없는 행은 전일 대비만 봅니다.
- 둘 중 하나라도 절댓값이 `-kr-discovery-threshold`(기본 3%) 이상이면 **승격**합니다. 사유는
  `crossed_prev_close`, `crossed_open`, `crossed_prev_close_and_open`.
- 승격 종목이 다시 넘으면 마지막 교차 시각만 갱신합니다. `-kr-discovery-quiet`(기본 30분) 동안 넘지 않으면
  **강등**(`quiet`)합니다. 읽기 실패는 조용하다는 증거가 아니므로, 그 종목이 오늘 순위에 나온 시장 중 지금 열려
  있는 시장의 읽기가 이번 패스에서 실패했으면 강등을 미룹니다. 다른 시장의 실패는 미루지 않습니다(NXT 순위가
  거절되어도 KRX 에서만 나온 종목은 제때 내려감). 미뤄진 종목도 `quiet` 의 두 배가 지나면 `quiet_uncovered` 로
  강등합니다. KST 날짜가 바뀌면 모두 강등(`session_day`)합니다. 창 밖 시간의 패스는 읽을 것이 없으므로 완료된
  패스로 보고, 20:00 이후 30분이면 모두 내려갑니다.
- 동시에 `-kr-discovery-max`(기본 30) 종목까지만 승격합니다. 넘친 종목은 `capped`(`max_promoted`)로 한 번
  기록하고, 자리가 나면 다음 교차 때 승격합니다.
- NXT 순위에 한 번이라도 나온 종목은 `nxt_eligible` 로 표시합니다.

## 기록

`-kr-discovery-out` JSONL 에 줄마다 하나씩 추가합니다.

```json
{"kind":"promote","at":"2026-11-30T23:09:02Z","symbol":"034020","name":"두산에너빌리티","reason":"crossed_prev_close","window":"nxt_pre","venue":"NXT","surface":"NXT:up:20000-100000","rank":1,"price":77100,"prev_close":73300,"change_vs_prev_close":5.18,"open":75600,"change_vs_open":1.98,"kis_prdy_ctrt":"5.18","threshold":3}
{"kind":"demote","at":"2026-12-01T00:40:02Z","symbol":"034020","reason":"quiet","promoted_at":"2026-11-30T23:09:02Z","last_cross":"2026-12-01T00:09:02Z","quiet_minutes":31}
{"kind":"pass","at":"2026-12-01T00:00:02Z","window":"regular","surfaces":[{"surface":"KRX:up:0-5000","status":"ok","rows":30,"saturated":true}],"movers":212,"events":4,"promoted":7,"complete":true}
```

- 기록 쓰기에 실패한 줄은 다음 패스에서 원래 시각·사유 그대로 다시 씁니다. **승격은 그 승격 자신의 기록이 쓰인
  뒤에야** 기록기 대상과 상태 파일에 나타납니다(`pending_records`). 같은 종목의 이전 승격 기록이 쓰여도 새 승격은
  공개되지 않고, 대기열 상한(10000)에서 버려진 승격도 공개되지 않습니다.
- 쓰기가 줄의 앞부분만 쓰고 실패하면(ENOSPC 등) 기록 파일을 마지막 완전한 줄 끝으로 잘라 되돌리므로, 다시 쓴 줄과
  이후 줄은 모두 온전한 JSON 입니다. 기록 파일은 market-tap 하나만 씁니다.
- `pass` 는 매 분 한 줄입니다. 면별 `status` 는 `ok`/`empty`/`error`(`error` 에 분류어: `rate_limited`,
  `token_unavailable`, `fetch_error`, `budget` …)입니다.
- `saturated: true` 는 그 페이지의 마지막 행도 기준을 넘었다는 뜻입니다. 페이지 밖에 기준을 넘은 종목이 더
  있을 수 있으므로 `-kr-discovery-bands` 를 잘게 나누는 근거입니다.
- 같은 내용이 `market-tap kr discovery` 로그 줄에도 남습니다.

## 소비자 1: KR 분봉 기록기 (같은 프로세스)

`-kr-discovery` 는 `-kr-writer` 와 함께만 켜집니다. 폴마다 대상 목록(AT 응답 또는 `-targets` 파일)을 만든 뒤
목록에 없는 승격 종목을 **뒤에** 강한 순서로 붙입니다. KRX 를 읽고, NXT 순위에 나온 종목이나 symbol
universe(DSN 이 있을 때)가 `nxt_eligible` 이라고 하는 종목은 NTX 도 읽습니다. AT 대상의 순서와 몫은 바뀌지
않습니다. `market-tap kr writer` 로그의 `targets.discovered`(종목 수)와 `discovered_targets`(읽기 수)로
확인합니다.

폴 간격은 `-interval` 입니다. 발굴 효과를 보려면 `-interval 1m` 로 돌립니다(기본 5분이면 승격 후 최대 5분
늦게 읽힘). 새로 승격된 종목은 최신 꼬리 페이지(약 30분)만 읽고, 그 이전 분은 채우지 않습니다(기존
`backfill_skipped` 와 같은 한계).

## 소비자 2: KIS 호가·체결 기록기 (`fillwire serve`)

market-tap 이 `-kr-discovery-state` 파일을 매 패스 원자적으로(임시 파일 → rename) 다시 씁니다.

```json
{"generated_at":"2026-11-30T23:09:03Z","day":"2026-12-01","window":"nxt_pre","threshold":3,"promoted":[{"symbol":"034020","name":"두산에너빌리티","nxt_eligible":true,"promoted_at":"…","last_cross":"…","strength":5.18}]}
```

`[kis_book_tape]` 에 `discovery_file` 을 주면 기록기가 1분마다 이 파일을 읽습니다.

```toml
[kis_book_tape]
# … 기존 키 …
discovery_file = "/discovery/state.json"
```

- 고정 대상이 모두 등록된 뒤에만 시작합니다. 고정 대상에 이미 있는 종목은 건너뜁니다.
- 종목마다 NXT 창(08:00–08:50, 15:40–20:00)이고 `nxt_eligible` 이면 `H0NXASP0` 를 먼저, 그다음
  `H0STASP0`·`H0STCNT0` 를 강한 종목부터 등록합니다.
- 우선순위는 **−2** 입니다. 고정 등록(0)과 고정 대상의 NXT 호가(−1)보다 낮습니다. 공유 예산의 `Admit` 은
  자기보다 엄격히 낮은 항목만 밀어내므로 발굴 등록은 어떤 등록도 밀어내지 못하고, 다른 모든 등록은 발굴
  등록을 밀어낼 수 있습니다. 예산이 모자란 등록은 `refused` 로 세고 다음 분에 다시 시도합니다.
- `[kis_quotes]` 승격 레인은 남은 슬롯이 있을 때만 등록하고 다른 레인을 밀어내지 않으므로, 발굴 등록은 그 레인이
  설정했지만 아직 잡지 못한 슬롯(`[books]` 종목의 호가는 제외)을 항상 비워 둡니다. 이 검사는 발굴 등록 하나마다
  공유 예산의 잠금 안에서 함께 합니다(`AdmitLeaving`). 그 자리가 늘면(예: 시세 레인이 다시 붙을 때) 다음 분에 약한
  발굴 종목부터 내려 자리를 돌려줍니다.
- 강등된 종목(파일에서 빠진 종목)과 창이 닫힌 NXT 호가는 다음 분에 해제하고 슬롯을 돌려줍니다. 세션은 해제가
  실패해도 기록기의 참조를 지우므로, 실패하면 슬롯을 계속 잡은 채 매 분(그리고 종료 시) `UnsubscribeUnheld` 로
  정리합니다. 이 정리는 다른 레인이 같은 쌍을 잡고 있으면 회선에 나가지 않습니다. 그 사이 다시 승격되면 새로
  구독해 실제 참조를 얻습니다.
- 파일이 없거나, 읽을 수 없거나, `generated_at` 이 5분보다 오래되면(발굴 루프가 멈춤) 발굴 등록을 모두
  내립니다. 이 오류는 바뀔 때만 한 번 로그에 남습니다.
- 발굴 종목의 기록 줄에는 `"origin":"discovery"` 가 붙습니다. 상태 로그에 `discovered`(원하는 종목 수)가
  있습니다.
- 웹소켓 분봉(`minute_bars`)과 예상체결(`auction`)은 고정 대상만 다룹니다. 발굴 종목의 분봉은 REST 기록기가
  씁니다.

## pi 에서 돌리는 법

1. **market-tap (quote-collector 컨테이너, `/data` = `/var/lib/quote-collector`)** — KR 기록기를 shadow 로
   돌리는 실행에 플래그를 더합니다.

   ```sh
   market-tap -enabled -interval 1m -kr-writer shadow -kr-writer-out /data/kr-shadow.jsonl \
     -kr-targets-url https://…/trading/api/research-minutes/targets -kr-targets-token-env RESEARCH_MINUTES_INGEST_TOKEN \
     -calendar /etc/fillwire/calendar.json \
     -token-source gatewayd-fetch -gatewayd-url http://127.0.0.1:8791 -gatewayd-token-env GATEWAYD_FETCH_TOKEN -gatewayd-provider kis-live \
     -kr-discovery -kr-discovery-out /data/discovery/records.jsonl -kr-discovery-state /data/discovery/state.json
   ```

   `/var/lib/quote-collector/discovery` 디렉터리를 먼저 만듭니다. 상태 파일을 쓸 수 없거나, 기록·상태 경로가
   다른 입력·출력(`-out`, `-kr-writer-out`, `-db-shadow-out`, `-targets`, `-calendar`, `-us-venues`, 상대 경로·심볼릭
   링크·대상이 아직 없는 심볼릭 링크·하드 링크 포함)과 같은 파일이거나 `-kr-discovery-threshold` 가 숫자가 아니면(NaN)
   기동 거부(exit 78)입니다.
   한 번만 확인하려면 `-once -kr-writer dry` 로 돌리면 패스 한 번 뒤 폴 한 번을 하고 끝납니다.
2. **fillwire serve** — 유닛에 `--volume /var/lib/quote-collector/discovery:/discovery:ro` 를 더하고
   `[kis_book_tape] discovery_file = "/discovery/state.json"` 을 넣어 재시작합니다. `registration_limit` 에서
   고정 몫을 뺀 나머지가 발굴 종목에 쓰입니다(종목당 2–3 슬롯).
3. **첫날 확인** — `records.jsonl` 의 08:00 대 `pass` 줄에서 `NXT:*` 면이 `ok` 인지(NX 응답 확인),
   `saturated` 면이 있는지, 08:09 무렵 `promote` 줄이 나오는지, `market-tap kr writer` 로그의
   `discovered` 가 0보다 큰지, 기록기 `kis-book/<날짜>/kr.jsonl` 에 `"origin":"discovery"` 줄이 있는지 봅니다.
4. **끄기** — market-tap 에서 `-kr-discovery*` 플래그를 빼면 상태 파일이 5분 뒤 오래된 것으로 취급되어 기록기
   발굴 구독도 내려갑니다. `discovery_file` 을 지우고 serve 를 재시작해도 됩니다.

## 검증

```sh
go test ./internal/krdiscovery ./internal/markettapcmd ./internal/kistape ./cmd/fillwire ./cmd/market-tap
```

`internal/krdiscovery` 의 `TestRunnerReplaysTheMorning` 은 픽스처를 실제 `RankClient`·ratebudget·승격
규칙·기록·상태 파일로 돌려 08:09 NXT 프리 승격, 09:00 KRX 승격, 실패 패스의 강등 보류, 30분 뒤 강등을
확인합니다. `internal/kistape` 의 `TestDiscoveredMoversUseTheLeftoverBudget` 은 발굴 등록이 남은 예산만
쓰고 아무것도 밀어내지 못하며 다른 등록에 밀려나고, 목록을 따라 해제·등록되고, 목록이 끊기면 모두 내려가는
것을 확인합니다. `cmd/fillwire` 의 `TestKisTapeDiscoveryFileReadsMarketTapState` 는 두 프로세스 사이의
상태 파일 계약을 확인합니다.
