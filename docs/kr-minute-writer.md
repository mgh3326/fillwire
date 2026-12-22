# KIS KR 분봉 DB 기록기 (hk 7492)

결정 hk:doc `decision/2026-11-30/at-market-data-to-fillwire` §1·§3·§4·§9·§10 에 따라 KIS 국내 분봉을
fillwire 가 운영 분봉 저장소 `public.kr_candles_1m` 에 직접 씁니다(hk 8719, 저장소 전환은 auto_trader hk 8715).
저장 규칙(마감 봉, 최초 수신,
세션 라벨, 출처)은 기존 auto_trader Python 수집기(`app/services/research_candles/session_minutes_collector.py`,
auto_trader@e6f8cd27b)와 hk 7488 계약을 따르지만, 수집 결과가 Python 과 같을 필요는 없습니다(§9: 웹소켓으로
더 빠른 확정, 누락 복구). 품질을 확인한 뒤 Python 수집기를 정리합니다(§10). 모든 기록 경로는 **기본 꺼짐**입니다.

두 원천이 있습니다.

| 원천 | 실행 | 대상 | 비고 |
|---|---|---|---|
| REST 분봉(`FHKST03010200`) | `market-tap -kr-writer …` | KRX(`J`), NTX(`NX`, `nxt_eligible` 종목만) | 경매 정정 규칙 적용 |
| 웹소켓 체결(`H0STCNT0`) | `fillwire serve` 의 `[kis_book_tape] minute_bars` | 기록기 대상 중 KR·KRX | 증명된 봉만, 경매 분 제외 |

## 저장 규칙 (Python 과 동일)

- `INSERT … ON CONFLICT (time, symbol, venue) DO UPDATE` (hk 8715 브리지와 같은 절). 저장 행에 진짜 수신
  근거가 없을 때만(`batch_id` 가 NULL·backfill·promote) 이번 수신을 근거 컬럼(`session_date_kst`,
  `session_segment`, `source`, `retrieved_at`, `batch_id`, `receipt_ohlcv`)에 한 번 붙이고, 차트 값은 AT guard
  트리거가 정합니다. 최초 수신이 있는 행은 다시 읽어도 바뀌지 않습니다. 근거를 붙인 행은 `inserted` 로
  셉니다. 종목×venue 읽기 하나가 트랜잭션 하나입니다.
- 마감 봉만 씁니다. REST 는 `봉 시작 + 1분 + 10초 <= 요청 직전 시각` 인 봉만(`internal/marketminute`).
- `value` 는 누적 거래대금(`acml_tr_pbmn`)에서 증명될 때만 기록하고, 아니면 `NULL` 입니다.
- `session_segment` 는 `session_segment_of` 와 같은 규칙(`internal/marketminute` 골든 테스트로 고정)이고,
  모르면 `UNKNOWN` 입니다.
  KIS `NX` 로 조회한 NTX 봉은 KST 15:40–19:59 에 `NXT_POST` 로 기록합니다(hk 7625).
  15:20–15:39 NTX 봉은 `UNKNOWN` 이고, KRX(`J`) 시간외 표지는 16:00 부터입니다.
- `source` 는 `KIS`. `batch_id` 는 REST `fillwire-minutes-kr-<UTC>-<8hex>`, 웹소켓
  `fillwire-ws-kr-<UTC>-<8hex>` 입니다. Python 의 `session-minutes-kr-` 와 겹치지 않고, 경매 정정 규칙이
  건너뛰는 `backfill`·`promote-` 를 포함하지 않습니다.
- **거래소·세션을 섞지 않습니다.** 쓰기 전에 읽기 하나의 모든 봉이 같은 종목·venue 인지, venue 가
  KRX/NTX 인지, 라벨이 그 venue 의 라벨(KRX: `KRX_REGULAR`/`KRX_AFTER`/`UNKNOWN`, NTX:
  `NXT_PRE`/`NXT_OVERLAP`/`NXT_POST`/`UNKNOWN`)인지, 세션 날짜가 봉의 KST 날짜인지 검사합니다. 종목·
  venue 가 섞이면 그 읽기 전체를 거절하고, 라벨 등 봉 하나의 결함은 그 봉만 거부합니다
  ([market-tap.md](market-tap.md#분봉-db-writer-거부된-봉과-권한-hk-9721)).
- **REST 빈 봉 보류(hk 9790).** KRX·NTX의 거래량이 0인 봉은 봉 종료 후 600초가 지난 시점에
  요청한 페이지에서만 기록합니다. 거래량이 양수로 채워지면 다음 조회에서 바로 기록하고 그 페이지의 실제 수신 시각을
  `retrieved_at`으로 사용합니다. 보류한 봉의 누적 거래대금은 다음 봉의 `value` 계산에 그대로 사용합니다.
  정규 폴은 15:30, 20:00 KST 이후에도 계속됩니다. 보류한 봉이 최신 페이지에서 빠지면 해당 분을
  끝으로 하는 백필 페이지를 다시 읽습니다(아래 회수 규칙). 폴 보고에서 `held_empty`는 보류한 관측 수,
  `held_empty_pending`은 아직 남은 분 수, `held_empty_expired`는 KST 날짜가 바뀌어 미해결로 만료된 분 수입니다.
- **보류 분 회수 규칙(hk 9792).**
  1. **대상에서 빠진 종목.** 보류 분이 남은 종목×venue 는 대상 목록에서 빠져도 같은 KST 날짜 안에는 보류했던
     venue·엔드포인트로 회수합니다. 회수 페이지만 읽고 최신 페이지와 일반 누락 백필은 읽지 않으며, 보류 분이
     없어지면 메모리에서 지웁니다.
  2. **페이지의 가장 오래된 행.** 보류 분이 회수 페이지에서 그날의 가장 오래된 행이면 앞 분이 없어 `value` 를
     증명할 수 없습니다. 세션 첫 분(KRX 09:00, NTX 08:00)이 아니면 그 페이지에서는 쓰지 않고 계속 보류하며,
     뒤의 회수에서 그 분을 끝으로 하는 페이지를 읽습니다. 그 페이지에도 앞 행이 없으면 KST 자정에 만료됩니다.
     회수 경로는 이 행을 증명되지 않은 `value` 로 쓰지 않습니다.
  3. **읽기 상한과 대기.** 종목×venue 마다 폴당 회수 페이지는 하나까지입니다. 커서는 성숙한 보류 분 중 직전
     커서보다 오래된 가장 새 분이고, 없으면 가장 새 분입니다. 보류 분을 하나도 지우지 못한 페이지(읽기 실패
     포함)나 쓰기 실패 뒤에는 그 종목×venue 의 다음 회수를 1, 2, 4, 8분(상한 8분) 미루고, 그 종목×venue 의
     보류 분이 지워지면 대기를 초기화합니다. 쓰기 실패는 그 폴의 남은 회수 읽기도 멈춥니다. 회수에서 기록기가
     거부한 분은 지우지 않고 계속 보류합니다.
- **경매 정정(hk 6757).** REST KRX 읽기가 KST 09:05–09:30 에 관측되면 08:59–09:00 봉, 15:35–16:00 이면
  15:19–15:30 봉 중 이미 저장된(충돌한) 거래량 > 0 인 봉을 `public.kr_auction_minute_revisions` 에 한 번
  넣습니다. 저장 행의 `retrieved_at` 이 관측 시각보다 앞서고 `batch_id` 가 backfill·promote 가 아닐 때만이며,
  거래일(달력)에만 적용합니다. 웹소켓 봉은 이 분들을 만들지 않으므로 정정하지 않습니다.
- **종가 동시호가 읽기(hk 9770).** KIS 는 15:30 종가 체결을 그 뒤에 늦게 채웁니다. 15:30 이후 정규 REST 읽기는
  그 봉을 돌려주지 않으므로(한 페이지는 요청 시각 앞 30분), `market-tap` 이 KRX 종목마다 한 번 **15:30:00 KST 에서
  끝나는 페이지**를 따로 요청합니다. 실행: 거래일 KST 16:05 이후 첫 폴. 이후 폴은 15:30 봉이 아직 거래량 0 인 종목에만
  다시 하고, 16:30 KST 에 모두 멈춥니다. NTX 와 휴장일은 읽지 않습니다. KIS 클라이언트, 레이트 버짓, 백프레셔를 그대로
  씁니다. 정규 읽기가 먼저 돌고, 실패한 읽기나 쓰기는 다음 폴에 다시 합니다.
  - 이 페이지에서는 15:30 봉만 기록기로 갑니다. 관측 시각 16:05 ≤ t < 16:35 KST 의 정정 창은 15:30 봉 하나입니다.
    저장된 최초 수신은 바뀌지 않습니다. 저장 행이 없으면 실제 수신 시각으로 일반 수신으로 넣습니다.
  - 종목은 거래량이 양수인 15:30 봉이 기록에 성공하면 끝납니다. 기록기가 거부한 봉은 다음 폴에서 다시 읽으며, 16:30 에 마지막 읽기가 거부된 종목은 `refused_at_close` 로 셉니다.
  - **auto_trader 와 의도적으로 다릅니다.** auto_trader 의 정정 창은 16:00 에서 끝나고 이 읽기가 없습니다. 이 차이는
    `internal/krcandles/auction.go` 주석과 이 절에 적어 둡니다.
  - 보고 카운터(`market-tap` 폴 보고의 `closing`): `reads`(요청한 종가 읽기), `revised`(양수 15:30 봉을 기록기에
    넘겨 쓰기에 성공한 종목. 정정 행이 실제로 추가됐는지는 기록기 `result.revisions_inserted` 가 말합니다),
    `refused`(기록기가 거부한 15:30 봉 수), `still_empty`(16:30 까지 정정되지 않았고 마지막 봉이 거부되지 않은 종목),
    `refused_at_close`(16:30 에 마지막 15:30 봉이 기록기에서 거부된 종목), `failed`(읽기나 쓰기 실패).

## 모드

| 모드 | 동작 |
|---|---|
| `off` (기본) | 아무 것도 만들지 않음 |
| `dry` | 검사·집계만, 쓰기 없음 |
| `shadow` | write 모드가 넣을 행(표 열 순서 + `retrieved_at`, `batch_id`)을 JSONL 로 추가 기록 |
| `write` | Postgres 에 기록. DSN 은 환경변수 이름으로만 받습니다. 연결마다 `SET ROLE at_marketdata_writer`(hk 7488 의 NOLOGIN 그룹) 후 `current_user` 를 확인하고, 로그인이 그 그룹의 구성원이 아니면 기동을 거부(exit 78) |

모든 DB 호출에는 클라이언트 쪽 기한이 있습니다(읽기 하나의 트랜잭션 20초, 롤백 5초, 기동 접속 15초,
`nxt_eligible` 조회 10초). 응답을 멈춘 연결은 그 읽기만 실패시키고, 폴 패스나 웹소켓 쓰기 큐를 붙잡지 않습니다.
DSN·토큰 값은 로그에 남지 않습니다. 오류는 분류어(`refused`, `write_failed`)로만 보고합니다.

## REST: `market-tap -kr-writer`

```sh
market-tap -enabled -kr-writer write \
  -kr-targets-url https://auto-trader.example/trading/api/research-minutes/targets \
  -kr-targets-token-env RESEARCH_MINUTES_INGEST_TOKEN \
  -kr-writer-dsn-env AT_MARKETDATA_WRITER_DSN \
  -calendar /etc/fillwire/market-tap-calendar.json \
  -token-redis rediss://redis.example.invalid:6380/0
```

| 플래그 | 기본값 | 의미 |
|---|---|---|
| `-kr-writer` | `off` | `off`/`dry`/`shadow`/`write` |
| `-kr-writer-out` | — | shadow JSONL 경로(shadow 에서만, 필수) |
| `-kr-writer-dsn-env` | — | DSN 환경변수 이름. write 필수, 다른 모드에선 `nxt_eligible` 조회용 |
| `-kr-writer-role` | `at_marketdata_writer` | 모든 연결이 `SET ROLE` 로 쓰는 그룹 역할. hk 7488 계약대로 DSN 의 로그인은 이 NOLOGIN 그룹의 구성원이어야 하며, 아니면 기동 거부(exit 78) |
| `-kr-targets-url` | — | AT `GET …/research-minutes/targets`. 폴마다 `?market=kr` 로 다시 읽음. `-targets` 와 택일 |
| `-kr-targets-token-env` / `-kr-targets-token-header` | — / `X-Research-Minutes-Ingest-Token` | 대상 토큰 |

- 대상은 AT 응답의 `targeted_symbols` 순서대로 종목마다 KRX, 그리고 `nxt_eligible` 이면 NTX 를 읽습니다
  (Python `collect` 의 계획과 같음). `nxt_eligible` 은 응답에 키가 있으면 그것을, 없으면 DSN 으로
  `public.kr_symbol_universe` 를 조회합니다(hk 7488 역할에 SELECT 권한, ESC 답변 Q1 A). 둘 다 없으면 NTX 를
  읽지 않고 `nxt_source: unavailable` 로 보고합니다.
- 응답의 `backfill`(장중 신규 종목의 이전 페이지) 은 아직 읽지 않고 `backfill_skipped` 로 셉니다.
- `-kr-discovery`(기본 off)를 켜면 KIS 등락률 순위로 찾은 ±3% 종목을 대상 뒤에 붙입니다
  (`targets.discovered`). [kr-discovery.md](kr-discovery.md)
- KR 기록기를 켜면 대상 목록에 US 종목이 있거나 `-db-writer`(US 기록기)·`-targets-url`(US 대상)·`-us-day-market`
  을 함께 주면 기동을 거부합니다. 한 프로세스는 한 시장만 씁니다.
- `-targets` 파일의 NTX 대상도 폴마다 `nxt_eligible` 을 DSN 으로 확인해, 해당하지 않으면 NX 를 읽지 않습니다.
  파일에 NTX 대상이 있는데 `-kr-writer-dsn-env` 가 없으면 기동을 거부합니다.
- 각 읽기는 응답이 오는 즉시 그 워커에서 기록하므로 `retrieved_at` 은 그 읽기의 수신 시각입니다(Python 과 같음).
- 폴 하나가 batch 하나입니다. 결과는 `market-tap kr writer` 로그 줄의 `result`(`inserted`,
  `already_present`, `would_write`, `revisions_offered`, `revisions_inserted`, `refused`, `refusals`)와
  `targets`, 권한이 모자랄 때의 `missing_privileges` 입니다.
- 대상 GET 이 실패하면 그 폴을 건너뜁니다(`-once` 면 exit 1). 쓰기 실패는 해당 종목×venue 의 오류로만
  남고 폴은 계속되며, JSONL/Redis 출력은 그대로 나갑니다. `-once` 실행에서 쓰지 못한 읽기가 하나라도 있으면
  exit 1 입니다(로그의 `failed_reads`). 봉이 하나라도 거부돼도 exit 1 입니다(`result.refused`).

## 웹소켓: `[kis_book_tape] minute_bars`

```toml
[kis_book_tape]
enabled = true
# … 기존 기록기 키 …
minute_bars = "shadow"                          # off(기본)/dry/shadow/write
minute_bars_calendar = "/etc/fillwire/market-tap-calendar.json"
minute_bars_out = "/var/lib/fillwire/kr-ws-bars.jsonl"   # shadow 만
# minute_bars_dsn_env = "AT_MARKETDATA_WRITER_DSN"       # write 만
# minute_bars_role = "at_marketdata_writer"
```

기록기가 이미 구독한 `H0STCNT0` 중 기록기 대상의 KR·KRX 종목만 봉으로 만듭니다. 봉은 **증명될 때만**
씁니다. KIS 는 체결마다 누적 거래량(`ACML_VOL`)을 주므로 `ACML_VOL - CNTG_VOL` 이 직전 체결의 `ACML_VOL`
과 같으면 체결이 이어진 것입니다. 봉의 첫 체결이 같은 날 앞선 체결에서 이어지고, 봉 안의 모든 체결이
이어지고, 다음 분의 체결이 봉의 마지막 체결에서 이어질 때만 그 봉을 씁니다. 재접속·날짜 변경·순서가
뒤바뀐 체결은 사슬과 열린 봉을 버립니다. 체결이 없는 분은 봉이 없고 REST 가 채웁니다.

- 시작 KST 09:01–15:18 의 `KRX_REGULAR` 봉만 씁니다. 동시호가 분(08:59–09:00, 15:19–15:30)과 시간외는
  REST 가 씁니다.
- 체결 시각은 레코드의 `BSOP_DATE`(영업일)와 `STCK_CNTG_HOUR` 입니다. 날짜가 없거나 수신 KST 날짜와 다르면
  (이전 세션 재전송 등) 사슬을 버립니다.
- `value` 는 봉 마지막 체결의 `ACML_TR_PBMN` 에서 사슬 직전 체결의 값을 뺀 값입니다. 봉의 모든 체결이
  누적 거래대금을 정확히 `체결가 × 체결량` 만큼 올렸을 때만 기록하고, 직전 체결의 값이 없거나, 값이 정수가
  아니거나, 오르는 폭이 체결과 다르면 `NULL` 입니다(OHLCV 는 기록).
- 웹소켓 수신 경로는 막히지 않습니다. 완성된 봉은 크기 4096 의 큐로 가고 가득 차면 버리고 셉니다. 쓰기는
  봉 시작 + 1분 + 10초 이후에 따로 돕니다.
- 같은 분을 REST 와 웹소켓이 모두 쓰면 먼저 쓴 쪽이 남습니다(최초 수신은 바뀌지 않음).
- `minute_bars_*` 키는 기록기 키와 따로 해석하므로, 타입이 틀린 값(예: `minute_bars = true`)도 분봉만 끕니다.
- 분봉 설정이 잘못되었거나 분봉을 시작하지 못하면(키 누락, 역할 불일치, 달력 읽기 실패, DB 접속 실패) 오류
  로그를 남기고 분봉만 끈 채 기록기와 공유 구독 예산은 그대로 돕니다. 모듈이 다시 시작될 때 다시 시도합니다.

## 품질 보고: `kr-minute-compare`

결정 §9: fillwire 는 Python 수집기와 같을 필요가 없습니다. 이 도구는 fillwire 행의 **품질**을 보고하며,
기준(reference)과 다른 점은 그 자체로 실패가 아닙니다.

기간이 여러 보관 파일에 걸치면 [회전된 JSONL로 기간 비교](market-tap.md#회전된-jsonl로-기간-비교) 절에 따라
보관 파일과 활성 파일 스냅샷을 순서대로 합친 뒤 `-fillwire-jsonl`에 넘깁니다. 비교기는 지정된
파일 하나를 읽습니다. 개행 없는 정상 행은 유지하고, 미완성 마지막 행은 `truncated_tail`로 셉니다.

```sh
kr-minute-compare -from 2026-12-01 -calendar /etc/fillwire/market-tap-calendar.json \
  -fillwire-jsonl /var/tmp/kr-period.jsonl \
  -python-db -dsn-env AT_MARKETDATA_WRITER_DSN
```

- **커버리지**(`-calendar`): venue·세션 라벨별로 그날 라벨이 붙는 분(기대 봉) 대비 행 수와 비율, 세션마다 끝내
  채워지지 않은 기대 분(`*_missing_expected`). 기대 세션은 `-from`~`-to` 의 모든 거래일에 대해 만듭니다.
  `-symbols` 와 `-venues` 를 둘 다 주면 그 곱이 범위이고(`coverage_scope: requested`), 아니면 기간 중 어느 날이든
  한쪽에 나타난 (종목, venue) 쌍입니다(`observed_pairs`: 기간 내내 아무 쪽에도 없던 쌍은 빠진 것으로 보이지
  않으므로, 확인할 때는 범위를 명시하세요). 양쪽 모두 통째로 없는 세션은 `missing: both` 입니다. 체결이 없는
  분은 어느 원천에도 없을 수 있으므로 비율은 참고값입니다.
- **마감 후 지연**: 분마다 가장 이른 `retrieved_at` 기준 `retrieved_at - (time_utc + 1분)` 의 p50/p95/max 와,
  맞춘 분의 fillwire − 기준 차이. REST shadow 파일은 다시 읽은 분을 폴마다 다시 적으므로 첫 줄만 셉니다
  (`*_duplicates`).
- **정확성**: KIS REST 로 확정된 기준 행과 `(time_utc, symbol, venue)` 로 맞춰 OHLCV·`session_segment`·`value`
  차이를 셉니다(숫자 비교, NULL 대 숫자 포함, 한 분이 두 합계에 모두 들어갈 수 있음). 기준은 기본으로 Python
  수집기 행(`batch_id` `session-minutes-kr-`)이고, `-python-batch-prefix fillwire-minutes-kr-` 로 fillwire 자신의
  REST 행을 기준으로 삼을 수 있습니다. 웹소켓 봉은 `-fillwire-batch-prefix fillwire-ws-kr-` 와 함께 REST 행에 대어
  봅니다.
- **누락 복구**: 첫 수신이 마감 후 `-late-after`(기본 10분)보다 늦은 분(다음 폴이 아니라 뒤의 폴이 채운 분,
  `*_late_receipts`), 그리고 커버리지의 끝내 빠진 분.
- 한쪽에만 있는 분·세션, 각자 행 사이의 빠진 분도 목록으로 남깁니다. `-venues KRX` 로 venue 를 좁힐 수
  있습니다(`nxt_eligible` 원천 없이 돈 실행은 NTX 를 읽지 않음).
- 종료 코드: 0 REPORTED, 4 INCONCLUSIVE(fillwire 행이 없거나, 기준과 겹치는 분도 달력도 없음), 1 읽기 실패,
  2 사용법. `reasons` 는 볼 거리 목록이며 실패가 아닙니다.
- DB 읽기는 READ ONLY 트랜잭션입니다. 두 기록기가 같은 표에 쓰는 동안에는 분마다 한 행만 남으므로,
  fillwire 쪽은 shadow JSONL 로 봅니다.

## 전환 런북

1. **shadow.** `market-tap -kr-writer shadow -kr-writer-out …` 와 (선택) `minute_bars = "shadow"` 로
   하루 이상 돌리고, Python 수집기는 그대로 둡니다.
2. **품질 확인.** 거래일의 보관 파일과 활성 파일 스냅샷을 위 절의 순서대로 합칩니다.
   `kr-minute-compare -calendar … -fillwire-jsonl <kr-period.jsonl> -python-db` 로 커버리지·마감 후 지연·REST 확정값 대비 정확성·누락 복구를 봅니다. shadow 를 DSN 없이 돌렸고 대상 응답에
   `nxt_eligible` 이 없으면 `-venues KRX` 를 붙입니다. 전환 기준은 Python 과 같은지가 아니라 이 품질
   수치입니다(결정 §9). 정확성 차이는 원인을 기록합니다.
3. **write.** hk 7488 역할과 auto_trader hk 8857 의 컬럼 UPDATE 권한 마이그레이션이 적용된 뒤
   `-kr-writer write -kr-writer-dsn-env …` 로 켭니다(권한이 없으면 충돌 여부와 관계없이 모든 insert 가
   실패합니다). Python 과 같은
   표에 함께 쓰는 동안은 먼저 쓴 쪽이 남습니다. 첫 거래일에 `market-tap kr writer` 로그의 `inserted`
   가 0보다 큰지, `public.kr_candles_1m` 에 `batch_id LIKE 'fillwire-minutes-kr-%'` 행이 있는지 확인합니다.
4. **Python 정리.** 품질이 확인되면 auto_trader 저장소에서 KR Python 수집기·Dagu 잡·코드를 정리합니다(결정
   §10). 테이블·읽기 경로·계약은 AT 에 남습니다.
5. **되돌리기.** `-kr-writer off`(또는 플래그 제거)와 `minute_bars = "off"` 로 끄고 Python 수집기를 다시
   켭니다. 이미 쓴 행은 지우지 않습니다(역할에 DELETE 가 없음). `batch_id` 접두어로 구분됩니다.

## 검증

```sh
go test ./internal/krcandles ./internal/krcompare ./internal/krcomparecmd ./internal/krminutews \
  ./internal/marketminute ./internal/markettapcmd ./cmd/market-tap ./cmd/fillwire ./internal/book
```

`internal/krcandles/pg_integration_test.go` 는 `FILLWIRE_KRCANDLES_TEST_DSN` 이 버려도 되는 Postgres 를
가리킬 때만 돌고(스키마 사본 `testdata/schema.sql`), 표가 이미 있으면 건너뜁니다.
