# KIS 실시간 예상체결 기록기 (hk 7544)

KRX 개장·마감 동시호가 동안 KIS 실시간 예상체결을 `research.kr_auction_observations` 에 기록합니다.
표·저장 규칙은 auto_trader hk 7543(PR #2826, 72c1072)이 정했습니다:
`docs/agent-contracts/market-data-and-screener-contracts.md` 의 "KIS 실시간 예상체결 관측 (hk 7543)" 절,
열·키 정본은 [contracts/market-data/v1/tables.json](../contracts/market-data/v1/tables.json) 입니다.
코드는 `internal/krauction`, 설정은 `[kis_book_tape]` 의 `auction*` 키입니다. **기본 꺼짐**입니다.

## 무엇을 구독하나

| TR | venue | 비고 |
| --- | --- | --- |
| `H0STANC0` | `KRX` | 국내주식 실시간예상체결 (KRX) |
| `H0NXANC0` | `NXT` | 국내주식 실시간예상체결 (NXT), `nxt_eligible` 종목만 |
| `H0UNANC0` | — | 구독하지 않음. 통합 피드의 거래소가 검증되지 않아 표 CHECK 가 거부합니다 |

- **대상.** 기록기(`[kis_book_tape]`)의 KR 대상 목록(hk 7492 의 research-minutes 대상) 순서 그대로, 그리고
  그중 보통주마다 우선주를 더합니다. 우선주는 `public.kr_symbol_universe` 에서 같은 앞 5자리를 가진 활성 종목 중
  이름이 우선주 표기(`우`, `2우B`, `3우B`, `우선주` 로 끝남, auto_trader `instrument_type.py` 규칙)인 것입니다.
  대상 자신이 우선주이면 그 종목만 구독합니다.
- **순서와 상한.** 모든 종목의 KRX 를 먼저, 그다음 `nxt_eligible` 종목의 NXT 를 같은 순서로 계획하고
  `auction_registrations` 개에서 자릅니다(NXT 가 먼저 잘림). auto_trader 의 `last_before_end` 는 KRX `H0STANC0`
  행만 쓰기 때문입니다.
- **공유 구독 예산.** 구독마다 기록기와 같은 세션 예산(`registration_limit`, 최대 40)에 가장 낮은 우선순위로
  들어갑니다. 다른 구독을 밀어내지 않으며, 자리가 없으면 거부(`refused`)되고 그 구독만 빠집니다. 기록기는 하루
  종일 `대상 수 × 2` 를 쓰므로 `registration_limit` 은 고정 예약 + 기록기 + `auction_registrations` 를 함께
  고려해 정합니다. 다른 레인이 강등시킨 구독은 5초 안에 해제합니다.
- **구독 시각.** 달력의 거래일마다 정규장 개장 전 30분, 마감 전 10분 창(auto_trader 리더의 `last_before_end`
  창과 같음)의 1분 전에 구독하고 창 끝 30초 뒤에 모두 해제·반납합니다. 정규장 시각은 날짜별입니다: 보통
  09:00–15:30 (창 08:30–09:00, 15:20–15:30), 해의 첫 거래일은 10:00 개장(창 09:30–10:00), 그리고 달력 파일의
  `kr_sessions` 항목이 그날의 개장·마감을 바꿉니다(수능일 등, 아래). 창마다 유니버스를 다시 읽습니다. 읽지
  못하면 그 창은 대상의 KRX 만 구독합니다.
- **해제 확인.** 해제는 KIS 의 성공 응답이나 go-kis 의 `ErrNotConnected`(소켓이 없거나 닫혀, 그 구독을 가진
  소켓이 이미 사라짐)로 확인하고 슬롯을 돌려줍니다. go-kis 는 0 이 아닌 모든 `rt_cd` 를 같은 오류로 돌려주므로
  거절은 "등록 없음"의 증거가 아닙니다. 살아 있는 소켓에서 시간 초과·거절되면 그 구독은 `unconfirmed` 로 남아
  슬롯을 계속 점유하고(예산 강등으로 이미 잃은 슬롯은 다시 점유하지 않음), 창 사이 1분마다·창 안 5초마다 해제만
  다시 보냅니다. 기록기는 창을 열 때 말고는 구독하지 않습니다. 재시도는 종료 신호를 따르며 다 못 한 일은 다음
  번으로 넘깁니다. 창 닫기의 해제는 최대 20초입니다. 기록기가 멈출 때(`Run` 반환) 한 번 더(최대 20초) 해제하고,
  남은 슬롯은 경고 로그와 함께 돌려줍니다. 그 구독은 go-kis 복원 목록에 없으므로 길어야 다음 재접속까지 삽니다.
- **재접속.** go-kis(hk 7577, mgh3326/go-kis#5)는 재접속 복원 때 구독을 보내는 그 순간에도 목록에 있는 것만
  보내고, 해제된 구독을 다시 넣지 않습니다. ACK 도 `tr_id`·`tr_key` 로 요청에 맞춥니다. 그래서 재접속 알림을 받으면
  그 전에 `unconfirmed` 로 남은 구독은 모두 사라진 것이므로 세션 호출 없이 슬롯을 돌려줍니다.

## 저장 규칙 (hk 7543 계약)

필드 위치는 계약이 고정한 KIS 공식 샘플
([open-trading-api@f098dc7 `exp_ccnl_krx`/`exp_ccnl_nxt`](https://github.com/koreainvestment/open-trading-api/blob/f098dc73cd418042d74f3c09c8dc6b80ee50f6a0/examples_user/domestic_stock/domestic_stock_functions_ws.py#L616-L892))
의 columns 목록입니다. KRX 레코드는 45필드, NXT 는 끝에 `VI_STND_PRC` 가 붙은 46필드입니다. 더 넓은 레코드는
받고(끝에 붙은 필드는 위치를 바꾸지 않음), 더 좁으면 프레임을 버립니다(`malformed`).

| 열 | 출처 | NULL 일 때 `field_reasons` |
| --- | --- | --- |
| `symbol` | `MKSC_SHRN_ISCD` (`^[0-9A-Z]{6}$` 아니면 레코드 거부) | — |
| `provider_time_raw` | `STCK_CNTG_HOUR` 원문 | `missing` |
| `provider_time_utc` | 같은 레코드의 `BSOP_DATE`+`STCK_CNTG_HOUR` 가 모두 유효할 때 KST→UTC. 수신 날짜를 빌리지 않음 | `provider_time_missing`, `invalid_provider_time`, `provider_date_missing`, `invalid_provider_date` |
| `expected_price` | `STCK_PRPR` | `missing`, `invalid_number`, `zero_unverified`, `negative` |
| `expected_qty` | **항상 NULL.** 후보 `CNTG_VOL` 의 의미가 샘플만으로 미검증 | `unverified_semantics` |
| `expected_change_pct` | `PRDY_CTRT`. 값의 부호가 `PRDY_VRSS_SIGN`(1·2 양, 3 영, 4·5 음)과 맞을 때만 | `expected_price_missing`, `missing`, `invalid_number`, `sign_encoding_unverified` |
| `best_bid_price`, `best_ask_price` | `BIDP1`, `ASKP1` | 가격과 같음 |
| `best_bid_qty`, `best_ask_qty` | `BIDP_RSQN1`, `ASKP_RSQN1` | 가격과 같음 |

- 숫자는 문자열 그대로의 정확한 십진수입니다(`+` 와 앞자리 0 만 정리, 소수 자릿수 유지). 0 은 "매칭 없음"과
  구별되지 않으므로 값으로 쓰지 않고 `zero_unverified` 로 NULL 입니다. 등락률의 0 만 `보합`(3) 부호로 증명될 때
  0 으로 남깁니다.
- `session_date` 는 유효한 `BSOP_DATE`, 없으면 수신 시각의 KST 날짜입니다.
- `phase` 는 수신 시각(세션 시계)과 달력으로 정합니다: 거래일이고 `session_date` 가 수신 KST 날짜와 같고 수신이
  그날의 개장 동시호가 창이면 `open_auction`, 마감 창이면 `close_auction`, 나머지(구독 여유 구간, 다른 날짜의
  재전송)는 `other`. NXT 행도 KRX 시계로 표시합니다. 개장 시각이 바뀌는 날은 달력 파일에 `kr_sessions` 로
  적어야 합니다(해의 첫 거래일은 자동). 분봉 기록기의 세션 라벨은 이 항목을 쓰지 않습니다.
- `frame_sha256` 은 여러 레코드가 묶인 프레임에서 분리한 레코드 자신의 KIS 바이트(`^` 로 이은 필드, 전송 헤더
  제외)의 SHA-256 입니다. `first_received_at` 은 프레임 수신 시각(UTC), `source` 는 `KIS`, `batch_id` 는 창마다
  `fillwire-auction-kr-<창 시작 UTC>-<8hex>` 입니다.
- `INSERT … ON CONFLICT (symbol, session_date, phase, venue, tr_id, frame_sha256) DO NOTHING` 만 실행합니다. 같은
  레코드를 다시 받으면 0행이고 최초 커밋의 `first_received_at`·`batch_id`·값이 남습니다. 표의 CHECK 를 어길 행은
  쓰기 전에 거부합니다(shadow 도 같음).

## 설정

```toml
[kis_book_tape]
enabled = true
# … 기존 기록기 키 …
auction = "shadow"                                   # off(기본)/dry/shadow/write
auction_calendar = "/etc/fillwire/market-tap-calendar.json"
auction_registrations = 10                           # 창 하나가 공유 예산에 요청할 최대 구독 수 (1..40)
auction_out = "/var/lib/fillwire/kr-auction.jsonl"   # shadow 만
# auction_dsn_env = "AT_MARKETDATA_WRITER_DSN"       # write 필수, dry/shadow 는 선택(우선주·NXT 계획용)
# auction_role = "at_marketdata_writer"
```

달력 파일(market-tap 형식)에는 선택 키 `kr_sessions` 로 날짜별 정규장 시각을 적을 수 있습니다. auto_trader 의
XKRX 달력과 같은 값을 옮깁니다.

```json
{"kr_closed": ["2026-12-31"], "kr_sessions": {"2026-11-19": {"open": "10:00", "close": "16:30"}}}
```

| 모드 | 동작 |
| --- | --- |
| `off` | 아무것도 만들지 않음 |
| `dry` | 검사·집계만 |
| `shadow` | write 가 넣을 행(모든 열 + 원 레코드 `record`)을 JSONL 로 추가 기록 |
| `write` | Postgres. 연결마다 `SET ROLE at_marketdata_writer` 후 확인(hk 7488), 아니면 기동 거부 |

- DSN 이 없으면 우선주·NXT 를 계획할 수 없으므로 대상의 KRX 만 구독합니다(로그 `universe=false`).
- 설정이 잘못되었거나 시작하지 못하면(달력·DB·역할) 오류 로그를 남기고 예상체결 기록만 끈 채 기록기와 분봉은
  그대로 돕니다. 모듈이 다시 시작되면 다시 시도합니다.
- 웹소켓 수신 경로는 막히지 않습니다. 행은 크기 4096 의 큐로 가고 가득 차면 버리고 셉니다. 쓰기는 최대 256행씩
  한 트랜잭션(클라이언트 기한 20초)입니다. 실패한 묶음은 `write_failed` 로 세고 다시 시도하지 않습니다.
- shadow 는 묶음마다 한 번에 씁니다. 쓰기가 실패해도(디스크 부족 등) 그 묶음만 잃고 다음 묶음은 씁니다. 실패한
  쓰기나 이전 프로세스가 줄 중간에서 멈췄으면 다음 묶음은 새 줄에서 시작하므로 이후 줄은 온전합니다.
- 창마다 `KIS 예상체결 구독 시작`(planned, preferred, capped, universe, admitted, refused, failed)과
  `KIS 예상체결 구독 종료`(records, unsubscribed, refused_records, malformed, dropped, write_failed, inserted,
  already_present, would_write) 로그를 남깁니다.

## 품질 보고: `fillwire kr-auction-compare`

```sh
fillwire kr-auction-compare -from 2026-12-01 [-to 2026-12-01] -calendar /etc/fillwire/market-tap-calendar.json \
  -shadow /var/lib/fillwire/kr-auction.jsonl
fillwire kr-auction-compare -from 2026-12-01 -db -dsn-env AT_MARKETDATA_WRITER_DSN
```

- 원천(shadow 파일, 표)마다 `(session_date, phase, venue)` 별 행·종목 수, 수신 범위, 열별 NULL 사유 수,
  auto_trader 리더가 `last_before_end` 로 고를 KRX `H0STANC0` 행이 있는 종목 수와 창 끝까지의 최대 간격
  (`max_gap_seconds`), shadow 의 재전송 키 수(`duplicates`)와 건너뛴 깨진 줄 수(`malformed_lines`)를 보고합니다.
  창은 `-calendar` 의 날짜별 정규장 시각으로 정하며, 없으면 09:00/15:30 고정으로 보고 그 사실을 `reasons` 에 남깁니다.
- 둘을 함께 주면 키별로 맞춰 한쪽에만 있는 행과 제공자 값(가격·호가·잔량·제공자 시각·사유)이 다른 행을 셉니다.
  두 수집기의 수신 시각·`batch_id` 는 원래 다르므로 값 차이로 세지 않고 `receipt_delta_max_ms` 로만 보입니다.
- 표 읽기는 READ ONLY 트랜잭션입니다. 종료 코드: 0 REPORTED, 4 INCONCLUSIVE(범위에 행 없음), 1 읽기 실패, 2 사용법.

## 전환 런북

1. **shadow.** `auction = "shadow"` 와 (권장) `auction_dsn_env` 로 하루 이상 돌립니다. `registration_limit` 에
   여유가 있는지 첫 창의 `admitted`/`refused` 로 확인합니다.
2. **품질 확인.** 거래일마다 `kr-auction-compare -shadow …` 로 창별 커버리지, `last_before_end`, NULL 사유를 봅니다.
   `record` 열로 `CNTG_VOL`(예상수량 후보)·부호 인코딩을 확인해 근거가 생기면 별도 작업으로 규칙을 바꿉니다.
3. **write.** hk 7543 마이그레이션과 hk 7488 역할 grant 가 적용된 뒤 `auction = "write"` 로 켭니다. 첫 거래일에
   종료 로그의 `inserted` 가 0보다 큰지, `kr-auction-compare -db` 가 REPORTED 인지 확인합니다.
4. **되돌리기.** `auction = "off"` 로 끕니다. 이미 쓴 행은 지울 수 없습니다(표가 UPDATE·DELETE 를 거부).
   `batch_id` 접두어 `fillwire-auction-kr-` 로 구분됩니다.

## 범위 밖

주문, 스케줄러 등록(serve 모듈의 부가 기능이라 별도 유닛이 없음), NXT 시간외 연속 호가, `H0UNANC0`.

## 검증

```sh
go test ./internal/krauction ./internal/marketminute ./internal/reader ./cmd/fillwire
```

`internal/krauction` 의 `TestPostgresInsertAgainstAutoTraderSnapshot` 은 CI 의 Postgres 서비스
(`KR_AUCTION_CI_ADMIN_DSN`, `KR_AUCTION_CI_WRITER_DSN`)에서만 돕니다. 고유한 이름의 새 데이터베이스를 만들어 그
안에서만(연결마다 `current_database()` 확인) 스냅숏의 열·키에 마이그레이션의 CHECK 와 삽입 전용 트리거를 더해
표를 만들고, `at_marketdata_writer` 로 삽입·재생·UPDATE 거부를 확인한 뒤 그 데이터베이스를 지웁니다. 기존 표는
건드리지 않습니다. 클러스터 전역 상태(역할·로그인·멤버십)는 테스트가 만들지 않으며, CI 잡이 일회용 서비스에
미리 만들어 둡니다.
