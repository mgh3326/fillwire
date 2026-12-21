# 브래킷 계획 실행

`bracketrun`은 Factortrail의 `bracket-plan/v1` 계획을 읽습니다. 기본 동작은
dry run이며 현재 시각에 진입 대기가 가능한지 판정만 합니다. dry run에서는
브로커 연결, 주문 전송, 웹소켓 구독, 저널 쓰기가 발생하지 않습니다.
`-send`와 `enabled = true`를 모두 지정하면 KIS 모의계좌(`kis_mock`)의 KRX
정규장에서 계획을 실행합니다. 실계좌 주문 경로는 없습니다.

## 설정과 실행

다른 fillwire 설정과 같은 TOML에 `[bracket]`을 둘 수 있습니다.
`account`는 정확히 `kis_mock`이어야 합니다. `enabled`의 기본값은 `false`이며
`true`일 때만 Factortrail을 조회합니다. `-send`가 없으면 항상 dry run입니다.
`-dry-run`은 이 기본 동작을 명시할 때 씁니다.

```toml
[bracket]
account = "kis_mock"
enabled = false
factortrail_url = "https://factortrail.example"
token_file = "/run/secrets/bracket-plans-token"
```

`token_file` 또는 `token_env` 중 하나만 지정합니다. `token_env`에는 값 대신
환경 변수 이름을 넣습니다. 상대 파일 경로는 작업 디렉터리 기준입니다.
요청 헤더는 `X-Bracket-Plans-Token`입니다. 토큰과 오류 응답 본문은 출력하지
않습니다. URL은 HTTPS 오리진 또는 테스트용 루프백 HTTP 오리진을 받습니다.
루프백 HTTP 요청은 프록시를 사용하지 않습니다. 리디렉션을 따르지
않으며 요청 제한 시간은 5초, 응답 크기 제한은 4 MiB입니다.

```sh
go run ./cmd/bracketrun -dry-run -plans cmd/bracketrun/testdata/plans.json
go run ./cmd/bracketrun -dry-run -config /path/to/fillwire.toml
```

`-plans`는 아래 API와 같은 응답 객체를 읽습니다. 설정 파일을 생략할 수
있으며, 설정을 함께 주어도 토큰을 읽거나 HTTP를 호출하지 않습니다.
Factortrail 조회에서 `-config`를 생략하면 `fillwire.toml`을 사용합니다.
응답에 `next_cursor`가 있으면 다음 페이지를 끝까지 읽습니다. 일부 페이지를
읽지 못하면 전체 조회를 실패로 처리합니다.
출력은 입력 순서로 계획마다 한 줄입니다. `refused`에는 거부 사유가 붙습니다.
개별 계획의 거부는 정상 판정이며, 파일이나 API 응답을 읽을 수 없으면 종료
코드 1, 잘못된 명령줄 옵션은 종료 코드 2입니다.

## 모의 주문 전송

```toml
[bracket]
account = "kis_mock"
enabled = true
factortrail_url = "https://factortrail.example"
token_file = "/run/secrets/bracket-plans-token"
auto_stop = false
calendar_file = "/etc/fillwire/calendar.json"
hts_id = "모의투자 HTS ID"
journal_dsn_env = "BRACKET_JOURNAL_DSN"
book_session = "live"
```

```sh
go run ./cmd/bracketrun -send -config /path/to/fillwire.toml
```

| 설정 | 의미 |
| --- | --- |
| `auto_stop` | 손절 주문 전송 여부. 기본값은 `false` |
| `calendar_file` | KRX 휴장일 JSON 파일. 정규장 판정에 사용 |
| `hts_id` | KIS 모의 체결 통보를 구독할 HTS ID |
| `journal_dsn_env` | 실행 저널 Postgres DSN이 들어 있는 환경 변수 이름 |
| `book_session` | 호가를 읽을 `kis_book_tape`의 KIS 접속 종류. `live` 또는 `mock` |

호가 원천은 하나만 사용합니다. `book_session`과 같은 접속 종류의 `fillwire serve`에
`[kis_book_tape] enabled = true`, `redis_mirror = true`를 설정하고, 계획의 모든
종목을 KRX 호가 대상에 넣어야 합니다. 같은 Redis에 같은 접속 종류로 쓰는 테이프
프로세스는 하나만 실행합니다. 둘이면 행의 순서를 보장할 수 없습니다. `mock`을 쓰려면
`bracketrun`과 앱 키가 달라야 합니다. KIS는 앱 키당 웹소켓 세션 하나만 허용합니다.

호가가 없거나 5초를 넘으면 `ask_at_or_below` 진입과 손절이 동작하지 않으며, 로그에
`호가 없음` 또는 `마지막 호가가 5초를 넘음`이 남습니다. 다음 경우가 해당합니다.

- 테이프가 멈췄거나 종목이 호가 대상에서 빠진 경우
- 매수나 매도 중 한쪽이라도 가격 있는 단계가 5개 미만인 경우. 상·하한가 근처에서는
  매수호가가 남아 있어도 테이프가 발행하지 않습니다.

테이프 큐가 가득 차 버려진 호가는 알 수 없습니다. 이때는 5초가 지날 때까지 이전
호가로 판정합니다.

KIS 모의 접속 정보는 `KIS_MOCK_APP_KEY`, `KIS_MOCK_APP_SECRET`,
`KIS_MOCK_ACCOUNT_NO`, `REDIS_URL` 환경 변수에서 읽습니다. 접근 토큰은 다른
모의 주문 경로가 Redis에 저장한 값을 읽기만 하며 새로 발급하지 않습니다.

`enabled = false`이면 `-send`를 지정해도 주문을 보내지 않고 dry run 경로로
돌아갑니다. 이때는 Factortrail도 조회하지 않으므로 종료 코드 1로 끝납니다.
`-send`는 `-dry-run`, `-plans`와 함께 쓸 수 없습니다. 한 저널에는
`bracketrun -send` 하나만 실행됩니다. 두 번째 프로세스는 DB 잠금을 얻지 못해
종료합니다. 잠금은 DB 세션에 묶이므로 `journal_dsn_env`의 DSN은 PgBouncer 같은
연결 풀러가 아니라 Postgres에 직접 연결해야 하며, 풀러로 보이면 거부합니다.
같은 앱 키로 `fillwire kis-mock-ws`를 함께 실행하지 마십시오.
KIS는 앱 키당 웹소켓 세션 하나만 허용합니다.

저널은 처음 전송할 때 사용한 모의계좌에 연결됩니다. 계좌번호 대신 해시를
`journal_account`에 기록합니다. 다른 계좌로 시작하면 실행을 거부합니다. 계좌를
바꿀 때는 새 저널 DB를 사용합니다. 새 저널은 이전 체결을 모르므로, 이미 진입한
계획이 승인 상태로 남아 있으면 다시 매수합니다. 새 저널로 시작하기 전에 이전
저널에서 진입한 계획을 Factortrail에서 모두 취소합니다. 이전 저널의 보유 수량과
남은 주문은 직접 처리해야 합니다. 계좌 기록 없이 클레임만 있는 저널도 거부합니다.

### 규칙

- **진입**: 계획 버전마다 지정가 매수를 한 번만 보냅니다. 가격은 진입가를
  호가 단위로 내린 값이며 그보다 높게 사지 않습니다. `none`은 정규장에
  바로 보냅니다. `ask_at_or_below`는 5초 이내 최우선 매도호가가 진입가
  이하일 때 보냅니다. 이때 매수호가가 이미 손절가 이하이면 보내지 않습니다.
  전송 직전과 클레임 커밋 직후에 최신 호가로 진입 조건 전체를 다시 확인합니다.
  커밋 뒤 조건이 어긋난 클레임은 보내지 않고 `rejected`(`not_sent`)로 닫으며,
  그 버전은 다시 진입하지 않습니다.
- **체결**: 웹소켓 통보는 주문 조회를 앞당기는 신호입니다. 체결 수량은 KIS
  일별 주문 조회로 확인한 값만 기록합니다. 주문 응답은 체결 증거가 아닙니다.
- **목표**: 진입 주문이 끝나면 체결된 수량만큼 당일 지정가 매도를 보냅니다.
  체결되지 않고 만료되면 다음 거래일에 새 주문 ID로 다시 보냅니다.
- **손절**: 조회로 확인된 첫 체결부터 감시합니다. 약 1초마다 최신 호가를 보고,
  5초 이내 최우선 매수호가가 그 시점에 손절가 이하이면
  저널에 `stop_latched`를 기록하고 진입·목표 주문을 취소합니다. 조회로 취소를
  확인한 뒤 남은 수량을 `min(매수호가, 손절가)`에 매도합니다. 이후 매수호가가
  주문 가격보다 내려가면 취소를 확인하고 다시 보내며, 최대 3회입니다.
  호가는 `book_session`으로 정한 `kis_book_tape`의 KRX 행만 읽고, 그중 마지막
  행을 씁니다. `[books]`와 REST 호가, NXT 호가는 쓰지 않습니다. 마지막 행이 5초를
  넘었거나 해석되지 않으면 이전 행으로 대신하지 않습니다.
  v1의 한계로, 평가와 평가 사이에 손절가에 닿았다가 회복한 매수호가는 감지하지
  못합니다. 브로커 응답을 기다리는 동안에는 평가 간격이 길어집니다.
- **`auto_stop = false`**: 손절 조건에 닿으면 `stop_triggered_manual`을 한 번
  기록하고 로그로 남깁니다. 손절 주문과 취소를 보내지 않습니다.
- **만료, 취소, 새 버전**: 미체결 진입 주문만 취소합니다. 목표와 손절은 저널에
  저장한 원래 계획으로 계속 실행합니다. 새 버전은 이전 버전의 진입 주문이
  끝난 뒤 시작하며, 이전 버전이 조금이라도 체결됐으면 진입하지 않습니다.

모든 주문과 취소는 클레임을 먼저 커밋한 뒤 한 번만 보냅니다. 결과가 불분명하면
`uncertain`으로 기록하고 다시 보내지 않습니다. 그 계획은 조회로 결과가 확정될
때까지 새 주문을 보내지 않습니다. KIS에는 자체 주문 ID를 보낼 수 없으므로
주문번호를 받지 못한 주문은 조건이 같은 조회 행이 있어도 자동으로 연결하지 않습니다.
HTTP 401, 403, 429를 받으면 종료 코드 1로 실행을 끝냅니다. 계획 조회가 실패하면 새 진입을 보류하고 기존 주문은 계속
관리합니다. 체결 통보 연결이 끊기면 새 세션의 구독을
KIS가 확인할 때까지 새 진입을 보류합니다.

### 운영자 확인이 필요한 상태

- `주문번호 없는 미확정 주문`은 보호 주문까지 멈춘 상태입니다. KIS 화면에서 해당
  주문을 찾은 뒤, `bracketrun -send`를 멈추고 로그의 `claim_id`와 주문번호로
  아래 명령을 실행합니다. 조회한 종목·방향·수량·가격·날짜가 모두 같을 때만
  연결합니다. 이후 `-send`를 다시 시작합니다. KIS에 주문이 없으면 클레임은
  미확정으로 남습니다. 남은 보유 수량은 직접 처리합니다.

  ```sh
  go run ./cmd/bracketrun -resolve CLAIM_ID -order ODNO -config /path/to/fillwire.toml
  ```

- `주문 조회에 이 주문이 없음`이 계속되면 KIS 화면에서 해당 주문을 확인합니다.
- `손절 주문 3회 소진` 뒤에는 그 계획의 자동 주문을 보내지 않습니다.
- `취소 3회 거절` 뒤에는 그 주문의 취소만 더 보내지 않습니다. 주문이 체결, 취소
  또는 만료로 끝나면 목표나 손절 주문이 저널의 보유 수량으로 다시 나갑니다.
- 어떤 상태에서든 직접 매도하기 전에 `bracketrun -send`를 먼저 멈춥니다.
- `stop_triggered_manual` 뒤에는 운영자가 직접 매도 여부를 정합니다. 목표 주문은
  그대로 남아 있습니다. 직접 매도한 수량은 저널의 보유 수량에서 빠지지 않아, 목표
  주문이 만료되면 원래 수량으로 다시 나갈 수 있습니다. 직접 매도하려면 먼저
  `bracketrun -send`를 멈추고 KIS에서 남은 주문을 확인해 취소합니다. v1에는 수동
  매도를 저널에 반영하는 기능이 없으므로, 그 계획이 남아 있는 저널로 `-send`를
  다시 시작하지 마십시오. 새 저널 DB로 옮길 때는 위의 저널 교체 절차를 따릅니다.

## Factortrail 계약

계획 조회는 `GET /api/bracket-plans?state=approved&account=kis_mock`를 사용합니다.
응답은 `{"schema_version":"bracket-plan/v1","read_at":"…","plans":[…]}`입니다.
알 수 없는 필드, 중복 키, 숫자로 인코딩한 소수 필드, 후행 JSON 값을 거부합니다.
가격과 수량을 문자열에서 정확한 유리수로 변환해 비교합니다. 진입가는
손절가보다 높고 목표가보다 낮아야 하며 세 가격 모두 양수여야 합니다.
진입 대기는 현행 KIS 모의 주문 경로에 맞춰 KRX와 여섯 자리 숫자 종목
코드만 허용합니다. 진입 수량은 양의 정수 주식 수, 진입가는 원 단위
정수이며 현행 KIS 호가 단위와 수량·금액 한도를 만족해야 합니다.
만료 시각부터는 진입을 거부합니다.

승인 해시는 계획의 최상위 `approval` 키를 제거한 후 RFC 8785에 따라 만든
UTF-8 JSON 바이트의 SHA-256입니다. 계획 필드명은 그대로 사용합니다.
시각과 소수 문자열은 원래 표기를 유지하므로 `"1.00"`은 `"1"`과 다른 승인
해시를 만듭니다. `version`은 1부터 2⁵³−1까지의 JSON 정수입니다.
실계좌 계획을 읽으면 승인 리비전과 해시를 검사해 불일치 사유를 출력합니다.
승인이 일치하더라도 v1에서는 실계좌를 거부합니다. `kis_mock`은
`state = "approved"`인 계획의 `approval: null`을 허용합니다.

실행 보고는 Factortrail 계약(hk:doc `design/2026-12-21/bracket-plan-v1`의
Execution report)에 따라 `fillwire_exec.plan_execution_report` 읽기 전용
뷰로 제공합니다. 각 행의 키는 `(plan_id, version)`입니다. Factortrail은
버전을 지정하거나 해당 계획의 여러 버전을 읽을 수 있습니다. 뷰는 `sha256`,
`state`, `filled_qty`, `avg_price`, `exit_orders`, `last_event_at`,
`reason`을 제공합니다. `filled_qty`와 `avg_price`는 진입 누적 체결
수량과 수량 가중 평균가입니다. 청산 주문의 수량과 가격은 `exit_orders`
배열 안의 소수 문자열입니다. `reason`은 최신 클레임 이벤트의
`evidence.reason`이 있으면 노출합니다. `last_event_at`은 최초 기록,
클레임 시각, 관찰 시각 중 최신 시각입니다.

뷰의 상태는 저널 증거에서 계산합니다. 진입 대기 가능 판정 후 저널에
계획만 등록되면 `armed`입니다. 진입하지 않은 채 취소되거나 새 버전으로
바뀌면 `cancelled`, 만료되면 `expired`입니다. 주문 상태는 내부 뷰
`plan_order_report`가 계산합니다. 결과가 없는 클레임 및 최신 결과가
`uncertain`인 클레임은 `uncertain`으로 표기합니다. 이후 우선순위는
손절 체결, 목표 체결, 손절 접수, 부분 체결, 목표 접수, 진입 체결,
진입 접수, 만료, 취소 및 거절입니다. 거절은 `cancelled`로 투영합니다.
동일 클레임에서 결과는 `observed_at`, 동률이면 `observation_id`로
정렬합니다. 수량과 평균가가 있는 가장 최근 관찰을 누적 체결값으로
사용합니다. 취소 확인이 첫 체결 증거여도 반영하고, 후속 관찰에
체결값이 없으면 이전 체결값을 유지합니다. 취소 클레임의 확인 결과는
해당 클레임이 지목한 주문에 반영합니다. 뷰를 주문 결정이나 재전송에
사용하지 않습니다.

운영 DB에서 Factortrail 서비스 역할에는 스키마 `USAGE`와 이 뷰의
`SELECT`만 부여합니다. DB 관리자가 배포 시 사용하는 권한 예시는 다음과
같습니다. `factortrail_reader`는 예시 역할 이름입니다.

```sql
GRANT USAGE ON SCHEMA fillwire_exec TO factortrail_reader;
GRANT SELECT ON fillwire_exec.plan_execution_report TO factortrail_reader;
```

## 실행 저널

Goose 마이그레이션은 `internal/bracketjournal/migrations`에 있습니다.

| 테이블 | 추가되는 기록 |
| --- | --- |
| `plans_seen` | 진입 대기가 가능한 계획의 ID, 버전, 해시, 최초 기록 시각 |
| `claims` | 클레임 UUID, 계획 키, 단계, 순번, 결정적 주문 ID, 요청 JSON, 클레임 시각, 취소 대상 클레임 UUID |
| `plan_events` | 계획 버전별 `stop_latched`, `stop_triggered_manual`의 증거와 관찰 시각. 종류마다 한 번. 진입 없이 끝난 계획은 `entry_cancelled`, `entry_superseded`, `entry_expired` |
| `journal_account` | 저널에 연결된 모의계좌의 해시. 한 행 |
| `outcomes` | 클레임별 관찰 ID, 결과, 브로커 주문 ID, 누적 체결 수량과 평균가, 증거 JSON, 관찰 시각 |

단계는 `entry`, `target`, `stop`, `cancel`입니다. 주문 ID는
`plan_id/version/leg/seq`를 UTF-8로 인코딩해 SHA-256으로 만든 소문자
16진수입니다. 순번은 0부터 시작할 수 있습니다. DB가 계획 버전,
단계, 순번의 중복을 막으며, 저장소는 중복 클레임에 사용 가능한 ID를
반환하지 않습니다. 발신자는 주문 전에 클레임 커밋을 확인합니다.
불확실한 클레임은 브로커 조회로만 해소하고 재전송하지 않습니다.
취소는 `InsertCancelClaim`으로 같은 계획 버전의 대상 클레임과 연결합니다.

결과 종류는 `accepted`, `rejected`, `uncertain`, `filled`, `partial`,
`cancelled`, `expired`입니다. 양의 누적 체결량이 있는 관찰은 브로커 주문
ID, 평균 체결가, 비어 있지 않은 증거 객체를 요구합니다. 같은 주문의
각 체결 관찰에는 해당 주문의 누적 수량과 평균가를 기록합니다.

저장소 API는 INSERT만 제공합니다. 각 테이블의 문장 수준 `ENABLE ALWAYS`
트리거는 `UPDATE`, `DELETE`, `TRUNCATE`를 거부합니다. 런타임 역할에
테이블이나 스키마 소유권, DDL 권한을 부여하지 않습니다. DDL 권한을 가진
관리자는 트리거를 변경할 수 있습니다. 쓰기 역할에는 스키마 `USAGE`,
저널 테이블의 `INSERT`와 `SELECT`를 부여합니다. 재시작할 때 저널 전체를 읽어
상태를 복원합니다.
애플리케이션을 롤백할 때 기존 저널을 보존합니다. Goose Down은
저널 테이블에 배타 잠금을 획득한 뒤 데이터가 없는 경우에만 스키마를
제거합니다.
