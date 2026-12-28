# 브래킷 계획 실행

`bracketrun`은 Factortrail의 승인된 `bracket-plan/v1` 계획을 읽고
KIS 모의(VTS) REST 호가로 KRX 정규장 진입을 모의 판정합니다. 현재 승인
목록에서 주문 클레임이 없는 계획을 `would_enter` 또는 `wait`로 판정합니다.
승인 목록의 계획을 실제로 모의 계좌에 전송하려면 `-send` 모드를 사용합니다.

## 설정과 실행

다른 fillwire 설정과 같은 TOML에 `[bracket]`을 둘 수 있습니다.
`account`는 정확히 `kis_mock`이어야 합니다. `enabled`의 기본값은 `false`이며
`true`일 때만 Factortrail을 조회합니다. `-dry-run` 또는 `-send`를 명시합니다.

```toml
[bracket]
account = "kis_mock"
enabled = false
send_enabled = false
factortrail_url = "https://factortrail.example"
token_file = "/run/secrets/bracket-plans-token"
# calendar_file = "/etc/fillwire/market-tap-calendar.json"
# journal_dsn_env = "BRACKET_JOURNAL_DSN"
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
있으며, 설정을 함께 주어도 토큰·거래일 파일을 읽거나 HTTP를 호출하지 않습니다.
Factortrail 조회에서 `-config`를 생략하면 `fillwire.toml`을 사용합니다.
기본값은 한 회차 실행입니다. Factortrail에서 반복하려면 `-loop`를 추가합니다.
각 회차를 마친 뒤 1초 쉬며 SIGTERM이나 Ctrl-C로 종료합니다.

`calendar_file`은 Fillwire의 거래일 JSON입니다. KRX 정규장에만 호가를
조회하며 `kr_closed`와 `kr_sessions`의 휴일·변경 시간을 적용합니다.
설정을 생략하면 기존 승인·만료 검증은 동작하고, 계획의 호가 판정은
`wait reason=calendar_unavailable`로 출력됩니다.
파일을 설정할 때는 `KIS_MOCK_APP_KEY`, `KIS_MOCK_APP_SECRET`, `REDIS_URL`도
설정합니다. 토큰은 모의 앱 키 전용 Redis 캐시에서 읽습니다. 캐시에
유효한 토큰이 없으면 그 회차에 해당 종목은 기다립니다. 토큰 발급 요청은
없습니다. Redis 연결은 `rediss://` 또는 루프백의 `redis://`를 사용합니다.

호가 요청은 VTS의 `FHKST01010200` GET에 시장 코드 `J`를 사용합니다.
검증을 통과한 계획의 종목만 조회하며 같은 회차에서 같은 종목은 한 번 읽습니다.
기존 모의 REST 클라이언트와 같은 초당 한 요청 제한을 사용합니다.
열 단계 중 잔량이 있는 최우선 매도·매수호가를 사용합니다. 교차·잠김,
잘못된 레벨, 한쪽 호가 누락, 유효하지 않은 시각은 거부합니다.
브로커의 `aspr_acpt_hour`와 `output1` 또는 `output2`의
`stck_bsop_date`를 KST 시각으로 해석합니다. 날짜가 없으면 AT hk 8411의
응답일·전일 보정 규칙을 적용하며, 브로커의 시각 필드는 필수입니다.
회차 사이에 호가를 재사용하지 않습니다.

진입 조건 `none`과 `ask_at_or_below` 모두 판정할 때 **0초 이상 5초 이하**인
정규장 호가에서 매도호가 ≤ 진입가, 매수호가 > 손절가를 만족해야 합니다.
GET 이후 로컬 시각으로 만료와 신선도를 다시 계산합니다.
로컬 시각보다 앞선 호가는 거부하며, 고정 시계 오차 한도인 2초가 지나기
전에 계획이 만료되면 `entry_expiry_skew`로 기다립니다.
검증된 계획에서는 목표가를 KRX 호가 단위로 올림하고, 정수 매수호가가
손절 조건을 충족하는 상한으로 손절가를 내림합니다. 이 두 값을
`target_price`, `stop_price`에 표시합니다. 값은 승인된 계획에서 계산합니다.

승인 목록에 이미 클레임이 있는 버전은 `wait reason=claimed_version_not_judged`를
출력합니다. 그 버전은 호가나 주문 상세·체결을 조회하지 않습니다.

출력은 입력 순서로 계획마다 한 줄입니다. 모의 판정에는 계획 SHA-256과
닫힌 `reason` 코드가 붙으며, 호가 시각과 가격을 확보했으면 함께 출력합니다.
계획 검증에서 막히면 `refused`와 사유를 출력합니다. 목록이나 저널에 더
새로운 버전이 있으면 이전 버전을 거부하고, 목록에 같은 버전의 서로 다른
내용이 있으면 모두 거부합니다. 개별 거부는 정상 판정입니다. 파일, API 또는
저널 오류는 종료 코드 1, 잘못된 명령줄 옵션은 종료 코드 2입니다.
응답의 `next_cursor`를 따라 모든 페이지를 읽으며, 끝까지 읽지 못하면 실패합니다.

### 저널 기록

`journal_dsn_env`에 실행 저널 Postgres DSN이 들어 있는 환경 변수 이름을 넣으면
Factortrail에서 읽은 판정을 저널에 기록합니다. 생략하면 기록하지 않습니다.
`-plans`로 읽은 로컬 파일은 승인 목록이 아니므로 기록하지 않습니다.
마이그레이션은 미리 적용해야 합니다.

- 진입 대기가 가능한 계획 버전은 `plans_seen`에 ID, 버전, 해시, 만료 시각을 한 번 기록합니다.
  이후 같은 버전의 내용이 기록된 해시와 다르면 거부합니다.
- 목록에서 클레임이 확인된 버전은 `dry_run_decisions`에
  `claimed_version_not_judged`를 버전당 한 번 기록합니다. 클레임은 존재 여부만 확인합니다.
- 진입 없이 끝난 버전은 `plan_events`에 이유를 기록하고 `ended`로 출력합니다.
  끝난 버전은 다시 목록에 나와도 진입 판정 대상에서 제외됩니다.
  - 새 버전이 나오면 바로 `entry_superseded`입니다.
  - 만료 시각까지 2분 넘게 남았는데 승인 목록에 없으면 `entry_cancelled`입니다.
  - 만료 시각이 2분 이상 지나면 `entry_expired`입니다. 그 전에 취소됐더라도 이때
    처음 확인하면 만료로 기록합니다.
  - 만료 시각 앞뒤 2분 안에는 시계 차이 때문에 취소와 만료를 구분할 수 없어
    기록하지 않고 다음 실행에서 판정합니다.
- 계획 등록과 진입 종료는 회차마다 트랜잭션 하나로 커밋합니다.
  호가 조회는 트랜잭션 밖에서 진행합니다. 회차의 모의 판정은
  `dry_run_decisions`에 한 번의 INSERT로 추가합니다. 판정 기록에 실패하면
  그 회차의 출력을 생략하며 이미 커밋된 계획 등록과 진입 종료는 유지합니다.
- Factortrail 응답의 어느 한 페이지라도 `read_at`과 이 호스트의 시각이 2분 넘게
  다르면 아무것도 기록하지 않고 종료 코드 1로 끝납니다. 시계가 어긋나면 목록에서 빠진 계획을
  취소로 볼 수 없기 때문입니다.
- 모의 판정은 `claims`, `outcomes`, `plan_execution_report`의 실행 상태를 변경하지 않습니다.

v1의 운영 조건은 다음과 같습니다.

- 저널 DSN 하나에는 Factortrail 설치 하나만 연결합니다. 다른 설치의 계획은 목록에
  없으므로 취소로 기록되고 되돌릴 수 없습니다. `factortrail_url`을 다른 설치로
  바꾸려면 새 저널 DB를 사용합니다. 코드는 이를 검사하지 않습니다.
- 원격 DB의 DSN에는 `sslmode=verify-full`을 지정해야 합니다. 생략하면 서버 인증서를
  확인하지 않으며 평문 연결로 바뀔 수도 있습니다. 코드는 이를 강제하지 않습니다.

## KIS 모의 주문 전송

`bracketrun -send -config /path/to/fillwire.toml`은 `kis_mock`, KRX 지정가
주문만 지원합니다. `enabled = true`와 `send_enabled = true`, `calendar_file`,
`journal_dsn_env`가 필요합니다. 마이그레이션을 먼저 적용하고 직접 Postgres
연결을 사용합니다. KIS 모의 키·계좌·Redis 설정은 기존 KIS 모의 주문
클라이언트와 같습니다. `-send`는 계속 실행되며 `-plans`, `-loop`,
`-dry-run`과 함께 사용할 수 없습니다.

- 진입에는 dry run과 같은 호가·정규장·만료 조건을 적용합니다. 진입과 청산
  모두 고정 주문 한도 내에서 처리하므로 전체 수량의 목표 주문이 한도를
  넘는 계획은 진입을 보류합니다.
- 실행기 한 개만 저널을 소유할 수 있습니다. 저널의 모의 계좌 연결은 첫 주문
  클레임과 같은 트랜잭션에서 커밋됩니다. `9561` 트랜잭션 잠금으로 진입 종료 기록과 클레임을
  직렬화하고, 클레임 커밋이 확인된 뒤에만 POST를 한 번 호출합니다.
  커밋 중 호가·정규장·만료 조건을 벗어나면 전송 없이 클레임을 종료합니다.
- KIS 일별 주문 조회 `VTTC0081R`에서 주문번호, 주문일, 종목, 방향, 수량,
  가격이 일치하는 건만 체결 증거로 사용합니다. 지점번호가 양쪽에 있으면
  일치해야 합니다. 취소 접수만으로는 취소가 확정되지 않습니다.
  조회 행이 비어 있거나 일치하지 않으면 상태를 확정하지 않습니다.
  취소를 기다리는 동안에도 주문당 조회 간격은 최소 10초입니다.
  재시작 시 이전 실행에서 확인한 주문번호의 첫 조회는 10초 뒤에 합니다.
  KIS가 취소를 명시적으로 호출 제한으로 거절하면, 같은 주문의 미결 상태를
  새 조회에서 다시 확인한 뒤에만 제한된 횟수만큼 재시도합니다.
- 타임아웃, 전송 결과 기록 전 중단 등으로 결과가 불명확하면 재전송하지 않습니다.
  KIS 주문번호가 없는 클레임은 저널에 미확정으로 남깁니다. 운영자가 아래 절차로 KIS 주문번호를
  연결할 때까지 해당 계획에서 추가 주문을 보내지 않습니다.
  승인 목록에서 빠진 계획은 새 진입을 막고 대기 중인 진입 주문의 취소를 시도합니다.
- 목표 주문은 진입 주문이 종료된 것으로 조회되고 체결 수량이 확인된 뒤
  해당 수량만 매도합니다. 승인 계획의 `auto_stop`이 `true`이면 손절 조건
  도달 시 `stop_latched`를 추가합니다. 생략하거나 `false`이면
  `stop_manual`을 기록하고 손절 매도는 전송하지 않습니다.
  자동 손절은 미결 진입·목표 주문의 종료를 조회로 확인한 뒤 남은 수량을
  매도합니다. 손절 한도가는 매수호가와 계획 손절가 중 낮은 값을 KRX
  호가 단위에 맞춰 내립니다. 재시작 시 진입 클레임의 승인 계획과 저널의
  손절 이벤트를 사용합니다.
- 호가와 주문 조회는 같은 KIS 모의 REST 클라이언트와 앱 키 전용 액세스
  토큰 캐시를 사용합니다. 웹소켓 승인 키와 테이프는 사용하지 않습니다.

### 미확정 주문 복구

1. 저널을 쓰는 `-send` 프로세스를 정상 종료합니다. 모의 계좌 주문 내역에서
   클레임에 해당하는 주문번호를 확인합니다.
2. 동일한 모의 계좌와 실행 저널 설정으로
   `bracketrun -reconcile CLAIM_UUID -order-number NUMBER -config /path/to/fillwire.toml`을
   실행합니다. `enabled`와 `send_enabled` 설정을 확인하고 전송 모드와 같은
   저널 잠금을 사용합니다. 이 명령은 주문 조회와 저널 추가 기록만 수행합니다.
   같은 번호를 다른 클레임이 사용 중이거나, 주문일·종목·방향·수량·가격·전송
   가능 시각이 맞지 않거나, 서로 다른 조회 행이 있으면 연결을 거부합니다.
3. `-send`를 다시 시작합니다. 조회로 확인한 상태와 체결 수량에서 자동 관리를
   이어갑니다. KIS에서 정확한 주문을 확인할 수 없으면 미확정 상태로 유지합니다.

실행기 세션은 Postgres TCP keepalive와 전송 응답 시간 제한을 세션 수준에서
설정합니다. 네트워크 단절을 감지하면 Postgres가 세션과 잠금을 해제합니다.
DB 운영자는 잠긴 실행기의 PID를 아래 조회로 식별할 수 있습니다. 수동으로
세션을 종료하기 전에 기존 송신 프로세스가 완전히 중지되었음을 확인합니다.
실행기가 살아 있거나 전송 중일 수 있으면 세션을 해제하지 않습니다.
[PostgreSQL TCP 설정](https://www.postgresql.org/docs/current/runtime-config-connection.html#RUNTIME-CONFIG-CONNECTION-TCP)

```sql
SELECT a.pid, a.client_addr, a.state, a.backend_start
FROM pg_locks AS l
JOIN pg_stat_activity AS a USING (pid)
WHERE l.locktype = 'advisory' AND l.granted
  AND l.classid = 9561 AND l.objid = 1 AND l.objsubid = 2
  AND a.datname = current_database()
  AND a.application_name = 'fillwire-bracketrun-sender';
```

## 컨테이너로 실행

fillwire 이미지에는 `/usr/local/bin/bracketrun`이 들어 있습니다. 이미지의
ENTRYPOINT는 `fillwire`이므로 `--entrypoint`로 명령을 바꿔 실행합니다.
아래 경로와 이미지 이름은 예시입니다.

컨테이너에 마운트할 `fillwire.toml`의 `[bracket]`은 다음과 같이 둡니다.
`-dry-run -loop`에는 `account`, `enabled`, `factortrail_url`과 토큰 설정
(`token_file` 또는 `token_env` 중 하나)이 필요합니다. 모의 호가와 거래일
판정도 하려면 `calendar_file`을 설정합니다. `journal_dsn_env`는 dry-run 결과를
저널에 기록할 때만 설정합니다. 이 값을 설정하면 dry-run도 저널 DB에 연결합니다.

```toml
[bracket]
account = "kis_mock"
enabled = true
send_enabled = false
factortrail_url = "https://factortrail.example"
token_file = "/run/secrets/bracket-plans-token"
calendar_file = "/etc/fillwire/market-tap-calendar.json"
journal_dsn_env = "BRACKET_JOURNAL_DSN"
```

`-send`를 사용하려면 위 키에 더해 `send_enabled = true`와
`journal_dsn_env`가 필요합니다. 먼저 `send_enabled = false`인 상태로 dry-run
출력의 판정을 확인하고, 그 결과를 검토한 뒤에만 `send_enabled = true`로
바꿉니다. `-reconcile`도 `enabled = true`, `send_enabled = true`,
`account = "kis_mock"`, `journal_dsn_env`가 필요합니다. `-reconcile`은
복구 경로라 `calendar_file`을 읽지 않습니다.

`calendar_file`과 `token_file`에는 호스트 파일 경로가 아니라 컨테이너 안의
마운트 대상 경로를 씁니다. 아래 예에서 호스트의
`/srv/example/market-tap-calendar.json`은 컨테이너의
`/etc/fillwire/market-tap-calendar.json`으로, 호스트의
`/srv/example/bracket-plans-token`은 컨테이너의
`/run/secrets/bracket-plans-token`으로 보입니다.

```sh
# 1단계: 주문 없이 판정만 확인합니다.
docker run --rm --network host \
  --entrypoint /usr/local/bin/bracketrun \
  --mount type=bind,source=/srv/example/fillwire.toml,target=/etc/fillwire/fillwire.toml,readonly \
  --mount type=bind,source=/srv/example/market-tap-calendar.json,target=/etc/fillwire/market-tap-calendar.json,readonly \
  --mount type=bind,source=/srv/example/bracket-plans-token,target=/run/secrets/bracket-plans-token,readonly \
  -e KIS_MOCK_APP_KEY -e KIS_MOCK_APP_SECRET -e KIS_MOCK_ACCOUNT_NO -e REDIS_URL -e BRACKET_JOURNAL_DSN \
  fillwire:<tag> -dry-run -loop -config /etc/fillwire/fillwire.toml

# 2단계: 1단계의 판정을 확인한 뒤에만 전송합니다.
# 확인 후 fillwire.toml의 [bracket] send_enabled를 true로 바꿉니다.
docker run --rm --network host \
  --entrypoint /usr/local/bin/bracketrun \
  --mount type=bind,source=/srv/example/fillwire.toml,target=/etc/fillwire/fillwire.toml,readonly \
  --mount type=bind,source=/srv/example/market-tap-calendar.json,target=/etc/fillwire/market-tap-calendar.json,readonly \
  --mount type=bind,source=/srv/example/bracket-plans-token,target=/run/secrets/bracket-plans-token,readonly \
  -e KIS_MOCK_APP_KEY -e KIS_MOCK_APP_SECRET -e KIS_MOCK_ACCOUNT_NO -e REDIS_URL -e BRACKET_JOURNAL_DSN \
  fillwire:<tag> -send -config /etc/fillwire/fillwire.toml

# 3단계: 운영자가 확인한 KIS 모의 주문번호를 미확정 클레임에 연결합니다.
docker run --rm --network host \
  --entrypoint /usr/local/bin/bracketrun \
  --mount type=bind,source=/srv/example/fillwire.toml,target=/etc/fillwire/fillwire.toml,readonly \
  --mount type=bind,source=/srv/example/bracket-plans-token,target=/run/secrets/bracket-plans-token,readonly \
  -e KIS_MOCK_APP_KEY -e KIS_MOCK_APP_SECRET -e KIS_MOCK_ACCOUNT_NO -e REDIS_URL -e BRACKET_JOURNAL_DSN \
  fillwire:<tag> -reconcile 00000000-0000-0000-0000-000000000001 -order-number 1234567890 -config /etc/fillwire/fillwire.toml
```

- 반드시 `-dry-run -loop`로 먼저 실행하고, 출력의 판정(`would_enter`, `wait`,
  `refused`)을 확인한 뒤 `-send`를 실행합니다. `-send`는 계획 전송을 시작하므로
  dry-run 없이 바로 쓰지 않습니다.
- 설정 파일(`fillwire.toml`), 거래일 파일(`market-tap-calendar.json`)과
  토큰 파일은 읽기 전용 마운트로 넘깁니다. 설정 파일 안의 파일 경로는
  컨테이너 안에서 보이는 절대 경로로 씁니다.
- 비밀값은 파일이나 명령줄에 직접 쓰지 않습니다. 환경 변수는 `-e 이름`처럼
  이름만 넘기고 값은 호스트 환경에서 가져옵니다. 토큰을 파일로 두는 경우
  `token_file`이 가리키는 컨테이너 경로와 마운트의 `target`을 일치시킵니다.
  예: `--mount type=bind,source=/srv/example/bracket-plans-token,target=/run/secrets/bracket-plans-token,readonly`
- 이미지는 `nonroot`(uid 65532)로 실행됩니다. 마운트하는 설정, 거래일, 토큰 파일은
  uid 65532가 읽을 수 있어야 합니다. 소유자만 읽는 0600 파일은 컨테이너에서
  `Factortrail 토큰 파일을 읽을 수 없습니다`로 실패합니다.
- `--network host`는 Redis와 저널 DB가 호스트 루프백에 있을 때 필요합니다. 컨테이너 안의
  `127.0.0.1`은 컨테이너 자신을 가리키므로 기본 브리지 네트워크에서는 도달하지 못합니다.
- 저널 하나에는 실행 중인 인스턴스를 하나만 둡니다. 같은 저널을 쓰는 컨테이너를
  여러 개 띄우지 않습니다.
- `-reconcile CLAIM -order-number NUMBER`의 `CLAIM`은 미확정 클레임 UUID이고
  `NUMBER`는 운영자가 확인한 KIS 모의 주문번호입니다. 같은 설정과 저널 연결로
  실행하며, `KIS_MOCK_ACCOUNT_NO`를 포함한 같은 `-e` 목록과 `--network host`를
  씁니다. 계좌 번호가 없으면 `-send`와 `-reconcile`은 KIS 모의 설정 오류로
  종료합니다.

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
해시를 만듭니다. `auto_stop`을 전달하면 그 불리언 값도 해시에 포함합니다.
필드가 없으면 기존 계획과 같은 해시를 사용합니다. `version`은 1부터 2⁵³−1까지의 JSON 정수입니다.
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
계획만 등록되면 `armed`입니다. 진입 없이 끝난 버전은 `plan_events`에 따라
`expired` 또는 `cancelled`이며 `reason`에 이벤트 종류가 나옵니다. 결과가 없는 클레임 및 최신 결과가
`uncertain`인 클레임은 `uncertain`으로 표기합니다. 이후 우선순위는
손절 체결, 목표 체결, 손절 접수, 부분 체결, 목표 접수, 진입 체결,
진입 접수, 만료, 취소 및 거절입니다. 거절은 `cancelled`로 투영합니다.
동일 클레임에서 결과는 `observed_at`, 동률이면 `observation_id`로
정렬합니다. 수량과 평균가가 있는 가장 최근 관찰을 누적 체결값으로
사용합니다. 취소 확인은 결과가 `cancelled`이고 브로커 주문 ID가 있으며
증거가 비어 있지 않고, 대상 주문의 자체 관찰에 브로커 주문 ID가 없거나
확인의 ID가 대상의 최신 자체 ID와 같을 때만 반영합니다. ID를 비교할
때는 앞자리 0을 무시합니다. 반영된 취소 확인은 대상의 최신 자체 결과가
`filled` 또는 `expired`가 아니면 그 결과를 `cancelled`로 바꾸고, 대상의
자체 ID가 없으면 확인의 ID를 사용합니다. 체결 수량과 평균가는 대상의
자체 관찰과 반영된 확인 중 `observed_at`, `observation_id`가 가장 최근인
값을 쓰며, 취소 확인이 첫 체결 증거여도 반영하고 후속 관찰에 체결값이
없으면 이전 체결값을 유지합니다. 반영되지 않은 확인은 대상의 결과,
체결값, ID, 시각을 바꾸지 않으며 취소 클레임 자체 행은 그대로 남습니다.
뷰를 주문 결정이나 재전송에 사용하지 않습니다.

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
| `plans_seen` | 진입 대기가 가능한 계획의 ID, 버전, 해시, 만료 시각, 최초 기록 시각 |
| `plan_events` | 진입 없이 끝난 계획 버전의 ID, 버전, 이유(`entry_cancelled`, `entry_superseded`, `entry_expired`), 기록 시각 |
| `dry_run_decisions` | 회차별 진입 모의 판정, 닫힌 사유, 판정 시각, 확인한 호가, 가상 진입 수량·가격과 계획의 목표·손절가 |
| `claims` | 클레임 UUID, 계획 키, 단계, 순번, 결정적 주문 ID, 요청 JSON, 클레임 시각, 취소 대상 클레임 UUID |
| `outcomes` | 클레임별 관찰 ID, 결과, 브로커 주문 ID, 누적 체결 수량과 평균가, 증거 JSON, 관찰 시각 |

단계는 `entry`, `target`, `stop`, `cancel`입니다. 주문 ID는
`plan_id/version/leg/seq`를 UTF-8로 인코딩해 SHA-256으로 만든 소문자
16진수입니다. 순번은 0부터 시작할 수 있습니다. DB가 계획 버전,
단계, 순번의 중복을 막으며, 저장소는 중복 클레임에 사용 가능한 ID를
반환하지 않습니다. 향후 발신자는 주문 전 클레임 커밋을 확인해야 합니다.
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
저널 테이블 `INSERT`와 `SELECT`를 부여합니다.
애플리케이션을 롤백할 때 기존 저널을 보존합니다. Goose Down은 각
마이그레이션의 저널 테이블에 배타 잠금을 획득한 뒤 데이터가 없는 경우에만 스키마를
제거합니다.
