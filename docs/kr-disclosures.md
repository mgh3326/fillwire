# KR 장중 공시 수집기 (`fillwire kr-disclosures`)

hk 7714. 시장 전체 DART 공시를 장중 1분마다 읽어 auto_trader `public.market_events`에 새 공시만
한 번 씁니다. 근거: 2026-12-01 대한조선 단일판매ㆍ공급계약체결(접수번호 `20261201800134`, 접수
08:42)이 장중 DB에 들어오지 않았습니다. auto_trader DART 수집은 07:00/18:30 KST에만 돌고, 네이버
공시 수집기는 분봉 대상 종목만 읽기 때문입니다.

auto_trader 규칙의 출발점은 origin/main `128fbad`입니다.
`docs/agent-contracts/market-data-and-screener-contracts.md`의 hk 6408(공식 `list.json`, 접수번호
식별), hk 7434(`dsac001/search.ax` 접수 시각), hk 6968(최초 수신 시각) 절과
`app/services/market_events/{dart_helpers,normalizers,repository}.py`입니다.

기본값은 **비활성화**입니다. `-mode`를 주지 않으면(`off`) 아무 요청도 보내지 않고 0으로 끝납니다.

## 한 주기

1. **새 접수 찾기 (키 없음).** 공개 `dsac001/search.ax`(기간별 공시) 오늘 목록을 1쪽부터 읽습니다.
   이 목록은 최신순(2026-12-01 확인)이고, 행마다 접수번호·`HH:MM`·회사 고유번호가 있습니다. 어떤 쪽의
   마지막 행이 이미 아는 접수번호이거나, 서로 다른 접수번호가 첫 쪽이 선언한 건수(`txtCB`)에
   이르면 멈춥니다. 읽는 사이 새 공시가 붙으면 쪽 경계가 밀려 같은 행이 다음 쪽에 다시 나오므로,
   중복은 건수에 넣지 않습니다. 선언 건수 전에 빈 쪽·접수 행이 없는 쪽·읽기 실패가 오면 그 쪽을
   3번 시도하고, 그래도 안 되면 주기 실패로 둡니다. 목록 끝으로 읽지 않습니다(hk 7434). 99쪽 상한에
   닿았는데 끝나지 않았어도 주기 실패입니다. 쪽 사이 0.5초, 요청 시간 제한 15초입니다.
2. **걸러내기.** 다른 날짜 접수번호(앞 8자리 ≠ 오늘)는 건너뜁니다. 07:30에 전날 접수가 보이는
   경우입니다. auto_trader는 같은 날짜의 공식 행에만 시각을 붙이고, 그 날 수집이 이 행을 맡습니다.
   시작 시각 − `-startup-backlog`(기본 1시간)보다 이른 접수도 건너뜁니다(daily 실행 몫). 같은
   접수번호가 서로 다른 시각으로 나오면 시각을 버립니다(`read_dart_receipt_times_for_date`).
3. **저장 여부 확인(write).** 이미 `source='dart'`인 행이 있는 접수번호는 카테고리와 무관하게
   건드리지 않습니다. 접수번호가 식별자이기 때문입니다(hk 6408).
4. **공식 행 찾기(키 사용).** OpenDART `list.json` 오늘 1쪽(`page_count=100`, `sort=date`,
   `sort_mth=desc`)을 한 번 읽습니다. 거기 없는 접수는 회사 고유번호(`corp_code`)로 오늘 목록을
   읽습니다. 가장 오래 조회하지 않은 회사가 먼저이고(같으면 최신 접수 순), 주기당
   `-corp-lookups`(기본 10)회까지입니다. 그래서 조회가 계속 실패하는 회사가 다른 회사를 막지
   않습니다. 회사 목록을 읽었는데도 없는 접수는 `-max-misses`(기본 10)주기 뒤 버립니다.
   dsac001이 list.json보다 먼저 올릴 수 있어서 바로 버리지 않습니다. 새 접수가 없는 주기에는 키
   호출이 없습니다.
5. **쓰기.** 공식 행에 접수 시각을 붙여(`join_receipt_times`) 그 응답 시각으로 행을 한 번 만들고
   넣습니다. 쓰기가 실패하면 그 행은 쓰기 대기열에 남습니다. 대기열은 날짜와 상관없이 유지되고,
   매 주기 dsac001을 읽기 **전에** 먼저 다시 씁니다. 그래서 dsac001이 실패해도, 날짜가 바뀌어도
   (19:59에 받고 다음 날 07:00에 쓰기) 그대로 들어갑니다. 키 호출을 다시 하지 않고,
   `first_received_at`은 처음 응답 시각으로 남습니다. 공식 응답이 돌려준 접수는 누락으로 세지
   않으므로, DB 장애가 길어도 버려지지 않습니다. 대기열은 프로세스 메모리에 있으므로, 재시작하면
   그 행은 auto_trader daily 실행이 맡습니다.

## 행 (auto_trader `normalize_dart_disclosure_row`와 같음)

| 열 | 값 |
|---|---|
| `source`, `source_event_id` | `dart`, 접수번호 |
| `category` | `classify_dart_category`(실적 키워드면 `earnings`, 아니면 `disclosure`) |
| `market`, `country` | `kr`, `KR` |
| `symbol` | `list.json`의 `stock_code`가 `[0-9A-Z]{6}`이면 그 값. 비어 있으면 NULL이고 `raw_payload_json.symbol_resolution_reason`은 `registry_unavailable`(이름이 비면 `no_registry_match`). fillwire는 corpCode 레지스트리를 읽지 않고, auto_trader daily 실행이 채웁니다. NULL은 그 값을 지우지 않습니다 |
| `company_name`, `title` | `corp_name`, `report_nm` |
| `event_date` | 공식 접수일 |
| 접수 시각과 정밀도 | 시각이 있으면 `raw_payload_json.rcept_dt = "YYYY-MM-DD HH:MM:00"`이고 `published_*`는 모두 NULL입니다. 이 행은 `disclosure_timing`이 분 정밀도(`dart_receipt_time`)로 읽습니다. 시각이 없으면 `published_date` = 접수일, `published_precision = 'date'` |
| `group_key` | `dart:<corp_code>:<정정 태그와 공백을 뺀 보고서명>` |
| `source_url` | `https://dart.fss.or.kr/dsaf001/main.do?rcpNo=<접수번호>` |
| `first_received_at` | 공식 행 응답을 받은 직후의 우리 시계(hk 6968) |
| 그 밖 | `source_timezone='Asia/Seoul'`, `time_hint='unknown'`, `status='released'`. 나머지는 DB 기본값 또는 NULL |

`raw_payload_json`은 공식 행 그대로입니다(시각을 붙이면 `rcept_dt`만 바뀝니다).

## 쓰기 경로 (hk 7714 ESC 답 A, AT 쪽은 hk 7715)

`at_marketdata_writer`를 상속한 전용 로그인으로 씁니다(시세 writer 계약 hk 7488). 공시 한 건은
트랜잭션 하나입니다.

1. `pg_advisory_xact_lock`으로 auto_trader `_align_dart_identity`와 같은 키를 잡습니다:
   `blake2b(digest_size=8)("dart-identity\0<접수번호>")`, 부호 있는 big-endian.
2. `source='dart' AND source_event_id=<접수번호>` 행이 있으면 아무것도 하지 않습니다.
3. `INSERT ... ON CONFLICT (source, category, market, source_event_id) WHERE source_event_id IS NOT NULL DO NOTHING`.

`UPDATE`는 없습니다. 같은 행을 auto_trader 07:00/18:30 실행이 나중에 갱신하는 것은 그쪽 규칙이고,
`first_received_at`은 거기서도 삽입 때만 씁니다. 필요한 권한은 `public.market_events`의
SELECT·INSERT와 `market_events_id_seq` USAGE입니다(hk 7715). 그 권한이 배포되기 전에는 write
모드의 저장 여부 조회가 `SQLSTATE 42501`로 실패하고, 주기마다 `failures.store`로 세어지며 아무것도
쓰지 않습니다.

## 키·요청 예산

- 키는 `OPENDART_API_KEY` 환경 변수로만 받습니다(auto_trader `settings.opendart_api_key`와 같은
  이름). 쿼리 문자열에만 들어가고, 오류와 로그에는 닫힌 코드(`http_4xx`, `http_5xx`, `quota`,
  `timeout`, `transport`, `bad_response`)와 우리 문장만 남습니다. Go `*url.Error` 문장은 URL을
  담으므로 쓰지 않습니다.
- `020`(요청 제한)은 1초, 2초 뒤 두 번 재시도합니다(auto_trader `_request`).
- 키 호출 사이 최소 0.2초이고, KST 하루 `-daily-calls`(기본 3000) HTTP 시도까지입니다(재시도 포함).
  횟수는 `-budget-file`(필수)에 KST 날짜와 키 지문(키 해시의 앞 16자, 키 자체는 아님)별로 남습니다.
  매 시도 전에 `<파일>.lock` flock을 잡은 **뒤** 시계를 읽고, 파일을 읽고 늘려서 원자적으로
  바꿔 씁니다. 파일에 이미 더 늦은 KST 날짜가 있으면(프로세스 사이 시계 차이) 그 날짜로 셉니다.
  날짜를 앞으로 되돌리지 않습니다. 파일 형식은 `{"format":"fillwire-kr-disclosures-budget/1","keys":{...}}`입니다.
  이 형식이 아닌 파일(다른 프로그램의 JSON, 빈 파일, 모르는 필드)은 건드리지 않고 호출을 거절합니다. 그래서 같은 날 재시작해도
  횟수가 이어지고, 같은 파일을 쓰는 fillwire 프로세스끼리 한도를 나눠 씁니다. 파일을 읽거나 쓰지
  못하면 호출하지 않습니다(`failures.budget`). 컨테이너에서는 재시작에도 남는 볼륨에 두어야 합니다.
  auto_trader 쪽 호출은 이 파일에 들어가지 않습니다.
  OpenDART 키 한도는 하루 20,000건이고 auto_trader와 함께 씁니다. 예상 사용량은 새 공시가 있는
  분마다 1회(오늘 1쪽)에 회사 조회를 더한 만큼입니다.
- `opendart.fss.or.kr`는 TLS 1.2 RSA 키 교환(`AES128-GCM-SHA256`)만 받습니다(2026-12-01 확인).
  Go 1.22부터 기본 목록에서 빠진 이 묶음을 키 클라이언트에만 명시합니다. ECDHE가 먼저입니다.
- dsac001은 키가 없고, auto_trader 수집기와 같은 브라우저 User-Agent를 씁니다.

## 실행

```sh
fillwire kr-disclosures -mode dry -budget-file STATE/opendart-budget.json                     # 로그만
fillwire kr-disclosures -mode shadow -out FILE.jsonl -budget-file STATE/opendart-budget.json  # 넣을 행을 JSONL로
KR_DISCLOSURES_WRITER_DSN=... fillwire kr-disclosures -mode write -budget-file STATE/opendart-budget.json
```

| 옵션 | 기본 | 뜻 |
|---|---|---|
| `-interval` | `1m` | 주기(30초 이상) |
| `-active` | `07:00-20:00` | KST 실행 창(시작 포함, 끝 제외) |
| `-startup-backlog` | `1h` | 시작 때 이보다 이른 접수는 daily 실행 몫 |
| `-corp-lookups` | `10` | 주기당 회사 조회 수(1–50) |
| `-max-misses` | `10` | 공식 목록에 없는 접수를 버리기까지의 주기(1–60) |
| `-daily-calls` | `3000` | KST 하루 키 HTTP 시도(1–10000) |
| `-budget-file` | (필수) | KST 하루 시도 횟수를 재시작·프로세스 사이에 잇는 파일. `-out`과 같은 파일이거나 그 `.lock`이면 거부 |

주기마다 `DART intraday cycle` 로그에 요약(`scraped`, `new`, `inserted`, `already_present`,
`already_stored`, `timed`, `date_only`, `other_day`, `before_window`, `not_in_official_list`,
`pending`, `awaiting_store`, `list_calls_today`, `failures`)을 남깁니다. 공급자와 DB 실패는 세고 다음 주기에
다시 시도합니다. 프로세스를 끝내는 것은 신호뿐입니다. 종료 코드: 설정 거부 `2`, write 역할 검사
실패 `1`.

## 범위 밖

- **네이버 공시:** hk 7714는 네이버 시장 전체 공시 피드도 요청했습니다. 그런 엔드포인트를 찾지
  못했습니다. auto_trader hk 6777은 종목별 `m.stock.naver.com/api/stock/{symbol}/disclosure`만
  읽고, `stock.naver.com/api/domestic/news/list`는 `MAINNEWS|FLASHNEWS|RANKNEWS`만 받습니다.
  운영 결정(ESC 답)에 따라 이 수집기는 DART만 다룹니다.
- 정정 묶음 외의 구조화 값(hk 6582 자본 이벤트), 레지스트리 심볼 해석, 수집 파티션
  (`market_event_ingestion_partitions`)은 auto_trader daily 실행이 맡습니다.
- 스케줄러·배포 등록.

## 시험

`internal/krdisclosure`의 시험은 기록한 dsac001 응답(`testdata/dsac001_20261201_p*.html`, 2026-12-01
09:47 KST)과 OpenDART 문서 형식의 `list.json` 고정 응답을 씁니다(`testdata/README.md`).
PostgreSQL 시험은 CI의 일회용 서비스에서만 돌고(`.github/workflows/ci.yml`), 표는
auto_trader 모델에서 옮긴 `testdata/market_events.sql`입니다. hk 7488 스냅샷에
`public.market_events`가 들어오면 `TestColumnsMatchSnapshotWhenExported`가 writer 열과 고정 표를
그 스냅샷과 대조합니다.
