# Minute-bar source pool (`internal/sourcepool`)

hk 7499. Decision: auto_trader `decision/2026-11-30/at-market-data-to-fillwire`
§1–10 (market data collection moves to fillwire; sockets write, REST fills;
every bar records its source; venues and sessions never mix). Operator
2026-11-30: use KIS, Kiwoom, NH and KB together as primary sources, sharded by
symbol or date with goroutines.

§9–10 set the cutover bar as per-market quality (coverage against expected
bars, post-close latency, accuracy against the exchange's REST confirmed
values, gap recovery). The equivalence gate measures whether a candidate
broker reproduces the reference series for a pool (`coverage`) before it can
serve that pool.

This is a library. Nothing in `fillwire serve` starts it. The KR and US minute
writers (hk 7492/7493) and the chart API (hk 7490) wire it in, behind a
`[source_pool]` table that is off by default (`sourcepool.Config`).

## Pools

A pool is one (market, venue, session). A source never serves bars of two
pools in one item, and every item names its pool and venue.

| Pool | Market | Venues (marketminute codes) |
|---|---|---|
| `krx_regular` | kr | `KRX` |
| `nxt` | kr | `NTX` |
| `us_regular` | us | `NASD`, `NYSE`, `AMEX` |
| `us_day` | us | `BAQ`, `BAY`, `BAA` (KIS day-market codes) |
| `us_pre` | us | `NASD`, `NYSE`, `AMEX` (premarket minutes, US_PRE; only KIS declares it) |
| `us_post` | us | `NASD`, `NYSE`, `AMEX` (aftermarket minutes, US_POST; only KIS declares it) |

## Sources

Each source declares the pools it can serve, whether it reads a live or a
mock host, and the `ratebudget.Provider` it spends. `sourcepool.NewLimiter`
builds one limiter from those budgets. Every adapter pins its host and paths
with `sourcepool/guard`: the built request is checked again right before it
is sent, a 3xx answer is refused and never followed, and a refused request
never reaches the transport.

| Source | Package | Host | Pools | Read | Label | Default budget |
|---|---|---|---|---|---|---|
| KIS (baseline reference) | `kissource` | live only (derived from the reader's host) | all six | existing `marketminute` reader: `FHKST03010200`, `HHDFS76950200`, day-market codes | bar start (evidenced) | 20/s, as market-tap |
| Kiwoom | `kiwoomchart` | `https://api.kiwoom.com` | `krx_regular`, `nxt` (nxt: `stk_cd` `<symbol>_NX`) | `POST /api/dostk/chart`, api-id `ka10080` (minute) and `ka10081` (daily) only | taken as start, **unverified** | 1/s provider, 0.5/s per TR (the contract's 2 s pace) |
| KB | `kbchart` | `https://developer.kbsec.com:32484` | `krx_regular`, `us_regular` (NASD only) | `POST /api/v1/ivs11560` (통합차트 IVS11560), `POST /api/v1/gsc10060` (GSC10060, US minutes) | KR 360-minute reach; US start evidenced 2026-12-14, KR start unverified | 1/s (no published rate) |
| NH PLUG | `nhchart` | `https://moapi.nhplug.com:8443` (default mock), `https://api.nhplug.com:8443` (opt-in live) | `krx_regular`, `nxt`, `us_regular` (live only) | `POST /krstock/quote/v1/period` (`gubun=5`), `POST /gbstock/quote/v1/period` (`gubun=2`, live only) | taken as start, **unverified** | 1/s |
| Toss | `tosschart` | `https://openapi.tossinvest.com` | `us_regular` | `GET /api/v1/candles?interval=1m` | bar end (evidenced), moved to start | 2/s |
| Alpaca (comparison only) | `alpacachart` | `https://data.alpaca.markets` | `us_regular`, `us_pre`, `us_post` | `GET /v2/stocks/{symbol}/bars` (`timeframe=1Min`, `feed=sip`, `adjustment=raw`, `next_page_token`) | bar start (evidenced by the API shape), 15-minute delay | 3/s (provider limit unverified) |

### Alpaca: comparison only

`alpacachart` reads Alpaca's SIP minute bars with the paper data key pair
(`ALPACA_PAPER_API_KEY`, `ALPACA_PAPER_API_SECRET`, sent as
`APCA-API-KEY-ID` and `APCA-API-SECRET-KEY`). It is registered only for
`minute-backfill probe` and `minute-backfill gate` (`--source ALPACA`, US
pools). It never reads a token cache and is refused by `minute-backfill run`
(`--verified ALPACA:...` returns `ErrComparisonOnly`) and by the chart API's
equity gate, so no path writes its bars. Bars that ended less than 15 minutes
before the request are never returned. Feed and adjustment are fixed to `sip`
and `raw`; `iex` is a single venue and is not used.

All non-KIS adapters are off until their `Enabled` field is set, and that
gate is checked when a request is dispatched, not when the source is built.

### Kiwoom: the live read-only contract, mirrored

auto_trader's "Kiwoom Live Read-Only Market Data (Stage 1)" contract
(`docs/agent-contracts/broker-and-ledger-contracts.md`,
`app/services/brokers/kiwoom/live_market_data.py`) is the only permission to
touch `api.kiwoom.com`, which also serves orders. The Go port keeps every
guard and narrows one:

- dispatch-time enable gate, default off;
- api-id allowlist `ka10080`/`ka10081` (the Python client also allows
  `ka10082`/`ka10083`), checked before a token is read;
- host and path pinned and re-checked on the built request;
- redirects off;
- no account number anywhere, and `TestPackageNamesNoAccountOrOrder` fails
  the build if an account or order TR, path or setting name appears in the
  package.

### Tokens: read, never issued here

No adapter issues a token. Each takes a read-only token source from its
caller, the way `marketminute` takes the KIS token from Redis or gatewayd
`/fetch`. Shared issuance stays with gatewayd: `internal/quote`'s contract
test forbids OAuth issuance outside its file-scoped exceptions. One of them
is `cmd/minute-backfill`, which issues in-memory Kiwoom and KB tokens for the
research backfill when no managed token is configured (hk 8896; see the
README). Running Kiwoom live or KB in a writer still needs gatewayd providers
for them (follow-up); the KB provider reads `KB_APP_KEY` and
`KB_APP_SECRET`.

Prices are requested unadjusted (`upd_stkpc_tp=0`) and the direction sign
Kiwoom puts in front of prices (`"-78800"`) is dropped.

#### Kiwoom NXT (`nxt` pool)

The `nxt` pool is requested with the same `ka10080` chart and the symbol
suffixed `_NX` (`stk_cd` `005930_NX`); a `krx_regular` item still sends the
bare code. The suffix comes from a live read-only probe on 2026-12-14
(design session, `ka10080`, `tic_scope` 1, `upd_stkpc_tp` 0, `base_dt`
20261214): `005930_NX` returned 430 rows, 08:00–15:19 KST; `005930` returned
the KRX session 09:00–15:30; `005930_AL` (SOR, out of scope) returned
08:00–15:30. Against the stored KIS NTX 1m rows, the `_NX` rows matched on
232 of 233 overlapping minutes for close and volume with no time shift (a
±60 s shift matched about 35%). The response parsing is shared with KRX.

Declaring `nxt` does not turn NXT on. Kiwoom serves the pool only through a
passed gate entry for `KIWOOM` `nxt` backed by a passing report, the same as
`krx_regular`. This change does not amend auto_trader's Kiwoom contract, and
it adds no default source.

### KB: endpoints and their sources

Read 2026-11-30 from KB증권's Open API portal:

- [Developer guide](https://openapi.kbsec.com/guide_b2c): service URL
  `https://developer.kbsec.com:32484`; JSON over HTTPS; token by
  `POST /oauth2/token` with `appKey`, `appSecret`,
  `grantType=client_credentials` (answer `access_token`, `token_type`,
  `expires_in`); calls are `POST /api/v1/<tr>` with a Bearer token and a
  `{"dataHeader", "dataBody"}` body.
- [API catalog](https://openapi.kbsec.com/apidoc_b2c), 국내주식 > 기본시세 >
  통합차트, TR `IVS11560`, catalog access URL `/api/v1/ivs11560`. Request
  `info_ccd` (1 원주가 / 2 수정주가), `mkt_clsf` (0 KOSPI / 1 KOSDAQ),
  `chrt_clsf` (D/W/M/Y, **B 분봉**, T 틱), `minute_tck_indx`, `is_cd`,
  `inq_clsf` (1 by date / 2 by count), `strt_dy`, `inq_cnt`. Answer
  `dataHeader.resultCode` 200 and `processFlag` A on success; rows in
  `dataBody.out2`: `dt`, `tm`, `opn_prc_p2`, `hgh_prc_p2`, `lw_prc_p2`,
  `cls_prc_p2` (space padded), `vlm`, `dl_tw_amt`.

The catalog page does not print the HTTP method; POST comes from the guide's
call convention. The chart has no NXT market code, so KB declares
`krx_regular` only. `mkt_clsf` is per symbol, so a KB item must carry
`Class: "kospi"` or `"kosdaq"`; the adapter refuses an item without one rather
than guessing. The KB credentials are `KB_APP_KEY` and `KB_APP_SECRET`, read
by the token issuer, not by this package. `minute-backfill probe` and `gate`
also require non-empty `KB_CHART_IP_ADDR` and `KB_CHART_MAC_ADDR`; these are
sent as `dataHeader.ipAddr` and `dataHeader.macAddr`. The command refuses to
start before token or chart requests when either value is missing. The KB
guide's request example includes both header values and directs callers to
check the request header and body for missing required values. No account,
balance or order TR is named in the package, and a test enforces it.

For equivalence reports, KB declares a 360-minute lookback for `krx_regular`,
matching the observed latest 360 rows returned by IVS11560. Reference minutes
that started before the request time minus 360 minutes are reported as
`out_of_reach` and excluded from missing-minute and coverage counts. KB's
`us_regular` GSC10060 reads remain unlimited.

#### KB US (`us_regular` pool): GSC10060

The overseas chart is `POST /api/v1/gsc10060` (operator-supplied spec, hk
9011): `krx_cd`, `is_cd`, `chrt_clsf` 2 (분), `bndl`, `mdfy_stk_prc_use_f` 0,
`rcrd_c` (max 5000), `srch_strt_dy`, `clsf`. Answers carry
`dataHeader.processCode` 0024 (ok) or 2149 (no data, an empty answer), and
`dataBody.mrkt_prc_clsf` "15분지연" — the feed lags 15 minutes, so the
adapter returns only bars closed at least that long before the request.
`out2` rows are newest first with `dt`/`tm` in America/New_York and
space-padded `_p4` prices.

The 2026-12-14 live probe matched stored KIS NASD minutes on 390/390 closes
with no time shift, so US `tm` is the bar start like the KR one. `krx_cd`
is verified for NASD→NAS only: NYSE→NYS and AMEX→AMS are refused locally
until an equivalence run proves them, so run a US gate one venue at a time
with `--venue NASD`. The chart also carries the KST day-market minutes, a
different venue than KIS_DAY, so KB never declares `us_day`. `srch_strt_dy`
pages backwards when a window starts before the returned range; its exact
semantics are unverified, so a page that reaches no further back ends the
read as `Incomplete` rather than guessing. Like `krx_regular`, KB serves
`us_regular` only through a passed gate entry backed by a passing report.

### NH: opt-in live period reads, unverified

`minute-backfill probe`, `minute-backfill gate` and `chart-api serve` take
`--nh-live` to select `https://api.nhplug.com:8443` and report `HostLive`.
The default is `https://moapi.nhplug.com:8443` (`HostMock`). Research DB
backfill via `minute-backfill run` retains its existing mock routing and
requires evidence from that same host. The live
allowlist contains only the two POST period paths above, and redirects are
disabled. The NH OpenAPI specification (261015) documents US regular minutes
using `market_cls=1`. The broker's US day market has no documented scope on
this route. Each live pool needs a passing gate report and a matching entry.

Reuse the token via `NH_TOKEN_CACHE_KEY` and `BACKFILL_TOKEN_REDIS_URL`, or
provide an existing token via `NH_ACCESS_TOKEN`. NH warns that issuing a
replacement via `POST /oauth2/token` can trigger a vendor security alert.
When using the existing app-key issuer, the process caches the token and
paces reissuance. A data HTTP 401 permits one retry per read. A shared-cache
reader leaves issuance to the cache owner.

For the first probe, inspect a known trading day's minute sample from the
NH API console or existing response capture. In `Output_1`, identify the
field whose local clock advances by one minute across adjacent rows. The
probe needs that field to parse bars and prints coverage summaries. Confirm
the field against a known session with these commands:

```sh
minute-backfill probe --calendar "$CALENDAR" --sources NH --nh-live \
  --venues KRX,NXT --days "$PROBE_DAY" --nh-minute-time-field "$NH_KR_TIME_FIELD"
minute-backfill probe --calendar "$CALENDAR" --sources NH --nh-live \
  --market us --symbols AAPL --days "$PROBE_DAY" --nh-minute-time-field "$NH_US_TIME_FIELD"
```

Check for `status=ok` and the expected session segments and row counts.
Use the observed field and `--nh-live` for the gate run. In a chart-api
process that uses both markets, set `--nh-minute-time-field` for KR and
`--nh-us-minute-time-field` for US alongside `--nh-live` and the gate file.

### Live KIS and its trailing page

`kissource.Source.Host` is derived from the reader: live only when the reader
is a `marketminute.Client` on `marketminute.DefaultHost` (or a reader that
reports that host through `KISHost()`). A paper-host or loopback reader is
mock, is not admitted, cannot be an equivalence reference, and its `Fetch`
refuses. The reader only reads the latest trailing page, so a read is
complete only when that page reaches back to the window start, or is short
and the window is in the session the page was read in. Every historical
window that cannot be proven that way, and any KR window before today, is
`Incomplete` and moves to another source.

### Toss: US regular only

`tosschart.New` refuses every pool but `us_regular`, and `Fetch` refuses a KR
item. Toss's 1m `timestamp` is the bar end (auto_trader
`dto.TossMinuteCandle`), so the bar start is one minute earlier. The US day
pool is not declared: whether Toss candles separate the day-market venue is
not established. Prices are read with `adjusted=false`. A window ending inside a minute rounds
the first `before` cursor up to the next minute, so that minute's closed bar
is read.

## Equivalence gate

A non-KIS source serves a pool only when **both** hold:

1. the gate configuration has a `passed` entry for that source and pool;
2. the entry's `report` file is a passing equivalence report of that exact
   source, host (`live`/`mock`) and pool. Only live reads qualify as references.

`sourcepool.NewGate` refuses the configuration otherwise. The gate never
promotes a source by itself.

```toml
[[source_pool.gate]]
source = "KIWOOM"
pool = "krx_regular"
state = "passed"            # or "unverified" (the default)
report = "/var/lib/fillwire/sourcepool/KIWOOM-krx_regular.json"
```

The truth order from hk `decision/2026-12-14/at-minute-reference-consensus`
is exchange-published values where available (such as KRX official daily
OHLC and closing-auction revisions), then agreement of at least two independent
admitted sources, then a single source, including KIS. This gate tests
agreement on minute bars. Source labels can be normalized when the rule is
exact and reversible, such as moving an end label to the bar start. A
residual difference, such as NH's observed volume difference, prevents
admission. Corrections to stored bars are a separate operation.

Each reference has an upstream identifier. The identifier is its source
name by default. In US pools, KIS and KB provisionally share `kis-kb-us`
(hk 9020, December 14 measurements). Each upstream has one vote per venue,
symbol and minute start, even if multiple references return the same bar. A
vote is the complete OHLCV tuple for a closed, unadjusted bar. All five
fields must agree as decimals (`"70100"` equals `"70100.0"`). If references
from the same upstream return different bars for a minute, that upstream
counts as having returned data and supports no value. A majority needs
matching votes from at least two upstreams and strictly more than half the
upstreams that returned the minute. A failed or incomplete reference fetch
supplies no vote for the item. The candidate never votes, even if an earlier
report passed.

With a reference set of two or more sources, the run needs at least two
readable references and at least 60 overlapping minutes
(`DefaultMinOverlap`). The candidate must reproduce every majority bar and
finish without fetch errors or conflicting duplicates. Coverage is matched
minutes divided by majority minutes. Conflicting duplicates in reference
reads also fail the run. An unresolved minute is a closed minute within the
pool's session with no majority, including a split, a single vote, or no
votes. It contributes neither to coverage nor to candidate differences. The
run fails when unresolved minutes exceed 5% of the distinct venue, symbol
and minute slots in the window.

When only KIS is configured as a reference, the candidate must reproduce
each live KIS bar, meet the same minimum overlap, and have no conflicting
duplicates or fetch errors from either source. The legacy report fields and
verdict retain their KIS-only semantics. In either mode, `offset_hint`
reports when shifting the candidate by one minute improves alignment with
the reference series.

The JSON report adds these fields:

| Field | Meaning |
|---|---|
| `reference_set` | Configured live reference names, starting with KIS. For KIS-only runs this is `["KIS"]`. |
| `majority_minutes` | Agreed OHLCV and the venue, symbol and UTC start of each resolved minute in a consensus run. |
| `deviations` | Map from each deviating reference name to the minutes it disagreed with the majority. Missing votes are excluded. |
| `kis_deviations` | The KIS entries from `deviations`. A candidate that agrees with the other references' majority is credited for these minutes. |
| `unresolved_minutes` | Venue, symbol and UTC start of each minute without a majority. |

Empty consensus fields are omitted. For a consensus report, `reference`
is `"majority"` and `reference_bars` counts the resolved minutes. Read
failures appear under `fetch_errors`, with the source name for consensus runs.

A gate run has to happen while the session is live, because KIS's domestic
minute TR reads today only and a candidate's bars are only comparable once
they closed. The overlap grows with the minutes elapsed since the open and
with the symbol count; one symbol reaches 60 overlapping minutes about an
hour after the open.

`sourcepool.Equivalence` runs the overlap through the shared limiter and
returns the report; `WriteReport`/`ReadReport` store it as JSON. The report
file is the evidence an operator reviews before writing `passed`.

### Running a gate: `minute-backfill gate`

```sh
minute-backfill gate --calendar "$CALENDAR" --source KIWOOM --pool krx_regular \
  --symbols 005930,000660 --gate-file "$GATE_FILE" \
  --out /var/lib/fillwire/sourcepool/KIWOOM-krx_regular.json
# gate KIWOOM krx_regular verdict=passed overlap=340 coverage=1.0000 offset_hint=none
```

Run it while the pool's session is live: the item window is that session's
open to now (or to the close on the same day). The command refuses, before
any token read or request, a pool the candidate does not declare
(KB on `nxt`, TOSS on `krx_regular`), a non-trading day, a session that has
not opened yet, and a US pool without `--venue NASD|NYSE|AMEX` (the venue
applies to every symbol, so run one exchange at a time). Optional
`--gate-file` takes the same JSON array as `chart-api -equity-gate`. Only
entries marked `passed` for this pool with valid live evidence can vote.
An omitted file, or one with no eligible entries, gives a KIS-only run.
KB takes `--kb-class` when it is the candidate or a reference. NH takes
`--nh-live --nh-minute-time-field` as a live candidate, and a previously
passed live NH reference needs the observed minute-field option for the
pool. KIS always uses
the live host: the token is the shared `kis:access_token` read through
`charttokens`/`BACKFILL_TOKEN_REDIS_URL`, never issued, and KR items page
through the same dated TR the backfill uses (the trailing page alone is only
30 minutes). Candidate tokens come from `charttokens.Open`, the same lookup
minute-backfill's other subcommands use, including the hk 8896 self-issuance
exception for Kiwoom/KB/NH.

A KR item walks KIS's dated pages back to the window start
(`minutebackfill.ReadKISWindow`), so one symbol covers every closed minute
since the open: the overlap reaches `DefaultMinOverlap` (60) about an hour
after the open, and more symbols raise it further. US items share KIS's
120-row overseas page instead, so run a US gate within about two hours of
the open or expect `fetch_errors` and a failed run.

The exit code is 0 whenever the report file was written, passed or failed;
configuration and output errors exit non-zero. The gate writes only the
JSON report. A passing report is dropped into a
`passed` entry unchanged — `chart-api -equity-gate` reads that same JSON
array, and `NewGate` re-verifies source, host, pool and verdict before
admitting the source.

## Sharding

`Runner.Run(ctx, pool, items)`:

- takes the admitted sources (KIS first);
- weighs each by `ratebudget.Limiter.Remaining`: tokens left plus refill over
  30 s; a closed or circuit-open key weighs zero;
- refuses two items of one venue and symbol whose windows overlap;
- splits the items into contiguous shares by largest remainder
  (deterministic) and runs one goroutine per source;
- charges the ratebudget per HTTP request, not per item: an adapter takes a
  slot with `sourcepool.AcquireRequest` and reports it with
  `ObserveRequest` for every request, continuation pages and token retries
  included, so a paged Kiwoom read keeps the 2 s pace;
- bounds each read by `SlowAfter` (20 s) and ratebudget waits by `MaxWait`
  (30 s). On an error, a slow read, an open circuit, an exhausted budget,
  bars outside the item, or a read that could not reach back to the window
  start (`Incomplete`: KIS domestic before today, a full page that starts
  later, a page limit hit with more to read), the source is out of the pass
  and its unfinished items go to the sources still healthy in the next wave;
- a source whose circuit is open but whose half-open probe is due keeps a
  weight, so it gets work and the probe can close the circuit;
- drops a slow source's late answer, so a minute is written once, from the
  source that served it, and stamps every bar's `source` with that source;
- drops bars outside the pool's session segments (`krx_regular`:
  KRX_REGULAR; `nxt`: NXT_PRE/OVERLAP/POST; `us_regular`: US_REGULAR;
  `us_day`: US_DAY; `us_pre`: US_PRE; `us_post`: US_POST), so extended hours of a regular-session venue never land
  in a regular pool;
- records a caller cancellation as nothing: the held slot is released (a
  reserved half-open probe is freed with `ratebudget.Limiter.Release`) and
  the endpoint's health is untouched;
- writes bars to the sink in item order after each wave, and reports items
  no source could serve.

Backfills shard by date the same way: `SplitDays` turns a window into one
item per local day.

## Continuous cross-check

`CrossChecker.Check(ctx, pool, items)` reads `SampleSize` items (default 2)
from KIS and from one other admitted source. Candidates take turns, and each
candidate walks the item list on its own cursor, so every item/candidate pair
is sampled over successive calls. Each sample is counted in
`sourcepool_crosscheck_samples_total{source,pool,result}` (`match`,
`mismatch`, `error`) and mismatches are logged with the first differing
minute and fields. `DemoteAfter` (default 3) mismatching samples in a row
demote the source from the pool for the rest of the process
(`sourcepool_demotions_total`). A KIS minute missing at the candidate counts
as a mismatch. A read error, or a window where neither source has a bar
(`no_overlap`), is counted but neither demotes nor resets the streak. Demotion is one way; only a new gate configuration
re-admits a source.

## Fixtures

No fixture was recorded from a broker host: this work read no credential and
called no broker API. Each `testdata/PROVENANCE.md` says where its fixtures
come from: KB's published IVS11560 response sample, the Toss openapi
`minuteCandles` example as auto_trader pins it, and Kiwoom row shapes from
auto_trader's tests, with synthetic values. `adapters_test.go` runs the real
equivalence path over the KIS reader and the Kiwoom and KB fixtures and
requires them to agree to the tick.

## Open items for the wiring tickets

- Run a gate overlap per source and pool on real data and store the reports;
  until then only KIS serves.
- NH: confirm the live minute response time field separately for KR and US.
- KB: confirm the rate limit and the row count of one minute request; prove
  the NYS and AMS `krx_cd` codes and the `srch_strt_dy` paging direction on
  live data; supply `Class` per symbol for `krx_regular`.
- Kiwoom NXT is declared and requested as `<symbol>_NX` (see the Kiwoom NXT
  section); serving it needs a passed `minute-backfill gate --pool nxt` run on
  a live NXT session.
- Turning Kiwoom on in a writer is bulk collection, which the auto_trader
  contract calls Stage 2 and keeps behind a separate approval.
