# Strategy runner

Build with `go build ./cmd/stratrun`. The default dry mode writes a JSON
decision for each allowed breakout. The sample buys when a closed minute's
close exceeds the preceding minute's high for the same market, venue and
symbol. `-qty` supplies its desired size.

```sh
go run ./cmd/stratrun \
  -watchlist-fixture internal/stratruncmd/testdata/watchlist.json -qty 10 \
  < internal/stratruncmd/testdata/breakout.jsonl
```

## Feeds

By default, pipe newline-delimited feed records into stdin. The adapter accepts
mixed rows in arrival order, including replay files. For ongoing recorder input,
pipe appended lines from the current recording file and rotate the upstream
reader when it moves to the next file.

| Market | Input |
|---|---|
| KR | `market-tap -out` KRX and NTX bars, or KIS `book:kis:<symbol>` Redis exports with a `values` object |
| US day | `market-tap -us-day-market -out` bars tagged `US_DAY` |
| Upbit | Fillwire Upbit recorder trade and orderbook lines |
| Binance | Fillwire Spot Demo recorder `aggTrade` and `bookTicker` lines; for [Binance level plans](#binance-spot-demo-level-plans) also `book:binance_spot_demo:<symbol>` Redis entries |

With `-redis URL`, the runner subscribes to the KIS watchlist's
`minute:kis:<venue>:<symbol>` and KRX `book:kis:<symbol>` streams using XREAD
from their startup tails. Upbit and Binance recorder inputs use stdin.
[Binance level plans](#binance-spot-demo-level-plans) read the Spot Demo books
from `-redis`, or the recorder's `bookTicker` lines from stdin in dry and shadow.
[Upbit level plans](#upbit-level-plans) read the best bid and ask, and their
sizes, from the recorder's orderbook lines.

`book:kis:<symbol>` is written by the `[books]` producer
([book-feed.md](book-feed.md)) or, for every taped KR target, by
`[kis_book_tape]` with `redis_mirror = true`
([kis-book-tape.md](kis-book-tape.md)). Tape entries carry `venue` (`KRX` or
`NXT`) and `session` (`live` or `mock`); an entry without `venue` is KRX. The
runner reads an NXT book under venue `NXT`, which no watchlist entry or level
plan names, so it triggers nothing. Deploy `stratrun` from a build that reads
`venue` before enabling the tape's publication.
Crypto bars close on the first trade in a later minute. The runner ignores
Upbit trade snapshots. After an Upbit disconnect or reconnect marker, it resets
the breakout baseline and discards trades through the marker’s minute. A minute without trades generates no bar.

To add a strategy, implement the Go `Strategy` interface in
`internal/stratruncmd` and select it when constructing the runner. It receives
closed bars and book touches and may return a side, limit price, quantity and
reason.

## Watchlist

Use `-registry-url` for the HTTP GET endpoint and optionally
`-registry-token-env` for its bearer token. `-watchlist-fixture` reads the
same provisional JSON shape locally until hk 7454 lands. Prices and per-order
notional budgets are in each instrument's quote currency. Quantities and
quantity steps use base units. The runner discards disallowed sides and
prices outside the buy ceiling or sell floor. It rounds allowed quantities
down to their quantity step within budget.

Subscriptions use the startup watchlist. Mock sends through an HTTP-backed
registry also recheck each candidate against the current watchlist. Restart
to pick up newly added instruments.

## Mock and live

`-mode mock` and `-mode shadow` use the same E1 KRX `kis_mock` route.
Supply `-gateway-url` ending in `/execution-intents/children`,
`-gateway-token-env`, `-mandate` (an unexpired E1 intent dedicated to this
runner with strategy `trend-breakout`), and `-journal-dir` (an existing
persistent directory shared by instances using that mandate). Mock accepts
events up to `-max-age` old. Use a separate intent UUID for each approved
run. The gateway applies its own mandate checks.

The runner reserves one child per mandate, with key `<intent UUID>:1`, before
sending it. The journal records definitive outcomes. If an outcome is absent
or unresolved, startup reports that the gateway needs reconciliation. A
failed or uncertain POST consumes the reservation. Preserve the journal when restarting or moving
the runner. Resolve an uncertain child at the gateway before issuing a new
mandate.

For `trend-breakout`, live requires `-allow-live` and currently fails closed
because the available E1 client and intent schema support only KRX mock. US day,
Upbit and Binance produce dry decisions with this gateway contract. Upbit level
plans send through their own route; see
[Upbit level plans](#upbit-level-plans).

## Direct database source

`-plans-source` selects the read source for level plans (`-strategy level` and
`-strategy level_plan`) and for the strategy registry config
(`-strategy-id` gate): `http` (default) or `db`. The setting is `plans_source`
in configuration terms; the command line flag is `-plans-source`. It changes
only the read path; send paths and modes are unchanged.

With `-plans-source http`, the existing URL, fixture and token flags apply as
below. On the `level_plan` v3 runner (`-strategy level_plan`, and `-strategy
level` markets routed to it: upbit and binance), local fixtures remain
available for `dry` and `shadow`; its `mock` and `live` modes require the
remote HTTP URL (or `-plans-source db`), so a confirmed v3 run cannot decide
from a local replay file whether to call AT's issue route. The KRX v1
`-strategy level` runner (`runLevel`) is unchanged and may still use
`-level-plans-fixture` in mock mode with its gateway, mandate, Redis and
journal flags.

With `-plans-source db`:

- `-dsn-env` names the environment variable holding the Postgres DSN; it
  defaults to `FILLWIRE_MARKETDATA_DSN`. The login is
  `fillwire_marketdata_login` (inherits `at_marketdata_writer`, hk 9590; the
  view grant for `public.operator_watchlist_current` is hk 7488). The
  read-only guarantee comes from the pool and transaction settings, not from
  the login's grants; a SELECT-only login on the four relations is the
  stricter option. The DSN value is never printed.
- `-level-plans-url`, `-level-plans-fixture`, `-strategy-registry-url` and
  `-strategy-registry-token-env` are refused. Use `-strategy-id` to enable the
  registry gate; `-mode live` still requires the gate.
- Level plans use the same selection as auto_trader's `read_current_v2`: the
  newest `public.level_plan_batches` row for the market with
  `params->>'account' IS DISTINCT FROM 'kis_mock'`, ordered by `observed_at`
  DESC, `id` DESC, then every `public.level_plans` row of that batch ordered by
  `symbol`. Stored v2 columns and the `inputs`-derived scoring fields map into
  the same response and `planRowV2` structures as HTTP; a row with NULL v2
  columns (`side` NULL) gets the same derived session, venue, account type,
  side, rule version, horizon, trigger and order price as auto_trader's
  `v2.derive`. Decimal text is normalized the same way as `v2.plain`
  including the 28-significant-digit decimal context, and date columns are
  formatted `YYYY-MM-DD` in Go rather than by PostgreSQL `DateStyle`.
- Strategy registry config reads `market_budget_krw` as the sum of the
  market's budgets in `public.operator_watchlist_current`, and strategies from
  the latest `public.strategy_stage_events` event per `strategy_id` (the same
  rows as `strategy_registry_current`) filtered to
  `market = ANY(markets)` and `stage IN ('live', 'mock_running')`, ordered by
  `strategy_id`.
- Plans and registry config are two separate snapshots. Each runs in its own
  `REPEATABLE READ READ ONLY` transaction with `statement_timeout` set to 5
  seconds (and the pool defaults to read-only with a 5 second statement
  timeout); the batch and its plans are one snapshot, and the registry parts
  are another.
- Row checks replace the strict JSON schema checks and fail closed: response
  schema fields, plan count, row identity and batch consistency, closed
  vocabularies, decimal/JSON types and v2 group/trigger/order/long-horizon
  requirements are checked on the selected rows before returning structures.
- A missing batch yields the same `no_batch` error as the HTTP
  `level-plans/v2` missing answer (`errNoBatch`).

The default remains `http`. To flip on deploy, after confirming the hk 9590
grants and the read-only login DSN are provisioned, add
`-plans-source db -dsn-env FILLWIRE_MARKETDATA_DSN` (with the DSN in that
environment variable) to the stratrun invocations and drop the four AT
URL/token flags: `-level-plans-url`, `-registry-token-env`,
`-strategy-registry-url`, `-strategy-registry-token-env`. Keep `-gateway-url`
and `-gateway-token-env` for runners that send. To roll back, set
`-plans-source http` (or remove the flag) and restore those four flags. No
rebuild is needed for either flip.

## Level plans

Select `-strategy level` to buy KRX equities from auto_trader level plans.
The runner reads the book only. It never decides a price beyond the plan:
the entry is the plan's order price lower bound (`limit_zone`, never above the
upper bound), and the target and stop come from the plan.

Plans follow contract `level-plans/v2`, vendored under
[`contracts/level-plans/v2`](../contracts/level-plans/v2/SOURCE.md). Load them
from `-level-plans-fixture`, or from
`GET /trading/api/level-plans/v2?market=kr` via `-level-plans-url` (path
exactly `/trading/api/level-plans/v2`) with the token in `-registry-token-env`,
sent as `X-Level-Plans-Token`. The response is decoded strictly against the
contract. A row this runner cannot execute is skipped and reported on stderr:
`watch` rows, reduce side, long horizon, other venue or session, a non-mock
account, other trigger or price methods, and inconsistent prices.

```sh
go run ./cmd/stratrun -strategy level \
  -level-plans-fixture internal/stratruncmd/testdata/level-plans.json \
  < internal/stratruncmd/testdata/level-books.jsonl
```

Trigger rules:

- A quote triggers only if it is from the plan's venue and inside its session
  (`krx_regular`: weekdays 09:00 to 15:30 KST on the quote's exchange time) and
  younger than `-max-age` (default 3 seconds). A plan's
  `trigger.params.max_quote_age_seconds` can tighten that limit, never loosen it.
- The entry fires when the best ask is at or below the trigger price and above
  the plan's invalidation price.
- Only the newest version per symbol loads. A version that a newer batch row
  (even a `watch` row) replaces never triggers. In mock and shadow the batch is
  re-read every `-level-plans-refresh` (default 30s). A newer version, or a
  plan the batch no longer carries, supersedes the watched one: it cancels a
  working entry and keeps managing fills and exits, but never enters again. A
  version not reconfirmed within three intervals holds back new entries only;
  exits continue.
- Plans that trigger together are ranked in one place. Plans failing their own
  checks never compete; a plan over `-account-limit-krw` on its own is dropped;
  the rest rank by `trigger.params.scoring_score` (higher first), then
  `scoring_rank`, then plan id, and send while committed entry notional stays
  within the account limit (0 means no limit).
- A duplicate event, a reconnect replay and a restart never send twice: events
  not newer than the last book are ignored, and every child key is a pure
  function of plan id, version, leg and sequence, so a lost response is
  resolved by looking up the reserved key instead of posting again.

Dry replay uses the recorded receive clock, ignores stale prices, and simulates
a full fill on a subsequent eligible book. Plans triggered by quotes received
at the same instant rank together. Mock and shadow use the Redis KIS book
streams and wall-clock expiry. Expiry checks and order reconciliation continue
during a Redis outage.

- At or below the trigger price, send the full plan quantity at the order price
  lower bound once. At expiry, cancel the working entry's remainder even if the
  book is silent.
- Send a target sell as soon as gateway status reports entry fills. Additional
  shares get a new target child when the previous one settles. This keeps one
  working target and sizes each sell from the remaining confirmed position.
- When the bid reaches the stop price, latch the trigger and cancel any working
  entry and target. Wait for final gateway fill and cancellation evidence,
  then send one sell limit for the remaining position at the fresh bid or stop
  price, whichever is lower. The v2 plan carries no slippage band, so the
  stop mandate's price cap is the floor: the runner waits while the bid is
  below it.

On restart, a symbol with an unsettled journal keeps its journaled plan and
mandate even if the batch omits it or serves a newer version; that plan then
manages orders and fills without entering again.

Mock and shadow require `-redis`, `-gateway-url`, `-gateway-token-env`,
`-journal-dir`, and `-mandate`. The mandate file wraps approved E1 intent
objects as `{"mandates":[{"plan_id":"…","version":1,"entry":{…},"target":{…},"stop":{…}}]}`.
Each leg uses a dedicated `kis_mock` E1 intent with strategy `level`, the
matching symbol and side, and sufficient price, quantity, inventory and
notional bounds. Exit mandates need to stay valid for the intended holding
period. The stop mandate's price cap is the lowest stop price the runner will send.

Use the same persistent journal directory for all instances. A symbol lock
prevents concurrent execution and a versioned reservation is synced before
each POST. After an ambiguous POST, the runner queries the exact reserved
child key and applies a definitive outcome only if its terms match. While
that symbol waits, the runner continues work for other symbols. A definitive
cancel refusal can be retried up to twice, at least five seconds apart, after
gateway status confirms the same child is still working.

An unresolved reservation (a child saved before its POST) is settled by reading
the exact reserved key. A definitive row applies its outcome. A 404 means the
gateway never recorded the child, so the same child is sent again under the
same key and the gateway's idempotency decides, but only while the gates that
allowed it still hold (a cancel always; an entry only before plan expiry, while
the version is current and unsuperseded; any submit only before its mandate
expires). Otherwise the unsent child is dropped and its sequence number stays
consumed. Any other read failure leaves
the outcome unknown: that symbol holds, including its stop, and warns on stderr
until the read answers, because a stop must first cancel a target that may or
may not be live. Other symbols keep running.

A terminal partial order requires E1 to report the broker's final cumulative
fill for that order in `cancel_evidence.broker_final_filled_qty`. Dependent
orders wait until the committed fills match that quantity. The current KRX
E1 response needs an upstream change to provide this evidence.

When a stop leaves shares open or a replacement target exceeds the cumulative
mandate, the runner records the residual position and alerts via stderr.
An operator must reconcile the terminal orders and arrange any residual
exit through a separate gateway-approved action. Keep the original journal
as the record of the unsettled plan. Live requires `-allow-live` and a
compatible live route and mandate.

## Level plan v3 strategy

`stratrun -strategy level_plan` reads the current KR batch of AT
`/trading/api/level-plans/v2` through `-level-plans-url` and
`-registry-token-env`. It evaluates stored, active KRX regular-session mock
plans (with `-mode live`, live plans: see [KR live entries](#kr-live-entries))
against the order book. An entry uses the best ask. A reduction uses the
best bid and requires the plan's minimum best-bid depth at the target. Quotes
must satisfy the plan's venue, session and freshness rules. `-max-age` can
tighten the plan's freshness limit.

Shadow is the default. It writes a JSON decision for the first matching quote
per plan version, leg and KST session day. Shadow uses Redis or accepts KIS
book JSONL for replay. Both issuance and child submission are disabled in
shadow because the AT issuer can cancel an existing working order.

Confirmed mock execution additionally requires `-mode mock -confirm`, a Redis
feed, a loopback `-gateway-url` ending in `/execution-intents/children`,
`-gateway-token-env`, and an existing `-journal-dir` shared by all runners
that use the same gateway. At the first eligible entry quote in a session, the
runner asks AT to issue the v3 intent for the current version. A still-active
plan can issue again on an eligible quote the next session. AT controls the
session calendar, plan supersession, remaining quantity and expiry. The runner
submits at the issued limit with the issued `lps:<intent_id>` key. It records
the attempt before the POST and retains the marker after an uncertain response
or restart. Reconcile uncertain requests through the AT journal.

### US Alpaca paper

Use `-strategy level_plan -market us` for stored, active, short-horizon
`US` plans in USD with `account_type: mock` and `mock_only: true`.
The runner reads `?market=us` from the same AT level-plans endpoint. It
polls Alpaca's [latest stock quotes](https://docs.alpaca.markets/us/reference/stocklatestquotes-1)
directly once per second with `feed=iex` and `currency=USD`, for symbols with
unexpired plans in their current session. Set `-alpaca-data-key-env` and
`-alpaca-data-secret-env` to the names of the paper data credential variables.
There is no Redis or trading-stream dependency.

Both the current clock and the exchange quote timestamp must be in the plan's
session. Supply `-us-calendar` in all modes using the same exchange calendar
JSON format as market-tap, with the current `us_closed` and `us_early_close`
dates from AT. On an early-close day the regular session ends at the listed
time and there is no Alpaca post-market session. On a normal trading day the
IEX quote window covers **08:00–09:30 ET**
for `us_pre`, **09:30–16:00 ET** for `us_regular` and **16:00–17:00 ET**
for `us_post`, with end times excluded. AT E1 applies the exchange calendar.
Its age must be between zero and the smaller of the plan's
`max_quote_age_seconds` and `-max-age`. Entries require a priced, sized ask.
Reductions require a priced, sized bid. Crossed quotes are rejected. Prices
are compared at quote precision and the resulting order price must be in
whole cents.

Dry reads recorder `market_data` quote JSONL from stdin when the data flags
are omitted, and uses each record's receipt time as the replay clock.
A US replay accepts share-size recordings dated November 3, 2025 or later and
explicitly rejects earlier round-lot recordings; other runs skip those old
Alpaca rows. With the data flags, dry
polls IEX. Shadow polls IEX and emits decisions
without issuing intents or children. US decisions use
`limit_price_usd_cents`. Confirmed mock additionally requires `-confirm`,
`-confirm-alpaca-paper-e1`, the remote plans URL, loopback E1 children URL,
E1 token and shared journal,
plus the strategy registry flags and
`-strategy-id level_plan.<rule_version>.e1_alpaca`. Only plans for that
rule version can run. Set `-confirm-alpaca-paper-e1` only after confirming that
the loopback AT gateway is running hk 8795 with US mock issue and child
routing for `alpaca_paper`. Pre-hk 8795 gateways route the same issue request
to KIS. The registry must list the running code SHA at
`mock_running` for both entry and reduce. The AT issue route selects
`alpaca_paper`; it and the child route use their existing integer
`limit_price_krw` field to carry USD cents for this account. Child requests
use only the issued key and quantity and retain the durable journal marker
after an uncertain result. AT owns venue submission, reconciliation and
board evidence.

For the first confirmed session, the design lane verifies the legacy US
runner's actual symbol scope and sets `-us-symbols` to a disjoint list for
stratrun. For example, if the legacy runner is in `--entry-ab` mode on SPY
and QQQ, the stratrun allowlist must exclude both. Keep the legacy US runner
on its disjoint scope until a stratrun child is matched to the AT ledger,
reconcile and board. Then retire the legacy US executor and reconcile its
working orders before expanding the stratrun scope. The strategy ID
separates registry and ledger attribution. The symbol partition prevents
both executors from trading the same plan.

### Reduce rows

A reduce row has two legs. The `stop` leg fires when the best bid is at or below
the stop price and is priced at that bid, never below the plan's order price
lower bound. The `target` leg fires when the best bid reaches the target with
the minimum depth and is priced at the target.

Confirmed mock execution sends a fired leg to the same AT issue route with
`delivery: "trigger"`, the leg and the firing quote (session, venue, best bid,
bid size, observed time). The request omits position and sellable quantity, so
AT proves both from the mock account. The issued child is submitted like an
entry: at the triggered price, with the issued quantity and `lps:<intent_id>`
key, with the attempt recorded before the POST and no resend after an uncertain
response or restart. Each leg is sent at most once per plan version and session
day. For KRX, the strategy registry gates new entries. For US, it also gates reduce legs. Live runs still report `sellable_unproven` for reduce triggers and send
nothing (see [KR live entries](#kr-live-entries)). Shadow shows them.

The decision log of a confirmed mock run separates four cases:

- A usable quote that fires no leg writes no row, except the `not_sent` US stop
  diagnosis below.
- `quote_unavailable` means the row cannot be judged: the quote is older than
  its maximum age (`reason: "stale"`), or it has no size at the best bid or the
  feed has delivered no usable quote for longer than that age (`"missing"`). It
  is written once until a usable quote returns.
- `e1_refused` carries AT's closed refusal reason (or `http_403` when the issue
  route is closed). A refused child consumes its key and is not sent again. A
  refused issue sent no order, so the next quote that fires the leg asks again,
  at least one second later; the same reason is written once in a row.
  `plan_version_stale` ends the version.
- `not_sent` carries `reason: "bid_not_whole_cent"` for a US reduce stop whose
  best bid is at or below the stop, above the lower bound and not a whole cent.
  It is written once per plan version and session with `limit_price_usd_cents: 0`
  as a diagnosis only: no AT request, no marker, no consumed stop. It writes
  again only after a usable bid above the stop or a whole-cent bid.

A stop after a working target follows AT's cancel-then-retry order. AT cancels
the target and answers `prior_order_working`, then `prior_intent_unsettled`
until the mock ledger confirms the cancel. The runner asks again only on a quote
that still fires the stop. Once AT issues the stop for the remaining quantity,
the runner submits that one child.

The other order is held back by the runner. AT answers a stored intent without
cancelling anything, so a stop issued but not yet sent would be refused beside a
target sent after it, and its key would be used up. From the moment the stop is
requested until its child POST returns, the target is neither requested nor sent
and writes `target_held` (`reason: "stop_unsent"`). A request that AT refused, or
answered with HTTP 4xx, stored nothing and holds nothing. A lost or unreadable
answer may have stored an intent and holds. The hold is kept in `-journal-dir`
(`lp-stop-asked:` and `lp-stop-sent:` markers), so it survives a restart. Runners
that share the directory take turns on a symbol's reduce legs
(`lp-reduce-<symbol>.lock`), from the hold check or the marker through the child
POST. A quote that meets another runner's turn is skipped with a warning, and a
later quote retries. The hold ends when a quote fires the stop again and the
stop is sent, or with the session day or plan version; a crash during that POST
leaves it in place. Until then that plan version takes no profit.

### KR live entries

`-mode live` buys KRX shares on the live account from `account_type=live`
plan rows. AT issues the intent for `kis_live` and the runner sends that one
child. Live is opt-in on every level: it needs all of `-mode live -confirm
-allow-live`, a Redis feed (`-redis`), `-level-plans-url` with
`-registry-token-env`, the strategy registry (`-strategy-registry-url`,
`-strategy-registry-token-env`, `-strategy-id`), a loopback `-gateway-url`
ending in `/execution-intents/children` with `-gateway-token-env`, and an
existing `-journal-dir` shared by all runners on that gateway. Without
`-allow-live`, or without the registry, the run refuses to start and makes no
request. Shadow stays the default mode. `-mandate` and `-account-limit-krw` are
not accepted: AT sets quantity and cash, and the runner adds no cap of its own.

```sh
go run ./cmd/stratrun -strategy level_plan -mode live -confirm -allow-live \
  -redis "$KIS_BOOK_REDIS" \
  -level-plans-url "$AT/trading/api/level-plans/v2" -registry-token-env LEVEL_PLANS_TOKEN \
  -strategy-registry-url "$AT/trading/api/strategy-registry/config" \
  -strategy-registry-token-env STRATEGY_REGISTRY_TOKEN -strategy-id "$STRATEGY_ID" \
  -gateway-url "$E1/execution-intents/children" -gateway-token-env E1_TOKEN \
  -journal-dir "$JOURNAL"
```

- **Rows.** A live run compiles only stored, active, short-horizon `buy` rows
  with `account_type=live` and `mock_only=false` for venue `KRX`, session
  `krx_regular`, quoted in KRW. A mock row never runs in a live run, and a live
  row never runs in a mock run. A reduce row is judged but sends nothing.
- **Registry.** The runner sends only while
  `config?market=kr` lists `-strategy-id` for market `kr` at stage `live` with
  this binary's code SHA (`strategyCodeSHA`, set at build time with `-ldflags
  "-X .../stratruncmd.strategyCodeSHA=<sha>"`, else the VCS revision of a clean
  build). It checks before it asks AT to issue and again before the child POST.
  A refusal is written under its reason (`registry_stage_changed`,
  `registry_sha_mismatch`, `registry_unreadable`) once, makes no request, and
  the leg is checked again after ten seconds. A reservation made before a
  refused last look is released, so the same issued intent can still be sent.
- **Triggers.** A quote must be for the plan's market on `KRX`, inside
  `krx_regular` (weekdays 09:00 to 15:30 KST on the quote's exchange time) and
  younger than `-max-age` (default 3 seconds; the plan's `max_quote_age_seconds`
  can tighten it). An NXT book of the same symbol fires nothing. A buy fires when
  the best ask has size and is at or below the trigger price. The quote is
  judged again after AT answers and once more after the registry's last look.
- **Issue and child.** The issue request for a buy row is `{}` with confirm
  header `lp:<plan_id>:<version>`; AT picks `kis_live` from the stored row. The
  runner checks the intent against the plan (the plan's limit price on the tick,
  at most the plan quantity, expiry no later than the plan's and on the KST day
  being worked) and sends one child with AT's `limit_price_krw`, its
  `max_quantity` and the `lps:<intent_id>` key as idempotency key and confirm
  header. An intent outside the plan stops the runner. AT expires an intent at
  the earlier of the plan's expiry and the KRX close of its issue day. The runner
  sends no cancel and never POSTs at or after that expiry; a resting order is
  AT's to settle.
- **No resend.** The journal marker (`lps:<intent_id>`) is written and synced
  before the POST and stays after a refused, uncertain or lost answer, so the
  child is never sent again, including after a restart. A restarted runner asks
  AT once more (AT answers the same intent), finds the marker and sends
  nothing. Reconcile an uncertain child through AT's journal. A leg fires at most
  once per plan version and KST day; on a new day a still-active plan asks again
  and AT issues that day's intent only if its own journal allows one.
- **AT refusals** are written as `e1_refused` with AT's reason (`http_403` when
  the issue or children route is closed). A refused issue ends that leg for the
  KST day. `plan_version_stale` ends the version: nothing is sent for it and the
  next batch carries the newer one. Another HTTP or transport failure of the
  issue request is not a refusal: a later quote asks again. AT, not the runner,
  decides the calendar, supersession, remaining quantity and cash reservation.
- **Reduce legs.** Take profit and stop on a live row are written as
  `sellable_unproven` once per leg and KST day. They ask neither the registry
  nor AT, and send nothing.

## Upbit level plans

`stratrun -strategy level -market upbit` runs AT's Upbit level plans on the v3
runner described above. It takes no mandate bundle: each intent comes from the
AT issue route. It reads
`GET /trading/api/level-plans/v2?market=upbit` through `-level-plans-url`, and
runs stored, active, short-horizon `live` account rows for venue `UPBIT`,
session `crypto_24h`, with whole-won prices and a decimal quantity. Upbit has no
mock account.

**Without `-allow-live` the run is dry.** The default mode `dry` (or `shadow`)
writes one decision per plan version, leg and KST day and makes no issue or
child request. `-mode live` without `-allow-live` refuses to start, and `-mode
mock` is not accepted. Dry replay judges quote age on the recorder's receive
clock. `-mode shadow` follows the recorder like live: it judges quote age on the
wall clock, re-reads the plans every `-level-plans-refresh`, and with
`-strategy-registry-url` reads the registry too (any approved stage keeps it
running). Dry and shadow also write [status records](#shadow-status).

```sh
tail -n0 -F "$UPBIT_RECORDING" | go run ./cmd/stratrun -strategy level -market upbit \
  -level-plans-url "$AT/trading/api/level-plans/v2" -registry-token-env LEVEL_PLANS_TOKEN
```

Live needs all of `-mode live -confirm -allow-live`, `-level-plans-url`, the
strategy registry (`-strategy-registry-url`, `-strategy-registry-token-env`,
`-strategy-id`), a loopback `-gateway-url` ending in
`/execution-intents/children`, `-gateway-token-env` and an existing
`-journal-dir` shared by all runners on that gateway.

- **Feed.** Pipe the recorder's lines into stdin; `-redis` is not accepted. The
  runner re-reads the plans every `-level-plans-refresh` and exits when stdin
  ends, so rotate the upstream reader with the recording file. Quote age is
  judged on the wall clock.
- **Registry.** The runner sends only while
  `config?market=upbit` lists `-strategy-id` at stage `live`, for market
  `upbit`, with this binary's code SHA. It checks before it asks AT to issue and
  again before the child POST, for buys and for both reduce legs. A refusal is
  written under its reason (`registry_stage_changed`, `registry_sha_mismatch`,
  `registry_unreadable`) and the leg is checked again after ten seconds.
- **Triggers.** A quote must be for the plan's market on `UPBIT` and younger
  than `-max-age` (default 3 seconds; the plan's `max_quote_age_seconds` can
  tighten it). A buy fires when the best ask has size and is at or below the
  trigger price. The stop fires when the best bid has size and is at or below
  the stop price. The target also needs the bid size to cover `min_bid_depth`.
  A buy needs a whole-won ask and a reduce leg a whole-won bid. A price or size
  written in exponent form is not read, so it fires nothing.
- **Issue and child.** The issue request is the KRX one; a reduce leg's quote
  carries `bid_depth` as a decimal string. AT sets the price: a buy intent may
  be below the plan's entry (AT's own fresh best ask, floored to the tick), and
  a replayed reduce intent keeps the price of the quote that first asked for it.
  The runner checks the intent against the plan (price bounds and tick, quantity,
  expiry within a day) and sends one `upbit_live` child with AT's
  `limit_price_krw`, its `max_quantity_decimal` as `quantity_decimal`, and the
  `lps:<intent_id>` key as idempotency key and confirm header. An intent outside
  the plan stops the runner. AT may issue a reduce leg below the plan quantity
  (a cap); the runner sends that one child and does not send the remainder
  under the same intent. The runner sends no cancel of its own.
- **No resend.** The journal marker is written before the POST. A refused or
  uncertain child keeps its key and is never sent again, including after a
  restart or a recorder reconnect.
- **AT refusals** are written as `e1_refused` with AT's reason (`http_403` when
  a route is closed) and are never answered with a runner-made key. A refused
  buy is not asked again that KST day. A refused reduce leg asks the same issue
  route again on a later firing quote, which AT answers under the same day's
  key; the same reason is written once in a row. `plan_version_stale` ends the
  version. Another HTTP or transport failure of the issue request is not a
  refusal: a later quote asks again, and AT returns the intent it may already
  hold.
- **KST midnight.** Upbit trades around the clock, and AT's intent ids and
  expiry are per KST day. On the new day a still-active plan asks again, and AT
  issues a new intent only if its own journal allows one (it refuses, for
  example, while an earlier order is working or unsettled). An intent that
  expired before submit does not close the leg, so a runner clock slightly ahead
  of AT's does not lose the day.

The stop-before-target hold and the per-symbol reduce lock work as in
[Reduce rows](#reduce-rows).

### Shadow status

A dry or shadow run writes a decision only when a leg fires, so a silent run
does not say why nothing traded. It also writes one `level_plan_status` JSON
line per symbol, **when that symbol's status changes**: in shadow after each
plan refresh (so the first line follows start-up), in dry replay after each
book. A fired leg writes `would_submit` at once, beside its `shadow` decision.
Nothing is sent in either mode. The record's `status` is one of:

| status | meaning (`reason`) |
|---|---|
| `no_plan` | the symbol is on the recorder feed but the batch has no row for it |
| `plan_not_runnable` | the newest row cannot run: `state_<state>` (for example `state_watch`), `mock_only`, `unsupported_row`, `expired`, or `superseded` (the batch no longer carries a plan the run was watching). `plan_reason` carries the row's own `reason_code` |
| `policy_blocked` | the registry refuses: `registry_stage_changed`, `registry_sha_mismatch`, `registry_unreadable`. Only with `-strategy-registry-url`. A closed E1 gate is not known without a request, so it is never reported here |
| `book_unverifiable` | no usable two-sided book with a size on both sides: `missing` (none seen, one side, or no size) or `stale` (older than `-max-age` or the plan's limit) |
| `price_not_reached` | a fresh two-sided book that fires no leg |
| `would_submit` | a leg fired (`leg`); dry, so nothing is sent |

Each record names the `symbol`, `plan_id` and `plan_version` (absent for
`no_plan`), the `leg` (`entry` or `exit` for a buy or reduce row until one
fires, then `entry`, `target` or `stop`), and the last book's
`quote_exchange_at`, `quote_received_at`, `best_bid`, `bid_size`, `best_ask` and
`ask_size` as the recorder wrote them. A refresh that fails writes nothing: the
symbols stay unjudged until the next one. A new plan version or a new reason is a
change and writes a line.

Run the shadow from the image, which ships `stratrun` beside `fillwire`
(`fillwire` stays the entrypoint). The token files stay on the host and reach the
container only through `--env-file`; the file holds `LEVEL_PLANS_TOKEN=...` and,
for the registry, `STRATEGY_REGISTRY_TOKEN=...`.

```sh
tail -n0 -F "$UPBIT_RECORDING" | docker run --rm -i --network host \
  --env-file /etc/fillwire/stratrun-shadow.env \
  --entrypoint /usr/local/bin/stratrun "$IMAGE" \
  -strategy level -market upbit -mode shadow \
  -level-plans-url "$AT/trading/api/level-plans/v2" -registry-token-env LEVEL_PLANS_TOKEN \
  -strategy-registry-url "$AT/trading/api/strategy-registry/config" \
  -strategy-registry-token-env STRATEGY_REGISTRY_TOKEN -strategy-id "$STRATEGY_ID" \
  > shadow.jsonl
```

`-i` keeps stdin open for the recorder pipe. Drop the three registry flags to
run without the registry check (`policy_blocked` is then never written). Read the
result with `jq -c 'select(.strategy == "level_plan_status")' shadow.jsonl`. The
image's `stratrun` carries no code SHA (the image build has neither `.git` nor
`-X ...strategyCodeSHA`), so a run with the registry flags reports `policy_blocked`
with `registry_sha_mismatch` until the build sets one.

## Binance spot demo level plans

`stratrun -strategy level_plan -market binance` (or `-strategy level`) runs AT's
Binance level plans on the v3 runner above, through AT E1 to the Binance Spot
Demo account. It is mock trading by the same path as live: AT level plans, the
runner, the AT issue route and child, the venue, the ledger. It reads
`GET /trading/api/level-plans/v2?market=binance` through `-level-plans-url` and
runs stored, active, short-horizon rows for venue `BINANCE`, session
`crypto_24h`, `account_type=demo`, `mock_only=true`, quoted in `USDT`. A row of
any other account type or quote currency never runs. There is no live account:
`-mode live` and `-allow-live` are refused.

Prices are USDT decimals of at most eight places and sizes are decimals of the
base asset; the runner compares them as exact scaled integers and never uses a
float. A price in exponent form, or with more than eight places, is not read and
fires nothing. Plan rows carry `price`, `lower_bound`, `upper_bound`,
`target_price`, `stop_price` and `min_bid_depth` as decimal strings.

| Mode | Needs | Does |
|---|---|---|
| `dry` | a plan source (`-level-plans-url`, or `-level-plans-fixture`); the Binance recorder's `bookTicker` lines on stdin | one decision per plan version, leg and KST day; no request to AT. Quote age is judged on the line's `received_at`. |
| `shadow` (default of `level_plan`) | a plan source and `-redis`, or stdin as in dry; optional registry | the same decisions; on Redis quote age is judged on the wall clock, on stdin as in dry; no issue and no child. |
| `mock` | `-mode mock -confirm`, `-redis`, `-level-plans-url` with `-registry-token-env`, the strategy registry (`-strategy-registry-url`, `-strategy-registry-token-env`, `-strategy-id level_plan_e1.<rule_version>`), a loopback `-gateway-url` ending in `/execution-intents/children` with `-gateway-token-env`, and an existing `-journal-dir` shared by all runners on that gateway | asks AT to issue, then sends one child, as below. |

A run missing any of these refuses to start and makes no request.
`-mandate`, `-account-limit-krw` and `-allow-live` are not accepted.

```sh
go run ./cmd/stratrun -strategy level_plan -market binance -mode mock -confirm \
  -redis "$BINANCE_BOOK_REDIS" \
  -level-plans-url "$AT/trading/api/level-plans/v2" -registry-token-env LEVEL_PLANS_TOKEN \
  -strategy-registry-url "$AT/trading/api/strategy-registry/config" \
  -strategy-registry-token-env STRATEGY_REGISTRY_TOKEN -strategy-id "$STRATEGY_ID" \
  -gateway-url "$E1/execution-intents/children" -gateway-token-env E1_TOKEN \
  -journal-dir "$JOURNAL"
```

- **Feed.** The collector `scripts/binance_spot_demo_streams.py` (auto_trader,
  hk 6067) writes `book:binance_spot_demo:<SYMBOL>` entries with
  `ts_received_ms`, `kind` and `json`. The runner reads the `bookticker` kind: the
  best bid and ask with their sizes (`bid_qty`, `ask_qty`). `depth` and `trade`
  entries are skipped. The book's time is `ts_received_ms`, the collector's
  receive clock, and the runner's clock judges its age, so run both on the same
  host or keep their clocks in step: a book dated after the runner's clock is
  unusable. A malformed entry is reported on stderr and skipped in order. The
  runner starts at each stream's tail, like the KIS books.
- **Triggers.** As for [Upbit](#upbit-level-plans), with USDT prices: a buy fires
  when the best ask has size and is at or below the trigger price; the stop fires
  when the best bid has size and is at or below the stop price; the target also
  needs the bid size to cover `min_bid_depth`. The quote must be younger than
  `-max-age` (default 3 seconds; the plan's `max_quote_age_seconds` can tighten
  it). The runner reads the Spot Demo book as venue `BINANCE`, the venue the plan's
  trigger names, in the reduce issue request.
- **Registry.** AT authorizes the strategy it derives from a row,
  `level_plan_e1.<rule_version>`, at `mock_running` or `live` and does not check
  this binary's SHA. So the run takes only rows whose derived strategy is
  `-strategy-id` (a mock run refuses an id without the `level_plan_e1.` prefix, and
  rows of another rule version are not run), and sends only while
  `config?market=binance` lists that id for market `binance` at stage
  `mock_running` with this binary's code SHA. A buy and both reduce legs check before AT is asked and again before
  the child POST, as AT authorizes every `binance_spot_demo` intent by the
  registry; a refusal is written under its reason (`registry_stage_changed`,
  `registry_sha_mismatch`, `registry_unreadable`) and retried after ten seconds.
  A registry that no longer lists the strategy therefore also holds a stop and a
  target.
- **Issue and child contract** (AT E1, hk 8793). The issue route and confirm
  header are the KRX ones (`lp:<plan_id>:<version>`); AT picks the
  `binance_spot_demo` account from the stored row, so the runner never names one.
  A reduce request carries `delivery: "trigger"`, the leg and the firing quote
  `{session, venue, observed_at, best_bid, bid_depth}`, with `best_bid` and
  `bid_depth` as decimal strings. An answered intent carries `limit_price_usdt`
  (decimal string), `order_price_usdt` (decimal string or null), `max_quantity` and
  `max_quantity_decimal` (the same decimal string), `journal_key` `lps:<uuid>` and
  `expires_at`; it must not carry `limit_price_krw`. A buy's `limit_price_usdt` is
  the price it is sent at. A reduce intent's `limit_price_usdt` is its floor and
  `order_price_usdt` the price the order goes at: the firing bid lifted to the
  floor and capped at the stop, or for the target the target itself. A replayed
  intent has no order price. AT rounds the plan's prices to the symbol's price
  grid (the buy limit and the stop down, the floor and the target up), so the
  runner compares with the plan within that rounding. It checks the intent against
  the plan (quantity at most the plan's, expiry no later than the plan's and within
  a day; a buy at or below the plan's buy limit; a stop whose floor lies between the
  plan's lower bound and its stop price; a target at or above the plan's, by at
  most 1% of it) and, on a first issue, that the order price is the firing bid
  lifted to the floor. It sends one child `{action: "submit", intent_id,
  idempotency_key: "lps:<uuid>", quantity_decimal, limit_price_usdt}` with the same
  key as confirm header, at that order price, or for a replayed stop at the later
  quote's bid lifted to the floor. AT checks the symbol's own price tick, lot size
  and minimum notional; the runner does not. An intent outside the plan stops the
  runner. The runner sends no cancel of its own.
- **No resend, refusals, KST day.** As for [Upbit](#upbit-level-plans): the journal
  marker is written before the POST and stays after a refused, uncertain or lost
  answer, so a child is never sent twice, including after a restart. A refused buy
  ends the leg for the KST day; a refused reduce leg asks again on a later firing
  quote; `plan_version_stale` ends the version; a closed issue or children route
  (HTTP 403) is written as `e1_refused` with `http_403`. Decision rows carry
  `limit_price_usdt` where the KRW runners carry `limit_price_krw`. The
  stop-before-target hold and the per-symbol reduce lock work as in
  [Reduce rows](#reduce-rows).
- **Not here.** The shadow [status records](#shadow-status) are written for Upbit
  only.

### Switching from the Python mock executor

`scripts/level_plan_mock_executor.py` (the `at-lpm-binance` container) and this
runner must never trade the same plan. Use the registry entry matching the
plan's derived `-strategy-id` at stage `mock_running`.

1. Run in `shadow` against the live feed and compare its decisions with the
   Python executor's orders.
2. Verify that [AT #3091](https://github.com/mgh3326/auto_trader/pull/3091)
   is deployed before enabling mock mode.
3. Stop `at-lpm-binance` and wait for its working orders to settle. Verify
   that Python-owned positions are flat or have separately arranged exit
   coverage. A new plan version does not transfer a Python holding into E1.
4. Start `-mode mock -confirm` only on current plan versions that the Python
   executor has never traded. AT retains Python ownership of previously traded
   versions after their orders settle.

To roll back, stop stratrun first, and do not restart the Python executor as
soon as it has stopped. The executor builds its episodes from its own journal,
so after a Binance E1 entry it still sees an empty episode for that symbol and
plan version: it can buy the same version again under its own order ids and it
cannot manage the E1 position. Before restarting it:

1. Reconcile every outstanding E1 child through AT's journal.
2. Confirm that each position stratrun opened is flat or has separately
   arranged exit coverage.
3. Compare every active row in the entire current Binance batch with AT's E1
   trade history by symbol and plan version. Restart `at-lpm-binance` only
   after confirming that none of those versions has been traded by E1. The
   Python executor reads the full batch and has no plan-version selector.
   Keep it stopped while any E1-traded version is active or while the batch
   or trade history cannot be verified.

A restart of stratrun itself is safe: AT answers the same intent for a plan
version and KST day, so a runner restarted on the same `-journal-dir` sends
nothing twice.
