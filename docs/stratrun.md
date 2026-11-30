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
| KR | `market-tap -out` KRX and NTX bars, or KIS `bookfeed` Redis exports with a `values` object |
| US day | `market-tap -us-day-market -out` bars tagged `US_DAY` |
| Upbit | Fillwire Upbit recorder trade and orderbook lines |
| Binance | Fillwire Spot Demo recorder `aggTrade` and `bookTicker` lines |

With `-redis URL`, the runner subscribes to the KIS watchlist's
`minute:kis:<venue>:<symbol>` and KRX `book:kis:<symbol>` streams using XREAD
from their startup tails. Upbit and Binance recorder inputs use stdin.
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

Live requires `-allow-live` and currently fails closed because the available
E1 client and intent schema support only KRX mock. US day, Upbit and Binance
produce dry decisions with this gateway contract.

## Level plans

Select `-strategy level` to buy KRX equities at operator-specified prices.
Plans load at startup from `-level-plans-fixture` or from the provisional
`GET /trading/api/level-plans` endpoint via `-level-plans-url`. Use
`-registry-token-env` if the endpoint requires a bearer token. The
[fixture](../internal/stratruncmd/testdata/level-plans.json) shows the hk 7464
stub format. Each symbol admits one plan, and plan IDs and versions identify
immutable orders. Restart to load a new set of plans. Include unsettled plans
and their original mandates on restart. Startup rejects a plan list that omits
an unsettled journal.

```sh
go run ./cmd/stratrun -strategy level \
  -level-plans-fixture internal/stratruncmd/testdata/level-plans.json \
  < internal/stratruncmd/testdata/level-books.jsonl
```

Dry replay uses the recorded receive clock, ignores stale prices, and simulates
a full fill on a subsequent eligible book. Mock and shadow use the Redis KIS book streams and
wall-clock expiry. Expiry checks and order reconciliation continue during a
Redis outage. The maximum age of a book used for a price trigger defaults
to 3 seconds and can be set with `-max-age`.

- At or below the buy limit, send the full plan quantity at the buy limit once.
  At expiry, cancel the working entry's remainder even if the book is silent.
- Send a target sell as soon as gateway status reports entry fills. Additional
  shares get a new target child when the previous one settles. This keeps one
  working target and sizes each sell from the remaining confirmed position.
- When the bid reaches the stop, latch the trigger and cancel any working
  entry and target. Wait for final gateway fill and cancellation evidence,
  then send one sell limit for the remaining position at the fresh bid or stop
  price, whichever is lower. The order waits for a bid within
  `max_slippage_bps` below the stop price, rounded up to a valid KRX tick.

Mock and shadow require `-redis`, `-gateway-url`, `-gateway-token-env`,
`-journal-dir`, and `-mandate`. The mandate file wraps approved E1 intent
objects as `{"mandates":[{"plan_id":"…","version":1,"entry":{…},"target":{…},"stop":{…}}]}`.
Each leg uses a dedicated `kis_mock` E1 intent with strategy `level`, the
matching symbol and side, and sufficient price, quantity, inventory and
notional bounds. Exit mandates need to stay valid for the intended holding
period. The stop mandate needs to cover the entire configured slippage band.

Use the same persistent journal directory for all instances. A symbol lock
prevents concurrent execution and a versioned reservation is synced before
each POST. After an ambiguous POST, the runner queries the exact reserved
child key and applies a definitive outcome only if its terms match. While
that symbol waits, the runner continues work for other symbols. A definitive
cancel refusal can be retried up to twice, at least five seconds apart, after
gateway status confirms the same child is still working.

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
