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
