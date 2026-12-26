# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Fillwire is the Go service that records broker feeds (KIS, Toss, Upbit, Binance, Alpaca, Kiwoom, NH), delivers fills to an execution ledger, and collects market candles. Its counterpart is the Python repo `auto_trader` ("AT" in the docs), which owns the database schema, the ledger and approvals.

## Commands

CI pins the Go version in `.github/actions/setup-go-cached/action.yml`. The `verify` job runs:

```bash
test -z "$(gofmt -l .)"
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...          # pull requests only
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /tmp/fillwire ./cmd/fillwire
```

Single test: `go test ./internal/sink -run '^TestName$' -count=1`

`verify` also runs the deployment script tests: `scripts/edge/deploy-pull_test.sh` (sh), `scripts/publish-image_test.sh` and `scripts/deploy-serve_test.sh` (bash), and `python3 scripts/test-serve-runbook.py <fillwire binary>`. Other CI jobs run `python3 scripts/test-{auto-tag,repair-release,any-ref-statuses,compare-upbit-minute}.py`.

**Postgres tests skip silently** unless their DSN variables are set (mostly named `*_CI_*DSN`), so a local pass doesn't cover the SQL. The `upbit-minute-schema` job in `ci.yml` is where they run, despite its name, and it shows each package's variables and setup. It selects tests by name with `-run`, so a new Postgres test needs its own step or a matching name. The exception is `TestPostgresStatements` in `internal/krcandles`, which needs `FILLWIRE_KRCANDLES_TEST_DSN` and is skipped in CI too.

**Golden files** share one `-update` flag (`internal/testutil`). Some packages read fixtures that others write, so regenerate in this order and review the diff:

```bash
go test ./internal/exec/sim -update
go test ./cmd/execsim -update
go test ./cmd/execmock ./internal/book -update
```

`internal/chartapi/ussrc` uses `UPDATE_GOLDEN=1` instead.

## Architecture

### Binaries and dispatch

`cmd/fillwire` is the main binary. `dispatch.go` routes subcommands, and bare `fillwire -config FILE` means `fillwire run`. Most commands live in an `internal/*cmd` package (or a `Run`/`RunCLI` function in their domain package) that both `dispatch.go` and a thin standalone `cmd/<name>/main.go` call, so put logic there. `stratrun`, `event-scheduler`, `bracketrun`, `minute-backfill` and `kr-minute-compare` are standalone only.

`fillwire serve` runs many modules from one TOML file. `serveModules` in `serve.go` maps config tables to modules, each off until `enabled = true`. `supervisor.go` restarts them with backoff and serves `/healthz`.

### Fills path

```text
internal/gokis/kis/ws -> internal/reader -> internal/decode -> bounded channel
  -> internal/stream (XADD fills:kis) -> one consumer -> internal/sink (POST to AT ingest) -> XACK
```

- Delivery is at least once. The sink acknowledges only `inserted`, `updated` and `unchanged`. `rejected` results and failed requests stay pending.
- `fill_seq` is a hash of the raw KIS record, computed once at decode. It is part of the ledger's idempotency key, so changing its derivation breaks deduplication.
- The ingest schema rejects unknown top-level fields. Extra data goes in `raw_payload_json`.

### One KIS websocket session

Fills, quotes, books, futures and tape share a single KIS session and its registration budget (a conservative 41). In `serve`, `kisHub`/`kisSession` in `cmd/fillwire/serve_kis.go` own it. New KIS subscriptions must join that session, never open a second connection. `OPSP8996` (session occupied) is terminal, with exit code 42 and no retry.

### Tokens

`internal/gatewayd` is the loopback-only OAuth issuer. Consumers read tokens from Redis or fetch them through `internal/tokenfetch`. Config files hold the *names* of credential environment variables, never values.

### Market data

- `internal/marketminute` (`market-tap`), `upbitminute`, `binancebars`, `krcandles`, `krauction` and `dailycandle` collect bars, mostly with a dry or log, then shadow JSONL, then write progression. Comparison commands check shadow output against the rows Python wrote.
- `internal/sourcepool` splits minute-bar reads across brokers per (market, venue, session). KIS is the reference, and another source serves a pool only after passing the equivalence gate and being marked `passed` in config. `internal/ratebudget` is the shared request scheduler.
- `internal/chartapi` serves bars from the database first, then fills gaps from source REST APIs. `internal/chartstore` is its database side.
- AT owns the DDL. `contracts/` holds vendored snapshots of its schemas; read `contracts/market-data/v1/README.md` before re-exporting. Bar writers insert final bars only, and most use `ON CONFLICT DO NOTHING`. The KR and US minute writers (`internal/krcandles`, `internal/usminute`) use `DO UPDATE` under narrower rules; read the package docs before changing either.

### Event scheduler

`cmd/event-scheduler` runs the market and event collectors being ported from AT's Python jobs (notices, movers, news, disclosures, trading flags, symbol masters and others). `internal/eventscheduler` provides the per-source loop, checkpoints and health endpoint, and each source is its own package. Sources are off by default. Checkpoints live in fillwire's own `fillwire_scheduler` schema, while collected rows go to AT tables as `at_marketdata_writer`. See `docs/event-scheduler.md`.

### Orders

- `internal/exec` (E2) works one approved intent and journals each transition before acting. It reaches a broker only through a `Gateway`. `internal/exec/e1` is the client for AT's intent gateway and refuses any account except `kis_mock`. `internal/exec/sim` replays recorded books.
- An unknown outcome after a send is journaled as `uncertain` and never resent; it needs reconciliation.
- `internal/kismockedge` is a separate paper-order boundary (KIS VTS and Alpaca paper) with its own contract in `execution_contracts/`.
- `cmd/bracketrun` judges approved Factortrail bracket plans and, only with `-send`, sends them to the KIS mock account. Its code is in `internal/bracket{plan,exec,journal}`. See `docs/bracket-run.md`.
- `docs/design/go-direct-orders.md` is a design. The `internal/orders` package it describes does not exist yet.

## Boundaries enforced by tests

- `noorder_test.go` files and similar import checks fail when a read-only package or binary links order code, and in some cases any network package. If one fails after you add an import, move the dependency instead of widening the allowlist.
- `internal/ciworkflow` tests the text of `.github/` workflows and actions, so workflow edits can fail `go test`.
- `internal/conventions` fails when code outside the owning package repeats a shared policy (see the next section).
- All binaries use the exit codes in `internal/exitcode` (0, 1 retryable, 2 usage, 3 differences or failed items, 4 inconclusive, 42, 78 config or policy refusal) and the URL rules in `internal/netpolicy`.

## Shared policies

Call these instead of writing a local version:

| Need | Use |
|---|---|
| Parse a Postgres DSN, require TLS, `SET ROLE` | `internal/dbconn` (`RequireTLS` for new code) |
| Read `Retry-After` | `internal/retryafter`; caps and floors stay with the caller |
| Compare numbers held as text | `internal/decimaltext` |
| Cancellable sleep | `internal/ctxwait` |
| Korean time | `internal/kst` |
| Strict JSON decoding, duplicate-key refusal | `internal/jsonx` |
| Exit codes | `internal/exitcode` |

`plaintextStores` in the `internal/conventions` test lists the stores that do not require TLS to a remote database yet. Only shorten it. Binaries with a closed dependency list keep private copies and are listed in `noShared` there.

## Repository conventions

- The repo is public. Keep host names, addresses, account identifiers and populated config out of it. `fillwire.toml` is an example only.
- Commit and PR titles usually start with the task ID: `hk 9366: ...`.
- A code push to `main` publishes an image and gets an automatic patch tag and release (`docs/auto-releases.md`). Deployments pin image digests, never tags.
- `.mergewake/policy.yaml` lists the paths that need extra review or operator approval to deploy.
- `internal/gokis` is the archived go-kis repo, now maintained here. The former broker-edge repo is also merged in; its docs are in `docs/edge/` and its image is built by `Dockerfile.edge`.
- README and docs mix Korean and English. Each feature has a runbook in `docs/`.
