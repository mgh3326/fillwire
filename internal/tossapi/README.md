# Toss Open API client

Minimal, read-only Go client for the Toss Securities Open API.

This package is deliberately a protocol client: it contains OAuth client-
credentials issuance and market-data endpoints, but no order API, credential
storage, retry policy, or rate-limit policy.

The code and tests are copied from `github.com/mgh3326/go-toss` at commit
`3cb9bb915fac356d85ea59758172cf760aca8e3c`.

```go
oauth := tossapi.NewOAuthClient()
token, err := oauth.Issue(ctx, clientID, clientSecret)
// Persist token with your application's shared single-flight policy.

client := tossapi.NewClient(myTokenProvider, tossapi.WithLimiter(myLimiter))
prices, err := client.Prices(ctx, []string{"005930", "AAPL"})
calendar, err := client.MarketCalendar(ctx, "KR", "2026-09-03")
```

`TokenProvider` returns an access token for each request. Toss maintains one
valid OAuth token per client, so callers are responsible for shared storage and
single-flight refresh. The reference Python integration uses Redis keys
`toss:oauth:<first 16 hex of sha256(client_id)>:access_token` and `:lock`; this
library intentionally does not couple callers to Redis.

All requests are pinned to `tossapi.HostOpenAPI` (`https://openapi.tossinvest.com`).
HTTP, non-lowercase HTTPS schemes, userinfo, ports, opaque URLs,
non-allowlisted hosts, and all redirects are rejected. Standard Go transports
are copied at construction; unsafe TLS callbacks/configuration are rejected,
while offline fake RoundTrippers and independently-owned custom root CAs work.
This prevents a Bearer token or OAuth secret being sent to another authority.

## Public API

| Symbol | Purpose |
| --- | --- |
| `HostOpenAPI` | Pinned live Open API authority |
| `NewOAuthClient`, `OAuthClient.Issue` | OAuth2 client-credentials issue only |
| `TokenProvider`, `NewClient` | Caller-owned usable-token retrieval |
| `Client.Prices` | `GET /api/v1/prices` (1–200 symbols) |
| `Client.Stocks` | `GET /api/v1/stocks` (1–200 symbols) |
| `Client.MarketCalendar` | `GET /api/v1/market-calendar/KR` or `/US` |
| `NewFlowClient`, `FlowClient` | Gatewayd-backed read boundary for investor rankings, sectors, KR constituents, KR 1d sector rankings, and the symbol-master stock and price reads |
| `Limiter`, `WithLimiter` | Pre-request hook; default is no-op |
| `ParseResponse`, `ResponseError`, `RateLimitError` | Toss envelope and non-JSON response errors |
| `ErrUnsafeTransport` | Unsafe standard transport configuration rejection |
| `TransportError`, `ErrTransportFailure` | Fixed, non-leaking transport failure taxonomy |

Endpoint results are `json.RawMessage`, preserving Toss decimal strings and
fields without making a lossy schema commitment in v0.

## Error response compatibility

`ParseResponse` follows Python's `parse_toss_response` behavior:

| Response | Go behavior |
| --- | --- |
| JSON 2xx with `result` | Return `result` |
| Other JSON 2xx | Return complete JSON payload |
| JSON non-2xx | `*ResponseError` with normalized `ErrorEnvelope` |
| Non-JSON response | `*ResponseError`, code `non-json-response`, request ID from `X-Request-Id` or `CF-Ray` |
| HTTP 429 | `*RateLimitError` (including non-JSON 429) |

## Rate limits

Rate policy is an application concern. The Python reference policy is shown for
integration planning only; this package enforces none by default.

| API group | Reference limit |
| --- | --- |
| AUTH | 5 TPS |
| MARKET_DATA (prices) | 10 TPS |
| MARKET_INFO (calendar) | 3 TPS |

Run local checks for this embedded package with `go vet ./internal/tossapi` and
`go test ./internal/tossapi`.
