Vendored verbatim from auto_trader `contracts/level-plans/v2` at commit
`d12fdf4a8` (hk 8002, auto_trader#2876). Do not edit; re-vendor from a newer
auto_trader commit and update this pin.

`GET /trading/api/level-plans/v2?market=kr` with header `X-Level-Plans-Token`.
Fillwire's loader (`internal/stratruncmd/level_plans.go`) decodes the response
strictly against this schema (`additionalProperties: false`).

The contract carries no field for a quote max age or a plan score. Fillwire
reads three optional keys from `trigger.params` once hk 8003 adds them:
`max_quote_age_seconds` (whole seconds), `scoring_score` (decimal, higher
first) and `scoring_rank` (integer, lower first, breaks equal scores). Without
them the `-max-age` flag bounds quote age and ranking falls back to plan id
order. The stop's bounded order price (hk 8003) and `broker_final_filled_qty`
in the E1 exposure read (hk 8004) are read when present; until then the stop
price is the mandate's cap and a cancelled leg stays unsettled (fail-closed).
