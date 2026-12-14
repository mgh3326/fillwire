# Working notes — hk task 9003

Goal: name KB minute-backfill failures by stage and safe error class, reject missing required chart header inputs before network access, and document the keys.

Data shape: `kbchart.Source.Fetch` returns `sourcepool.Result.Err`; `minutebackfill.Adapter` currently reduces it to `History.End=adapter_failed`; `Manifest` carries `History` into `probeRow`; `sourcepool.Equivalence` reduces adapter errors to `fetch_error` in `Report.FetchErrors`, printed by `gate` only as a verdict. KB credentials are chosen by `charttokens.Open` and token issuance happens inside `Source.Fetch` before chart `AcquireRequest`.

Playbook: robin-mode Bug. Acceptance: (1) a fake KB token endpoint returns failure; probe shows calls=0 and token issuance stage/error class without secret material; (2) gate output/report includes failing stage/error class; (3) missing `KB_CHART_IP_ADDR` or `KB_CHART_MAC_ADDR` is rejected before any token/network request; (4) docs/source-pool.md §KB and README list the four required KB env keys.

Hypotheses and falsifiers:
1. Token issuance is the calls=0 failure point. Falsifier: a fake KB token endpoint failure still results in a chart request or a nonzero chart request count. Code path predicts no `AcquireRequest`, so `HistoryStats.Calls=0`.
2. Missing chart IP/MAC is rejected locally before token issuance. Falsifier: source setup passes blank values and contacts token/chart endpoint. Current code does pass blanks; no such guard exists, so this is missing validation, not yet proven as the observed failure.
3. Chart HTTP/request/response failure occurs after one chart request and should have calls>=1. Falsifier: `AcquireRequest` is not observed; any such path would likely be token/config instead.
4. Invalid class/config can fail before requests. Falsifier: `item.Validate` plus `marketClass` accepts the test input. Repro uses `kospi`, so it is ruled out.

Base: `1da483d9c`. No tests run yet. Fake fixture approach only; no live calls, DBs, or brokers.
