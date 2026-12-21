
## Added documented Benzinga examples (hk 6659)

- `split_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/get-splits.
- `merger_acquisition_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/get-ma.
- `offering_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/get-offerings.
- `fda_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/get-fda.
- `ipo_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/get-ipos.
- `option_activity_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/get-optionactivity.
- `insider_trade_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/insider-transaction/get-insider-transaction-filing.
- `congress_trade_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/government-trades/get-government-trades.
- `analyst_insight_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/calendar-api/analyst-insights/get-analyst-insights.
- `ipo_schema_doc_example.json` combines the documented IPO response fields with the OpenAPI schema examples for `date`, `deal_status`, and `price_public_offering`; it is a schema example, not a captured provider response.
- `call_summary_doc_example.json` is the first documented `Response (200 OK)` JSON body from https://docs.benzinga.com/api-reference/delivery-api/summaries/fetch-summaries (hk 7920; IDs are the docs' example values, no live key was used).

## Fillwire parity (hk 9665)

The provider fixtures above and the base calendar fixtures were copied from
Auto Trader `ef82af12607:tests/fixtures/benzinga_calendars/`.
`at_parity.json` records that revision's `extract_rows`, `normalize_row`,
`content_hash` and repository payload redaction output at the fixed instant
`2026-12-21T21:00:00Z`. It uses the Go capture field names, numeric strings
at scale 8 for comparison, and null entries for excluded rows.
The copied call-summary fixture is for a separate Auto Trader schedule.
`wiim_authorization_regression.json` is a synthetic WIIM row (no live key was
used) whose ordinary `authorization` headline and URL slug check that normalized
titles, links and fallback event ids come from the unredacted provider row while
the stored payload remains redacted.
