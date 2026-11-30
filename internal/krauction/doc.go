// Package krauction records KIS realtime expected executions (국내주식
// 실시간예상체결) during the KRX auctions into
// research.kr_auction_observations (hk 7544), the table auto_trader hk 7543
// created and documents in docs/agent-contracts/
// market-data-and-screener-contracts.md "KIS 실시간 예상체결 관측 (hk 7543)".
//
// Only the two pairs the table accepts are followed: H0STANC0 for KRX and
// H0NXANC0 for NXT. The integrated feed H0UNANC0 is never subscribed.
//
// The collector rides the KIS websocket session fillwire already owns (the
// [kis_book_tape] recorder's session, budget and KR targets). Around each
// KRX auction window (08:30-09:00 and 15:20-15:30 KST on calendar trading
// days) it plans the targets plus the preferred shares of every common stock
// among them, admits each registration into the shared subscription budget
// at the lowest priority, subscribes, and removes everything after the
// window. Every record of every frame becomes one row:
//
//   - frame_sha256 hashes the record's own KIS bytes, so a replayed record
//     hits ON CONFLICT DO NOTHING and the first commit's first_received_at,
//     batch_id and values stay;
//   - numbers are exact decimal text; an unknown or unproven value is NULL
//     with a field_reasons entry, never 0;
//   - provider_time_utc is set only when the record carries a valid
//     BSOP_DATE and STCK_CNTG_HOUR; the receipt date is never borrowed;
//   - phase comes from the receipt clock and the exchange calendar.
//
// Modes, default off: dry (validate and count), shadow (JSONL of the exact
// rows plus the raw record) and write (Postgres as at_marketdata_writer,
// INSERT ... ON CONFLICT DO NOTHING only).
package krauction
