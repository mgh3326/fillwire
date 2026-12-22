// Package krcandles writes closed KR one-minute bars to public.kr_candles_1m
// (hk 7492; hk 8719 moved it from research), the operational minute store
// auto_trader's session-minutes collector writes (hk 8715).
//
// The rules mirror auto_trader app/services/research_candles/
// session_minutes_collector.py (SqlMinuteWriter, _auction_window,
// _KR_INSERT, _KR_AUCTION_REVISION) at auto_trader@e6f8cd27b:
//
//   - first receipt: INSERT ... ON CONFLICT (time, symbol, venue) DO UPDATE
//     of the receipt columns only while the stored row has no genuine receipt
//     (legacy NULL batch, backfill or promotion), so a re-read never changes a
//     first receipt. The result counts such an attachment as inserted, as
//     auto_trader does;
//   - one transaction per symbol x venue read;
//   - a KRX bar of the opening (08:59-09:00 KST) or closing (15:19-15:30 KST)
//     auction that was already stored is offered to
//     public.kr_auction_minute_revisions while the read was observed in
//     09:05-09:30 or 15:35-16:00 KST of the same trading day (hk 6757).
//
// Bars come from internal/marketminute (closed-bar and accumulated-value
// rules, session labels) or from the websocket trade aggregator in
// internal/krminutews. This package never computes a bar; it checks that every
// bar it is handed belongs to one KR venue (a read that mixes symbols or
// venues is refused whole) and carries that venue's own session labels (a bar
// that does not is refused alone). A row the table refuses is also dropped
// alone; any other database failure fails the whole read.
//
// Three modes, default off: dry (count only), shadow (JSONL of the exact rows
// that would be inserted) and write (Postgres, role at_marketdata_writer).
package krcandles
