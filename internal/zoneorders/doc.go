// Package zoneorders sends LIMIT GTC spot orders to Binance Spot Demo (virtual
// money) for a caller's price zones and follows them to proven fills. It decides
// no price, size or time: its caller does. It reads no environment variable and
// logs nothing.
//
// # Journal
//
// One directory holds orders.jsonl, appended to under an exclusive lock, one
// JSON object a line, each written and fsynced before anything acts on it. A
// claim is on disk before its order is sent, and an order is sent at most once.
// Open cuts a last line that has no newline, which nothing was done for, and
// records that in a torn_tail line. Any other line it cannot replay makes Open
// fail with the file as it was. After a failed append the Manager refuses every
// further write until it is opened again.
//
// The caller names an order by zone and leg (entry1, entry2, entry3, exit).
// Its client order id is "zn1-" and the first 32 hex characters of SHA-256 over
// zone, leg and attempt number, separated by zero bytes. A zone holds one
// symbol.
//
// # States
//
//	claimed   → accepted | rejected | not_sent | uncertain
//	uncertain → accepted | absent
//	accepted  → done
//
// rejected, not_sent, absent and done are final. A claim with no result when
// the journal is opened becomes uncertain. An uncertain order is never sent
// again.
//
//   - not_sent: nothing left this process.
//   - rejected: the exchange refused the order.
//   - uncertain: it may or may not exist. This includes the refusal "Duplicate
//     order sent.", because an earlier order under the id may exist.
//   - done: the exchange's status is final and the journaled fills add up to
//     its executed quantity.
//
// # Absent
//
// Resolve looks an uncertain order up by client order id. When the exchange
// does not have it, that alone proves nothing. The order is absent only when
//
//   - at least five minutes have passed since the claim, and
//   - the page of the symbol's trades since one minute before the claim is
//     complete, and
//   - no trade on it has the order's side, a time from one minute before to
//     five minutes after the claim, a price the limit allows and a quantity no
//     larger than the order's. Trades of another order of this journal do not
//     count.
//
// Otherwise it stays uncertain, and the gates below apply to its zone.
//
// # Gates
//
// A claim is refused, with no line and no call, while the zone has a claimed or
// uncertain order (except as below) or the leg an accepted one; for an entry
// leg that had an accepted or done order; after three claims of the leg in a row
// ended rejected, not_sent or absent; for an exit larger than the zone's held
// quantity; and for a symbol other than that of the zone's accepted or done
// orders.
//
// An uncertain entry order does not refuse an exit claim: the exit is at most
// the held quantity, which fills prove. It still refuses an entry claim, and an
// uncertain exit refuses every claim. A version without this exception cannot
// open a journal that holds such an exit claim.
//
// For an entry leg the refusal after three failures is for good. The exit leg
// is refused only until 60 seconds have passed since the latest failure, so
// that a held position can still be sold after a short outage. Then one more
// claim is allowed, and if that fails too the 60 seconds start again. A failure
// is timed by the line that made the claim rejected, not_sent or absent, not by
// the claim line, and a claim by its own line, so a journal replays as it was
// written. A done order ends the run of failures.
//
// Held quantity is what was bought, minus what was sold, minus the commissions
// paid in the base asset (the symbol without USDT), from the journal's fills
// only and in exact arithmetic. The account balance is never read.
package zoneorders
