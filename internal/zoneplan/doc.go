// Package zoneplan decides when a zone order plan of the rule
// zone-fvg-1h-long-v1 enters and exits, on Binance Spot Demo (virtual money).
// It is pure: every fact, including the current time, is an argument, and it
// reads, stores and sends nothing. All money and quantity arithmetic is exact;
// only an order's price and quantity are rounded, by
// binancespotdemo.Filters.Fit.
//
//   - Admit answers whether a zone may be entered, with its three buys or one
//     refusal reason. SortCandidates gives the order in which zones are asked,
//     and the caller adds each admitted zone to the Portfolio of the next.
//   - Target.Read keeps the first target price, t1.
//   - Next returns the single next step of an entered zone.
//   - Summarize adds up a finished zone, and LossStreak counts the losses that
//     halve the next zone's size.
//
// # Size
//
// The planned average price is top/4 + mid/4 + bottom/2 and the stop share is
// (average − stop) / average. A zone's total is 100 USDT over the stop share,
// at most 2000 USDT, and half of that after two or more losses in a row. The caller
// subtracts from free USDT the fitted price times quantity of each pending buy
// of unfinished zones that can still be sent, and all buys admitted since the
// balance read. Unknown availability gives balance_unknown. Less than 100 USDT
// usable (98% of available) gives insufficient_balance. Both allow another try.
// The smaller of the planned total and usable USDT is fixed at admission.
// Units are that amount / average: a quarter is bought at top, a quarter at mid and a
// half at bottom.
//
// # Next step
//
// The first row that applies is the step. A quote is usable when it was received
// at most 15 seconds before now, not after it, and has 0 < bid < ask.
//
//	 #  when                                                        step
//	 1  an order that is not a stuck buy has an unknown result      resolve that order
//	 2  no exit mark, and now ≥ expires_at                          mark exit: expiry when something is held, else unfilled
//	 3  no exit mark, quote usable, t1 mark, held > 0,              mark exit: breakeven
//	    bid ≤ average paid
//	 4  no exit mark, quote usable, t1 mark, held > 0,              mark exit: target2
//	    bid ≥ average paid + 2 × (t1 − average paid)
//	 5  no exit mark, no t1 mark, quote usable, bid ≤ stop          mark exit: stopped when something is held, else unfilled
//	 6  no exit mark, no t1 mark, quote usable, held > 0, bid ≥ t1  mark t1
//	 7  exit mark or t1 mark, and a buy that is not stuck is open   cancel that buy
//	 8  a sell is open for 5 seconds or more                        cancel that sell
//	 9  a sell is open for less than 5 seconds                      wait
//	10  exit mark, and held passes Filters.Fit                      sell held; without a usable quote, wait
//	11  exit mark, held is zero or below a minimum, no stuck buy    finish, with the unsold quantity
//	12  t1 mark without a half quantity                             mark half: half of what is held, or all of
//	                                                                it when that half is below a minimum
//	13  t1 mark, and less than the half quantity is sold            sell the rest, at most what is held;
//	                                                                without a usable quote, wait. A rest below a
//	                                                                minimum counts as sold
//	14  no t1 mark, no stuck buy, and a buy leg was never accepted  buy that leg, in the order entry1, entry2,
//	    and was tried fewer than three times                        entry3
//	15  nothing is held, no buy is open or left to try, and no      finish
//	    buy is stuck
//	16  otherwise                                                   wait
//
// A sell price is the bid × 0.997, rounded down to the tick by Filters.Fit. A
// minimum is the minimum quantity or the minimum notional; any other refusal of
// a sale by Filters.Fit is an error. Without a usable quote the minimums are
// decided with the stop price.
//
// The caller stores the content of a mark step and asks again. Marks are never
// removed and an exit mark is never replaced. A leg that was accepted once is
// never bought again, also when it was canceled without a fill.
//
// # A stuck buy
//
// A buy whose resolve or cancel failed is stuck (Order.Stuck) until the caller
// tries it again. Rows 1 and 7 skip it, so that rows 2 to 6, 8 to 10, 12 and 13
// work on what is proven held: a sale is never larger than that, and what the
// buy turns out to have filled is sold by the same rows once it is read. It is
// still outstanding, so with one rows 11, 14 and 15 do not apply. A sell is
// never stuck: after a failed resolve or cancel of a sell the caller takes no
// further step, as a second sale could sell twice.
//
// A Stop of the exchange and a journal failure make no buy stuck. After a Stop
// the caller makes no call for a while, and a journal failure ends its run.
//
// # What the caller stores
//
// Its zone facts and three buys from the admission, its orders and fills, the
// marks, and the Target: the one read from the admitted record, then each one
// that Read changes, final or not. After the first fill a record carries the
// fixed t1 only when its as_of or touch_open is H, so a restarted caller cannot
// always rebuild a lost target from the newest record: without the stored one,
// a later record can make it final without a t1, and then no t1 mark is made.
// The t1 mark keeps the t1 it reached.
package zoneplan
