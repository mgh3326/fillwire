// Package binancespotdemo places and reads LIMIT GTC spot orders on Binance
// Spot Demo (virtual money) through its REST API at BaseURL, and reaches no
// other host. One call sends at most one HTTP request and nothing is retried.
//
// Place answers with one of three outcomes or with an error:
//
//   - Accepted: the exchange returned this order with its order id. The order
//     exists; Order.Status may already say filled or expired.
//   - Rejected: the exchange refused this request, which created no order. An
//     earlier order under the same client order id may still exist (the
//     message "Duplicate order sent."), so never reuse a client order id.
//   - Uncertain: the order may or may not exist. Do not send it again. Look it
//     up by client order id and read the trades. ErrNotFound alone does not
//     prove that the order was never accepted.
//   - ErrNotSent: nothing left this process. No order was created. Every local
//     refusal (bad input, off-filter price) is also an ErrNotSent.
//   - *Stop: HTTP 401, 403, 418 or 429. Stop calling, for at least RetryAfter
//     when the exchange gave one. From Place the outcome is Uncertain.
//
// Cancel returns the exchange's view of the canceled order, or ErrNotOpen when
// there was no open order to cancel, which says nothing about whether it
// filled. After any other error except ErrNotSent the order's state is
// unknown: Lookup it.
package binancespotdemo
