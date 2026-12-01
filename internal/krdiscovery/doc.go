// Package krdiscovery is the KR mover discovery loop (hk 7713).
//
// Every minute it reads KIS's market-wide domestic fluctuation ranking
// (FHPST01700000, GET /uapi/domestic-stock/v1/ranking/fluctuation) for the
// venues open at that minute (KRX "J", NXT "NX"), computes each listed
// symbol's change against the previous close and against the session open,
// and promotes a symbol whose change crosses the threshold (default ±3%).
// A promoted symbol is demoted after it has not crossed for QuietAfter
// (default 30 minutes), and every promoted symbol is dropped when the KST
// date changes.
//
// market-tap's KR minute writer appends the promoted set to its targets
// after auto_trader's list (in process, Runner.Active). Subscribing the
// promoted symbols in fillwire serve's book tape is hk 7736.
//
// Every promotion, demotion and capped symbol is appended to a JSONL record
// with its time and reason, with one pass line per minute that says what
// each ranking read returned.
//
// The package reads one KIS transaction and nothing else. It issues no
// token, places no order and writes no database table.
package krdiscovery
