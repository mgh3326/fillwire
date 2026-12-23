// Package zonedemo runs the zone order plans of the rule zone-fvg-1h-long-v1 on
// Binance Spot Demo (virtual money). Each pass it reads factortrail's zone
// report from a file, asks zoneplan what to do, sends and follows the orders
// through zoneorders, and writes results.json in the state directory.
//
// The journal of zoneorders is the only state that survives a restart: besides
// the orders it holds, per zone, a note for the admission or the final refusal,
// every change of the target, the marks and the end. A zone is named
// <symbol>/<formed_open in UTC RFC 3339>. See docs/zone-demo.md.
package zonedemo
