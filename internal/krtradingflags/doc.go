// Package krtradingflags implements the fillwire event-scheduler sources for
// auto_trader's KR trading-state flags (관리·시장경고·정리매매·거래정지) and the
// offline parity compare.
//
// The row contract is auto_trader's contract section "KR 관리·시장경고·정리매매·
// 거래정지 플래그 (hk 6503)": public.kr_symbol_trading_flags keyed by
// (symbol, category), the closed vocabulary, and the write guard (a newer
// observed_at only replaces, an unmapped state never overwrites a mapped one,
// a symbol absent from the Naver list is not cleared). See
// docs/event-scheduler.md.
package krtradingflags
