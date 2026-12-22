package krcandles

import (
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// AuctionWindow is the bar-start range (KST clock, both ends inclusive) whose
// stored first receipts may get one revision, chosen by when the read was
// observed. The first two windows mirror auto_trader _auction_window:
//
//	observed 09:05 <= t < 09:30 KST -> bars 08:59..09:00 (opening auction)
//	observed 15:35 <= t < 16:00 KST -> bars 15:19..15:30 (closing auction)
//
// The third one differs from auto_trader on purpose (hk 9770). KIS fills the
// 15:30 closing trade late, so a read observed 16:05 <= t < 16:35 KST may
// revise only the 15:30 bar. That is the closing read of the poller, which
// pages the KRX chart up to 15:30:00 KST. auto_trader has no such read, so
// its window ends at 16:00.
//
// All windows apply only on a KRX trading day. ok is false outside them.
type AuctionWindow struct {
	From, To int // minutes after KST midnight, inclusive
}

// AuctionWindowAt returns the revision window for a read observed at
// observedBefore.
func AuctionWindowAt(observedBefore time.Time, calendar *marketminute.Calendar) (AuctionWindow, bool) {
	local := observedBefore.In(kst.Zone)
	clock := local.Hour()*60 + local.Minute()
	var window AuctionWindow
	switch {
	case 9*60+5 <= clock && clock < 9*60+30:
		window = AuctionWindow{From: 8*60 + 59, To: 9 * 60}
	case 15*60+35 <= clock && clock < 16*60:
		window = AuctionWindow{From: 15*60 + 19, To: 15*60 + 30}
	case 16*60+5 <= clock && clock < 16*60+35:
		// The closing read of hk 9770: only the 15:30 bar, see the comment above.
		window = AuctionWindow{From: 15*60 + 30, To: 15*60 + 30}
	default:
		return AuctionWindow{}, false
	}
	if calendar == nil || !calendar.KRTradingDay(local) {
		return AuctionWindow{}, false
	}
	return window, true
}

// revisionCandidate is the Python condition on a bar that was NOT inserted
// (its key already existed): a KRX KIS bar with positive volume, on the KST
// date of the observation, whose start lies inside the window. The SQL then
// also requires the stored row to have been received before observedBefore
// and not to come from a backfill or promotion batch.
func revisionCandidate(bar marketminute.Bar, observedBefore time.Time, window AuctionWindow) bool {
	if bar.Venue != VenueKRX || bar.Source != SourceKIS || sign(bar.Volume) <= 0 {
		return false
	}
	if bar.SessionDate.Format("2006-01-02") != observedBefore.In(kst.Zone).Format("2006-01-02") {
		return false
	}
	local := bar.TimeUTC.In(kst.Zone)
	// Python compares datetime.time values, seconds included; bar starts are
	// whole minutes, so a minute compare is the same test.
	clock := local.Hour()*60 + local.Minute()
	return window.From <= clock && clock <= window.To && local.Second() == 0
}
