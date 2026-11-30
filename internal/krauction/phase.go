package krauction

import (
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// The KRX single-price auction windows (KST, start-inclusive, end-exclusive):
// 30 minutes before the 09:00 regular open and 10 minutes before the 15:30
// close, the windows auto_trader's reader uses for last_before_end
// (https://global.krx.co.kr/contents/GLB/06/0604/0604010100/GLB0604010100T3.jsp).
// The fillwire calendar knows closed days but not shifted session hours (for
// example the college entrance exam day), the same limit as the minute
// writer's session labels.
const (
	openAuctionStart  = 8*time.Hour + 30*time.Minute
	openAuctionEnd    = 9 * time.Hour
	closeAuctionStart = 15*time.Hour + 20*time.Minute
	closeAuctionEnd   = 15*time.Hour + 30*time.Minute
)

// Subscription margins around a window: registrations go out Lead before
// the window opens so they are live at its first second, and stay Tail after
// it ends so the last frames sent at the boundary arrive. Frames received in
// the margins are stored with phase other.
const (
	Lead = time.Minute
	Tail = 30 * time.Second
)

// PhaseAt is the phase of a frame received at received whose session date is
// sessionDate: an auction only on a calendar trading day, only when the
// session date is the receipt's own KST date, and only inside the window.
func PhaseAt(received time.Time, sessionDate string, calendar *marketminute.Calendar) Phase {
	if calendar == nil {
		return PhaseOther
	}
	local := received.In(kst.Zone)
	if local.Format("2006-01-02") != sessionDate || !calendar.KRTradingDay(local) {
		return PhaseOther
	}
	midnight := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	offset := local.Sub(midnight)
	switch {
	case openAuctionStart <= offset && offset < openAuctionEnd:
		return PhaseOpen
	case closeAuctionStart <= offset && offset < closeAuctionEnd:
		return PhaseClose
	}
	return PhaseOther
}

// Window is one auction window on one trading day.
type Window struct {
	Phase      Phase
	Start, End time.Time
}

// SubscribeAt is when the window's registrations go out.
func (w Window) SubscribeAt() time.Time { return w.Start.Add(-Lead) }

// UnsubscribeAt is when they are removed.
func (w Window) UnsubscribeAt() time.Time { return w.End.Add(Tail) }

// errNoWindow is returned when no trading day falls in the search horizon
// (a calendar that closes every day).
var errNoWindow = errors.New("krauction: no auction window in the next 30 days")

// NextWindow returns the first window whose subscription period has not
// ended at now: the window in progress (margins included) or the next one.
func NextWindow(now time.Time, calendar *marketminute.Calendar) (Window, error) {
	local := now.In(kst.Zone)
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	for i := 0; i < 30; i++ {
		d := day.AddDate(0, 0, i)
		if !calendar.KRTradingDay(d) {
			continue
		}
		for _, w := range []Window{
			{Phase: PhaseOpen, Start: d.Add(openAuctionStart), End: d.Add(openAuctionEnd)},
			{Phase: PhaseClose, Start: d.Add(closeAuctionStart), End: d.Add(closeAuctionEnd)},
		} {
			if now.Before(w.UnsubscribeAt()) {
				return w, nil
			}
		}
	}
	return Window{}, errNoWindow
}
