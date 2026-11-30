package krauction

import (
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// The KRX single-price auction windows (start-inclusive, end-exclusive):
// the 30 minutes before the regular open and the 10 minutes before the
// close, the windows auto_trader's reader derives from the XKRX session
// bounds for last_before_end
// (https://global.krx.co.kr/contents/GLB/06/0604/0604010100/GLB0604010100T3.jsp).
// The bounds are per date (marketminute.Calendar.KRRegularBounds): 09:00 and
// 15:30 KST, 10:00 open on the first trading day of a year, and the
// calendar's kr_sessions overrides (the college entrance exam day).
const (
	openAuctionLength  = 30 * time.Minute
	closeAuctionLength = 10 * time.Minute
)

// Windows returns the opening and closing auction windows of the KST date
// of day, and false on a closed day.
func Windows(day time.Time, calendar *marketminute.Calendar) ([2]Window, bool) {
	open, close, ok := calendar.KRRegularBounds(day)
	if !ok {
		return [2]Window{}, false
	}
	return [2]Window{
		{Phase: PhaseOpen, Start: open.Add(-openAuctionLength), End: open},
		{Phase: PhaseClose, Start: close.Add(-closeAuctionLength), End: close},
	}, true
}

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
	if local.Format("2006-01-02") != sessionDate {
		return PhaseOther
	}
	windows, ok := Windows(local, calendar)
	if !ok {
		return PhaseOther
	}
	for _, w := range windows {
		if !received.Before(w.Start) && received.Before(w.End) {
			return w.Phase
		}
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
		windows, ok := Windows(day.AddDate(0, 0, i), calendar)
		if !ok {
			continue
		}
		for _, w := range windows {
			if now.Before(w.UnsubscribeAt()) {
				return w, nil
			}
		}
	}
	return Window{}, errNoWindow
}
