package minutebackfill

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/marketminute"
)

func completeInPi(ctx context.Context, calendar *marketminute.Calendar, pi PiReader, job Job) (bool, error) {
	want, err := expectedSessionMinutes(calendar, job)
	if err != nil {
		return false, err
	}
	if len(want) == 0 {
		return false, nil
	}
	have, err := pi.Times(ctx, job)
	if err != nil {
		return false, err
	}
	starts := make(map[int64]struct{}, len(want))
	for _, at := range want {
		starts[at.Unix()] = struct{}{}
	}
	for _, at := range have {
		if _, ok := starts[at.UTC().Unix()]; ok {
			delete(starts, at.UTC().Unix())
		}
	}
	return len(starts) == 0, nil
}

// expectedSessionMinutes returns the exact minute starts that make a day
// complete: KR regular and after sessions, NXT's three sessions, US premarket,
// regular and postmarket, or every UTC minute for crypto.
func expectedSessionMinutes(calendar *marketminute.Calendar, job Job) ([]time.Time, error) {
	from, _, err := job.Bounds()
	if err != nil {
		return nil, err
	}
	var want []time.Time
	appendRange := func(start, end time.Time) {
		for at := start; at.Before(end); at = at.Add(time.Minute) {
			want = append(want, at.UTC())
		}
	}
	switch job.Market {
	case "kr":
		if calendar == nil {
			return nil, errors.New("exchange calendar is required for pi completeness")
		}
		if !calendar.KRTradingDay(from) {
			return nil, nil
		}
		switch job.Venue {
		case "KRX":
			open, closeAt, ok := calendar.KRRegularBounds(from)
			if !ok {
				return nil, nil
			}
			appendRange(open, closeAt)
			// The separate after-hours session starts at 16:00 KST.
			appendRange(time.Date(from.Year(), from.Month(), from.Day(), 16, 0, 0, 0, from.Location()),
				time.Date(from.Year(), from.Month(), from.Day(), 20, 0, 0, 0, from.Location()))
		case "NXT":
			day := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, from.Location())
			appendRange(day.Add(8*time.Hour), day.Add(8*time.Hour+50*time.Minute))
			appendRange(day.Add(9*time.Hour), day.Add(15*time.Hour+20*time.Minute))
			appendRange(day.Add(15*time.Hour+40*time.Minute), day.Add(20*time.Hour))
		}
	case "us":
		if calendar == nil {
			return nil, errors.New("exchange calendar is required for pi completeness")
		}
		open, closeAt, ok := calendar.USRegularBounds(from)
		if !ok {
			return nil, nil
		}
		day := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, marketminute.Eastern)
		appendRange(day.Add(4*time.Hour), open)
		appendRange(open, closeAt)
		postEndHour := 20
		if closeAt.Hour() != 16 || closeAt.Minute() != 0 {
			postEndHour = 17
		}
		appendRange(closeAt, time.Date(day.Year(), day.Month(), day.Day(), postEndHour, 0, 0, 0, marketminute.Eastern))
	case "crypto":
		start := from.UTC()
		appendRange(start, start.Add(24*time.Hour))
	default:
		return nil, errors.New("invalid market for pi completeness")
	}
	unique := make(map[int64]struct{}, len(want))
	for _, at := range want {
		unique[at.Unix()] = struct{}{}
	}
	out := make([]time.Time, 0, len(unique))
	for _, at := range want {
		if _, ok := unique[at.Unix()]; ok {
			out = append(out, at)
			delete(unique, at.Unix())
		}
	}
	return out, nil
}
