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
	var start, end time.Time
	switch job.Market {
	case "kr":
		if calendar == nil {
			return nil, errors.New("exchange calendar is required for pi completeness")
		}
		start = from
		end = from.AddDate(0, 0, 1)
	case "us":
		if calendar == nil {
			return nil, errors.New("exchange calendar is required for pi completeness")
		}
		start = time.Date(from.Year(), from.Month(), from.Day(), 4, 0, 0, 0, marketminute.Eastern)
		end = time.Date(from.Year(), from.Month(), from.Day(), 20, 0, 0, 0, marketminute.Eastern)
	case "crypto":
		start = from.UTC()
		end = start.Add(24 * time.Hour)
	default:
		return nil, errors.New("invalid market for pi completeness")
	}
	var want []time.Time
	for at := start; at.Before(end); at = at.Add(time.Minute) {
		include := job.Market == "crypto"
		if job.Market == "kr" {
			segment := calendar.Segment(job.Market, map[string]string{"KRX": "KRX", "NXT": "NTX"}[job.Venue], at)
			include = segment == marketminute.SegmentKRXRegular || segment == marketminute.SegmentKRXAfter ||
				segment == marketminute.SegmentNXTPre || segment == marketminute.SegmentNXTOverlap || segment == marketminute.SegmentNXTPost
		}
		if job.Market == "us" {
			segment := calendar.Segment(job.Market, "NASD", at)
			include = segment == marketminute.SegmentUSPre || segment == marketminute.SegmentUSRegular || segment == marketminute.SegmentUSPost
		}
		if include {
			want = append(want, at.UTC())
		}
	}
	return want, nil
}
