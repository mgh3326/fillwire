package chartapi

import (
	"fmt"
	"math/big"
	"time"
)

func aggregateWidth(interval Interval) time.Duration {
	switch interval {
	case Interval1h:
		return time.Hour
	case Interval4h:
		return 4 * time.Hour
	default:
		return 0
	}
}

// sessionWindows supplies full, ordered session segments intersecting a range.
type sessionWindows interface {
	Windows(from, until time.Time) [][2]time.Time
}

// aggregateBuckets applies [from, until) to bucket starts. Caps charge the
// full expected minute count, including short buckets at a segment's end.
func aggregateBuckets(adapter Adapter, window Range, width time.Duration) ([]Range, error) {
	limitError := fmt.Errorf("%w: aggregated range exceeds the %d-minute budget", ErrInvalid, adapter.MaxBars)
	var segments [][2]time.Time
	if adapter.Market == "crypto" {
		segments = [][2]time.Time{{window.From.Truncate(width), window.Until.Truncate(width).Add(width)}}
	} else {
		sched, ok := adapter.Schedule.(sessionWindows)
		if !ok {
			return nil, ErrUnsupported
		}
		if window.Until.Sub(window.From) > 366*24*time.Hour {
			return nil, limitError
		}
		segments = sched.Windows(window.From, window.Until)
	}
	var out []Range
	budget := adapter.MaxBars
	for _, segment := range segments {
		start, end := segment[0].UTC(), segment[1].UTC()
		if start.Before(window.From) {
			start = start.Add((window.From.Sub(start) / width) * width)
			if start.Before(window.From) {
				start = start.Add(width)
			}
		}
		for ; start.Before(end) && start.Before(window.Until); start = start.Add(width) {
			until := start.Add(width)
			if end.Before(until) {
				until = end
			}
			bucket := Range{From: start, Until: until}
			expected := minuteStarts(bucket)
			if expected == 0 {
				continue
			}
			budget -= expected
			if budget < 0 {
				return nil, limitError
			}
			out = append(out, bucket)
		}
	}
	return out, nil
}

// minuteStarts counts minute-grid timestamps in [From, Until), including a
// minute at the start of a short tail such as [11:00:00, 11:00:30).
func minuteStarts(bucket Range) int {
	ceilMinute := func(t time.Time) time.Time {
		minute := t.Truncate(time.Minute)
		if minute.Before(t) {
			return minute.Add(time.Minute)
		}
		return minute
	}
	return int(ceilMinute(bucket.Until).Sub(ceilMinute(bucket.From)) / time.Minute)
}

func aggregateBars(buckets []Range, minutes []BarStatus) []BarStatus {
	out := make([]BarStatus, 0, len(buckets))
	for _, bucket := range buckets {
		for len(minutes) > 0 && minutes[0].Time.Before(bucket.From) {
			minutes = minutes[1:]
		}
		end := 0
		for end < len(minutes) && minutes[end].Time.Before(bucket.Until) {
			end++
		}
		out = append(out, aggregateBar(bucket, minutes[:end]))
		minutes = minutes[end:]
	}
	return out
}

func aggregateBar(bucket Range, minutes []BarStatus) BarStatus {
	out := BarStatus{Time: bucket.From, MinutesExpected: minuteStarts(bucket)}
	bar := Bar{Time: bucket.From}
	var volume, value big.Rat
	var maxHigh, minLow *big.Rat
	allVolume, allValue, forming := true, true, false
	for _, minute := range minutes {
		b := minute.Bar
		if b == nil {
			continue
		}
		high, highOK := decimal(b.High)
		low, lowOK := decimal(b.Low)
		if !highOK || !lowOK || !ValidDecimal(b.Open) || !ValidDecimal(b.Close) {
			continue
		}
		if out.MinutesPresent == 0 {
			bar.Open, bar.Source = b.Open, b.Source
		} else if bar.Source != b.Source {
			bar.Source = ""
		}
		if maxHigh == nil || high.Cmp(maxHigh) > 0 {
			maxHigh, bar.High = high, b.High
		}
		if minLow == nil || low.Cmp(minLow) < 0 {
			minLow, bar.Low = low, b.Low
		}
		out.MinutesPresent++
		forming = forming || minute.Status == StatusForming
		bar.Close = b.Close
		v, ok := decimal(b.Volume)
		if ok {
			volume.Add(&volume, v)
		}
		allVolume = allVolume && ok
		v, ok = decimal(b.Value)
		if ok {
			value.Add(&value, v)
		}
		allValue = allValue && ok
	}
	if out.MinutesPresent > 0 {
		if allVolume {
			scale, _ := volume.FloatPrec()
			bar.Volume = volume.FloatString(scale)
		}
		if allValue {
			scale, _ := value.FloatPrec()
			bar.Value = value.FloatString(scale)
		}
		out.Bar = &bar
	}
	switch {
	case out.MinutesPresent < out.MinutesExpected:
		out.Status = StatusIncomplete
	case forming:
		out.Status = StatusForming
	default:
		out.Status = StatusConfirmed
	}
	return out
}

func decimal(raw string) (*big.Rat, bool) {
	if !ValidDecimal(raw) {
		return nil, false
	}
	return new(big.Rat).SetString(raw)
}
