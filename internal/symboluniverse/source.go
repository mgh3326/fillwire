package symboluniverse

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

type Store interface {
	Apply(ctx context.Context, market Market, snapshot map[string]Row) (Counts, error)
}

type Source struct {
	Market Market
	Fetch  Fetch
	Store  Store
}

var kst = time.FixedZone("KST", 9*60*60)

// NextPoll returns the next daily Auto Trader slot, including weekends.
func (s Source) NextPoll(after time.Time) time.Time {
	hour, minute := 6, 15
	switch s.Market {
	case KR:
		hour, minute = 7, 10
	case US:
		hour, minute = 21, 30
	}
	local := after.In(kst)
	next := time.Date(local.Year(), local.Month(), local.Day(), hour, minute, 0, 0, kst)
	if !next.After(after) {
		next = next.AddDate(0, 0, 1)
	}
	return next
}

type failure string

func (f failure) Error() string { return string(f) }
func (f failure) Code() string  { return string(f) }

func (s Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	rows, err := Snapshot(ctx, s.Market, s.Fetch, time.Now)
	if err != nil {
		return nil, nil, errors.Join(failure("universe_snapshot"), err)
	}
	counts, err := s.Store.Apply(ctx, s.Market, rows)
	if err != nil {
		var code failure
		if errors.As(err, &code) {
			return nil, nil, err
		}
		return nil, nil, errors.Join(failure("universe_store"), err)
	}
	return nil, counts, nil
}
