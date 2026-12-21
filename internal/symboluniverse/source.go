package symboluniverse

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
)

type Store interface {
	Apply(ctx context.Context, market Market, snapshot map[string]Row, approvedDigest string) (Counts, error)
}

type Source struct {
	Market         Market
	Fetch          Fetch
	Store          Store
	ApprovedSlot   time.Time
	ApprovedDigest string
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
	var approvedDigest string
	slot, scheduled := eventscheduler.ScheduledSlot(ctx)
	if scheduled && slot.Equal(s.ApprovedSlot) {
		approvedDigest = s.ApprovedDigest
	}
	counts, err := s.Store.Apply(ctx, s.Market, rows, approvedDigest)
	if err != nil {
		var coverage *CoverageError
		if errors.As(err, &coverage) {
			return nil, coverage, err
		}
		var code failure
		if errors.As(err, &code) {
			return nil, nil, err
		}
		return nil, nil, errors.Join(failure("universe_store"), err)
	}
	if counts.ApprovedSnapshotSHA256 != "" {
		audit := struct {
			Digest string    `json:"approved_snapshot_sha256"`
			Slot   time.Time `json:"approved_slot"`
		}{Digest: counts.ApprovedSnapshotSHA256, Slot: slot}
		cursor, err := json.Marshal(audit)
		if err != nil {
			return nil, nil, err
		}
		return cursor, struct {
			Counts
			ApprovedSlot time.Time `json:"approved_slot"`
		}{Counts: counts, ApprovedSlot: slot}, nil
	}
	return nil, counts, nil
}
