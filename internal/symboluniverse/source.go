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
	SaveApproval   func(ctx context.Context, key string, cursor json.RawMessage, authorizedAt time.Time) error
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
	cursor := json.RawMessage(`{}`)
	slot, scheduled := eventscheduler.ScheduledSlot(ctx)
	if scheduled && slot.Equal(s.ApprovedSlot) && s.ApprovedDigest != "" {
		digest, err := snapshotDigest(s.Market, rows)
		if err != nil {
			return nil, nil, errors.Join(failure("universe_snapshot"), err)
		}
		if digest == s.ApprovedDigest {
			if s.SaveApproval == nil {
				return nil, nil, failure("universe_approval_record")
			}
			slot = slot.UTC()
			cursor, err = json.Marshal(struct {
				Digest string    `json:"approved_snapshot_sha256"`
				Slot   time.Time `json:"approved_slot"`
			}{Digest: digest, Slot: slot})
			if err != nil {
				return nil, nil, errors.Join(failure("universe_approval_record"), err)
			}
			// Keep each authorization independently of the mutable daily checkpoint.
			key := string(s.Market) + "_symbol_universe:approval:" + slot.Format(time.RFC3339) + ":" + digest
			if err := s.SaveApproval(ctx, key, cursor, time.Now().UTC()); err != nil {
				return nil, nil, errors.Join(failure("universe_approval_record"), err)
			}
			approvedDigest = digest
		}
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
		return cursor, struct {
			Counts
			ApprovedSlot time.Time `json:"approved_slot"`
		}{Counts: counts, ApprovedSlot: slot}, nil
	}
	return cursor, counts, nil
}
