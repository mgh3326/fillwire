package binancefills

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"
)

const ingestPath = "/trading/api/binance-live-fills/ingest"

var errDelivery = errors.New("Binance fills ingest failed")

// ErrAccountFingerprint requires a corrected account alias and reconciliation.
var ErrAccountFingerprint = errors.New("binance-fills: account_fingerprint_mismatch")

type delivery struct {
	client          *http.Client
	endpoint, token string
}

type itemResult struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
}

func (r itemResult) retryable() bool {
	if r.Status != "rejected" {
		return false
	}
	switch r.Reason {
	case "attribution_pending", "attribution_unavailable", "storage_error":
		return true
	default:
		return false
	}
}

func (d delivery) send(ctx context.Context, b batch) ([]itemResult, error) {
	raw, err := json.Marshal(b)
	if err != nil {
		return nil, errDelivery
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, errDelivery
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Binance-Fills-Ingest-Token", d.token)
	res, err := d.client.Do(req)
	if err != nil {
		return nil, errDelivery
	}
	defer res.Body.Close()
	var body struct {
		Results []itemResult `json:"results"`
	}
	payload, err := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
	if res.StatusCode != http.StatusOK || err != nil || len(payload) > 1<<20 ||
		json.Unmarshal(payload, &body) != nil || len(body.Results) != len(b.Fills) {
		return nil, errDelivery
	}
	for _, item := range body.Results {
		switch item.Status {
		case "inserted", "unchanged", "rejected":
		default:
			return nil, errDelivery
		}
	}
	return body.Results, nil
}

func (d delivery) run(ctx context.Context, s *spool, log *slog.Logger, now func() time.Time) error {
	const poll = 250 * time.Millisecond
	delay := poll
	var failedFrom time.Time
	for ctx.Err() == nil {
		b, end, lost, err := s.next()
		if err != nil {
			return err
		}
		if lost {
			if err := s.recordGap("", time.Unix(0, 0), now(), "spool_record"); err != nil {
				return err
			}
			log.Warn("Binance 체결 spool 손상", "records", 1)
		} else if len(b.Fills) == 0 {
			wait(ctx, poll)
			continue
		} else {
			results, err := d.send(ctx, b)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				if failedFrom.IsZero() {
					start := b.Fills[0].TradeTime
					for _, item := range b.Fills[1:] {
						if item.TradeTime.Before(start) {
							start = item.TradeTime
						}
					}
					if err := s.recordGap("", start, now(), "ingest_unavailable"); err != nil {
						return err
					}
					failedFrom = start
				}
				log.Warn("Binance 체결 전송 재시도", "pending", len(b.Fills))
				wait(ctx, delay)
				delay = min(delay*2, 30*time.Second)
				continue
			}
			pending, err := finishBatch(s, b, results, log)
			if err != nil {
				return err
			}
			// Sync the retry copy before acknowledging the main journal.
			if len(pending.Fills) > 0 {
				if err := s.enqueueRetry(pending); err != nil {
					return err
				}
			}
			if !failedFrom.IsZero() {
				if err := s.recordGap("", failedFrom, now(), "ingest_recovered"); err != nil {
					return err
				}
				failedFrom = time.Time{}
			}
			delay = poll
		}
		if err := s.ack(end); err != nil {
			return err
		}
	}
	return nil
}

func finishBatch(s *spool, b batch, results []itemResult, log *slog.Logger) (batch, error) {
	pending := batch{SourceRunID: b.SourceRunID}
	for i, item := range results {
		if item.Status == "rejected" && item.Reason == "account_fingerprint_mismatch" {
			f := b.Fills[i]
			if err := s.recordGap(f.Product, f.TradeTime, time.Time{}, "account_fingerprint_mismatch"); err != nil {
				return batch{}, err
			}
			return batch{}, ErrAccountFingerprint
		}
	}
	counts := make(map[string]int)
	for i, item := range results {
		counts[item.Status]++
		f := b.Fills[i]
		switch {
		case item.retryable():
			pending.Fills = append(pending.Fills, f)
		case item.Status == "rejected":
			if err := s.recordGap(f.Product, f.TradeTime, f.TradeTime, "ingest_rejected"); err != nil {
				return batch{}, err
			}
		}
	}
	log.Info("Binance 체결 전송 결과", "inserted", counts["inserted"],
		"unchanged", counts["unchanged"], "rejected", counts["rejected"], "pending", len(pending.Fills))
	return pending, nil
}

func wait(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
