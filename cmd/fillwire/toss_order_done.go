package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/tossws"
)

const tossOrderDoneLimit = 100

type tossOrderDoneClient interface {
	BookTossOrder(context.Context, sink.TossOrderDone) error
}

type tossOrderDoneSender struct {
	client tossOrderDoneClient
	logger *slog.Logger
	wait   func(time.Duration, <-chan struct{}) bool

	mu          sync.Mutex
	active      map[string]struct{}
	closing     bool
	retryStop   chan struct{}
	requestCtx  context.Context
	cancelReqs  context.CancelFunc
	requests    sync.WaitGroup
	lastMissing time.Time
}

func newTossOrderDoneSender(client tossOrderDoneClient, logger *slog.Logger) *tossOrderDoneSender {
	return newTossOrderDoneSenderWithWait(client, logger, func(delay time.Duration, stop <-chan struct{}) bool {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return true
		case <-stop:
			return false
		}
	})
}

func newTossOrderDoneSenderWithWait(client tossOrderDoneClient, logger *slog.Logger, wait func(time.Duration, <-chan struct{}) bool) *tossOrderDoneSender {
	ctx, cancel := context.WithCancel(context.Background())
	return &tossOrderDoneSender{client: client, logger: logger, wait: wait, active: make(map[string]struct{}),
		retryStop: make(chan struct{}), requestCtx: ctx, cancelReqs: cancel}
}

func (s *tossOrderDoneSender) Order(record tossws.Record) {
	order, ok := record.OrderObservation()
	if !ok || !(order.Event == "FILL" || order.Event == "CANCELED") || order.Order.ID == "" {
		return
	}
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return
	}
	if _, exists := s.active[order.Order.ID]; exists {
		s.mu.Unlock()
		return
	}
	if len(s.active) >= tossOrderDoneLimit {
		s.mu.Unlock()
		s.logger.Warn("완료된 Toss 주문 부기 요청 한도 초과", "order_id", order.Order.ID)
		return
	}
	s.active[order.Order.ID] = struct{}{}
	s.requests.Add(1)
	s.mu.Unlock()
	go s.send(order.Order.ID, order.Event)
}

func (s *tossOrderDoneSender) send(id, event string) {
	defer s.requests.Done()
	defer func() {
		s.mu.Lock()
		delete(s.active, id)
		s.mu.Unlock()
	}()
	for attempt := 1; attempt <= 3; attempt++ {
		err := s.client.BookTossOrder(s.requestCtx, sink.TossOrderDone{OrderID: id, Event: event})
		if err == nil || s.requestCtx.Err() != nil {
			return
		}
		var status *sink.HTTPStatusError
		if errors.As(err, &status) {
			switch {
			case status.StatusCode == http.StatusNotFound:
				s.warnMissing(status.StatusCode)
				return
			case status.StatusCode < 500:
				s.logger.Warn("Toss 주문 부기 요청이 거부되었습니다", "order_id", id, "status", status.StatusCode)
				return
			}
		}
		if attempt == 3 {
			s.logger.Warn("Toss 주문 부기 요청 세 번 실패했습니다", "order_id", id)
			return
		}
		delay := 2 * time.Second
		if attempt == 2 {
			delay = 10 * time.Second
		}
		if !s.wait(delay, s.retryStop) {
			return
		}
	}
}

func (s *tossOrderDoneSender) warnMissing(status int) {
	s.mu.Lock()
	now := time.Now()
	log := now.Sub(s.lastMissing) >= time.Hour
	if log {
		s.lastMissing = now
	}
	s.mu.Unlock()
	if log {
		s.logger.Warn("AT Toss 주문 부기 경로가 비활성화되었거나 아직 제공되지 않습니다", "status", status)
	}
}

// Drain closes admission and cancels retry waits immediately. A running
// request may finish until ctx expires, when all remaining requests are
// cancelled and reported together.
func (s *tossOrderDoneSender) Drain(ctx context.Context) {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		close(s.retryStop)
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.requests.Wait(); close(done) }()
	select {
	case <-done:
		return
	case <-ctx.Done():
	}
	s.mu.Lock()
	ids := make([]string, 0, len(s.active))
	for id := range s.active {
		ids = append(ids, id)
	}
	s.cancelReqs()
	s.mu.Unlock()
	if len(ids) != 0 {
		s.logger.Warn("종료 시한 안에 끝나지 않은 Toss 주문 부기 요청을 취소합니다", "order_ids", ids)
	}
}
