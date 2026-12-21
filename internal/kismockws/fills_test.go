package kismockws

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/gokis/kis/ws"
)

func notice(cntg, rctf string) ws.Event {
	fields := []string{"cust", "acct", "0000012345", "", "02", rctf, "00", "0", "005930", "3", "71000", "100001", "0", cntg, "2"}
	return ws.Event{TR: ws.TRExecutionVTS, Fields: fields, Execution: &ws.Execution{
		OrderNo: "0000012345", Symbol: "005930", Side: ws.SideBuy, Qty: "3", Price: "71000", FilledAt: "100001", Filled: cntg}}
}

func TestDecodeFillAcceptsOnlyProvenFills(t *testing.T) {
	if fill, ok := decodeFill(notice("2", "0")); !ok || fill.OrderNo != "0000012345" || fill.Side != "buy" || fill.Qty != "3" {
		t.Fatalf("fill notice = %+v, %t", fill, ok)
	}
	live := notice("2", "0")
	live.TR = ws.TRExecutionLive
	for name, event := range map[string]ws.Event{
		"order accepted": notice("1", "0"), "cancel": notice("2", "2"), "unknown code": notice("9", "0"), "live account": live,
	} {
		if _, ok := decodeFill(event); ok {
			t.Errorf("%s notice became a fill", name)
		}
	}
}

func TestRunFillsEndsOnADroppedSocketAfterDeliveringNotices(t *testing.T) {
	transport := newAckTransport()
	dials := 0
	var events []string
	err := RunFills(t.Context(), FillsConfig{HTSID: "fixture-hts", Approval: unusedApproval{},
		Dialer: ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
			dials++
			return transport, nil
		}),
		OnConnected:    func() { events = append(events, "up"); _ = transport.Close() },
		OnDisconnected: func() { events = append(events, "down") }, OnFill: func(Fill) {}})
	// A second socket would hide a refused resubscription behind "up".
	if !errors.Is(err, ErrFillsLost) || dials != 1 || !slices.Equal(events, []string{"up", "down"}) {
		t.Fatalf("err=%v dials=%d events=%v", err, dials, events)
	}
}

type brokenPong struct{ *ackTransport }

func (brokenPong) WriteControl(context.Context, int, []byte) error { return errors.New("broken pipe") }

func TestRunFillsReportsAFailedHeartbeatAnswer(t *testing.T) {
	transport := newAckTransport()
	var lostAt, redialAt time.Time
	err := RunFills(t.Context(), FillsConfig{HTSID: "fixture-hts", Approval: heartbeatApproval{onSecond: func() { redialAt = time.Now() }, calls: new(int)},
		Dialer: ws.DialerFunc(func(context.Context, string) (ws.Transport, error) { return brokenPong{transport}, nil }),
		OnConnected: func() {
			transport.reads <- []byte(`{"header":{"tr_id":"PINGPONG","datetime":"20261221100000"}}`)
		},
		OnDisconnected: func() { lostAt = time.Now() }, OnFill: func(Fill) {}})
	if !errors.Is(err, ErrFillsLost) || lostAt.IsZero() || !lostAt.Before(redialAt) {
		t.Fatalf("err=%v lost=%v redial=%v", err, lostAt, redialAt)
	}
}

// heartbeatApproval reports the key request that precedes a redial.
type heartbeatApproval struct {
	unusedApproval
	onSecond func()
	calls    *int
}

func (a heartbeatApproval) ApprovalKey(context.Context) (string, error) {
	if *a.calls++; *a.calls == 2 {
		a.onSecond()
	}
	return "fixture", nil
}

// answering replies to every request with one fixed message, or with none.
type answering struct {
	*ackTransport
	reply string
}

func (a answering) Write(context.Context, []byte) error {
	if a.reply != "" {
		a.reads <- []byte(a.reply)
	}
	return nil
}

type countingApproval struct {
	unusedApproval
	reissued atomic.Int32
}

// Reissue counts only a request that outlives the refused session.
func (c *countingApproval) Reissue(ctx context.Context) (string, error) {
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(50 * time.Millisecond):
		c.reissued.Add(1)
		return "new", nil
	}
}

func TestRunFillsNeverConnectsWithoutAnAcknowledgedSubscription(t *testing.T) {
	ack := func(code string) string {
		return `{"header":{"tr_id":"` + ws.TRExecutionVTS + `"},"body":{"rt_cd":"1","msg_cd":"` + code + `","msg1":"refused"}}`
	}
	for _, tc := range []struct {
		name, reply string
		reissue     bool
	}{{"refused", ack("OPSP0000"), false}, {"no answer", "", false}, {"refused key", ack("OPSP0011"), true}} {
		t.Run(tc.name, func(t *testing.T) {
			approval := &countingApproval{}
			err := RunFills(t.Context(), FillsConfig{HTSID: "fixture-hts", Approval: approval, subscribeTimeout: 100 * time.Millisecond,
				Dialer: ws.DialerFunc(func(context.Context, string) (ws.Transport, error) {
					return answering{newAckTransport(), tc.reply}, nil
				}),
				OnConnected: func() { t.Error("reported connected") }, OnFill: func(Fill) {}})
			if err == nil || (approval.reissued.Load() > 0) != tc.reissue {
				t.Fatalf("err=%v reissued=%d", err, approval.reissued.Load())
			}
		})
	}
}

func TestRunFillsSubscribesOnlyTheMockExecutionNotice(t *testing.T) {
	transport := newAckTransport()
	var endpoint string
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	connected := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- RunFills(ctx, FillsConfig{HTSID: "fixture-hts", Approval: unusedApproval{},
			Dialer: ws.DialerFunc(func(_ context.Context, got string) (ws.Transport, error) {
				endpoint = got
				return transport, nil
			}),
			OnConnected: func() { connected <- struct{}{} }, OnFill: func(Fill) {}})
	}()
	select {
	case <-connected:
	case <-time.After(2 * time.Second):
		t.Fatal("execution notice was not subscribed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Closing the session may send the matching unsubscribe.
	others := slices.ContainsFunc(transport.trs, func(tr string) bool { return tr != ws.TRExecutionVTS })
	if endpoint != ws.EndpointVTS || len(transport.trs) == 0 || others {
		t.Fatalf("endpoint=%s registrations=%v", endpoint, transport.trs)
	}
}
