package kismockws

import (
	"context"
	"slices"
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
