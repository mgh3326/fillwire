package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/sink"
	"github.com/mgh3326/fillwire/internal/testutil"
	"github.com/mgh3326/fillwire/internal/tossws"
)

type holdingsLog struct{ lines chan string }

func (l holdingsLog) Write(p []byte) (int, error) {
	l.lines <- string(p)
	return len(p), nil
}

func TestTossOrdersRefreshCoalescesAndRecordsThrough404(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	logs := make(chan string, 16)
	logger := slog.New(slog.NewTextHandler(holdingsLog{logs}, nil))
	refresh, requests := testutil.HoldingsAT(t, http.StatusNotFound, logger)
	fixture, err := os.ReadFile("../../internal/tossws/testdata/doc-order.json")
	if err != nil {
		t.Fatal(err)
	}
	const originalID = "bAGzNvMOOTa5Uy0xVzYNbxDJ3Qpobwau4jDF3hyZZGWbpHm7wha8CFZc7aXVOWAl"
	dir := t.TempDir()
	frames := make(chan []byte, 8)
	consumed := make(chan struct{}, 8)
	settings := tossWSSettings{tossWSFileConfig: tossWSFileConfig{
		Enabled: true, RefreshHoldings: true, AccountSeq: "3", Directory: dir,
	}}
	done := make(chan error, 1)
	go func() {
		done <- runTossWS(ctx, settings, logger, nil, tossWSDeps{
			refresh: refresh,
			tokens:  tossTestTokens{},
			dial: func(context.Context, string, http.Header) (tossws.Socket, int, error) {
				return tossTestSocket{
					write: func(raw []byte) error {
						if !bytes.Equal(raw, []byte("PING")) {
							frames <- fmt.Appendf(nil, `{"type":"subscriptions","id":%q,"subscribed":["personal:order:3"],"rejected":[]}`, tossTestDeclarationID(t, raw))
						}
						return nil
					},
					read: func(ctx context.Context) ([]byte, error) {
						consumed <- struct{}{}
						select {
						case frame := <-frames:
							return frame, nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					},
				}, 0, nil
			},
		})
	}()
	defer func() {
		cancel()
		<-done
	}()
	var orderFrames [][]byte
	for i, symbol := range []string{"005930", "000660", "0001A0", "AAPL"} {
		raw := bytes.Replace(fixture, []byte(originalID), fmt.Appendf(nil, "order-%d", i), 1)
		raw = bytes.Replace(raw, []byte("AAPL"), []byte(symbol), 1)
		orderFrames = append(orderFrames, raw)
	}
	timeout := time.After(3 * time.Second)
	select {
	case <-consumed: // The socket has queued its subscription ack.
	case <-timeout:
		t.Fatal("reader did not begin subscription")
	}
	for _, raw := range orderFrames[:3] {
		frames <- raw
	}
	if got := testutil.ReceiveHolding(t, requests); got != (sink.HoldingsRefresh{AccountMode: "toss_live", Market: "kr", Reason: "order_event", EventRef: "order-0:FILL"}) {
		t.Fatalf("KR refresh: %+v", got)
	}
waitFor404:
	for {
		select {
		case line := <-logs:
			if strings.Contains(line, "status=404") {
				break waitFor404
			}
		case <-timeout:
			t.Fatal("404 was not logged")
		}
	}
	frames <- orderFrames[3]
	if got := testutil.ReceiveHolding(t, requests); got != (sink.HoldingsRefresh{AccountMode: "toss_live", Market: "us", Reason: "order_event", EventRef: "order-3:FILL"}) {
		t.Fatalf("US refresh: %+v", got)
	}
	for range 5 { // Four orders, then a read after all appends.
		select {
		case <-consumed:
		case <-timeout:
			t.Fatal("reader stopped before recording the burst")
		}
	}
	testutil.NoMoreHoldings(t, requests)
	for len(logs) > 0 {
		if line := <-logs; strings.Contains(line, "status=404") {
			t.Fatalf("404 warning repeated: %s", line)
		}
	}
	paths, err := filepath.Glob(filepath.Join(dir, tossOrderStream, "*", "3.jsonl"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("order files: %v (%v)", paths, err)
	}
	raw, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	if len(lines) != 5 {
		t.Fatalf("got %d recorded lines, want resync and four orders", len(lines))
	}
	for i, original := range orderFrames {
		var record tossws.Record
		var expected struct{ Data json.RawMessage }
		if json.Unmarshal(lines[i+1], &record) != nil || json.Unmarshal(original, &expected) != nil {
			t.Fatal("order JSONL decoding failed")
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, original); err != nil {
			t.Fatal(err)
		}
		var gotData, wantData any
		if json.Unmarshal(record.Data, &gotData) != nil || json.Unmarshal(expected.Data, &wantData) != nil ||
			record.Kind != "order" || !bytes.Equal(record.Raw, compact.Bytes()) || !reflect.DeepEqual(gotData, wantData) {
			t.Fatalf("recorded order changed: %s", lines[i+1])
		}
	}
}

func TestHoldingsPeriodicSessionsAndDisabled(t *testing.T) {
	calendar := filepath.Join(t.TempDir(), "calendar.json")
	if err := os.WriteFile(calendar, []byte(`{"kr_closed":["2026-07-17"],"us_closed":["2026-07-03"],"us_early_close":{"2026-11-27":"13:00"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	periodic, err := resolveHoldingsPeriodic([]byte("[holdings_refresh]\nenabled = true\ncalendar_file = " + strconv.Quote(calendar)))
	if err != nil {
		t.Fatal(err)
	}
	disabled, err := resolveHoldingsPeriodic([]byte("[holdings_refresh]\ncalendar_file = 'missing.json'"))
	if err != nil {
		t.Fatal(err)
	}

	kr := []string{"kis_live:kr", "toss_live:kr"}
	us := []string{"kis_live:us", "toss_live:us"}
	crypto := []string{"upbit:crypto", "binance_spot:crypto", "binance_usdm:crypto_futures"}
	for _, tc := range []struct {
		at   string
		want []string
	}{
		{"2026-07-13T07:55:00+09:00", nil},
		{"2026-07-13T08:00:00+09:00", append(append([]string{}, kr...), crypto...)},
		{"2026-07-13T08:05:00+09:00", kr},
		{"2026-07-13T20:00:00+09:00", append(append([]string{}, us...), crypto...)},
		{"2026-07-17T08:05:00+09:00", us}, // XKRX closure.
		{"2026-07-13T03:55:00-04:00", kr},
		{"2026-07-13T04:05:00-04:00", append(append([]string{}, kr...), us...)},
		{"2026-07-13T20:00:00-04:00", append(append([]string{}, kr...), crypto...)},
		{"2026-07-03T16:05:00-04:00", nil}, // XNYS closure.
		{"2026-11-27T19:55:00-05:00", us},  // Fixed window on an early-close day.
		{"2026-07-18T12:00:00+09:00", crypto},
	} {
		t.Run(tc.at, func(t *testing.T) {
			at, err := time.Parse(time.RFC3339, tc.at)
			if err != nil {
				t.Fatal(err)
			}
			disabled.tick(at, func(sink.HoldingsRefresh) { t.Error("disabled verifier sent a signal") })
			// Type and session checks are synchronous; the sender uses the same
			// HTTP route verified by the fake AT in the order test.
			var got []string
			periodic.tick(at, func(signal sink.HoldingsRefresh) {
				if signal.Reason != "periodic" || signal.EventRef != "" {
					t.Errorf("wrong periodic payload: %+v", signal)
				}
				got = append(got, signal.AccountMode+":"+signal.Market)
			})
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
