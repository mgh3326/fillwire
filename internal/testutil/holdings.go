package testutil

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/holdingsrefresh"
	"github.com/mgh3326/fillwire/internal/sink"
)

func HoldingsAT(t *testing.T, status int, logger *slog.Logger) (*holdingsrefresh.Sender, <-chan sink.HoldingsRefresh) {
	t.Helper()
	const header = "X-Fixture-Ingest-Token"
	const token = "fixture-token"
	requests := make(chan sink.HoldingsRefresh, 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var signal sink.HoldingsRefresh
		if r.Method != http.MethodPost || r.URL.RequestURI() != "/trading/api/holdings/refresh" ||
			r.Header.Get(header) != token || json.NewDecoder(r.Body).Decode(&signal) != nil {
			t.Error("invalid holdings refresh request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case requests <- signal:
		default:
			t.Error("too many holdings refresh requests")
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)
	client, err := sink.NewClient(sink.HTTPConfig{URL: server.URL + "/ingest?fixture=true", Token: token, TokenHeader: header, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return holdingsrefresh.New(client, logger), requests
}

func ReceiveHolding(t *testing.T, requests <-chan sink.HoldingsRefresh) sink.HoldingsRefresh {
	t.Helper()
	select {
	case got := <-requests:
		return got
	case <-time.After(3 * time.Second):
		t.Fatal("no holdings refresh request")
		return sink.HoldingsRefresh{}
	}
}

func NoMoreHoldings(t *testing.T, requests <-chan sink.HoldingsRefresh) {
	t.Helper()
	select {
	case got := <-requests:
		t.Fatalf("unexpected holdings refresh request: %+v", got)
	case <-time.After(100 * time.Millisecond):
	}
}
