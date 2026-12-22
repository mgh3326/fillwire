package binancefills

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBinanceCaptureReconnectsAndUsesOnlyReadOnlyRoutes(t *testing.T) {
	t.Run("prompt spot subscription", func(t *testing.T) { captureReconnects(t, false) })
	t.Run("delayed spot subscription", func(t *testing.T) { captureReconnects(t, true) })
}

// captureReconnects drops each stream once. delaySpot holds the first Spot
// subscription until the USD-M fill sent after its reconnect has reached AT.
func captureReconnects(t *testing.T, delaySpot bool) {
	const key = "fixture-listen-key"
	spotTrade := fixture(t, "spot-trade")
	usdmTrade := bytes.ReplaceAll(fixture(t, "usdm-trade"), []byte("1568879465649"), []byte("1797220002123"))
	usdmNext := bytes.ReplaceAll(usdmTrade, []byte("1797220002123"), []byte("1797220004123"))
	usdmNext = bytes.Replace(usdmNext, []byte(`"t":123456`), []byte(`"t":123457`), 1)
	type trade struct {
		product product
		id      int64
	}
	spotFirst := trade{spot, 9007199254740993}
	usdmFirst, usdmSecond := trade{usdm, 123456}, trade{usdm, 123457}
	var spotSessions atomic.Int32
	var usdmSessions atomic.Int32
	var keepalives atomic.Int32
	usdmReconnected := make(chan struct{})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	binance := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/fapi/v1/listenKey" {
			if req.Header.Get("X-MBX-APIKEY") != "fixture-key" {
				t.Error("listenKey missing account key")
			}
			if req.Method == http.MethodPut {
				keepalives.Add(1)
			}
			fmt.Fprintf(w, `{"listenKey":%q}`, key)
			return
		}
		conn, err := websocket.Accept(w, req, nil)
		if err != nil {
			t.Errorf("fake WebSocket handshake: %v", err)
			return
		}
		defer conn.CloseNow()
		if req.URL.Path == "/ws-api/v3" {
			var msg struct {
				ID     string `json:"id"`
				Method string `json:"method"`
				Params struct {
					Key       string `json:"apiKey"`
					Timestamp int64  `json:"timestamp"`
					Signature string `json:"signature"`
				} `json:"params"`
			}
			if wsjson.Read(ctx, conn, &msg) != nil || msg.Method != "userDataStream.subscribe.signature" ||
				msg.Params.Key != "fixture-key" || msg.Params.Timestamp != 1797220000123 ||
				msg.Params.Signature != "73f8382277a288ece9be3ed935403bb29c3f1cd2407fe2533b99948e6e82ef33" {
				t.Error("unexpected Spot subscription")
				return
			}
			if delaySpot && spotSessions.Load() == 0 {
				select {
				case <-usdmReconnected:
				case <-ctx.Done():
					return
				}
			}
			if wsjson.Write(ctx, conn, map[string]any{"id": msg.ID, "status": 200,
				"result": map[string]int{"subscriptionId": 0}}) != nil {
				return
			}
			if spotSessions.Add(1) == 1 {
				_ = conn.Write(ctx, websocket.MessageText, spotTrade)
				return // Abrupt disconnect after a fill.
			}
		} else if usdmSessions.Add(1) == 1 {
			_ = conn.Write(ctx, websocket.MessageText, usdmTrade)
			_ = conn.Write(ctx, websocket.MessageText, []byte(`{"e":"listenKeyExpired"}`))
			return
		} else {
			_ = conn.Write(ctx, websocket.MessageText, usdmNext)
		}
		<-ctx.Done()
	}))
	defer binance.Close()

	received := make(chan fill, 10)
	at := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var b batch
		if req.URL.Path != ingestPath || json.NewDecoder(req.Body).Decode(&b) != nil {
			t.Error("invalid ingest")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		results := make([]map[string]any, 0, len(b.Fills))
		for _, f := range b.Fills {
			received <- f
			results = append(results, map[string]any{"status": "inserted", "reason": nil})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	defer at.Close()

	dir := t.TempDir()
	recorder, err := New(Config{APIKey: "fixture-key", SecretKey: "fixture-secret", AccountAlias: "P4-fixture-alias",
		ATOrigin: at.URL, IngestToken: "fixture-token", Directory: dir},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	recorder.exchange.now = func() time.Time { return time.UnixMilli(1797220000123) }
	target, err := url.Parse(binance.URL)
	if err != nil {
		t.Fatal(err)
	}
	base := binance.Client().Transport
	if base == nil {
		base = http.DefaultTransport
	}
	recorder.exchange.client.Transport = roundTripper(func(req *http.Request) (*http.Response, error) {
		// Check the full production destinations before replacing them.
		switch {
		case req.Method == http.MethodGet && req.URL.String() == "https://ws-api.binance.com/ws-api/v3":
		case req.Method == http.MethodGet && req.URL.String() == "https://fstream.binance.com/private/ws/"+key:
		case (req.Method == http.MethodPost || req.Method == http.MethodPut) &&
			req.URL.String() == "https://fapi.binance.com/fapi/v1/listenKey":
		default:
			t.Error("request outside Binance user-stream allowlist")
			return nil, errors.New("unexpected test route")
		}
		local := req.Clone(req.Context())
		local.URL.Scheme, local.URL.Host, local.Host = target.Scheme, target.Host, target.Host
		return base.RoundTrip(local)
	})

	if got, err := recorder.exchange.listenKey(ctx, true); err != nil || got != key || keepalives.Load() != 1 {
		t.Fatalf("listenKey keepalive failed: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- recorder.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	// The streams are independent, so fills can reach AT in any order.
	got := make(map[trade]bool)
	for !got[spotFirst] || !got[usdmFirst] || !got[usdmSecond] {
		select {
		case item := <-received:
			id := trade{item.Product, item.TradeID}
			if id == usdmSecond && !got[id] {
				close(usdmReconnected)
			}
			got[id] = true
		case <-ctx.Done():
			t.Fatalf("missing fills from the fake streams; received %v", got)
		}
	}
	accountDir := filepath.Join(dir, recorder.fingerprint)
	eventually(t, ctx, func() bool {
		return recorder.Healthy() && spotSessions.Load() >= 2 && usdmSessions.Load() >= 2
	})
	eventually(t, ctx, func() bool {
		raw, _ := os.ReadFile(filepath.Join(accountDir, "gaps.jsonl"))
		return strings.Contains(string(raw), `"from":"2026-12-14T03:46:42.123Z","to":null,"reason":"stream_gap_open"`) &&
			strings.Contains(string(raw), `"from":"2026-12-14T03:46:42.123Z","to":"2026-12-14T03:46:44.123Z","reason":"stream_gap_closed"`)
	})
}

func TestBinanceFillsLinksOnlyReaderDependencies(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", ".")
	raw, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, path := range strings.Fields(string(raw)) {
		switch {
		case path == "github.com/mgh3326/fillwire/internal/binancefills":
			found = true
		case path == "github.com/coder/websocket", strings.HasPrefix(path, "github.com/coder/websocket/"),
			path == "golang.org/x/sync/errgroup", path == "github.com/mgh3326/fillwire/internal/netpolicy":
		default:
			t.Errorf("unexpected dependency linked by binance-fills: %s", path)
		}
	}
	if !found {
		t.Fatal("binance-fills missing from its dependency scan")
	}
}

func TestATOriginRequiresHTTPSOffHost(t *testing.T) {
	for _, tc := range []struct {
		origin string
		ok     bool
	}{
		{"http://at.example.com", false},
		{"https://at.example.com", true},
		{"http://127.0.0.1:9999", true},
		{"http://[::1]:9999", true},
	} {
		_, err := New(Config{APIKey: "fixture", SecretKey: "fixture", AccountAlias: "fixture",
			ATOrigin: tc.origin, IngestToken: "fixture", Directory: t.TempDir()}, nil)
		if (err == nil) != tc.ok {
			t.Errorf("New with %s: %v, want accepted=%t", tc.origin, err, tc.ok)
		}
	}
}

func TestFirstRecoveryBoundSurvivesFailedInitialDial(t *testing.T) {
	dir, fingerprint := t.TempDir(), sha([]byte("fixture account"))
	s, err := openSpool(dir, fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	defer s.journal.Close()
	first := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for _, instant := range []time.Time{first, first.Add(time.Hour)} {
		ctx, cancel := context.WithCancel(context.Background())
		client := directClient(time.Second)
		client.Transport = roundTripper(func(*http.Request) (*http.Response, error) {
			cancel()
			return nil, errors.New("fake Binance unavailable")
		})
		r := Recorder{exchange: exchange{client: client, now: func() time.Time { return instant }}}
		err := r.capture(ctx, s, "fixture", usdm, &r.connected[1])
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(s.dir, "usdm.watermark"))
		if err != nil || string(raw) != first.Add(-time.Minute).Format(time.RFC3339Nano) {
			t.Fatalf("initial recovery bound after failed dial: %q, %v", raw, err)
		}
	}
}
