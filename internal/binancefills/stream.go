package binancefills

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	spotURL    = "wss://ws-api.binance.com/ws-api/v3"
	futuresURL = "wss://fstream.binance.com/private/ws/"
	listenURL  = "https://fapi.binance.com/fapi/v1/listenKey"
)

var (
	errConnect       = errors.New("Binance stream connection failed")
	listenKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,256}$`)
)

func directClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		Transport:     &http.Transport{ForceAttemptHTTP2: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

type exchange struct {
	client      *http.Client
	key, secret string
	now         func() time.Time
}

func (e exchange) listenKey(ctx context.Context, refresh bool) (string, error) {
	method := http.MethodPost
	if refresh {
		method = http.MethodPut
	}
	req, err := http.NewRequestWithContext(ctx, method, listenURL, nil)
	if err != nil {
		return "", errConnect
	}
	req.Header.Set("X-MBX-APIKEY", e.key)
	resp, err := e.client.Do(req)
	if err != nil {
		return "", errConnect
	}
	defer resp.Body.Close()
	var result struct {
		Key string `json:"listenKey"`
	}
	if resp.StatusCode != http.StatusOK ||
		json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&result) != nil ||
		!listenKeyPattern.MatchString(result.Key) {
		return "", errConnect
	}
	return result.Key, nil
}

func (e exchange) connect(ctx context.Context, p product) (*websocket.Conn, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	endpoint := spotURL
	var key string
	if p == usdm {
		var err error
		key, err = e.listenKey(ctx, false)
		if err != nil {
			return nil, "", err
		}
		endpoint = futuresURL + key
	}
	conn, _, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: e.client})
	if err != nil {
		return nil, "", errConnect
	}
	conn.SetReadLimit(256 << 10)
	return conn, key, nil
}

func (e exchange) subscribeSpot(ctx context.Context, conn *websocket.Conn, consume func([]byte) error) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	const id = "fills"
	timestamp := e.now().UnixMilli()
	mac := hmac.New(sha256.New, []byte(e.secret))
	mac.Write([]byte("apiKey=" + e.key + "&timestamp=" + strconv.FormatInt(timestamp, 10)))
	request := struct {
		ID     string         `json:"id"`
		Method string         `json:"method"`
		Params map[string]any `json:"params"`
	}{
		ID: id, Method: "userDataStream.subscribe.signature",
		Params: map[string]any{"apiKey": e.key, "timestamp": timestamp, "signature": hex.EncodeToString(mac.Sum(nil))},
	}
	if wsjson.Write(ctx, conn, request) != nil {
		return errConnect
	}
	for {
		raw, err := readFrame(ctx, conn)
		if err != nil {
			return err
		}
		var ack struct {
			ID     string `json:"id"`
			Status int    `json:"status"`
			Result struct {
				SubscriptionID *int64 `json:"subscriptionId"`
			} `json:"result"`
		}
		if json.Unmarshal(raw, &ack) != nil {
			return errConnect
		}
		if ack.ID == id {
			if ack.Status != http.StatusOK || ack.Result.SubscriptionID == nil {
				return errConnect
			}
			return nil
		}
		if err := consume(raw); err != nil {
			return err
		}
	}
}

func readFrame(ctx context.Context, conn *websocket.Conn) ([]byte, error) {
	kind, raw, err := conn.Read(ctx)
	if err != nil || kind != websocket.MessageText {
		return nil, errConnect
	}
	return raw, nil
}

// maintain runs concurrently with the reader, which processes pong frames.
func (e exchange) maintain(ctx context.Context, conn *websocket.Conn, key string, checkpoint func() error) error {
	pings := time.NewTicker(30 * time.Second)
	defer pings.Stop()
	refresh := time.NewTicker(30 * time.Minute)
	defer refresh.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-pings.C:
			pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				return errConnect
			}
			if err := checkpoint(); err != nil {
				return err
			}
		case <-refresh.C:
			if key != "" {
				current, err := e.listenKey(ctx, true)
				if err != nil || current != key {
					return errConnect
				}
			}
		}
	}
}
