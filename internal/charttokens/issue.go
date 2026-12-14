package charttokens

// Self-issued tokens for the read-only chart brokers (hk 8896, operator
// approval 2026-12-13). A token lives only in this process's memory and no
// error carries a request, a response body or a credential. This file is the
// file-scoped issuer exception in internal/quote's contract test: keep the
// issuance requests here.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/nhplugws"
	"github.com/mgh3326/fillwire/internal/sourcepool/guard"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
)

const (
	tokenPath = "/oauth2/token"
	jsonType  = "application/json"
	// tokenLeeway reissues a token shortly before its stated expiry.
	tokenLeeway = time.Minute
	// issueInterval is the least time between an issuance and the next one
	// that a failure or a refused token asks for.
	issueInterval = time.Minute
)

var (
	kiwoomTokenTarget = guard.Target{Host: kiwoomchart.Host, Methods: map[string]string{tokenPath: http.MethodPost}}
	kbTokenTarget     = guard.Target{Host: kbchart.Host, Methods: map[string]string{tokenPath: http.MethodPost}}
)

// appEnvPrefix names the brokers that may issue their own token, and the
// prefix of each one's _APP_KEY and _APP_SECRET.
var appEnvPrefix = map[string]string{"KIWOOM": "KIWOOM", "NH": "NHPLUG", "KB": "KB"}

type issuer interface {
	Token(context.Context) (string, error)
	Invalidate(string)
}

func selfIssued(name string, now func() time.Time, getenv func(string) string) (Source, error) {
	prefix := appEnvPrefix[name]
	key, secret := getenv(prefix+"_APP_KEY"), getenv(prefix+"_APP_SECRET")
	if strings.TrimSpace(key) == "" || strings.TrimSpace(secret) == "" {
		return nil, fmt.Errorf("%s token is not configured: set %s_TOKEN_CACHE_KEY, %s_ACCESS_TOKEN, or %s_APP_KEY and %s_APP_SECRET",
			name, name, name, prefix, prefix)
	}
	var source issuer
	var err error
	switch name {
	case "KIWOOM":
		source, err = newIssued(kiwoomTokenTarget, jsonType+";charset=UTF-8", map[string]string{
			"grant_type": "client_credentials", "appkey": key, "secretkey": secret,
		}, parseKiwoomToken, now)
	case "KB":
		dataHeader, headerErr := kbchart.DataHeader(getenv("KB_CHART_IP_ADDR"), getenv("KB_CHART_MAC_ADDR"))
		if headerErr != nil {
			return nil, fmt.Errorf("KB token issuer requires chart headers: %w", headerErr)
		}
		source, err = newIssued(kbTokenTarget, jsonType, map[string]any{
			"dataHeader": dataHeader,
			"dataBody": map[string]string{
				"grantType": "client_credentials", "appKey": key, "appSecret": secret,
			},
		}, parseKBToken, now)
	case "NH":
		// NH PLUG issues only on its live authentication host, also for the
		// mock data host nhchart reads.
		source, err = nhplugws.NewOAuthTokenSource(key, secret)
	}
	if err != nil {
		return nil, fmt.Errorf("%s token issuer cannot be built", name)
	}
	return &pacedToken{source: source, now: now, wait: waitFor}, nil
}

// issued is one broker's in-memory token.
type issued struct {
	target      guard.Target
	contentType string
	body        []byte
	parse       func([]byte, time.Time) (string, time.Time, bool)
	client      *http.Client
	now         func() time.Time

	mu      sync.Mutex
	token   string
	expires time.Time
}

func newIssued(target guard.Target, contentType string, body any,
	parse func([]byte, time.Time) (string, time.Time, bool), now func() time.Time,
) (*issued, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, marketminute.ErrTokenUnavailable
	}
	return &issued{target: target, contentType: contentType, body: encoded, parse: parse, now: now}, nil
}

func (s *issued) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token != "" && s.now().Before(s.expires.Add(-tokenLeeway)) {
		return s.token, nil
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+s.target.Host+tokenPath, bytes.NewReader(s.body))
	if err != nil {
		return "", marketminute.ErrTokenUnavailable
	}
	request.Header.Set("Content-Type", s.contentType)
	response, err := guard.Do(s.client, request, s.target)
	if err != nil {
		return "", marketminute.ErrTokenUnavailable
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil || response.StatusCode != http.StatusOK {
		return "", marketminute.ErrTokenUnavailable
	}
	token, expires, ok := s.parse(data, s.now())
	token = strings.TrimSpace(token)
	if !ok || token == "" || strings.ContainsAny(token, "\r\n") || !expires.After(s.now().Add(tokenLeeway)) {
		return "", marketminute.ErrTokenUnavailable
	}
	s.token, s.expires = token, expires
	return token, nil
}

func (s *issued) Invalidate(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if token != "" && token == s.token {
		s.token, s.expires = "", time.Time{}
	}
}

// parseKiwoomToken reads the au10001 answer. expires_dt carries no zone and
// is read as KST.
func parseKiwoomToken(data []byte, _ time.Time) (string, time.Time, bool) {
	var answer struct {
		Token      string      `json:"token"`
		ExpiresDT  string      `json:"expires_dt"`
		ReturnCode json.Number `json:"return_code"`
	}
	if json.Unmarshal(data, &answer) != nil || (answer.ReturnCode != "" && answer.ReturnCode != "0") {
		return "", time.Time{}, false
	}
	expires, err := time.ParseInLocation("20060102150405", answer.ExpiresDT, kst.Zone)
	return answer.Token, expires, err == nil
}

func parseKBToken(data []byte, now time.Time) (string, time.Time, bool) {
	var answer struct {
		DataHeader struct {
			ProcessCode string `json:"processCode"`
		} `json:"dataHeader"`
		DataBody struct {
			AccessToken string      `json:"access_token"`
			ExpiresIn   json.Number `json:"expires_in"`
		} `json:"dataBody"`
	}
	if json.Unmarshal(data, &answer) != nil || answer.DataHeader.ProcessCode != "0000" {
		return "", time.Time{}, false
	}
	seconds, err := answer.DataBody.ExpiresIn.Int64()
	if err != nil || seconds <= 0 || seconds > 366*24*60*60 {
		return "", time.Time{}, false
	}
	return answer.DataBody.AccessToken, now.Add(time.Duration(seconds) * time.Second), true
}

// pacedToken keeps a wrong credential, or a token another holder keeps
// replacing, from becoming one issuance per chart request. After a failed
// issuance or a refused token the next issuance waits until issueInterval has
// passed since the last one. An older token refused is reissued at once.
type pacedToken struct {
	source issuer
	now    func() time.Time
	wait   func(context.Context, time.Duration) error

	mu      sync.Mutex
	current string
	at      time.Time
	held    bool
}

func (p *pacedToken) Token(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held {
		if left := p.at.Add(issueInterval).Sub(p.now()); left > 0 {
			if err := p.wait(ctx, left); err != nil {
				return "", err
			}
		}
	}
	token, err := p.source.Token(ctx)
	if err != nil {
		p.held, p.at = true, p.now()
		return "", marketminute.ErrTokenUnavailable
	}
	if p.held || token != p.current {
		p.held, p.current, p.at = false, token, p.now()
	}
	return token, nil
}

// Invalidate drops the cached token if it is the refused one.
func (p *pacedToken) Invalidate(token string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if token != "" && token == p.current {
		p.held = true
		p.source.Invalidate(token)
	}
}

// Reject implements the Kiwoom and KB chart token sources.
func (p *pacedToken) Reject(_ context.Context, token string) { p.Invalidate(token) }

func waitFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
