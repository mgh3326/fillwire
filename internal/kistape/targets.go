package kistape

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// fetchTimeout bounds one research-minutes targets GET.
const fetchTimeout = 5 * time.Second

// maxTargetsBytes bounds a targets response or file.
const maxTargetsBytes = 1 << 20

// targetsDocument is the auto_trader build_targets shape the research-minutes
// targets endpoint (hk 6343) and the static file share:
// {"targets":[{"market":"kr","symbol":"005930","venue":"KRX"},...]}.
type targetsDocument struct {
	Targets []Target `json:"targets"`
}

// LoadTargetsFile reads a static target list in the build_targets shape.
func LoadTargetsFile(path string) ([]Target, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("kistape: targets file unreadable: %w", err)
	}
	return decodeTargets(data)
}

// ValidateTargetsURL reports whether base is an allowed targets endpoint URL:
// https, or plain http to a loopback host only. The endpoint carries no
// credential, but a remote http URL would expose the target list request
// pattern; the policy matches the ingest and gatewayd URL checks.
func ValidateTargetsURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" {
		return errors.New("kistape: invalid targets_url")
	}
	if u.User != nil {
		return errors.New("kistape: targets_url must not carry credentials")
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if netpolicy.IsLoopbackHost(u.Hostname()) {
			return nil
		}
	}
	return errors.New("kistape: targets_url requires https or a loopback host")
}

// FetchTargets GETs the research-minutes targets endpoint once per market
// (GET <base>?market=kr and ?market=us, hk 6343) and merges the lists. client
// may be nil for the default transport; tests inject their own.
func FetchTargets(ctx context.Context, client *http.Client, base string) ([]Target, error) {
	if err := ValidateTargetsURL(base); err != nil {
		return nil, err
	}
	if client == nil {
		client = &http.Client{}
	}
	var out []Target
	for _, market := range []string{MarketKR, MarketUS} {
		targets, err := fetchTargetsMarket(ctx, client, base, market)
		if err != nil {
			return nil, err
		}
		out = append(out, targets...)
	}
	return out, nil
}

func fetchTargetsMarket(ctx context.Context, client *http.Client, base, market string) ([]Target, error) {
	u, err := url.Parse(base)
	if err != nil {
		return nil, errors.New("kistape: invalid targets_url")
	}
	q := u.Query()
	q.Set("market", market)
	u.RawQuery = q.Encode()
	callCtx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("kistape: invalid targets_url")
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kistape: targets fetch failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("kistape: targets fetch status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxTargetsBytes+1))
	if err != nil {
		return nil, fmt.Errorf("kistape: targets read failed: %w", err)
	}
	if len(data) > maxTargetsBytes {
		return nil, errors.New("kistape: targets response too large")
	}
	return decodeTargets(data)
}

func decodeTargets(data []byte) ([]Target, error) {
	var doc targetsDocument
	if err := jsonx.DecodeStrict(data, &doc); err != nil {
		return nil, errors.New("kistape: targets are not valid JSON with a targets array")
	}
	if len(doc.Targets) == 0 {
		return nil, errors.New("kistape: targets list is empty")
	}
	seen := make(map[Target]bool, len(doc.Targets))
	out := make([]Target, 0, len(doc.Targets))
	for _, t := range doc.Targets {
		t.Market = strings.TrimSpace(t.Market)
		t.Symbol = strings.TrimSpace(t.Symbol)
		t.Venue = strings.TrimSpace(t.Venue)
		if err := ValidateTarget(t); err != nil {
			return nil, err
		}
		if t.Market == MarketUS {
			t.Symbol = DBSymbol(t.Symbol)
		}
		if seen[t] {
			return nil, fmt.Errorf("kistape: duplicate target %s %s %s", t.Market, t.Venue, t.Symbol)
		}
		seen[t] = true
		out = append(out, t)
	}
	return out, nil
}
