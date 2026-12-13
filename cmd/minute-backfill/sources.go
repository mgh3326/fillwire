package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi/upbitsrc"
	"github.com/mgh3326/fillwire/internal/kismockread"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
	"github.com/mgh3326/fillwire/internal/netpolicy"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/tosschart"
)

var brokerOrder = []string{"KIS", "KIWOOM", "NH", "KB", "TOSS", "UPBIT"}
var brokerCaps = map[string]float64{"KIS": 4, "KIWOOM": 1, "NH": 1, "KB": 1, "TOSS": 2, "UPBIT": 8}
var krx = minutebackfill.Scope{Market: "kr", Venue: "KRX"}
var nxt = minutebackfill.Scope{Market: "kr", Venue: "NXT"}
var usCombined = minutebackfill.Scope{Market: "us", Venue: "COMBINED"}
var upbit = minutebackfill.Scope{Market: "crypto", Venue: "UPBIT"}
var brokerScopes = map[string][]minutebackfill.Scope{
	"KIS": {krx, nxt}, "KIWOOM": {krx}, "NH": {krx, nxt}, "KB": {krx}, "TOSS": {usCombined}, "UPBIT": {upbit},
}

// upbitTransport is nil outside tests.
var upbitTransport http.RoundTripper

// upbitHTTP talks to Upbit's public host and never follows a redirect off it.
func upbitHTTP() *http.Client {
	client := upbitsrc.NewHTTPClient()
	client.Transport = upbitTransport
	return client
}

func selected(command string, o options) ([]string, map[minutebackfill.SourceVenue]minutebackfill.Verification, error) {
	evidence := make(map[minutebackfill.SourceVenue]minutebackfill.Verification)
	venues := list(o.venues)
	for _, raw := range o.verified {
		key, link, ok := strings.Cut(raw, "=")
		bits := strings.Split(key, ":")
		if !ok || len(bits) != 3 || strings.TrimSpace(link) == "" {
			return nil, nil, errors.New("--verified requires SOURCE:VENUE:OLDEST_DAY=EVIDENCE")
		}
		scope := minutebackfill.Scope{Market: o.market, Venue: bits[1]}
		id := minutebackfill.SourceVenue{Source: strings.ToUpper(bits[0]), Scope: scope}
		if _, err := time.Parse(time.DateOnly, bits[2]); err != nil || id.Source == "KIS" ||
			!slices.Contains(brokerScopes[id.Source], scope) || !slices.Contains(venues, scope.Venue) {
			return nil, nil, errors.New("--verified uses an unsupported source, venue or date")
		}
		if _, duplicate := evidence[id]; duplicate {
			return nil, nil, errors.New("duplicate --verified source and venue")
		}
		evidence[id] = minutebackfill.Verification{Evidence: link, OldestDay: bits[2]}
	}
	var names []string
	switch {
	case command == "probe" && o.sources != "":
		names = list(strings.ToUpper(o.sources))
	case command == "probe" && o.market == "us":
		names = []string{"TOSS"}
	case command == "probe" && o.market == "crypto":
		names = []string{"UPBIT"}
	default:
		for _, name := range brokerOrder {
			for _, scope := range brokerScopes[name] {
				id := minutebackfill.SourceVenue{Source: name, Scope: scope}
				if scope.Market == o.market && slices.Contains(venues, scope.Venue) &&
					(name == "KIS" || evidence[id].Evidence != "") {
					names = append(names, name)
					break
				}
			}
		}
	}
	if len(names) == 0 {
		return nil, nil, errors.New("no verified broker for the requested market; run probe first")
	}
	for _, name := range names {
		if !slices.ContainsFunc(brokerScopes[name], func(scope minutebackfill.Scope) bool {
			return scope.Market == o.market && slices.Contains(venues, scope.Venue)
		}) {
			return nil, nil, fmt.Errorf("%s does not support any requested venue", name)
		}
		rate := *o.rates[name]
		if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
			return nil, nil, fmt.Errorf("%s request cap must be finite and positive", name)
		}
		if name == minutebackfill.SourceUpbit && rate > minutebackfill.UpbitMaxRate {
			return nil, nil, fmt.Errorf("%s request cap must not exceed %d per second", name, minutebackfill.UpbitMaxRate)
		}
	}
	return names, evidence, nil
}

// rechecks reads --recheck. Only a source --verified admits in this run can be
// compared again, so a typo cannot pass as a recheck.
func rechecks(o options, evidence map[minutebackfill.SourceVenue]minutebackfill.Verification) ([]minutebackfill.SourceVenue, error) {
	var out []minutebackfill.SourceVenue
	for _, raw := range o.recheck {
		source, venue, _ := strings.Cut(raw, ":")
		id := minutebackfill.SourceVenue{Source: strings.ToUpper(source), Scope: minutebackfill.Scope{Market: o.market, Venue: venue}}
		if o.market != "kr" || evidence[id].Evidence == "" {
			return nil, errors.New("--recheck requires a --verified KR SOURCE:VENUE")
		}
		out = append(out, id)
	}
	return out, nil
}

// brokerToken is what every chart adapter needs from a token holder.
type brokerToken interface {
	Token(context.Context) (string, error)
	Reject(context.Context, string)
	Invalidate(string)
}

type cachedToken struct {
	name  string
	key   string
	redis *kismockread.RedisGETClient
}

func (t cachedToken) Token(ctx context.Context) (string, error) {
	if t.redis != nil && t.key != "" {
		token, err := kismockread.LoadCachedToken(ctx, t.redis, t.key, time.Now())
		if err != nil {
			return "", marketminute.ErrTokenUnavailable
		}
		return token, nil
	}
	token := os.Getenv(t.name + "_ACCESS_TOKEN")
	if token == "" {
		return "", marketminute.ErrTokenUnavailable
	}
	return token, nil
}

// The token owner rotates the shared cache. The command only reads it.
func (cachedToken) Reject(context.Context, string) {}
func (cachedToken) Invalidate(string)              {}

// tokenFor prefers a token somebody else manages: the shared cache key, then
// <SOURCE>_ACCESS_TOKEN. Only Kiwoom, NH and KB with neither issue their own.
// A configured cache key never falls through to issuance.
func tokenFor(name string, redis *kismockread.RedisGETClient, now func() time.Time) (brokerToken, error) {
	cached := cachedToken{name: name, redis: redis, key: os.Getenv(name + "_TOKEN_CACHE_KEY")}
	if name == "KIS" && cached.key == "" {
		cached.key = "kis:access_token"
	}
	if (cached.redis != nil && cached.key != "") || os.Getenv(name+"_ACCESS_TOKEN") != "" {
		return cached, nil
	}
	if _, ok := appEnvPrefix[name]; !ok {
		return nil, fmt.Errorf("%s cached access token is not configured", name)
	}
	if cached.key != "" {
		return nil, fmt.Errorf("%s_TOKEN_CACHE_KEY needs BACKFILL_TOKEN_REDIS_URL; a shared token is not reissued here", name)
	}
	return selfIssued(name, now)
}

// redisFromEnv is nil without BACKFILL_TOKEN_REDIS_URL.
func redisFromEnv() (*kismockread.RedisGETClient, error) {
	url := os.Getenv("BACKFILL_TOKEN_REDIS_URL")
	if url == "" {
		return nil, nil
	}
	if err := netpolicy.ValidateRedisURL(url); err != nil {
		return nil, errors.New("invalid BACKFILL_TOKEN_REDIS_URL")
	}
	client, err := kismockread.NewRedisGETClient(url)
	if err != nil {
		return nil, errors.New("invalid BACKFILL_TOKEN_REDIS_URL")
	}
	return client, nil
}

func openSources(o options, names []string, evidence map[minutebackfill.SourceVenue]minutebackfill.Verification,
	calendar *marketminute.Calendar, now func() time.Time,
) ([]minutebackfill.Source, error) {
	redis, err := redisFromEnv()
	if err != nil {
		return nil, err
	}
	var sources []minutebackfill.Source
	for _, name := range names {
		rate := *o.rates[name]
		if name == minutebackfill.SourceUpbit {
			// Public data: no token, app key or account.
			source := minutebackfill.Upbit(minutebackfill.Environment{Clock: clockFunc(now)}, upbitHTTP(), rate)
			source.Evidence = map[minutebackfill.Scope]minutebackfill.Verification{
				upbit: evidence[minutebackfill.SourceVenue{Source: name, Scope: upbit}],
			}
			sources = append(sources, source)
			continue
		}
		scopeEvidence := make(map[minutebackfill.Scope]minutebackfill.Verification)
		for _, scope := range brokerScopes[name] {
			scopeEvidence[scope] = evidence[minutebackfill.SourceVenue{Source: name, Scope: scope}]
		}
		token, err := tokenFor(name, redis, now)
		if err != nil {
			return nil, err
		}
		var source minutebackfill.Source
		switch name {
		case "KIS":
			client := &marketminute.Client{Token: token.Token, AppKey: os.Getenv("KIS_APP_KEY"), AppSecret: os.Getenv("KIS_APP_SECRET")}
			if client.AppKey == "" || client.AppSecret == "" {
				return nil, errors.New("KIS_APP_KEY and KIS_APP_SECRET are required")
			}
			source = minutebackfill.KIS(client, calendar, rate, now)
		case "KIWOOM":
			source = minutebackfill.Adapter(&kiwoomchart.Source{Enabled: true, Tokens: token, Calendar: calendar, Clock: now, MaxPages: 10},
				rate, kiwoomchart.APIMinute, "UNADJUSTED", "", scopeEvidence)
		case "NH":
			if o.nhTimeField == "" {
				return nil, errors.New("NH requires --nh-minute-time-field from an observed minute response")
			}
			source = minutebackfill.Adapter(&nhchart.Source{Enabled: true, Tokens: token, Calendar: calendar, Clock: now, MinuteTimeField: o.nhTimeField, Count: 1000},
				rate, "NH_PERIOD_1M", "AS_RETURNED_UNSPECIFIED", "", scopeEvidence)
		case "KB":
			if o.kbClass != "kospi" && o.kbClass != "kosdaq" {
				return nil, errors.New("--kb-class must be kospi or kosdaq")
			}
			source = minutebackfill.Adapter(&kbchart.Source{Enabled: true, Tokens: token, Calendar: calendar, Clock: now, Count: 1000,
				IPAddr: os.Getenv("KB_CHART_IP_ADDR"), MACAddr: os.Getenv("KB_CHART_MAC_ADDR")},
				rate, "IVS11560", "AS_RETURNED_UNSPECIFIED", o.kbClass, scopeEvidence)
		case "TOSS":
			source = minutebackfill.Adapter(&tosschart.Source{Enabled: true, Token: token.Token, Calendar: calendar, Clock: now, MaxPages: 12},
				rate, "TOSS_CANDLES_1M", "UNADJUSTED", "", scopeEvidence)
		}
		sources = append(sources, source)
	}
	return sources, nil
}
