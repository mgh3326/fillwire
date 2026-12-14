package main

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/chartapi/upbitsrc"
	"github.com/mgh3326/fillwire/internal/charttokens"
	"github.com/mgh3326/fillwire/internal/marketminute"
	"github.com/mgh3326/fillwire/internal/minutebackfill"
	"github.com/mgh3326/fillwire/internal/sourcepool"
	"github.com/mgh3326/fillwire/internal/sourcepool/alpacachart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kbchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/kiwoomchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/nhchart"
	"github.com/mgh3326/fillwire/internal/sourcepool/tosschart"
)

var brokerOrder = []string{"KIS", "KIWOOM", "NH", "KB", "TOSS", "UPBIT", sourcepool.SourceAlpaca}
var brokerCaps = map[string]float64{"KIS": 4, "KIWOOM": 1, "NH": 1, "KB": 1, "TOSS": 2, "UPBIT": 8, sourcepool.SourceAlpaca: 3}
var krx = minutebackfill.Scope{Market: "kr", Venue: "KRX"}
var nxt = minutebackfill.Scope{Market: "kr", Venue: "NXT"}
var usCombined = minutebackfill.Scope{Market: "us", Venue: "COMBINED"}
var upbit = minutebackfill.Scope{Market: "crypto", Venue: "UPBIT"}
var brokerScopes = map[string][]minutebackfill.Scope{
	"KIS": {krx, nxt}, "KIWOOM": {krx}, "NH": {krx, nxt}, "KB": {krx}, "TOSS": {usCombined}, "UPBIT": {upbit},
	sourcepool.SourceAlpaca: {usCombined},
}

// Alpaca is comparison-only: probe and gate read it, run and chart-api never
// write its bars. alpacaTransport is nil outside tests.
const (
	alpacaKeyEnv    = "ALPACA_PAPER_API_KEY"
	alpacaSecretEnv = "ALPACA_PAPER_API_SECRET"
)

var alpacaTransport http.RoundTripper

func alpacaHTTP() *http.Client { return &http.Client{Transport: alpacaTransport} }

// scopesFor is the broker scope table plus the live-only NH US route. The
// US scope is available only to probe because run does not register --nh-live.
func scopesFor(name string, o options) []minutebackfill.Scope {
	scopes := brokerScopes[name]
	if name != "NH" || !o.nhLive {
		return scopes
	}
	out := append([]minutebackfill.Scope{}, scopes...)
	return append(out, usCombined)
}

// nhUSField lets a single-market probe use --nh-minute-time-field for
// the US route, while chart-api can use --nh-us-minute-time-field when it
// reads KR and US in one process.
func nhUSField(o options) string {
	if o.nhUSTimeField != "" {
		return o.nhUSTimeField
	}
	return o.nhTimeField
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
		if command == "run" && id.Source == sourcepool.SourceAlpaca {
			return nil, nil, alpacachart.ErrComparisonOnly
		}
		if _, err := time.Parse(time.DateOnly, bits[2]); err != nil || id.Source == "KIS" ||
			!slices.Contains(scopesFor(id.Source, o), scope) || !slices.Contains(venues, scope.Venue) {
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
			for _, scope := range scopesFor(name, o) {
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
		if !slices.ContainsFunc(scopesFor(name, o), func(scope minutebackfill.Scope) bool {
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

func openSources(o options, names []string, evidence map[minutebackfill.SourceVenue]minutebackfill.Verification,
	calendar *marketminute.Calendar, now func() time.Time,
) ([]minutebackfill.Source, error) {
	if slices.Contains(names, sourcepool.SourceKB) {
		if err := kbchart.ValidateHeaders(os.Getenv("KB_CHART_IP_ADDR"), os.Getenv("KB_CHART_MAC_ADDR")); err != nil {
			return nil, err
		}
	}
	redis, err := charttokens.RedisFromEnv(os.Getenv)
	if err != nil {
		if slices.Contains(names, sourcepool.SourceKB) {
			return nil, fmt.Errorf("KB token configuration failed: stage=token_configuration error_class=invalid_token_cache_configuration: %w", err)
		}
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
		for _, scope := range scopesFor(name, o) {
			scopeEvidence[scope] = evidence[minutebackfill.SourceVenue{Source: name, Scope: scope}]
		}
		if name == "NH" {
			if o.market == "kr" && o.nhTimeField == "" {
				return nil, errors.New("NH KR requires --nh-minute-time-field from an observed minute response")
			}
			if o.market == "us" && o.nhLive && nhUSField(o) == "" {
				return nil, errors.New("NH US requires --nh-minute-time-field or --nh-us-minute-time-field from an observed minute response")
			}
		}
		if name == sourcepool.SourceAlpaca {
			// Credentials come from the environment, not a token cache.
			source := &alpacachart.Source{Enabled: true, KeyID: os.Getenv(alpacaKeyEnv), Secret: os.Getenv(alpacaSecretEnv),
				HTTP: alpacaHTTP(), Calendar: calendar, Clock: now, MaxPages: 20}
			sources = append(sources, minutebackfill.Adapter(source, rate, alpacachart.UpstreamID, "UNADJUSTED", "", scopeEvidence))
			continue
		}
		token, err := charttokens.Open(name, redis, now, os.Getenv)
		if err != nil {
			if name == sourcepool.SourceKB {
				return nil, fmt.Errorf("KB token configuration failed: stage=token_configuration error_class=token_source_unavailable: %w", err)
			}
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
			source = minutebackfill.Adapter(&nhchart.Source{Enabled: true, Live: o.nhLive, Tokens: token, Calendar: calendar, Clock: now,
				MinuteTimeField: o.nhTimeField, USMinuteTimeField: nhUSField(o), Count: 1000},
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
