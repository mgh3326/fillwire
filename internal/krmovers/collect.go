package krmovers

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/mgh3326/fillwire/internal/kst"
)

// NaverRequest is the exact query of AT's fetch_domestic_stock_default.
type NaverRequest struct {
	TradeType  string
	MarketType string
	OrderType  string
	StartIdx   int
	PageSize   int
}

type NaverFetcher interface {
	FetchDomesticStockDefault(ctx context.Context, request NaverRequest) (any, error)
}

type KISFetcher interface {
	FluctuationRank(ctx context.Context, market, direction string, limit int) (any, error)
	VolumeRank(ctx context.Context, market string, limit int) (any, error)
}

// HTTPError carries only an upstream status code, never a response body or URL.
type HTTPError struct{ StatusCode int }

func (e *HTTPError) Error() string { return fmt.Sprintf("upstream HTTP %d", e.StatusCode) }

var (
	ErrSourceUnavailable = errors.New("krmovers: source unavailable")
	ErrTimeout           = errors.New("krmovers: upstream timeout")
	ErrTransport         = errors.New("krmovers: upstream transport failure")
	ErrBadPayload        = errors.New("krmovers: upstream response is not valid JSON")
)

// ClassifyError maps a fetch failure to the closed run reason vocabulary.
func ClassifyError(err error) string {
	var httpError *HTTPError
	switch {
	case err == nil:
		return ""
	case errors.As(err, &httpError):
		switch {
		case httpError.StatusCode >= 500:
			return ReasonHTTP5xx
		case httpError.StatusCode == 401 || httpError.StatusCode == 403:
			return ReasonAuth
		case httpError.StatusCode == 429:
			return ReasonRateLimited
		default:
			return ReasonHTTP4xx
		}
	case errors.Is(err, ErrSourceUnavailable):
		return ReasonSourceUnavailable
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTimeout):
		return ReasonTimeout
	case errors.Is(err, ErrBadPayload):
		return ReasonBadResponse
	case errors.Is(err, ErrTransport):
		return ReasonTransport
	default:
		var netError net.Error
		if errors.As(err, &netError) && netError.Timeout() {
			return ReasonTimeout
		}
		return ReasonUnexpected
	}
}

func httpStatus(err error) int {
	var httpError *HTTPError
	if errors.As(err, &httpError) {
		return httpError.StatusCode
	}
	return 0
}

// FetchNaverSurface performs one Naver read and classifies its payload.
func FetchNaverSurface(ctx context.Context, fetcher NaverFetcher, orderType, tradeType string) SurfaceOutcome {
	payload, err := fetcher.FetchDomesticStockDefault(ctx, NaverRequest{
		TradeType: tradeType, MarketType: MarketType, OrderType: orderType,
		StartIdx: 0, PageSize: PageSize,
	})
	if err != nil {
		reason := ClassifyError(err)
		return SurfaceOutcome{Status: StatusError, Reason: reasonPtr(reason), Source: NaverSource, HTTPStatus: httpStatus(err)}
	}
	return ClassifyNaverPayload(payload)
}

// FetchKISSurface performs the documented NX ranking fallback.
func FetchKISSurface(ctx context.Context, fetcher KISFetcher, orderType string) SurfaceOutcome {
	if fetcher == nil {
		return errorOutcome(ReasonSourceUnavailable, KISSource)
	}
	var payload any
	var err error
	if orderType == "priceTop" {
		payload, err = fetcher.VolumeRank(ctx, "NX", PageSize)
	} else {
		payload, err = fetcher.FluctuationRank(ctx, "NX", orderType, PageSize)
	}
	if err != nil {
		reason := ClassifyError(err)
		return SurfaceOutcome{Status: StatusError, Reason: reasonPtr(reason), Source: KISSource, HTTPStatus: httpStatus(err)}
	}
	return ClassifyKISPayload(payload)
}

// FetchExtendedSurface uses Naver first. Only Naver's documented unsupported
// NX answer (HTTP 400 or 404) falls back to the KIS NX ranking.
func FetchExtendedSurface(ctx context.Context, fetcher NaverFetcher, kis KISFetcher, venue, orderType string) SurfaceOutcome {
	outcome := FetchNaverSurface(ctx, fetcher, orderType, venue)
	if venue == TradeTypeNXT && outcome.Status == StatusError && outcome.Reason != nil &&
		*outcome.Reason == ReasonHTTP4xx && (outcome.HTTPStatus == 400 || outcome.HTTPStatus == 404) {
		return FetchKISSurface(ctx, kis, orderType)
	}
	return outcome
}

// ObservationWindow returns regular, nxt_pre, after, or empty outside the
// contract windows. All bounds are KST, start inclusive and end exclusive.
func ObservationWindow(now time.Time) string {
	local := now.In(kst.Zone)
	clock := local.Hour()*60 + local.Minute()
	switch {
	case 9*60 <= clock && clock < 15*60+30:
		return "regular"
	case 8*60 <= clock && clock < 8*60+50:
		return "nxt_pre"
	case 16*60 <= clock && clock < 20*60:
		return "after"
	default:
		return ""
	}
}

type CollectConfig struct {
	Naver        NaverFetcher
	KIS          KISFetcher
	IsSessionDay func(day time.Time) bool
	Clock        func() time.Time
}

type surfacePlan struct {
	venue     string
	session   string
	orderType string
}

func plansFor(window string) []surfacePlan {
	switch window {
	case "regular":
		plans := make([]surfacePlan, 0, len(orderTypes))
		for _, orderType := range orderTypes {
			plans = append(plans, surfacePlan{venue: TradeTypeKRX, session: "regular", orderType: orderType})
		}
		return plans
	case "nxt_pre":
		plans := make([]surfacePlan, 0, len(extendedOrderTypes))
		for _, orderType := range extendedOrderTypes {
			plans = append(plans, surfacePlan{venue: TradeTypeNXT, session: "nxt_pre", orderType: orderType})
		}
		return plans
	case "after":
		plans := make([]surfacePlan, 0, len(extendedOrderTypes)+len(orderTypes))
		for _, orderType := range extendedOrderTypes {
			plans = append(plans, surfacePlan{venue: TradeTypeNXT, session: "nxt_post", orderType: orderType})
		}
		for _, orderType := range orderTypes {
			plans = append(plans, surfacePlan{venue: TradeTypeKRX, session: "krx_after", orderType: orderType})
		}
		return plans
	default:
		return nil
	}
}

// Collect runs one observation exactly in AT's surface order. A nil session
// calendar is fail-closed. No database or shadow write happens here.
func Collect(ctx context.Context, config CollectConfig, now time.Time) RunReport {
	snapshot := now.UTC().Truncate(time.Second)
	local := snapshot.In(kst.Zone)
	tradingDate := local.Format("2006-01-02")
	report := RunReport{
		Status: "collected", SnapshotAt: snapshot, TradingDate: tradingDate,
		RunID: RunIDFor(snapshot), Window: ObservationWindow(snapshot),
	}
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, kst.Zone)
	if report.Window == "" || config.Naver == nil || config.IsSessionDay == nil || !config.IsSessionDay(day) {
		report.Status = "outside_session"
		report.Window = ""
		return report
	}
	clock := config.Clock
	if clock == nil {
		clock = time.Now
	}
	for _, plan := range plansFor(report.Window) {
		var outcome SurfaceOutcome
		if report.Window == "regular" {
			outcome = FetchNaverSurface(ctx, config.Naver, plan.orderType, TradeTypeKRX)
		} else {
			outcome = FetchExtendedSurface(ctx, config.Naver, config.KIS, plan.venue, plan.orderType)
		}
		received := clock().UTC()
		surface := SurfaceKey(plan.orderType)
		if report.Window != "regular" {
			surface = ExtendedSurfaceKey(outcome.Source, plan.venue, plan.session, plan.orderType)
		}
		line := SurfaceReport{
			Surface: surface, Status: outcome.statusOrEmpty(), Reason: outcome.Reason,
			RowCount: len(outcome.Rows), Source: outcome.Source, Venue: plan.venue,
			Session: plan.session, OrderType: plan.orderType, FirstReceivedAt: received,
		}
		if outcome.Status == StatusOK {
			line.Rows = buildRows(outcome.Rows, snapshot, tradingDate, plan.venue, plan.orderType, outcome.Source, surface, report.Window == "regular", received)
		}
		report.Surfaces = append(report.Surfaces, line)
	}
	return report
}

func (o SurfaceOutcome) statusOrEmpty() string {
	if o.Status == "" {
		return StatusError
	}
	return o.Status
}

func buildRows(rows []RankingRow, snapshotAt time.Time, tradingDate, venue, orderType, source, surface string, regular bool, received time.Time) []Row {
	storedSurface := surface
	if regular {
		storedSurface = regularStoredSurface
	}
	out := make([]Row, 0, len(rows))
	for _, row := range rows {
		receivedAt := received
		out = append(out, Row{
			SnapshotAt: snapshotAt, TradingDate: tradingDate, Source: source, Surface: storedSurface,
			Market: Market, TradeType: venue, MarketType: MarketType, OrderType: orderType,
			Rank: row.Rank, Symbol: row.Symbol, Name: row.Name, Price: row.Price,
			ChangeAmount: row.ChangeAmount, ChangeRate: row.ChangeRate, Volume: row.Volume,
			TradeValue: row.TradeValue, MarketCap: row.MarketCap,
			FirstReceivedAt: &receivedAt,
		})
	}
	return out
}

// SlimRawPayload implements hk 8655: only trade_value_basis survives; every
// other provider payload becomes NULL (nil), never an empty object.
func SlimRawPayload(raw map[string]string) map[string]string {
	if raw == nil || raw["trade_value_basis"] == "" {
		return nil
	}
	return map[string]string{"trade_value_basis": raw["trade_value_basis"]}
}
