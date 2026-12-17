// Package krmovers collects auto_trader's KR intraday mover observations.
//
// The package is read-only upstream: Naver ranking JSON and the read-only KIS
// domestic ranking fallback. It imports no order, ledger, approval or broker
// mutation path.
package krmovers

import (
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const (
	TradeTypeKRX = "KRX"
	TradeTypeNXT = "NXT"
	MarketType   = "ALL"
	Market       = "kr"
	NaverSource  = "naver_stock"
	KISSource    = "kis_domestic_ranking"
	PageSize     = 50

	StatusOK    = "ok"
	StatusEmpty = "empty"
	StatusError = "error"

	ReasonNoRows            = "no_rows"
	ReasonHTTP4xx           = "http_4xx"
	ReasonHTTP5xx           = "http_5xx"
	ReasonAuth              = "auth"
	ReasonRateLimited       = "rate_limited"
	ReasonTimeout           = "timeout"
	ReasonTransport         = "transport"
	ReasonBadResponse       = "bad_response"
	ReasonUnparseable       = "unparseable"
	ReasonUnexpected        = "unexpected"
	ReasonSourceUnavailable = "source_unavailable"

	regularStoredSurface = "domestic_market_stock_default"
)

var orderTypes = []string{"up", "down", "priceTop"}
var extendedOrderTypes = []string{"up", "down"}

// OrderTypes returns the regular/KRX-after surfaces in AT's fixed order.
func OrderTypes() []string { return append([]string(nil), orderTypes...) }

// Mode is the writer mode.
type Mode string

const (
	ModeOff    Mode = "off"
	ModeDry    Mode = "dry"
	ModeShadow Mode = "shadow"
	ModeWrite  Mode = "write"
)

func ParseMode(raw string) (Mode, error) {
	switch mode := Mode(raw); mode {
	case ModeOff, ModeDry, ModeShadow, ModeWrite:
		return mode, nil
	default:
		return "", fmt.Errorf("krmovers: mode %q must be off, dry, shadow or write", raw)
	}
}

// RankingRow is one normalized provider row before snapshot metadata is added.
// Decimal values remain exact decimal text; no value passes through a float.
type RankingRow struct {
	Symbol       string
	Name         *string
	Rank         int
	Price        *string
	ChangeAmount *string
	ChangeRate   *string
	Volume       *int64
	TradeValue   *string
	MarketCap    *string
}

// Row is one public.invest_momentum_event_snapshots row. Nullable database
// fields are pointers so JSONL and SQL both distinguish NULL from zero.
type Row struct {
	SnapshotAt      time.Time         `json:"snapshot_at"`
	TradingDate     string            `json:"trading_date"`
	Source          string            `json:"source"`
	Surface         string            `json:"surface"`
	Market          string            `json:"market"`
	TradeType       string            `json:"trade_type"`
	MarketType      string            `json:"market_type"`
	OrderType       string            `json:"order_type"`
	Rank            int               `json:"rank"`
	Symbol          string            `json:"symbol"`
	Name            *string           `json:"name"`
	Price           *string           `json:"price"`
	ChangeAmount    *string           `json:"change_amount"`
	ChangeRate      *string           `json:"change_rate"`
	Volume          *int64            `json:"volume"`
	TradeValue      *string           `json:"trade_value"`
	MarketCap       *string           `json:"market_cap"`
	AssetType       *string           `json:"asset_type"`
	FirstReceivedAt *time.Time        `json:"first_received_at"`
	FieldReasons    map[string]string `json:"field_reasons"`
	RawPayload      map[string]string `json:"raw_payload"`
}

// SurfaceOutcome is the classified result of one provider surface.
type SurfaceOutcome struct {
	Status     string
	Reason     *string
	Rows       []RankingRow
	Source     string
	HTTPStatus int
}

// SurfaceReport is one surface in a collection run.
type SurfaceReport struct {
	Surface         string    `json:"surface"`
	Status          string    `json:"status"`
	Reason          *string   `json:"reason"`
	RowCount        int       `json:"row_count"`
	Source          string    `json:"source"`
	Venue           string    `json:"venue"`
	Session         string    `json:"session"`
	OrderType       string    `json:"order_type"`
	FirstReceivedAt time.Time `json:"first_received_at"`
	Rows            []Row     `json:"rows"`
	Written         bool      `json:"written,omitempty"`
	InsertedRows    int       `json:"inserted_rows,omitempty"`
	AlreadyRecorded bool      `json:"already_recorded,omitempty"`
	DBError         bool      `json:"db_error,omitempty"`
}

// RunReport is one observation run.
type RunReport struct {
	Status      string          `json:"status"` // collected or outside_session
	SnapshotAt  time.Time       `json:"snapshot_at"`
	TradingDate string          `json:"trading_date"`
	RunID       uuid.UUID       `json:"run_id"`
	Window      string          `json:"window,omitempty"`
	Surfaces    []SurfaceReport `json:"surfaces"`
}

func (r RunReport) Failed() bool {
	for _, surface := range r.Surfaces {
		if surface.Status == StatusError || surface.DBError {
			return true
		}
	}
	return false
}

func reasonPtr(reason string) *string {
	if reason == "" {
		return nil
	}
	return &reason
}

// SurfaceKey is the hk 6154 regular-session status surface.
func SurfaceKey(orderType string) string {
	return "stock:" + TradeTypeKRX + ":" + MarketType + ":" + orderType
}

// ExtendedSurfaceKey is the hk 6758 extended-session surface.
func ExtendedSurfaceKey(source, venue, session, orderType string) string {
	return "stock:" + source + ":" + venue + ":" + session + ":" + MarketType + ":" + orderType
}

var runNamespace = uuid.MustParse("6e3f0c8a-6154-4d1e-9c55-0a8d3b1f6154")

// RunIDFor reproduces AT's uuid5(run namespace, snapshot_at UTC isoformat).
func RunIDFor(snapshotAt time.Time) uuid.UUID {
	return uuid.NewSHA1(runNamespace, []byte(pythonUTCISO(snapshotAt)))
}

func pythonUTCISO(at time.Time) string {
	return at.UTC().Truncate(time.Second).Format("2006-01-02T15:04:05+00:00")
}

var ErrShadowFull = errors.New("krmovers: shadow byte cap is full")
