package stratruncmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/mgh3326/fillwire/internal/exec/e1"
	upbitexec "github.com/mgh3326/fillwire/internal/exec/upbit"
	"github.com/mgh3326/fillwire/internal/jsonx"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

const levelChildrenPath = "/execution-intents/children"

type levelPlanAT struct {
	base, token string
	http        *http.Client
}

func newLevelPlanAT(endpoint, token string) (*levelPlanAT, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery ||
		u.EscapedPath() != levelChildrenPath || !netpolicy.IsLoopbackHost(u.Hostname()) ||
		(u.Scheme != "http" && u.Scheme != "https") || token == "" {
		return nil, errors.New("level_plan requires a loopback E1 children URL and token")
	}
	u.Path = ""
	return &levelPlanAT{u.String(), token, &http.Client{
		Transport: directTransport(), Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

type levelIssueQuote struct {
	Session    string    `json:"session"`
	Venue      string    `json:"venue"`
	ObservedAt time.Time `json:"observed_at"`
	BestBid    string    `json:"best_bid"`
	BidDepth   any       `json:"bid_depth"` // KRX whole shares; Upbit a decimal string
}

type levelIssueLeg struct {
	Leg   string          `json:"leg"`
	Quote levelIssueQuote `json:"quote"`
}

// levelIssueBody is empty for a buy row. A reduce row names its delivery and the
// leg that fired. It has no position or sellable field: AT resolves both from the
// mock account only when the request omits them.
type levelIssueBody struct {
	Delivery string          `json:"delivery,omitempty"`
	Legs     []levelIssueLeg `json:"legs,omitempty"`
}

type levelIssuedIntent struct {
	Leg     string          `json:"leg"`
	Status  string          `json:"status"`
	Reason  string          `json:"reason"`
	Detail  json.RawMessage `json:"detail"`
	ID      string          `json:"intent_id"`
	Key     string          `json:"journal_key"`
	Expires time.Time       `json:"expires_at"`
	// MaxQuantity is a number of whole shares for KRX and a decimal string for
	// Upbit, which repeats it in max_quantity_decimal.
	MaxQuantity json.RawMessage `json:"max_quantity"`
	Decimal     *string         `json:"max_quantity_decimal"`
	Limit       int64           `json:"limit_price_krw"`
	OrderPrice  *int64          `json:"order_price"`
	// A binance_spot_demo intent prices in USDT decimals instead; issue reads
	// them into Limit and OrderPrice as 1e-8 USDT units.
	LimitUSDT      *string `json:"limit_price_usdt"`
	OrderPriceUSDT *string `json:"order_price_usdt"`

	Quantity int64         `json:"-"` // KRX
	Size     upbitexec.Qty `json:"-"` // Upbit and Binance
	usdt     bool          // priced in USDT: its child is sent with limit_price_usdt
}

// readUSDT turns a binance intent's decimal prices into units. An intent that
// also carries a won price, or whose price is not exact, is not an answer.
func (in *levelIssuedIntent) readUSDT() bool {
	in.usdt = true
	if in.LimitUSDT == nil || in.Limit != 0 || in.OrderPrice != nil {
		return false
	}
	var ok bool
	if in.Limit, ok = usdtPrice(in.LimitUSDT); !ok {
		return false
	}
	if in.OrderPriceUSDT != nil {
		order, ok := usdtPrice(in.OrderPriceUSDT)
		in.OrderPrice = &order
		return ok
	}
	return true
}

// readShares reads a KRX entry's max_quantity as the integer it has to be; a
// missing or null one stays zero. A string, a fraction or a decimal form is not
// a KRX answer at all.
func (in *levelIssuedIntent) readShares() bool {
	return in.Decimal == nil && (len(in.MaxQuantity) == 0 || json.Unmarshal(in.MaxQuantity, &in.Quantity) == nil)
}

// sized reports a positive issued quantity, decoding the Upbit or Binance
// decimal.
func (in *levelIssuedIntent) sized(market string) bool {
	if market != upbitMarket && market != binanceMarket {
		return in.Quantity > 0
	}
	var text string
	if in.Decimal == nil || json.Unmarshal(in.MaxQuantity, &text) != nil || text != *in.Decimal {
		return false
	}
	var err error
	in.Size, err = upbitexec.ParseQty(text)
	return err == nil && !in.Size.IsZero()
}

var levelIntentUUID = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func (a *levelPlanAT) issue(ctx context.Context, row planRowV2, body levelIssueBody) (levelIssuedIntent, error) {
	var out struct {
		PlanID  int64               `json:"plan_id"`
		Version int64               `json:"plan_version"`
		Market  string              `json:"market"`
		Symbol  string              `json:"symbol"`
		Side    string              `json:"side"`
		Intents []levelIssuedIntent `json:"intents"`
	}
	market := levelPlansMarket
	if row.Venue == upbitVenue {
		market = upbitMarket
	} else if row.Venue == binanceVenue {
		market = binanceMarket
	} else if row.Venue == usVenue {
		market = usMarket
	}
	path := fmt.Sprintf("/execution-intents/level-plans/%d/versions/%d/intents", row.PlanID, row.PlanVersion)
	confirm := fmt.Sprintf("lp:%d:%d", row.PlanID, row.PlanVersion)
	data, err := a.post(ctx, path, confirm, body)
	if err != nil {
		return levelIssuedIntent{}, err
	}
	if jsonx.DecodeStrict(data, &out) != nil || len(out.Intents) != 1 || out.PlanID != row.PlanID ||
		out.Version != row.PlanVersion || out.Market != market || out.Symbol != row.Symbol || out.Side != row.Side {
		return levelIssuedIntent{}, errors.New("invalid level_plan issuance response")
	}
	intent := out.Intents[0]
	if market != upbitMarket && market != binanceMarket && !intent.readShares() {
		return levelIssuedIntent{}, errors.New("invalid level_plan issuance response")
	}
	leg := ""
	if len(body.Legs) == 1 {
		leg = body.Legs[0].Leg
	}
	if intent.Leg != leg {
		return levelIssuedIntent{}, errors.New("level_plan issuance leg mismatch")
	}
	if intent.Status == "refused" && intent.Reason != "" {
		return intent, nil
	}
	if market == binanceMarket && !intent.readUSDT() {
		return levelIssuedIntent{}, errors.New("invalid level_plan intent")
	}
	if (intent.Status != "issued" && intent.Status != "existing") || intent.Reason != "" ||
		!levelIntentUUID.MatchString(intent.ID) || intent.Key != "lps:"+intent.ID ||
		intent.Expires.IsZero() || !intent.sized(market) || intent.Limit <= 0 {
		return levelIssuedIntent{}, errors.New("invalid level_plan intent")
	}
	return intent, nil
}

// e1HTTPError is a non-200 answer of the E1 gateway.
type e1HTTPError struct{ status int }

func (e *e1HTTPError) Error() string { return fmt.Sprintf("E1 POST returned HTTP %d", e.status) }

// e1Refused is E1's definite "not sent" answer to a child (gate off, kill row,
// caps): the order never reached a broker.
type e1Refused struct{ reason string }

func (e *e1Refused) Error() string { return `E1 child status "refused"` }

func (a *levelPlanAT) submit(ctx context.Context, in levelIssuedIntent, price int64) error {
	var body any = struct {
		Action   string `json:"action"`
		IntentID string `json:"intent_id"`
		Key      string `json:"idempotency_key"`
		Quantity int64  `json:"quantity"`
		Price    int64  `json:"limit_price_krw"`
	}{"submit", in.ID, in.Key, in.Quantity, price}
	if in.usdt {
		body = struct {
			Action   string `json:"action"`
			IntentID string `json:"intent_id"`
			Key      string `json:"idempotency_key"`
			Quantity string `json:"quantity_decimal"`
			Price    string `json:"limit_price_usdt"`
		}{"submit", in.ID, in.Key, *in.Decimal, formatUSDT(price)}
	} else if in.Decimal != nil {
		// An upbit_live child has no integer quantity field. The size is sent
		// exactly as AT issued it.
		body = struct {
			Action   string `json:"action"`
			IntentID string `json:"intent_id"`
			Key      string `json:"idempotency_key"`
			Quantity string `json:"quantity_decimal"`
			Price    int64  `json:"limit_price_krw"`
		}{"submit", in.ID, in.Key, *in.Decimal, price}
	}
	data, err := a.post(ctx, levelChildrenPath, in.Key, body)
	if err != nil {
		return err
	}
	var out struct {
		Status             string  `json:"status"`
		Reason             *string `json:"reason"`
		OutcomeNotRecorded bool    `json:"outcome_not_recorded"`
	}
	if json.Unmarshal(data, &out) != nil || out.Status == "" || out.OutcomeNotRecorded {
		return errors.New("unconfirmed E1 child outcome")
	}
	if out.Status == "refused" {
		refused := &e1Refused{}
		if out.Reason != nil {
			refused.reason = *out.Reason
		}
		return refused
	}
	if out.Status != "accepted" {
		return fmt.Errorf("E1 child status %q", out.Status)
	}
	return nil
}

func (a *levelPlanAT) post(ctx context.Context, path, confirm string, body any) ([]byte, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.base+path, bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("invalid E1 request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(e1.DefaultTokenHeader, a.token)
	req.Header.Set(e1.ConfirmHeader, confirm)
	resp, err := a.http.Do(req)
	if err != nil {
		return nil, errors.New("E1 POST failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &e1HTTPError{resp.StatusCode}
	}
	const max = 1 << 20
	data, err = io.ReadAll(io.LimitReader(resp.Body, max+1))
	if err != nil || len(data) > max {
		return nil, errors.New("unreadable or oversized E1 response")
	}
	return data, nil
}
