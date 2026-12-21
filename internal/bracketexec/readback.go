package bracketexec

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
	"github.com/mgh3326/fillwire/internal/kst"
)

// OrderQuery selects one day's orders of a symbol and side. An empty Number
// asks for all of them, which is how an unanswered send is looked up.
type OrderQuery struct{ Day, Symbol, Side, Number string }

// BrokerOrder is one row of the KIS daily order history. Number keeps its zero
// padding, because a cancel must send it back as KIS wrote it.
type BrokerOrder struct {
	Number, Original  string
	Day, Clock        string
	Symbol, Side      string
	Qty, Price        int64
	Filled            int64
	Average           string
	Remaining         *int64
	CancelFlag        bool
	Canceled, Refused int64
}

// OrderReader is a complete read of the matching orders, or an error.
type OrderReader func(context.Context, OrderQuery) ([]BrokerOrder, error)

// RESTReader is the kisread client's surface.
type RESTReader interface {
	Read(ctx context.Context, path, tr string, query map[string]string, out any) error
}

// NewOrderReader reads the KIS mock daily order history of one account.
func NewOrderReader(client RESTReader, account, product string) OrderReader {
	return func(ctx context.Context, q OrderQuery) ([]BrokerOrder, error) {
		side := "02"
		if q.Side == "sell" {
			side = "01"
		}
		var response struct {
			kis.Envelope
			Rows []map[string]any `json:"output1"`
			Next string           `json:"ctx_area_nk100"`
		}
		err := client.Read(ctx, "/uapi/domestic-stock/v1/trading/inquire-daily-ccld", "VTTC0081R", map[string]string{
			"CANO": account, "ACNT_PRDT_CD": product, "INQR_STRT_DT": q.Day, "INQR_END_DT": q.Day,
			"SLL_BUY_DVSN_CD": side, "INQR_DVSN": "00", "INQR_DVSN_3": "00", "INQR_DVSN_1": "",
			"CTX_AREA_FK100": "", "CTX_AREA_NK100": "", "ORD_GNO_BRNO": "", "ODNO": q.Number,
			"PDNO": q.Symbol, "CCLD_DVSN": "00", "EXCG_ID_DVSN_CD": "KRX"}, &response)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(response.Next) != "" {
			return nil, errors.New("주문 조회가 여러 페이지여서 완전하지 않습니다")
		}
		out := make([]BrokerOrder, 0, len(response.Rows))
		for _, row := range response.Rows {
			order, err := parseRow(row)
			if err != nil {
				return nil, err
			}
			out = append(out, order)
		}
		return out, nil
	}
}

func parseRow(row map[string]any) (BrokerOrder, error) {
	text := func(key string) string {
		value, _ := row[key].(string)
		return strings.TrimSpace(value)
	}
	bad := errors.New("주문 조회 행이 올바르지 않습니다")
	o := BrokerOrder{Number: text("odno"), Original: orderNumber(text("orgn_odno")), Day: text("ord_dt"),
		Clock: text("ord_tmd"), Symbol: text("pdno"), CancelFlag: text("cncl_yn") == "Y"}
	switch text("sll_buy_dvsn_cd") {
	case "01":
		o.Side = "sell"
	case "02":
		o.Side = "buy"
	default:
		return o, bad
	}
	for _, field := range []struct {
		key      string
		optional bool
		dst      *int64
	}{{"ord_qty", false, &o.Qty}, {"ord_unpr", false, &o.Price}, {"tot_ccld_qty", false, &o.Filled},
		{"cncl_cfrm_qty", true, &o.Canceled}, {"rjct_qty", true, &o.Refused}} {
		raw := text(field.key)
		if raw == "" && field.optional {
			continue
		}
		value, ok := exactWhole(raw)
		if !ok {
			return o, bad
		}
		*field.dst = value
	}
	if raw := text("rmn_qty"); raw != "" {
		value, ok := exactWhole(raw)
		if !ok {
			return o, bad
		}
		o.Remaining = &value
	}
	if orderNumber(o.Number) == "" || o.Qty <= 0 || o.Filled > o.Qty {
		return o, bad
	}
	if o.Filled > 0 {
		average, ok := new(big.Rat).SetString(text("avg_prvs"))
		if !ok || average.Sign() <= 0 {
			amount, ok := new(big.Rat).SetString(text("tot_ccld_amt"))
			if !ok || amount.Sign() <= 0 {
				return o, bad
			}
			average = amount.Quo(amount, new(big.Rat).SetInt64(o.Filled))
		}
		o.Average = average.FloatString(4)
	}
	return o, nil
}

func exactWhole(raw string) (int64, bool) {
	down, ok := wholeNumber(raw, false)
	up, _ := wholeNumber(raw, true)
	return down, ok && down == up
}

// matchWindow bounds how far the broker's order time may be from the claim of
// an unanswered send. The POST itself is limited to well under a minute.
const matchWindow = time.Minute

// bind finds the broker row of an order. A known order number must match
// exactly. An unanswered send is bound only when one row alone has its symbol,
// side, quantity, price and time and belongs to no other claim.
func bind(o Order, all []*Episode, rows []BrokerOrder) (*BrokerOrder, error) {
	if o.BrokerID != "" {
		var found *BrokerOrder
		for i, row := range rows {
			if orderNumber(row.Number) != orderNumber(o.BrokerID) || row.Day != o.day() {
				continue
			}
			if row.Symbol != o.Symbol || row.Side != o.Side || row.Qty != o.Qty || row.Price != o.Price {
				return nil, errors.New("주문 조회의 종목·방향·수량·가격이 저널과 다릅니다")
			}
			if found != nil && found.Filled != row.Filled {
				return nil, errors.New("같은 주문번호의 조회 행이 서로 다릅니다")
			}
			found = &rows[i]
		}
		return found, nil
	}
	owned := map[string]bool{}
	for _, e := range all {
		for _, other := range e.Orders {
			if other.Leg == bracketjournal.Cancel || other.Claim == o.Claim || other.day() != o.day() {
				continue
			}
			if other.BrokerID != "" {
				owned[orderNumber(other.BrokerID)] = true
			} else if other.unresolved() && other.Symbol == o.Symbol && other.Side == o.Side && other.Qty == o.Qty &&
				other.Price == o.Price && other.ClaimedAt.Sub(o.ClaimedAt).Abs() <= 2*matchWindow {
				return nil, errors.New("같은 조건의 미확정 주문이 둘 이상이라 구분할 수 없습니다")
			}
		}
	}
	var found *BrokerOrder
	for i, row := range rows {
		at, err := time.ParseInLocation("20060102150405", row.Day+row.Clock, kst.Zone)
		if err != nil || row.Original != "" || owned[orderNumber(row.Number)] || row.Symbol != o.Symbol || row.Side != o.Side ||
			row.Qty != o.Qty || row.Price != o.Price || at.Sub(o.ClaimedAt).Abs() > matchWindow {
			continue
		}
		if found != nil {
			return nil, errors.New("미확정 주문과 일치하는 조회 행이 둘 이상입니다")
		}
		found = &rows[i]
	}
	return found, nil
}

// observe turns a bound row into an outcome kind. A DAY order cannot outlive
// its session, so an exact row read on a later date is final.
func observe(o Order, row BrokerOrder, now time.Time) (bracketjournal.OutcomeKind, error) {
	if row.Filled < o.Filled {
		return "", errors.New("주문 조회의 누적 체결이 저널보다 적습니다")
	}
	unfilled := row.Qty - row.Filled
	closed := row.CancelFlag && row.Canceled == unfilled || row.Remaining != nil && *row.Remaining == 0
	switch {
	case unfilled == 0:
		return bracketjournal.Filled, nil
	case row.Refused == unfilled && row.Filled == 0:
		return bracketjournal.Rejected, nil
	case closed:
		return bracketjournal.Cancelled, nil
	case o.day() < day(now):
		return bracketjournal.Expired, nil
	case row.Filled > 0:
		return bracketjournal.Partial, nil
	default:
		return bracketjournal.Accepted, nil
	}
}
