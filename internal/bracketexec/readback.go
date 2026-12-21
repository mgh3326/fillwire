package bracketexec

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/gokis/kis"
)

// OrderQuery selects one numbered order of a day, symbol and side.
type OrderQuery struct{ Day, Symbol, Side, Number string }

// BrokerOrder is one row of the KIS daily order history. Number keeps its zero
// padding, because a cancel must send it back as KIS wrote it.
type BrokerOrder struct {
	Number, Branch    string
	Original          string // set on a cancel or amend of another order
	Day, Clock        string
	Symbol, Side      string
	Qty, Price        int64
	Filled            int64
	Average           string
	Remaining         *int64
	CancelFlag        bool
	Canceled, Refused int64
	CancelCountKnown  bool
}

// OrderReader is a complete read of the matching orders, or an error.
type OrderReader func(context.Context, OrderQuery) ([]BrokerOrder, error)

// RESTReader is the kisread client's surface.
type RESTReader interface {
	ReadPage(ctx context.Context, path, tr string, query map[string]string, next bool, out any) (string, error)
}

// maxHistoryPages bounds one read. A longer history is refused, not cut.
const maxHistoryPages = 10

// NewOrderReader reads the KIS mock daily order history of one account.
func NewOrderReader(client RESTReader, account, product string) OrderReader {
	return func(ctx context.Context, q OrderQuery) ([]BrokerOrder, error) {
		side := "02"
		switch q.Side {
		case "sell":
			side = "01"
		case "buy":
		default:
			return nil, errors.New("주문 조회 방향이 올바르지 않습니다")
		}
		if orderNumber(q.Number) == "" {
			return nil, errors.New("주문번호 없이 주문을 조회할 수 없습니다")
		}
		query := map[string]string{
			"CANO": account, "ACNT_PRDT_CD": product, "INQR_STRT_DT": q.Day, "INQR_END_DT": q.Day,
			"SLL_BUY_DVSN_CD": side, "INQR_DVSN": "00", "INQR_DVSN_3": "00", "INQR_DVSN_1": "",
			"CTX_AREA_FK100": "", "CTX_AREA_NK100": "", "ORD_GNO_BRNO": "", "ODNO": q.Number,
			"PDNO": q.Symbol, "CCLD_DVSN": "00", "EXCG_ID_DVSN_CD": "KRX"}
		var out []BrokerOrder
		seen := map[[2]string]bool{}
		for page := range maxHistoryPages {
			var response struct {
				kis.Envelope
				Rows   []map[string]any `json:"output1"`
				Filter string           `json:"ctx_area_fk100"`
				Next   string           `json:"ctx_area_nk100"`
			}
			more, err := client.ReadPage(ctx, "/uapi/domestic-stock/v1/trading/inquire-daily-ccld", "VTTC0081R", query, page > 0, &response)
			if err != nil {
				return nil, err
			}
			for _, row := range response.Rows {
				order, err := parseRow(row)
				if err != nil {
					return nil, err
				}
				out = append(out, order)
			}
			next := strings.TrimSpace(response.Next)
			cursor := [2]string{strings.TrimSpace(response.Filter), next}
			switch {
			case more == "D" || more == "E" || more == "" && next == "":
				return out, nil
			case more != "M" && more != "F" || next == "" || seen[cursor]:
				return nil, errors.New("주문 조회의 다음 페이지를 확인할 수 없습니다")
			}
			seen[cursor] = true
			query["CTX_AREA_FK100"], query["CTX_AREA_NK100"] = response.Filter, response.Next
		}
		return nil, errors.New("주문 조회 페이지가 너무 많아 완전하지 않습니다")
	}
}

func parseRow(row map[string]any) (BrokerOrder, error) {
	text := func(key string) string {
		value, _ := row[key].(string)
		return strings.TrimSpace(value)
	}
	bad := errors.New("주문 조회 행이 올바르지 않습니다")
	o := BrokerOrder{Number: text("odno"), Branch: text("ord_gno_brno"), Original: orderNumber(text("orgn_odno")), Day: text("ord_dt"),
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
	if raw := row["cncl_cfrm_qty"]; raw != nil {
		count, ok := raw.(string)
		if !ok {
			return o, bad
		}
		o.CancelCountKnown = strings.TrimSpace(count) != ""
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

// orderNumber removes KIS padding and rejects non-numeric or zero IDs.
func orderNumber(raw string) string {
	number := strings.TrimSpace(raw)
	for _, c := range number {
		if c < '0' || c > '9' {
			return ""
		}
	}
	return strings.TrimLeft(number, "0")
}

func exactWhole(raw string) (int64, bool) {
	down, ok := wholeNumber(raw, false)
	up, _ := wholeNumber(raw, true)
	return down, ok && down == up
}

// bind finds the broker row of an order whose number is known. KIS identifies
// an order by its day, branch and number. A branch the receipt did not carry
// (blank or zeros) is learned from the row, and then the row must be unique.
func bind(o Order, rows []BrokerOrder) (*BrokerOrder, error) {
	var found *BrokerOrder
	for i, row := range rows {
		if row.Original != "" || orderNumber(row.Number) != orderNumber(o.BrokerID) || row.Day != o.day() ||
			orderNumber(o.OrgNo) != "" && orderNumber(row.Branch) != "" && orderNumber(row.Branch) != orderNumber(o.OrgNo) {
			continue
		}
		if row.Symbol != o.Symbol || row.Side != o.Side || row.Qty != o.Qty || row.Price != o.Price {
			return nil, errors.New("주문 조회의 종목·방향·수량·가격이 저널과 다릅니다")
		}
		if found != nil && !sameRow(*found, row) {
			return nil, errors.New("같은 주문번호의 조회 행이 서로 다릅니다")
		}
		found = &rows[i]
	}
	return found, nil
}

func sameRow(a, b BrokerOrder) bool {
	if (a.Remaining == nil) != (b.Remaining == nil) || a.Remaining != nil && *a.Remaining != *b.Remaining {
		return false
	}
	a.Remaining, b.Remaining = nil, nil
	return a == b
}

// observe turns a bound row into an outcome kind. A DAY order cannot outlive
// its session, so an exact row read on a later date is final.
func observe(o Order, row BrokerOrder, now time.Time) (bracketjournal.OutcomeKind, error) {
	if row.Filled < o.Filled || row.Filled > o.Qty || row.Canceled > o.Qty-row.Filled || row.Refused > o.Qty-row.Filled {
		return "", errors.New("주문 조회의 누적 수량이 저널과 일치하지 않습니다")
	}
	unfilled := row.Qty - row.Filled
	if row.Remaining != nil && *row.Remaining > unfilled {
		return "", errors.New("주문 조회의 잔량이 주문 수량과 일치하지 않습니다")
	}
	closed := row.CancelFlag && (!row.CancelCountKnown || row.Canceled == unfilled) ||
		row.Remaining != nil && *row.Remaining == 0 && row.Canceled+row.Refused == unfilled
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
