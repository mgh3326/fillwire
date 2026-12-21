package bracketexec

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/bracketjournal"
)

type historyPage func(map[string]string, bool, any) (string, error)

func (fn historyPage) ReadPage(_ context.Context, path, tr string, query map[string]string, next bool, out any) (string, error) {
	return fn(query, next, out)
}

func TestMockDailyReadback(t *testing.T) {
	const row = `{"odno":"0000000123","ord_gno_brno":"","ord_dt":"20261221","pdno":"005930","sll_buy_dvsn_cd":"02","ord_qty":"2","ord_unpr":"70000","tot_ccld_qty":"1","avg_prvs":"69900","rmn_qty":"0","cncl_yn":"Y","cncl_cfrm_qty":"1"}`
	for _, tc := range []struct {
		name, response string
		kind           bracketjournal.OutcomeKind
	}{
		{"empty history is unproven", `{"output1":[]}`, ""},
		{"empty branch can prove a terminal partial fill", `{"output1":[` + row + `]}`, bracketjournal.Cancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Date(2026, 12, 21, 0, 10, 0, 0, time.UTC)
			order := Order{ClaimedAt: at, BrokerID: "123", OrgNo: "007", Symbol: "005930", Side: "buy", Qty: 2, Price: 70000}
			read := NewOrderReader(historyPage(func(query map[string]string, next bool, out any) (string, error) {
				if next || query["ODNO"] != "123" || query["INQR_STRT_DT"] != "20261221" || query["EXCG_ID_DVSN_CD"] != "KRX" {
					t.Fatalf("unexpected daily order query %v next=%v", query, next)
				}
				return "", json.Unmarshal([]byte(tc.response), out)
			}), "12345678", "01")
			rows, err := read(context.Background(), OrderQuery{Day: order.day(), Number: order.BrokerID, Symbol: order.Symbol, Side: order.Side})
			if err != nil {
				t.Fatal(err)
			}
			bound, err := bind(order, rows)
			if err != nil {
				t.Fatal(err)
			}
			if tc.kind == "" {
				if bound != nil {
					t.Fatalf("empty result bound an order: %+v", bound)
				}
				return
			}
			if bound == nil || bound.Filled != 1 {
				t.Fatalf("binding or fill lost: %+v", bound)
			}
			kind, err := observe(order, *bound, at)
			if err != nil || kind != tc.kind {
				t.Fatalf("observe = %q, %v", kind, err)
			}
		})
	}
}

func TestMockDailyReadbackFollowsContinuation(t *testing.T) {
	calls := 0
	reader := NewOrderReader(historyPage(func(query map[string]string, next bool, out any) (string, error) {
		calls++
		if calls == 1 {
			if next || query["CTX_AREA_NK100"] != "" {
				t.Fatalf("first page: %v next=%v", query, next)
			}
			return "M", json.Unmarshal([]byte(`{"ctx_area_fk100":"filter","ctx_area_nk100":"cursor","output1":[]}`), out)
		}
		if !next || query["CTX_AREA_NK100"] != "cursor" || query["CTX_AREA_FK100"] != "filter" {
			t.Fatalf("next page: %v next=%v", query, next)
		}
		return "D", json.Unmarshal([]byte(`{"output1":[{"odno":"123","ord_dt":"20261221","pdno":"005930","sll_buy_dvsn_cd":"02","ord_qty":"2","ord_unpr":"70000","tot_ccld_qty":"0"}]}`), out)
	}), "12345678", "01")
	rows, err := reader(t.Context(), OrderQuery{Day: "20261221", Symbol: "005930", Side: "buy", Number: "123"})
	if err != nil || calls != 2 || len(rows) != 1 || rows[0].Number != "123" {
		t.Fatalf("pages=%d orders=%+v error=%v", calls, rows, err)
	}
}

func TestFlagOnlyCancellationClosesPartialEntry(t *testing.T) {
	at := decisionNoon
	order := Order{ClaimedAt: at, BrokerID: "123", Symbol: "005930", Side: "buy", Qty: 10, Price: 71000}
	for _, tc := range []struct {
		name, count string
		kind        bracketjournal.OutcomeKind
	}{
		{"absent", "", bracketjournal.Cancelled},
		{"matching", "8", bracketjournal.Cancelled},
		{"explicit zero", "0", bracketjournal.Partial},
		{"conflicting", "7", bracketjournal.Partial},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := map[string]any{"odno": "123", "ord_dt": order.day(), "pdno": "005930", "sll_buy_dvsn_cd": "02",
				"ord_qty": "10", "ord_unpr": "71000", "tot_ccld_qty": "2", "avg_prvs": "71000", "cncl_yn": "Y"}
			if tc.count != "" {
				row["cncl_cfrm_qty"] = tc.count
			}
			parsed, err := parseRow(row)
			if err != nil {
				t.Fatal(err)
			}
			got, err := observe(order, parsed, at)
			if err != nil || got != tc.kind {
				t.Fatalf("outcome=%s error=%v want=%s", got, err, tc.kind)
			}
		})
	}
}
