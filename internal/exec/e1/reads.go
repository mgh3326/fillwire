package e1

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/jsonx"
)

// FillsSnapshot matches auto_trader PR #2273 ac5e8676f04f4f5bcdb3f6d2c978a55bc60afbbd.
// It is a full effective snapshot, not an incremental fill stream.
type FillsSnapshot struct {
	IntentID string        `json:"intent_id"`
	Orders   []LedgerOrder `json:"orders"`
}
type LedgerOrder struct {
	BrokerOrderID string       `json:"broker_order_id"`
	CumulativeQty int64        `json:"cumulative_qty"`
	Fills         []LedgerFill `json:"fills"`
}
type LedgerFill struct {
	FillID      string    `json:"fill_id"`
	Side        exec.Side `json:"side"`
	Qty         int64     `json:"qty"`
	Price       string    `json:"price"`
	FilledAt    time.Time `json:"filled_at"`
	CommittedAt time.Time `json:"committed_at"`
}

func (f LedgerFill) Execution() (exec.Fill, error) {
	p, ok := new(big.Rat).SetString(f.Price)
	if !ok || !p.IsInt() || !p.Num().IsInt64() || p.Sign() <= 0 || f.FillID == "" || f.Qty <= 0 || f.Qty > 1_000_000 || f.FilledAt.IsZero() || f.CommittedAt.IsZero() {
		return exec.Fill{}, errors.New("e1: invalid or fractional-KRW ledger fill")
	}
	price := p.Num().Int64()
	if price > 10_000_000 {
		return exec.Fill{}, errors.New("e1: ledger price outside KR equity range")
	}
	return exec.Fill{FillID: f.FillID, Qty: f.Qty, Price: price, AtNS: f.FilledAt.UnixNano()}, nil
}

func strict(data []byte, out any) error {
	switch err := jsonx.DecodeStrict(data, out); {
	case errors.Is(err, jsonx.ErrTrailingData):
		return errors.New("e1: trailing read response")
	case err != nil:
		return errors.New("e1: invalid read response")
	}
	return nil
}

// ErrNotFound is the gateway's explicit answer that the read target is unknown.
var ErrNotFound = errors.New("e1: read target not found")

func (c *Client) read(ctx context.Context, suffix string, out any) error {
	return c.readPath(ctx, "/intents/"+c.intent.IntentID+suffix, out)
}

func (c *Client) readPath(ctx context.Context, path string, out any) error {
	if c.mode != Send || c.http == nil || !strings.HasSuffix(c.url, "/children") {
		return ErrNoReconcile
	}
	endpoint := strings.TrimSuffix(c.url, "/children") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return errors.New("e1: invalid read endpoint")
	}
	req.Header.Set(c.header, c.token)
	response, err := c.http.Do(req)
	if err != nil {
		return errors.New("e1: read transport failed")
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if response.StatusCode != 200 {
		return errors.New("e1: read HTTP failure")
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20+1))
	if err != nil || len(data) > 4<<20 {
		return errors.New("e1: read response exceeds limit")
	}
	return strict(data, out)
}

func (c *Client) Fills(ctx context.Context) (FillsSnapshot, error) {
	var s FillsSnapshot
	if err := c.read(ctx, "/fills", &s); err != nil {
		return s, err
	}
	if s.IntentID != c.intent.IntentID || s.Orders == nil {
		return s, errors.New("e1: missing or mismatched fill snapshot identity")
	}
	ids := map[string]bool{}
	orders := map[string]bool{}
	for _, o := range s.Orders {
		number := exec.NormalizeOrderNumber(o.BrokerOrderID)
		if number == "" || orders[number] || o.CumulativeQty < 0 || o.Fills == nil {
			return s, errors.New("e1: invalid ledger order")
		}
		orders[number] = true
		var total int64
		for _, f := range o.Fills {
			if ids[f.FillID] || f.Side != c.intent.Side {
				return s, errors.New("e1: conflicting fill identity")
			}
			ids[f.FillID] = true
			if _, err := f.Execution(); err != nil {
				return s, err
			}
			total += f.Qty
		}
		if total != o.CumulativeQty {
			return s, errors.New("e1: ledger cumulative quantity mismatch")
		}
	}
	return s, nil
}

func (c *Client) query(intentID string) (exec.View, error) {
	if intentID != c.intent.IntentID {
		return exec.View{}, ErrNoReconcile
	}
	var s struct {
		IntentID   string            `json:"intent_id"`
		Reconciled bool              `json:"reconciled"`
		View       *exec.View        `json:"view"`
		Unresolved []json.RawMessage `json:"unresolved"`
		Children   []json.RawMessage `json:"children"`
	}
	if err := c.read(context.Background(), "", &s); err != nil {
		return exec.View{}, err
	}
	if s.IntentID != intentID || !s.Reconciled || s.View == nil || len(s.Unresolved) > 0 || s.View.FilledQty < 0 {
		return exec.View{}, ErrNoReconcile
	}
	return *s.View, nil
}

// LevelStatus reads the reconciled view and the broker terminal evidence for
// the current order lineage. A cancel acknowledgment alone may precede the
// final fill records.
func (c *Client) LevelStatus(ctx context.Context, root string, previousFills int64) (exec.View, bool, error) {
	var answer struct {
		IntentID   string `json:"intent_id"`
		Reconciled bool   `json:"reconciled"`
		View       *struct {
			Order     *exec.Order `json:"order,omitempty"`
			FilledQty *int64      `json:"filled_qty"`
		} `json:"view"`
		Unresolved []json.RawMessage `json:"unresolved"`
		Children   []json.RawMessage `json:"children"`
		Exposure   struct {
			Basis   string `json:"basis"`
			Release string `json:"release"`
			Orders  []struct {
				Root           string `json:"root_idempotency_key"`
				Quantity       int64  `json:"high_water_quantity"`
				Notional       int64  `json:"high_water_notional_krw"`
				CancelEvidence struct {
					Terminal       string `json:"broker_terminal"`
					FillQty        string `json:"ledger_fill_qty"`
					Confirmed      bool   `json:"confirmed_cancel_no_fill"`
					Reason         string `json:"reason"`
					FinalFilledQty *int64 `json:"broker_final_filled_qty"`
				} `json:"cancel_evidence"`
			} `json:"orders"`
			Cap       json.RawMessage `json:"cap"`
			Counted   json.RawMessage `json:"counted"`
			Remaining json.RawMessage `json:"remaining"`
		} `json:"exposure"`
	}
	if err := c.read(ctx, "", &answer); err != nil {
		return exec.View{}, false, err
	}
	if answer.IntentID != c.intent.IntentID || !answer.Reconciled || answer.View == nil || len(answer.Unresolved) > 0 || answer.View.FilledQty == nil || *answer.View.FilledQty < 0 {
		return exec.View{}, false, ErrNoReconcile
	}
	view := exec.View{Order: answer.View.Order, FilledQty: *answer.View.FilledQty}
	for _, lineage := range answer.Exposure.Orders {
		if lineage.Root == root {
			e := lineage.CancelEvidence
			terminal := e.Terminal == "cancelled" || e.Terminal == "expired"
			committed, err := strconv.ParseInt(e.FillQty, 10, 64)
			settled := terminal && err == nil && committed >= 0 && committed == view.FilledQty-previousFills &&
				e.FinalFilledQty != nil && *e.FinalFilledQty == committed
			return view, settled, nil
		}
	}
	return view, false, nil
}

// LevelChild returns a definitive outcome only when the gateway's stored
// identity and order terms match the local reservation.
func (c *Client) LevelChild(ctx context.Context, child exec.Child) (exec.Outcome, error) {
	var row struct {
		IntentID      string          `json:"intent_id"`
		ChildID       int64           `json:"child_id"`
		Key           string          `json:"idempotency_key"`
		Action        string          `json:"action"`
		Target        string          `json:"target_idempotency_key"`
		Quantity      int64           `json:"quantity"`
		Price         int64           `json:"limit_price_krw"`
		State         string          `json:"state"`
		Reason        string          `json:"refusal_reason"`
		BrokerOrderID string          `json:"broker_order_id"`
		Result        json.RawMessage `json:"result"`
	}
	if child.IntentID != c.intent.IntentID || !strings.HasPrefix(child.Key, "level:") || strings.ContainsAny(child.Key, "/?#%") {
		return exec.Outcome{}, ErrNoReconcile
	}
	if err := c.readPath(ctx, "/children/"+child.Key, &row); err != nil {
		return exec.Outcome{}, err
	}
	if row.IntentID != child.IntentID || row.Key != child.Key || row.Action != child.Action ||
		row.Target != child.TargetKey || row.Quantity != child.Qty || row.Price != child.Price ||
		(row.State != exec.StatusAccepted && row.State != exec.StatusRefused) ||
		(row.State == exec.StatusAccepted && child.Action == exec.ActSubmit && row.BrokerOrderID == "") {
		return exec.Outcome{}, ErrNoReconcile
	}
	return exec.Outcome{Key: row.Key, Status: row.State}, nil
}
