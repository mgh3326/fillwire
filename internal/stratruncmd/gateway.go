package stratruncmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/exec/e1"
)

type mockGateway struct {
	mandate exec.Intent
	client  *e1.Client
	dir     string
}

func newMockGateway(opts options) (*mockGateway, error) {
	data, err := os.ReadFile(opts.mandate)
	if err != nil {
		return nil, err
	}
	mandate, err := exec.ParseIntent(data)
	if err != nil {
		return nil, err
	}
	dir, err := os.Stat(opts.journal)
	if err != nil || !dir.IsDir() {
		return nil, errors.New("mock requires an existing journal directory")
	}
	if err := checkReservation(opts.journal, mandate.IntentID); err != nil {
		return nil, err
	}
	if mandate.Strategy != strategyName || !time.Now().Before(mandate.ExpiresAt) {
		return nil, errors.New("mock mandate must name the selected strategy and be unexpired")
	}
	client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: opts.gateway},
		mandate, e1.Options{HTTP: &http.Client{Transport: directTransport()}, Token: func() (string, error) {
			return os.Getenv(opts.gatewayTokenEnv), nil
		}})
	if err != nil {
		return nil, err
	}
	return &mockGateway{mandate, client, opts.journal}, nil
}

func (g *mockGateway) emit(i Instrument, d Desired, policy watchEntry, now time.Time, output io.Writer) error {
	in := g.mandate
	if i.Market != "kr" || i.Venue != "KRX" || i.Symbol != in.Symbol || d.Side != in.Side ||
		!now.Before(in.ExpiresAt) {
		return nil
	}
	price, qty := decimal(d.Price), decimal(d.Qty)
	if !price.IsInt() || !price.Num().IsInt64() {
		return nil
	}
	p := price.Num().Int64()
	if p > 10_000_000 || p != exec.FloorTick(p) ||
		(d.Side == exec.Buy && p > in.Cap()) || (d.Side == exec.Sell && p < in.Cap()) {
		return nil
	}
	q := wholeSteppedQuantity(qty, policy.QuantityStep, min(in.TargetQty(), in.MaxNotionalKRW/p))
	if q < 1 {
		return nil
	}
	// One submit per approved mandate. E1 and execmock use the same
	// intent UUID plus child sequence. Use a dedicated mandate for stratrun.
	child := exec.Child{Action: exec.ActSubmit, IntentID: in.IntentID, Key: in.IntentID + ":1", Qty: q, Price: p}
	reserved, err := reserveChild(g.dir, child)
	if err != nil {
		return err
	}
	if !reserved {
		return checkReservation(g.dir, in.IntentID)
	}
	outcome, err := g.client.Send(child)
	if err != nil {
		return fmt.Errorf("E1 child %s uncertain: %w", child.Key, err)
	}
	definitive := outcome.Status == exec.StatusAccepted || outcome.Status == exec.StatusRefused
	if definitive {
		if err := recordOutcome(g.dir, child.IntentID, outcome); err != nil {
			return err
		}
	}
	if err := json.NewEncoder(output).Encode(struct {
		Child  exec.Child `json:"child"`
		Status string     `json:"status"`
		Reason string     `json:"strategy_reason"`
	}{child, outcome.Status, d.Reason}); err != nil {
		return err
	}
	if !definitive {
		return fmt.Errorf("E1 child %s unresolved (%s)", child.Key, outcome.Status)
	}
	return nil
}

func reserveChild(dir string, child exec.Child) (bool, error) {
	// An existing file, including an empty one left by a crash, consumes
	// the slot. O_EXCL works across processes that share this journal.
	f, err := os.OpenFile(reservationPath(dir, child.IntentID), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	writeErr := json.NewEncoder(f).Encode(child)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return false, err
	}
	d, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return false, err
	}
	return true, nil
}

// For a reduced step a/b, whole shares that align to the step are exactly
// multiples of a. Round down once both the watchlist and mandate caps apply.
func wholeSteppedQuantity(qty *big.Rat, step string, cap int64) int64 {
	whole := new(big.Int).Quo(qty.Num(), qty.Denom())
	capInt := big.NewInt(cap)
	if whole.Cmp(capInt) > 0 {
		whole.Set(capInt)
	}
	a := decimal(step).Num()
	whole.Sub(whole, new(big.Int).Mod(whole, a))
	return whole.Int64()
}

func reservationPath(dir, intentID string) string {
	return filepath.Join(dir, intentID+".json")
}

func checkReservation(dir, intentID string) error {
	f, err := os.Open(reservationPath(dir, intentID))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	decoder := json.NewDecoder(io.LimitReader(f, 4096))
	var child exec.Child
	var outcome exec.Outcome
	var extra json.RawMessage
	key := intentID + ":1"
	if decoder.Decode(&child) != nil || child.Key != key || child.IntentID != intentID ||
		decoder.Decode(&outcome) != nil || outcome.Key != key ||
		(outcome.Status != exec.StatusAccepted && outcome.Status != exec.StatusRefused) ||
		decoder.Decode(&extra) != io.EOF {
		return fmt.Errorf("E1 child %s requires gateway reconciliation before a new mandate", key)
	}
	return nil
}

func recordOutcome(dir, intentID string, outcome exec.Outcome) error {
	f, err := os.OpenFile(reservationPath(dir, intentID), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	// Keep persisted evidence bounded and independent of gateway prose.
	outcome.Reason = ""
	outcome.BrokerOrderID = ""
	writeErr := json.NewEncoder(f).Encode(outcome)
	syncErr := f.Sync()
	closeErr := f.Close()
	return errors.Join(writeErr, syncErr, closeErr)
}
