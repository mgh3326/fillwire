package stratruncmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	if mandate.Strategy != strategyName || !time.Now().Before(mandate.ExpiresAt) {
		return nil, errors.New("mock mandate must name the selected strategy and be unexpired")
	}
	dir, err := os.Stat(opts.journal)
	if err != nil || !dir.IsDir() {
		return nil, errors.New("mock requires an existing journal directory")
	}
	client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: opts.gateway},
		mandate, e1.Options{Token: func() (string, error) {
			return os.Getenv(opts.gatewayTokenEnv), nil
		}})
	if err != nil {
		return nil, err
	}
	return &mockGateway{mandate, client, opts.journal}, nil
}

func (g *mockGateway) emit(i Instrument, d Desired, now time.Time, output io.Writer) error {
	in := g.mandate
	if i.Market != "kr" || i.Venue != "KRX" || i.Symbol != in.Symbol || d.Side != in.Side ||
		!now.Before(in.ExpiresAt) {
		return nil
	}
	price, qty := decimal(d.Price), decimal(d.Qty)
	if !price.IsInt() || !price.Num().IsInt64() || !qty.IsInt() || !qty.Num().IsInt64() {
		return nil
	}
	p, q := price.Num().Int64(), qty.Num().Int64()
	if p > 10_000_000 || p != exec.FloorTick(p) ||
		(d.Side == exec.Buy && p > in.Cap()) || (d.Side == exec.Sell && p < in.Cap()) {
		return nil
	}
	q = min(q, in.TargetQty(), in.MaxNotionalKRW/p)
	if q < 1 {
		return nil
	}
	// One submit per approved mandate. E1 and execmock use the same
	// intent UUID plus child sequence. Use a dedicated mandate for stratrun.
	child := exec.Child{Action: exec.ActSubmit, IntentID: in.IntentID, Key: in.IntentID + ":1", Qty: q, Price: p}
	reserved, err := reserveChild(g.dir, child)
	if err != nil || !reserved {
		return err
	}
	outcome, err := g.client.Send(child)
	if err != nil {
		return fmt.Errorf("E1 child %s uncertain: %w", child.Key, err)
	}
	if err := json.NewEncoder(output).Encode(struct {
		Child  exec.Child `json:"child"`
		Status string     `json:"status"`
		Reason string     `json:"strategy_reason"`
	}{child, outcome.Status, d.Reason}); err != nil {
		return err
	}
	if outcome.Status != exec.StatusAccepted && outcome.Status != exec.StatusRefused {
		return fmt.Errorf("E1 child %s unresolved (%s)", child.Key, outcome.Status)
	}
	return nil
}

func reserveChild(dir string, child exec.Child) (bool, error) {
	// An existing file, including an empty one left by a crash, consumes
	// the slot. O_EXCL works across processes that share this journal.
	f, err := os.OpenFile(filepath.Join(dir, child.IntentID+".json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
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
