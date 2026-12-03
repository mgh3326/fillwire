package stratruncmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/mgh3326/fillwire/internal/exec"
	"github.com/mgh3326/fillwire/internal/exec/e1"
	"github.com/mgh3326/fillwire/internal/jsonx"
)

type levelMandate struct {
	ID      string      `json:"plan_id"`
	Version int64       `json:"version"`
	Entry   exec.Intent `json:"entry"`
	Target  exec.Intent `json:"target"`
	Stop    exec.Intent `json:"stop"`
}

func readLevelMandates(path string) ([]levelMandate, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	const max = 1 << 20
	data, err := io.ReadAll(io.LimitReader(f, max+1))
	var file struct {
		Mandates []levelMandate `json:"mandates"`
	}
	if err != nil || len(data) > max || jsonx.DecodeStrict(data, &file) != nil || len(file.Mandates) == 0 {
		return nil, errors.New("invalid level mandate bundle")
	}
	seen := map[string]bool{}
	versions := map[string]bool{}
	for _, m := range file.Mandates {
		key := (levelPlan{ID: m.ID, Version: m.Version}).key()
		if versions[key] {
			return nil, errors.New("duplicate level mandate version")
		}
		versions[key] = true
		for _, in := range []exec.Intent{m.Entry, m.Target, m.Stop} {
			if err := in.Validate(); err != nil {
				return nil, err
			}
			if seen[in.IntentID] {
				return nil, errors.New("level mandates must use dedicated intent IDs")
			}
			seen[in.IntentID] = true
		}
	}
	return file.Mandates, nil
}

type levelE1 [3]*e1.Client

func (g levelE1) lookup(ctx context.Context, i int, child exec.Child) (exec.Outcome, error) {
	out, err := g[i].LevelChild(ctx, child)
	if errors.Is(err, e1.ErrNotFound) {
		return out, errChildUnknown
	}
	return out, err
}

func (g levelE1) send(i int, child exec.Child) (exec.Outcome, error) {
	return g[i].Send(child)
}

func (g levelE1) status(ctx context.Context, i int, root string, base int64) (exec.View, bool, error) {
	return g[i].LevelStatus(ctx, root, base)
}

func bindLevelExecutor(e *levelExecutor, opts options, bundles []levelMandate) (func(), error) {
	p := e.state.Plan
	var ids [3]string
	var clients levelE1
	for _, bundle := range bundles {
		if bundle.ID == p.ID && bundle.Version == p.Version {
			e.mandates = [3]exec.Intent{bundle.Entry, bundle.Target, bundle.Stop}
			break
		}
	}
	if !strings.HasSuffix(opts.gateway, "/execution-intents/children") {
		return nil, errors.New("level requires the E1 children URL")
	}
	transport := directTransport()
	for i, in := range e.mandates {
		side, price, worstNotionalPrice := exec.Sell, p.Target, p.Target
		switch i {
		case entryLeg:
			side, price, worstNotionalPrice = exec.Buy, p.Buy, p.Buy
		case stopLeg:
			// The mandate's cap is the stop's only floor: the plan has no
			// slippage band, and Fillwire does not choose one.
			price, worstNotionalPrice = p.Stop, p.Stop
		}
		if in.Strategy != "level" || in.Symbol != p.Symbol || in.Side != side || in.ExpiresAt.Before(p.Expires) ||
			in.TargetQty() < p.Quantity || in.MaxNotionalKRW/worstNotionalPrice < p.Quantity ||
			(side == exec.Sell && price < in.Cap()) || (side == exec.Buy && price > in.Cap()) {
			return nil, errors.New("gateway mandate does not cover the level plan")
		}
		client, err := e1.New(e1.Config{Account: e1.MockAccount, SendEnabled: true, URL: opts.gateway}, in, e1.Options{
			HTTP: &http.Client{Transport: transport}, Token: func() (string, error) { return os.Getenv(opts.gatewayTokenEnv), nil },
		})
		if err != nil {
			return nil, err
		}
		clients[i], ids[i] = client, in.IntentID
	}
	e.gateway = clients
	if opts.gate != nil {
		e.gateway = gatedLevelGateway{clients, opts.gate}
	}
	closeJournal, err := openLevelJournal(e, opts.journal, ids)
	if err != nil {
		return nil, err
	}
	return func() { transport.CloseIdleConnections(); closeJournal() }, nil
}

func openLevelJournal(e *levelExecutor, dir string, ids [3]string) (func(), error) {
	base := filepath.Join(dir, "level-"+e.state.Plan.Symbol)
	lock, err := os.OpenFile(base+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	closeLock := func() { _ = lock.Close() }
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		closeLock()
		return nil, errors.New("level symbol is already locked")
	}
	path := base + ".json"
	if err := loadLevelState(e, path, ids); err != nil {
		closeLock()
		return nil, err
	}
	e.save = func(state levelState) error { return saveLevelState(dir, path, state) }
	if err := e.save(e.state); err != nil {
		closeLock()
		return nil, err
	}
	return closeLock, nil
}

func loadLevelState(e *levelExecutor, path string, ids [3]string) error {
	p := e.state.Plan
	e.state.MandateIDs = ids
	e.state.Highest = p.Version
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var old levelState
	if jsonx.DecodeStrict(data, &old) != nil || old.Plan.Symbol != p.Symbol || old.Highest < old.Plan.Version {
		return errors.New("invalid level journal")
	}
	if old.Plan.key() == p.key() {
		prior := old.Plan
		prior.Expires = p.Expires
		if prior != p || !old.Plan.Expires.Equal(p.Expires) || old.MandateIDs != ids {
			return errors.New("level plan version or mandate changed")
		}
		e.state = old
		return nil
	}
	if !old.Done || p.Version <= old.Highest {
		return fmt.Errorf("level symbol has an unsettled or previously seen plan version")
	}
	for _, oldID := range old.MandateIDs {
		for _, id := range ids {
			if id == oldID {
				return errors.New("new level plan requires new intent IDs")
			}
		}
	}
	e.state.Highest = p.Version
	return nil
}

func saveLevelState(dir, path string, state levelState) error {
	f, err := os.CreateTemp(dir, ".level-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	writeErr := json.NewEncoder(f).Encode(state)
	syncErr := f.Sync()
	if err := errors.Join(writeErr, syncErr, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// resolveLevelJournals joins the served plans with the journal directory. A
// symbol with unsettled journal state keeps its journaled plan, so its working
// orders and filled shares stay managed under the original mandate. When the
// batch serves a newer version, that version waits and the journaled one is
// retained as superseded: it manages exits but never enters again. The same
// holds when the batch no longer carries the symbol. When the batch could not
// be read at all (batchRead is false) nothing is known about supersession: the
// journaled plans stay as they are and the caller holds back new entries.
func resolveLevelJournals(dir string, plans []levelPlan, batchRead bool, warn io.Writer) ([]levelPlan, map[string]bool, error) {
	names, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	bySymbol := make(map[string]levelPlan, len(plans))
	for _, p := range plans {
		bySymbol[p.Symbol] = p
	}
	retained := map[string]bool{}
	for _, entry := range names {
		name := entry.Name()
		if !strings.HasPrefix(name, "level-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, nil, err
		}
		var recorded levelState
		if jsonx.DecodeStrict(data, &recorded) != nil || name != "level-"+recorded.Plan.Symbol+".json" {
			return nil, nil, fmt.Errorf("invalid level journal %s", name)
		}
		if recorded.Done {
			continue
		}
		kept := recorded.Plan
		served, ok := bySymbol[kept.Symbol]
		switch {
		case ok && served.key() == kept.key():
			continue
		case ok && served.Version == kept.Version:
			return nil, nil, fmt.Errorf("level plan %s and %s share version %d for %s", kept.ID, served.ID, kept.Version, kept.Symbol)
		case ok && served.Version < kept.Version:
			fmt.Fprintf(warn, "stratrun: level %s: served version %d is older than journaled %d; keeping the journaled plan\n", kept.Symbol, served.Version, kept.Version)
			bySymbol[kept.Symbol] = kept
		default:
			bySymbol[kept.Symbol] = kept
			if batchRead {
				fmt.Fprintf(warn, "stratrun: level %s: journaled version %d is superseded or no longer served; managing it without new entries\n", kept.Symbol, kept.Version)
				retained[kept.Symbol] = true
			}
		}
	}
	out := make([]levelPlan, 0, len(bySymbol))
	for _, p := range bySymbol {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b levelPlan) int { return strings.Compare(a.Symbol, b.Symbol) })
	return out, retained, nil
}
