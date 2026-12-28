package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/zonedemo"
	"github.com/mgh3326/fillwire/internal/zoneorders"
)

const childEnv = "ZONE_DEMO_TEST_CHILD"

// The test binary also stands in for the command, with a fake exchange.
func TestMain(m *testing.M) {
	if mode := os.Getenv(childEnv); mode != "" {
		os.Exit(run(os.Args[1:], nil, os.Stdout, os.Stderr, child(mode)))
	}
	os.Exit(m.Run())
}

func child(mode string) zonedemo.Connector {
	return func(map[string]string) (zonedemo.Exchange, error) {
		if mode == "no-file-writes" {
			// From here on a write to a file fails, as on a broken disk.
			var limit syscall.Rlimit
			if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
				return nil, err
			}
			limit.Cur = 0
			if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
				return nil, err
			}
		}
		return &exchange{}, nil
	}
}

// exchange takes every order and fills none.
type exchange struct{ orders int64 }

func dec(s string) binancespotdemo.Decimal {
	d, err := binancespotdemo.ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return d
}

func (*exchange) UID(context.Context) (int64, error) { return 10001, nil }

func (*exchange) Account(context.Context) (map[string]binancespotdemo.Balance, error) {
	return map[string]binancespotdemo.Balance{"USDT": {Free: dec("10000")}}, nil
}

func (*exchange) Filters(_ context.Context, symbol string) (binancespotdemo.Filters, error) {
	return binancespotdemo.Filters{Symbol: symbol, Status: "TRADING", TickSize: dec("0.01"), MinQuantity: dec("0.001"),
		StepSize: dec("0.001"), MinNotional: dec("5")}, nil
}

func (*exchange) BookTicker(_ context.Context, symbol string) (binancespotdemo.BookTicker, error) {
	return binancespotdemo.BookTicker{Symbol: symbol, BidPrice: dec("106"), AskPrice: dec("106.01")}, nil
}

func (e *exchange) Place(context.Context, binancespotdemo.Filters, binancespotdemo.NewOrder) (binancespotdemo.PlaceResult, error) {
	e.orders++
	return binancespotdemo.PlaceResult{Outcome: binancespotdemo.Accepted, Order: binancespotdemo.Order{OrderID: e.orders}}, nil
}

func (*exchange) Lookup(context.Context, string, string) (binancespotdemo.Order, error) {
	return binancespotdemo.Order{}, binancespotdemo.ErrNotFound
}

func (*exchange) Cancel(context.Context, string, string) (binancespotdemo.Order, error) {
	return binancespotdemo.Order{}, binancespotdemo.ErrNotOpen
}

func (*exchange) TradesByOrder(context.Context, string, int64) (binancespotdemo.TradePage, error) {
	return binancespotdemo.TradePage{Complete: true}, nil
}

func (*exchange) TradesSince(context.Context, string, time.Time) (binancespotdemo.TradePage, error) {
	return binancespotdemo.TradePage{Complete: true}, nil
}

// files writes a signal file with one waiting zone and makes a state directory.
func files(t *testing.T) (signal, state string) {
	t.Helper()
	now := time.Now().UTC()
	report := fmt.Sprintf(`{"rule":"zone-fvg-1h-long-v1","as_of":%q,"dry_run":false,"symbols":[{"symbol":"SOLUSDT","open":[
		{"formed_open":%q,"confirmed_at":%q,"expires_at":%q,"top":"105","mid":"103","bottom":"101","stop":"100.45",
		"t1":"110","eligible":true,"state":"waiting"}]}]}`,
		now.Format(time.RFC3339), now.Add(-2*time.Hour).Format(time.RFC3339), now.Add(-time.Hour).Format(time.RFC3339),
		now.Add(47*time.Hour).Format(time.RFC3339))
	signal = filepath.Join(t.TempDir(), "signal.json")
	if err := os.WriteFile(signal, []byte(report), 0o600); err != nil {
		t.Fatal(err)
	}
	return signal, t.TempDir()
}

func command(t *testing.T, mode string, stdout *bytes.Buffer, args ...string) (*exec.Cmd, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Env = append(os.Environ(), childEnv+"="+mode)
	cmd.Stdout, cmd.Stderr = stdout, stdout
	return cmd, ctx
}

func TestSIGTERMExitsZeroAndLeavesTheJournal(t *testing.T) {
	signal, state := files(t)
	var out bytes.Buffer
	cmd, ctx := command(t, "normal", &out, "-signal", signal, "-state", state, "-send")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	// The results file is written at the end of the first pass.
	for {
		if _, err := os.Stat(filepath.Join(state, "results.json")); err == nil {
			break
		}
		select {
		case err := <-exited:
			t.Fatalf("exited early: %v\n%s", err, out.String())
		case <-ctx.Done():
			<-exited
			t.Fatalf("no results file: %s", out.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-exited; err != nil {
		t.Fatalf("SIGTERM: %v\n%s", err, out.String())
	}
	m, err := zoneorders.Open(state, &exchange{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if got := len(m.Orders()); got != 3 {
		t.Errorf("%d orders in the journal, want 3\n%s", got, out.String())
	}
}

func TestAFailedJournalWriteExitsOne(t *testing.T) {
	signal, state := files(t)
	// The account is already bound, so the first write is the journal note.
	digest := sha256.Sum256([]byte("10001"))
	binding := fmt.Appendf(nil, "{\"account_sha256\":\"%x\"}\n", digest)
	if err := os.WriteFile(filepath.Join(state, "account.json"), binding, 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	cmd, _ := command(t, "no-file-writes", &out, "-signal", signal, "-state", state, "-send")
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != exitcode.Failure {
		t.Fatalf("exit %v, want 1\n%s", err, out.String())
	}
	if !bytes.Contains(out.Bytes(), []byte("journal write failed")) || bytes.Contains(out.Bytes(), []byte(`"action":"buy"`)) {
		t.Errorf("output:\n%s", out.String())
	}
}

func TestWrongFlagsExitTwo(t *testing.T) {
	if code := run([]string{"-state", t.TempDir()}, nil, io.Discard, io.Discard, child("normal")); code != exitcode.Usage {
		t.Fatalf("exit %d, want 2", code)
	}
}
