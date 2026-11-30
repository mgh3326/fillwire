package krcomparecmd

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/fillwire/internal/krcompare"
)

const (
	fwFile = "../krcompare/testdata/fillwire.jsonl"
	pyFile = "../krcompare/testdata/python.jsonl"
)

func TestJSONLSides(t *testing.T) {
	cases := []struct {
		args []string
		code int
	}{
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile}, ExitBlock},
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", fwFile}, ExitPass},
		{[]string{"-from", "2026-11-28", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile}, ExitInconclusive},
		{[]string{"-from", "2026-11-27", "-symbols", "000660", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile}, ExitInconclusive},
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", "missing.jsonl", "-python-jsonl", pyFile}, ExitReadFailed},
	}
	for _, tc := range cases {
		var stdout, stderr bytes.Buffer
		if code := Run(tc.args, &stdout, &stderr); code != tc.code {
			t.Fatalf("%v: exit %d, want %d (stderr %q)", tc.args, code, tc.code, stderr.String())
		}
		if tc.code == ExitReadFailed {
			continue
		}
		var report krcompare.Report
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatalf("report is not JSON: %v", err)
		}
	}
}

func TestUsage(t *testing.T) {
	t.Setenv("FILLWIRE_TEST_EMPTY_DSN", "")
	for _, args := range [][]string{
		nil,
		{"-from", "2026-11-27"},
		{"-from", "2026-11-27", "-venues", "NASD", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile},
		{"-from", "2026-11-27", "-to", "2026-11-26", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile},
		{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-fillwire-db", "-python-jsonl", pyFile},
		{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-db"},
		{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-db", "-dsn-env", "FILLWIRE_TEST_EMPTY_DSN"},
	} {
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != ExitUsage {
			t.Fatalf("%v: exit %d", args, code)
		}
	}
}

// A fillwire run without an nxt_eligible source reads KRX only: against a
// Python side with NTX sessions it BLOCKs on one-sided sessions, and
// -venues KRX compares what both sides read.
func TestVenuesKRXForAKRXOnlyRun(t *testing.T) {
	data, err := os.ReadFile(fwFile)
	if err != nil {
		t.Fatal(err)
	}
	var krx []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.Contains(line, `"venue":"KRX"`) {
			krx = append(krx, line)
		}
	}
	krxOnly := filepath.Join(t.TempDir(), "krx.jsonl")
	if err := os.WriteFile(krxOnly, []byte(strings.Join(krx, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for args, want := range map[string]int{"": ExitBlock, "KRX": ExitPass} {
		var stdout, stderr bytes.Buffer
		argv := []string{"-from", "2026-11-27", "-fillwire-jsonl", krxOnly, "-python-jsonl", fwFile}
		if args != "" {
			argv = append(argv, "-venues", args)
		}
		if code := Run(argv, &stdout, &stderr); code != want {
			t.Fatalf("-venues %q: exit %d, want %d", args, code, want)
		}
	}
}
