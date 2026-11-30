package krcomparecmd

import (
	"bytes"
	"encoding/json"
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
