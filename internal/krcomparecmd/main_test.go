package krcomparecmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krcompare"
)

const (
	fwFile       = "../krcompare/testdata/fillwire.jsonl"
	pyFile       = "../krcompare/testdata/python.jsonl"
	calendarFile = "../krcompare/testdata/calendar.json"
)

func TestJSONLSides(t *testing.T) {
	cases := []struct {
		args []string
		code int
	}{
		// Differences from Python are reported, not failures.
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile}, ExitReported},
		// fillwire REST rows as the reference: selected by batch prefix.
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", fwFile, "-python-batch-prefix", "fillwire-minutes-kr-"}, ExitReported},
		// The default reference prefix is the Python collector's: fillwire
		// rows offered as the reference are not taken.
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", fwFile}, ExitInconclusive},
		// No websocket rows in the subject file.
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile, "-fillwire-batch-prefix", "fillwire-ws-kr-"}, ExitInconclusive},
		// A calendar gives a coverage report even without an overlap.
		{[]string{"-from", "2026-11-27", "-fillwire-jsonl", fwFile, "-python-jsonl", fwFile, "-calendar", calendarFile}, ExitReported},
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

func TestKRCompareReadsCompleteRowsFromPartialShadow(t *testing.T) {
	var complete bytes.Buffer
	start := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	encoder := json.NewEncoder(&complete)
	for i := range 10000 {
		at := start.Add(time.Duration(i%100) * time.Minute)
		if err := encoder.Encode(krcompare.Row{
			TimeUTC: at, RetrievedAt: at.Add(time.Minute), SessionDateKST: "2026-11-27",
			Symbol: fmt.Sprintf("%06d", i/100), Venue: "KRX", Source: "KIS", SessionSegment: "KRX_REGULAR",
			Open: "100", High: "101", Low: "99", Close: "100", Volume: "1", BatchID: "fillwire-minutes-kr-test",
		}); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	shadow := filepath.Join(dir, "shadow.jsonl.20261127.partial")
	reference := filepath.Join(dir, "reference.jsonl")
	if err := os.WriteFile(reference, complete.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	args := []string{"-from", "2026-11-27", "-fillwire-jsonl", shadow, "-python-jsonl", reference,
		"-python-batch-prefix", "fillwire-minutes-kr-"}
	t.Run("unterminated tail", func(t *testing.T) {
		if err := os.WriteFile(shadow, []byte(complete.String()+`{"time_utc":`), 0o644); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != ExitReported {
			t.Fatalf("exit = %d, stderr = %s", code, &stderr)
		}
		var report struct {
			krcompare.Report
			TruncatedTail int `json:"truncated_tail"`
		}
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if report.TruncatedTail != 1 || report.Matched != 10000 || report.FillwireLatency.Count != 10000 {
			t.Fatalf("truncated_tail = %d, matched = %d, fillwire = %d", report.TruncatedTail, report.Matched, report.FillwireLatency.Count)
		}
	})
	t.Run("malformed interior line", func(t *testing.T) {
		first, rest, _ := strings.Cut(complete.String(), "\n")
		if err := os.WriteFile(shadow, []byte(first+"\n{\"time_utc\":\n"+rest), 0o644); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != ExitReadFailed || !strings.Contains(stderr.String(), "line 2") {
			t.Fatalf("exit = %d, stderr = %s, want read error at line 2", code, &stderr)
		}
	})
}

func TestKRCompareChecksTheLastRowWithoutANewline(t *testing.T) {
	data, err := os.ReadFile(fwFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(data), "\n")
	dir := t.TempDir()
	shadow := filepath.Join(dir, "shadow.jsonl")
	reference := filepath.Join(dir, "reference.jsonl")
	if err := os.WriteFile(shadow, []byte(strings.Join(lines[:2], "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	second := strings.Replace(lines[1], `"close":"100.5"`, `"close":"101"`, 1)
	if second == lines[1] {
		t.Fatal("fixture did not change the final close")
	}
	if err := os.WriteFile(reference, []byte(lines[0]+"\n"+second), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	args := []string{"-from", "2026-11-27", "-fillwire-jsonl", shadow, "-python-jsonl", reference,
		"-python-batch-prefix", "fillwire-minutes-kr-"}
	if code := Run(args, &stdout, &stderr); code != ExitReported {
		t.Fatalf("exit = %d, stderr = %s", code, &stderr)
	}
	var report krcompare.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Matched != 2 || report.OHLCVMismatch != 1 || report.TruncatedTail != 0 {
		t.Fatalf("unexpected report: %s", &stdout)
	}
}

func TestUsage(t *testing.T) {
	t.Setenv("FILLWIRE_TEST_EMPTY_DSN", "")
	for _, args := range [][]string{
		nil,
		{"-from", "2026-11-27"},
		{"-from", "2026-11-27", "-venues", "NASD", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile},
		{"-from", "2026-11-27", "-late-after", "0s", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile},
		{"-from", "2026-11-27", "-calendar", "missing.json", "-fillwire-jsonl", fwFile, "-python-jsonl", pyFile},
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
// reference with NTX sessions it lists one-sided sessions, and -venues KRX
// compares what both sides read.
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
	for args, oneSided := range map[string]bool{"": true, "KRX": false} {
		var stdout, stderr bytes.Buffer
		argv := []string{"-from", "2026-11-27", "-fillwire-jsonl", krxOnly, "-python-jsonl", fwFile, "-python-batch-prefix", "fillwire-"}
		if args != "" {
			argv = append(argv, "-venues", args)
		}
		if code := Run(argv, &stdout, &stderr); code != ExitReported {
			t.Fatalf("-venues %q: exit %d", args, code)
		}
		var report krcompare.Report
		if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(strings.Join(report.Reasons, ","), "missing_sessions"); got != oneSided {
			t.Fatalf("-venues %q: reasons %v", args, report.Reasons)
		}
	}
}

// The DB sides read the public minute store with its column names.
func TestSelectReadsThePublicStore(t *testing.T) {
	got := strings.Join(strings.Fields(selectSQL), " ")
	for _, want := range []string{
		"SELECT time, session_date_kst::text, symbol, venue,",
		"FROM public.kr_candles_1m WHERE session_date_kst BETWEEN $1::date AND $2::date",
		"AND retrieved_at IS NOT NULL",
		"AND starts_with(batch_id, $3::text)",
		"ORDER BY symbol, venue, time",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("select SQL lacks %q: %s", want, selectSQL)
		}
	}
	if strings.Contains(got, "research.") || strings.Contains(got, "time_utc") {
		t.Fatalf("select SQL still reads research: %s", selectSQL)
	}
}
