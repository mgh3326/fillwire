package krcomparecmd

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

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

func TestCompareFinalJSONLRow(t *testing.T) {
	data, err := os.ReadFile(pyFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")

	prefix := lines[0] + "\n"
	// Replace the close without changing the key or the batch.
	changed := strings.Replace(lines[1], `"close":"`, `"close":"9`, 1)
	closeValue := strings.Split(strings.Split(lines[1], `"close":"`)[1], `"`)[0]
	badType := strings.Replace(lines[1], `"close":"`+closeValue+`"`, `"close":0`, 1)
	for _, tc := range []struct {
		name, suffix   string
		code, tails    int
		mismatch, fifo bool
	}{
		{"complete", changed, ExitReported, 0, true, false},
		{"torn", `{"close":`, ExitReported, 1, false, false},
		{"invalid schema", badType, 1, 0, false, false},
		{"invalid syntax", `{"close":]`, 1, 0, false, false},
		{"terminated corruption", "{\n", 1, 0, false, false},
		{"interior corruption", "{\n" + changed, 1, 0, false, false},
		{"fifo", changed + "\n", ExitReported, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "reference")
			payload := []byte(prefix + tc.suffix)
			var sent chan error
			if tc.fifo {
				if err := syscall.Mkfifo(path, 0o600); err != nil {
					t.Fatal(err)
				}
				sent = make(chan error, 1)
				go func() {
					f, err := os.OpenFile(path, os.O_WRONLY, 0)
					if err == nil {
						_, err = f.Write(payload)
						f.Close()
					}
					sent <- err
				}()
			} else if err := os.WriteFile(path, payload, 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			got := Run([]string{"-from", "2026-11-27", "-fillwire-jsonl", pyFile, "-fillwire-batch-prefix", PythonBatchPrefix, "-python-jsonl", path}, &stdout, &stderr)
			if sent != nil {
				if err := <-sent; err != nil {
					t.Fatal(err)
				}
			}
			if got != tc.code {
				t.Fatalf("exit %d, want %d: %s\n%s", got, tc.code, &stderr, &stdout)
			}
			if got == 1 {
				return
			}
			var report krcompare.Report
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.TruncatedTail != tc.tails || report.Verdict != krcompare.Reported || (report.OHLCVMismatch != 0) != tc.mismatch {
				t.Fatalf("report: %s, decode: %v", &stdout, err)
			}
		})
	}
}
