package binancebars

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type flakyWriter struct {
	fail  bool
	wrote []byte
}

func (w *flakyWriter) Write(p []byte) (int, error) {
	if w.fail {
		return len(p) / 2, errors.New("no space left on device")
	}
	w.wrote = append(w.wrote, p...)
	return len(p), nil
}

func TestShadowSinkFailureIsFatalAndNeverAppendsAfterATornRecord(t *testing.T) {
	spot, _ := recordedBars(t)
	w := &flakyWriter{fail: true}
	sink := NewJSONLSink(w)
	if _, err := sink.Write(t.Context(), spot); !errors.Is(err, ErrSinkFatal) {
		t.Fatalf("err %v", err)
	}
	w.fail = false
	if _, err := sink.Write(t.Context(), spot); !errors.Is(err, ErrSinkFatal) || len(w.wrote) != 0 {
		t.Fatalf("sink appended after a failed write: %v %q", err, w.wrote)
	}
}

func TestRepairShadowTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.jsonl")
	for _, tc := range []struct{ body, want string }{
		{"", ""},
		{"a\nb\n", "a\nb\n"},
		{"a\nb\n{\"venue\":\"sp", "a\nb\n"},
		{"torn only", ""},
	} {
		if err := os.WriteFile(path, []byte(tc.body), 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
		if err != nil {
			t.Fatal(err)
		}
		cut, err := RepairShadowTail(f)
		f.Close()
		got, _ := os.ReadFile(path)
		if err != nil || string(got) != tc.want || cut != int64(len(tc.body)-len(tc.want)) {
			t.Fatalf("%q -> %q cut %d err %v", tc.body, got, cut, err)
		}
	}
}

// A last record that is complete but lacks its newline is kept.
func TestRepairShadowTailKeepsACompleteUnterminatedRow(t *testing.T) {
	spot, _ := recordedBars(t)
	var buf bytes.Buffer
	if _, err := NewJSONLSink(&buf).Write(t.Context(), spot); err != nil {
		t.Fatal(err)
	}
	full := buf.String()
	path := filepath.Join(t.TempDir(), "s.jsonl")
	if err := os.WriteFile(path, []byte(full[:len(full)-1]), 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := RepairShadowTail(f)
	f.Close()
	got, _ := os.ReadFile(path)
	if err != nil || cut != 0 || string(got) != full {
		t.Fatalf("cut %d err %v\n%q", cut, err, got)
	}
}

func TestCheckShadowOwned(t *testing.T) {
	spot, _ := recordedBars(t)
	var buf bytes.Buffer
	if _, err := NewJSONLSink(&buf).Write(t.Context(), spot); err != nil {
		t.Fatal(err)
	}
	row := buf.String()
	for name, tc := range map[string]struct {
		body string
		ok   bool
	}{
		"empty":                   {"", true},
		"shadow rows":             {row, true},
		"shadow rows, torn tail":  {row + `{"venue":"sp`, true},
		"one row, no newline":     {row[:len(row)/2-1], false},
		"foreign json":            {`{"some":"other"}`, false},
		"foreign text":            {"a\nb\n", false},
		"row lacking its newline": {strings.SplitN(row, "\n", 2)[0], true},
	} {
		path := filepath.Join(t.TempDir(), "s.jsonl")
		if err := os.WriteFile(path, []byte(tc.body), 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		err = CheckShadowOwned(f)
		f.Close()
		if (err == nil) != tc.ok {
			t.Errorf("%s: err %v", name, err)
		}
	}
}
