package main

import (
	"testing"
	"time"
)

type evidenceKISSession struct{ fakeKISSession }

func (evidenceKISSession) ConnectionEvidence() (bool, time.Time) {
	return true, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
}

func TestKISSessionConnectionEvidenceForwarding(t *testing.T) {
	for _, tc := range []struct {
		name      string
		session   *kisSession
		connected bool
		at        time.Time
	}{
		{"socket evidence", &kisSession{Session: evidenceKISSession{}}, true, time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
		{"unavailable evidence", &kisSession{Session: fakeKISSession{}}, false, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, ok := any(tc.session).(interface{ ConnectionEvidence() (bool, time.Time) })
			if !ok {
				t.Fatal("shared session does not forward socket evidence")
			}
			connected, at := source.ConnectionEvidence()
			if connected != tc.connected || !at.Equal(tc.at) {
				t.Fatalf("evidence = (%v, %v), want (%v, %v)", connected, at, tc.connected, tc.at)
			}
		})
	}
}
