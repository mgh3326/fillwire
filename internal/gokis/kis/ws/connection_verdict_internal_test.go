package ws

import "testing"

func TestConnectionEvidenceChangesBeforeFatalVerdictReturns(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		connected  bool
	}{
		{"session occupied", msgCodeSessionOccupied, false},
		{"subscription refused", "MCA00101", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &Conn{transport: &coderTransport{}}
			var message ackMessage
			message.Header.TRID = "H0STCNT0"
			message.Body.RTCD = "1"
			message.Body.MsgCD = tc.code
			_ = conn.applyAck(message)
			if got, _ := conn.ConnectionEvidence(); got != tc.connected {
				t.Fatalf("connected after %s verdict = %v, want %v", tc.name, got, tc.connected)
			}
		})
	}
}
