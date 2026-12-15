package krmovers_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKRMoversImportsNoOrderLedgerApprovalOrMutationPath(t *testing.T) {
	forbidden := []string{
		"internal/order", "internal/exec", "internal/ledger", "internal/approval",
		"screener_pick_log", "order_korea_stock", "cancel_korea_order", "modify_korea_order",
		"app.core.scheduler", "broker.task",
	}
	matches, err := filepath.Glob("../krmovers/*.go")
	if err != nil || len(matches) == 0 {
		t.Fatalf("glob=%v err=%v", matches, err)
	}
	for _, path := range matches {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, token := range forbidden {
			if strings.Contains(string(data), token) {
				t.Errorf("%s contains forbidden token %q", path, token)
			}
		}
	}
}
