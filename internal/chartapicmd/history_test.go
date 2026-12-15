package chartapicmd

import (
	"bytes"
	"strings"
	"testing"
)

func TestHistoryDSNEnvironmentRequiredWhenSelected(t *testing.T) {
	var out, stderr bytes.Buffer
	code := run([]string{"serve", "-enabled", "-no-db", "-history-dsn-env", "TEST_RESEARCH_DSN"},
		&out, &stderr, env(map[string]string{defaultTokenEnv: token}))
	if code != ExitConfiguration || !strings.Contains(stderr.String(), "TEST_RESEARCH_DSN is empty") {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}
