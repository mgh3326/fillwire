package naverresearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// rejectingStore fails every Ingest with the error it was built with.
type rejectingStore struct{ err error }

func (rejectingStore) KnownIDs(context.Context, string) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}

func (s rejectingStore) Ingest(context.Context, IngestionRun, []Report) (int, error) {
	return 0, s.err
}

func TestStoreFailureLogsSQLSTATEWithoutServerMessage(t *testing.T) {
	client := &fakeClient{
		pages:   map[string]map[int]Page{"market": {0: {Index: 0, Items: []Item{{NID: "3", Title: "new"}}}}},
		details: map[string]Detail{"3": {NID: "3"}},
	}
	serverErr := &pgconn.PgError{Code: "42725", Message: "operator is not unique: unknown - unknown"}
	var logs bytes.Buffer
	src := SourceCollector{
		Client: client,
		Store:  rejectingStore{err: fmt.Errorf("ingest: %w", serverErr)},
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	if _, _, err := src.Poll(context.Background(), json.RawMessage(`{}`)); err == nil {
		t.Fatal("store failure was not returned")
	}
	out := logs.String()
	if !strings.Contains(out, `"sqlstate":"42725"`) || !strings.Contains(out, `"code":"error"`) {
		t.Fatalf("log lacks the SQLSTATE next to the code text: %s", out)
	}
	if strings.Contains(out, "operator is not unique") {
		t.Fatalf("log carries the server message: %s", out)
	}
}

func TestSQLStateIsEmptyForNonServerFailures(t *testing.T) {
	if got := sqlState(fmt.Errorf("dial tcp: refused")); got != "" {
		t.Fatalf("sqlState=%q for a transport failure", got)
	}
}
