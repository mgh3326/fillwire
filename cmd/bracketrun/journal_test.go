package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mgh3326/fillwire/internal/bracketjournal"
	"github.com/mgh3326/fillwire/internal/bracketplan"
	"github.com/mgh3326/fillwire/internal/kisread"
)

// recordingTx is a journal whose only recorded version is absent from the list.
type recordingTx struct {
	steps     []string
	commitErr error
	committed bool
	// rollbackOK: the last rollback had a live context with a short deadline.
	rollbackOK bool
	rows       func(string) pgx.Rows
	onExec     func(string, []any)
}

func (tx *recordingTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.onExec != nil {
		tx.onExec(sql, args)
	}
	for _, part := range []string{"pg_advisory_xact_lock", "plans_seen", "plan_snapshots", "plan_events", "claims", "outcomes"} {
		if strings.Contains(sql, part) {
			tx.steps = append(tx.steps, part)
			break
		}
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}
func (tx *recordingTx) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	tx.steps = append(tx.steps, "read")
	if tx.rows != nil {
		return tx.rows(sql), nil
	}
	return &goneRows{}, nil
}
func (tx *recordingTx) Commit(context.Context) error {
	tx.committed = tx.commitErr == nil
	return tx.commitErr
}
func (tx *recordingTx) Rollback(ctx context.Context) error {
	deadline, bounded := ctx.Deadline()
	tx.rollbackOK = ctx.Err() == nil && bounded && time.Until(deadline) <= closeTimeout
	return nil
}

type goneRows struct {
	pgx.Rows
	read bool
}

func (r *goneRows) Next() bool                                   { first := !r.read; r.read = true; return first }
func (r *goneRows) Close()                                       {}
func (r *goneRows) Err() error                                   { return nil }
func (r *goneRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *goneRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *goneRows) Scan(dst ...any) error {
	*dst[0].(*string), *dst[1].(*int64), *dst[2].(*string) = "6f8656e0-9960-4541-a719-d3696f5994bf", 3, strings.Repeat("a", 64)
	until := fixtureTime().Add(time.Hour)
	*dst[3].(**time.Time) = &until
	return nil
}

func TestDryRunRecordsDecisionsButNoClaim(t *testing.T) {
	list, _, err := planSource("testdata/plans.json", "")
	if err != nil {
		t.Fatal(err)
	}
	tx := &recordingTx{}
	decisions, ends, err := evaluateRecorded(t.Context(), tx, func(ctx context.Context) (bracketplan.Response, error) {
		tx.steps = append(tx.steps, "list")
		response, err := list(ctx)
		response.PageReadAts = []string{response.ReadAt}
		return response, err
	}, fixtureTime)
	if err != nil || len(decisions) != 5 || len(ends) != 1 || !tx.committed {
		t.Fatalf("%d decisions, ends %+v, committed %v: %v", len(decisions), ends, tx.committed, err)
	}
	if want := []string{"pg_advisory_xact_lock", "list", "read", "plans_seen", "plan_snapshots", "plan_events"}; !slices.Equal(tx.steps, want) {
		t.Fatalf("journal steps %q, want %q", tx.steps, want)
	}
}

func TestDryRunJournalFailures(t *testing.T) {
	tx := &recordingTx{}
	failed := errors.New("incomplete list")
	if _, _, err := evaluateRecorded(t.Context(), tx, func(context.Context) (bracketplan.Response, error) { return bracketplan.Response{}, failed }, fixtureTime); !errors.Is(err, failed) || tx.committed || slices.Contains(tx.steps, "plan_events") {
		t.Fatalf("a failed list was recorded: %q, %v", tx.steps, err)
	}
	tx = &recordingTx{commitErr: errors.New("lost connection")}
	empty := func(context.Context) (bracketplan.Response, error) {
		return bracketplan.Response{PageReadAts: []string{"2026-12-21T01:00:00Z"}}, nil
	}
	if decisions, ends, err := evaluateRecorded(t.Context(), tx, empty, fixtureTime); err == nil || decisions != nil || ends != nil {
		t.Fatalf("an uncommitted result was returned: %v", err)
	}
}

func TestDryRunRollbackIsBoundedAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	tx := &recordingTx{}
	_, _, err := evaluateRecorded(ctx, tx, func(ctx context.Context) (bracketplan.Response, error) {
		cancel()
		return bracketplan.Response{}, ctx.Err()
	}, fixtureTime)
	if !errors.Is(err, context.Canceled) || !tx.rollbackOK {
		t.Fatalf("rollback had no live, bounded context: %v", err)
	}
}

func TestDryRunRecordsNothingWhenClocksDisagree(t *testing.T) {
	for skew, want := range map[time.Duration]bool{
		-time.Hour: false, -121 * time.Second: false, -2 * time.Minute: true, 0: true, 2 * time.Minute: true, 121 * time.Second: false,
	} {
		tx := &recordingTx{}
		_, ends, err := evaluateRecorded(t.Context(), tx, func(context.Context) (bracketplan.Response, error) {
			// The first page agrees; the second was served by another clock.
			return bracketplan.Response{PageReadAts: []string{fixtureTime().Format(time.RFC3339), fixtureTime().Add(skew).Format(time.RFC3339)}}, nil
		}, fixtureTime)
		if (err == nil) != want || tx.committed != want || (len(ends) == 1) != want || slices.Contains(tx.steps, "plan_events") != want {
			t.Errorf("skew %s: committed %v, steps %q, %v", skew, tx.committed, tx.steps, err)
		}
	}
}

type previewRows struct {
	goneRows
	decode func([]any)
}

func (r *previewRows) Scan(dst ...any) error {
	r.decode(dst)
	return nil
}

func TestRecordedPlanRemovedFromApprovedListStillPreviewsExit(t *testing.T) {
	p, calendar := previewFixture(t, `{}`)
	body, err := p.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	sha, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	snapshot := string(body)
	tx := claimedPreviewTx(p, sha, &snapshot)
	removed := func(context.Context) (bracketplan.Response, error) {
		return bracketplan.Response{PageReadAts: []string{fixtureTime().Format(time.RFC3339)}}, nil
	}
	decisions, ends, err := evaluateRecorded(t.Context(), tx, removed, fixtureTime)
	if err != nil || len(ends) != 0 || !tx.committed {
		t.Fatalf("removed plan evaluation: ends %+v, committed %v, %v", ends, tx.committed, err)
	}
	read := func(_ context.Context, symbol string, now func() time.Time) (kisread.Orderbook, error) {
		if symbol != p.Symbol {
			t.Fatalf("quote used altered symbol %s", symbol)
		}
		return kisread.Orderbook{Bid: 70900, Ask: 71000, At: now()}, nil
	}
	previews, err := previewPlans(t.Context(), decisions, read, calendar, fixtureTime)
	if err != nil || len(previews) != 1 || previews[0].Kind != "would_place_target" ||
		previews[0].Quantity != 1 || previews[0].Price != 75000 {
		t.Fatalf("removed plan lost its approved target: %+v, %v", previews, err)
	}
	if want := []string{"pg_advisory_xact_lock", "read", "read"}; !slices.Equal(tx.steps, want) {
		t.Fatalf("journal steps %q, want %q", tx.steps, want)
	}
}

func claimedPreviewTx(p bracketplan.Plan, sha string, snapshot *string) *recordingTx {
	id := uuid.MustParse(p.ID)
	return &recordingTx{rows: func(sql string) pgx.Rows {
		if strings.Contains(sql, "FROM fillwire_exec.plans_seen p") {
			return &previewRows{decode: func(dst []any) {
				*dst[0].(*string), *dst[1].(*int64), *dst[2].(*string) = p.ID, p.Version, sha
				*dst[4].(*bool), *dst[6].(*string) = true, *snapshot
			}}
		}
		return &previewRows{decode: func(dst []any) {
			*dst[0].(*uuid.UUID), *dst[1].(*bracketjournal.Leg) = id, bracketjournal.Entry
			*dst[5].(*bracketjournal.OutcomeKind), *dst[7].(*string) = bracketjournal.Filled, "1"
		}}
	}}
}

func TestClaimedListedPlanBackfillsSnapshotBeforeRemoval(t *testing.T) {
	p, _ := previewFixture(t, `{}`)
	sha, err := p.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	body, err := p.CanonicalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var snapshot string
	tx := claimedPreviewTx(p, sha, &snapshot)
	tx.onExec = func(sql string, args []any) {
		if strings.Contains(sql, "INSERT INTO fillwire_exec.plan_snapshots") {
			snapshot = string(args[2].([]byte))
		}
	}
	list := []bracketplan.Plan{p}
	read := func(context.Context) (bracketplan.Response, error) {
		return bracketplan.Response{Plans: list, PageReadAts: []string{fixtureTime().Format(time.RFC3339)}}, nil
	}

	if _, _, err := evaluateRecorded(t.Context(), tx, read, fixtureTime); err != nil {
		t.Fatal(err)
	}
	if snapshot != string(body) || slices.Contains(tx.steps, "plans_seen") {
		t.Fatalf("claimed plan did not archive only its verified body: snapshot %q, journal steps %v", snapshot, tx.steps)
	}
	list = nil
	decisions, _, err := evaluateRecorded(t.Context(), tx, read, fixtureTime)
	if err != nil || len(decisions) != 1 || !decisions[0].EntryBlock || decisions[0].Plan.Symbol != p.Symbol || len(decisions[0].Orders) != 1 {
		t.Fatalf("removed claimed plan lost its exit preview: %+v, %v", decisions, err)
	}
}
