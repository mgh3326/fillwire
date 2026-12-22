package minutepg

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// CheckTimeout bounds one privilege check.
const CheckTimeout = 10 * time.Second

// Need is one privilege a writer's statements require. No columns means the
// whole table.
type Need struct {
	Table     string
	Privilege string // INSERT, UPDATE or SELECT; Missing adds schema USAGE
	Columns   []string
}

// Querier is the one call the check makes; a pgx pool is one.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// missingSQL returns the 1-based positions of the (table, column, privilege)
// triples the session's current role lacks. An empty column asks about the
// table, and a USAGE triple names a schema. A table is looked up by name only
// in a schema the role may use: without USAGE the lookup itself fails, and the
// schema's own triple already says what to grant.
const missingSQL = `SELECT coalesce(array_agg(n.ord::int ORDER BY n.ord), '{}')
FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY
     AS n(table_name, column_name, privilege, ord)
WHERE NOT CASE WHEN n.privilege = 'USAGE'
               THEN has_schema_privilege(n.table_name, n.privilege)
               WHEN NOT has_schema_privilege(split_part(n.table_name, '.', 1), 'USAGE')
               THEN true
               WHEN n.column_name = ''
               THEN has_table_privilege(n.table_name, n.privilege)
               ELSE has_column_privilege(n.table_name, n.column_name, n.privilege) END`

// Missing returns what the connection's role (already assumed) lacks of
// needs and of USAGE on their schemas, one entry per table and privilege, such
// as "public.t UPDATE(a, b)", "public.t INSERT" or "schema public USAGE".
// Empty means nothing is missing.
func Missing(ctx context.Context, db Querier, needs []Need) ([]string, error) {
	needs = withSchemas(needs)
	var tables, columns, privileges []string
	var owner []int // the need each triple came from
	for index, need := range needs {
		asked := need.Columns
		if len(asked) == 0 {
			asked = []string{""}
		}
		for _, column := range asked {
			tables, columns, privileges = append(tables, need.Table), append(columns, column), append(privileges, need.Privilege)
			owner = append(owner, index)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, CheckTimeout)
	defer cancel()
	var positions []int32
	if err := db.QueryRow(ctx, missingSQL, tables, columns, privileges).Scan(&positions); err != nil {
		return nil, err
	}
	lacked := make([][]string, len(needs))
	hit := make([]bool, len(needs))
	for _, position := range positions {
		triple := int(position) - 1
		hit[owner[triple]] = true
		if columns[triple] != "" {
			lacked[owner[triple]] = append(lacked[owner[triple]], columns[triple])
		}
	}
	var out []string
	for index, need := range needs {
		if !hit[index] {
			continue
		}
		entry := need.Table + " " + need.Privilege
		if need.Privilege == usage {
			entry = "schema " + entry
		}
		if len(lacked[index]) != 0 {
			entry += "(" + strings.Join(lacked[index], ", ") + ")"
		}
		out = append(out, entry)
	}
	return out, nil
}

const usage = "USAGE"

// withSchemas puts USAGE on each schema-qualified table's schema before needs.
func withSchemas(needs []Need) []Need {
	var out []Need
	seen := map[string]bool{}
	for _, need := range needs {
		if schema, _, qualified := strings.Cut(need.Table, "."); qualified && !seen[schema] {
			seen[schema] = true
			out = append(out, Need{Table: schema, Privilege: usage})
		}
	}
	return append(out, needs...)
}

// Monitor reports a writer's missing privileges without stopping it: it runs
// Check at start and again at the start of each poll until a check finds
// nothing missing. A nil Monitor (a mode that writes no table) does nothing.
type Monitor struct {
	// Check is the writer's privilege check.
	Check  func(context.Context) ([]string, error)
	Logger *slog.Logger

	mu       sync.Mutex
	missing  []string
	complete bool
}

// Poll checks when there is still something to learn and returns what is
// missing. A failed check is warned about and tried again next time; it is
// not a missing privilege, and what an earlier check found stands.
func (m *Monitor) Poll(ctx context.Context) []string {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.complete {
		return nil
	}
	missing, err := m.Check(ctx)
	switch {
	case err != nil:
		if m.Logger != nil {
			// The class only: a driver message can carry a DSN fragment.
			m.Logger.Warn("privilege_check_failed: 분봉 writer DB 권한을 확인하지 못했습니다. 다음 폴에서 다시 확인합니다")
		}
	case len(missing) == 0:
		m.missing, m.complete = nil, true
	default:
		if !slices.Equal(missing, m.missing) && m.Logger != nil {
			m.Logger.Error("분봉 writer DB 권한이 없습니다. 쓰기는 계속 시도합니다", "missing_privileges", strings.Join(missing, "; "))
		}
		m.missing = missing
	}
	return slices.Clone(m.missing)
}
