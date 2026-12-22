// Package minutepg holds what the KR and US minute-bar writers share about
// PostgreSQL: which errors refuse one row, how a refused bar is reported, and
// the write-privilege check.
package minutepg

import (
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// MaxRefusals bounds the refused bars one report names (and the WARN lines of
// one poll). The refused count is not bounded.
const MaxRefusals = 20

// ClassGuard marks a bar the writer's own guard refused before any SQL.
const ClassGuard = "guard"

// Refusal is one bar that was dropped alone. It carries no price and no
// database message.
type Refusal struct {
	Symbol string    `json:"symbol"`
	Venue  string    `json:"venue"`
	Minute time.Time `json:"minute"`
	Class  string    `json:"class"`
}

// Append adds more to list, keeping at most MaxRefusals entries.
func Append(list []Refusal, more ...Refusal) []Refusal {
	room := max(MaxRefusals-len(list), 0)
	return append(list, more[:min(room, len(more))]...)
}

// RowRefusal reports whether err is PostgreSQL refusing the values of a row
// (SQLSTATE class 22, data exception, or 23, integrity constraint violation)
// and names the refusal by a closed word. Every other failure, a missing
// privilege and a timeout included, is not about one row.
func RowRefusal(err error) (string, bool) {
	var pgError *pgconn.PgError
	if !errors.As(err, &pgError) || !(strings.HasPrefix(pgError.Code, "22") || strings.HasPrefix(pgError.Code, "23")) {
		return "", false
	}
	switch pgError.Code {
	case "23514":
		return "check_violation", true
	case "23502":
		return "not_null_violation", true
	default:
		return "sqlstate_" + pgError.Code, true
	}
}
