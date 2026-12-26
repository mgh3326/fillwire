// Package dbconn holds the rules every Postgres connection starts from: how a
// DSN is parsed, whether it may reach a remote host without TLS, and how a
// session takes the writer role. Pool sizes, timeouts and privilege checks stay
// with each store. No error here contains the DSN.
package dbconn

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/mgh3326/fillwire/internal/netpolicy"
)

// Transport says what a DSN must guarantee for a remote host. Loopback hosts
// and unix sockets always pass.
type Transport int

const (
	// RequireTLS refuses a remote connection attempt without TLS (sslmode
	// require, verify-ca or verify-full). New code uses this.
	RequireTLS Transport = iota
	// RequireVerifiedTLS also refuses one that skips certificate verification.
	RequireVerifiedTLS
	// AllowPlaintext does not check. It marks the stores that predate the TLS
	// rule: their deployed DSNs must be confirmed before they switch to
	// RequireTLS.
	AllowPlaintext
)

// Reasons a DSN is refused.
var (
	ErrEmpty      = errors.New("empty")
	ErrInvalid    = errors.New("not a valid DSN")
	ErrPlaintext  = errors.New("a remote host needs sslmode=require, verify-ca or verify-full")
	ErrUnverified = errors.New("a remote host needs sslmode=verify-full")
)

// ParsePool parses a pool DSN and applies transport.
func ParsePool(dsn string, transport Transport) (*pgxpool.Config, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, ErrEmpty
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, ErrInvalid
	}
	if err := CheckTransport(config.ConnConfig, transport); err != nil {
		return nil, err
	}
	return config, nil
}

// ParseConn is ParsePool for a single connection.
func ParseConn(dsn string, transport Transport) (*pgx.ConnConfig, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, ErrEmpty
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, ErrInvalid
	}
	if err := CheckTransport(config, transport); err != nil {
		return nil, err
	}
	return config, nil
}

// CheckTransport applies transport to every attempt pgx would make. pgx
// expresses sslmode as the primary config plus fallbacks: disable has no TLS,
// and prefer (the default) and allow add a plaintext attempt.
func CheckTransport(conn *pgx.ConnConfig, transport Transport) error {
	if transport == AllowPlaintext {
		return nil
	}
	attempts := append([]*pgconn.FallbackConfig{{Host: conn.Host, TLSConfig: conn.TLSConfig}}, conn.Fallbacks...)
	for _, attempt := range attempts {
		if strings.HasPrefix(attempt.Host, "/") || netpolicy.IsLoopbackHost(attempt.Host) {
			continue
		}
		if transport == RequireVerifiedTLS && (attempt.TLSConfig == nil || attempt.TLSConfig.InsecureSkipVerify) {
			return ErrUnverified
		}
		if attempt.TLSConfig == nil {
			return ErrPlaintext
		}
	}
	return nil
}

// Session is the part of a pgx connection AssumeRole uses.
type Session interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// RoleStep is the part of AssumeRole that failed.
type RoleStep int

const (
	// SetRole: the server or the connection failed SET ROLE.
	SetRole RoleStep = iota
	// ReadRole: current_user could not be read back.
	ReadRole
	// OtherRole: the session still runs as Current.
	OtherRole
)

// RoleError reports why a session does not run as Role.
type RoleError struct {
	Step    RoleStep
	Role    string
	Current string // set for OtherRole
	Err     error  // the database error, nil for OtherRole
}

func (e *RoleError) Error() string {
	switch e.Step {
	case SetRole:
		return "SET ROLE refused"
	case ReadRole:
		return "role check failed"
	default:
		return "wrong role"
	}
}

func (e *RoleError) Unwrap() error { return e.Err }

// AssumeRole switches one physical connection to role and proves it. The
// writer login (hk 7488) is a member of a NOLOGIN group, so current_user is
// the login until SET ROLE; afterwards the session holds only the group's
// privileges. Every failure is a *RoleError.
func AssumeRole(ctx context.Context, session Session, role string) error {
	if _, err := session.Exec(ctx, "SET ROLE "+pgx.Identifier{role}.Sanitize()); err != nil {
		return &RoleError{Step: SetRole, Role: role, Err: err}
	}
	var current string
	if err := session.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil {
		return &RoleError{Step: ReadRole, Role: role, Err: err}
	}
	if current != role {
		return &RoleError{Step: OtherRole, Role: role, Current: current}
	}
	return nil
}

// OpenSQL opens a one-connection database/sql handle. It does not connect.
func OpenSQL(dsn string, transport Transport) (*sql.DB, error) {
	config, err := ParseConn(dsn, transport)
	if errors.Is(err, ErrEmpty) {
		return nil, errors.New("PostgreSQL DSN is required")
	}
	if err != nil {
		return nil, fmt.Errorf("invalid PostgreSQL DSN: %w", err)
	}
	config.ConnectTimeout = 5 * time.Second
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(1)
	return db, nil
}

// CheckInheritsRole refuses a login that does not inherit role, or that is a
// superuser and would pass any privilege check. It is for stores that write as
// the login itself instead of calling AssumeRole.
func CheckInheritsRole(ctx context.Context, db *sql.DB, role string) error {
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var inherits bool
	err := db.QueryRowContext(ctx,
		"SELECT pg_has_role(current_user, oid, 'USAGE') AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) FROM pg_roles WHERE rolname = $1",
		role).Scan(&inherits)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !inherits {
		return fmt.Errorf("PostgreSQL login must inherit %s", role)
	}
	if err != nil {
		return OpError("check market-data writer role", err)
	}
	return nil
}

// OpError names a failed operation and its SQLSTATE or context error. Other
// driver text is dropped because it can carry connection details.
func OpError(op string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s: SQLSTATE %s", op, pgErr.Code)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", op, err)
	}
	return errors.New(op + " failed")
}
