package dbconn

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestTransport(t *testing.T) {
	const remote = "postgres://writer:fixture-secret@db.example.com/at"
	for _, tc := range []struct {
		dsn                      string
		tls, verified, plaintext error
	}{
		{"", ErrEmpty, ErrEmpty, ErrEmpty},
		{"  ", ErrEmpty, ErrEmpty, ErrEmpty},
		{"postgres://%zz:fixture-secret@", ErrInvalid, ErrInvalid, ErrInvalid},
		{remote, ErrPlaintext, ErrUnverified, nil}, // prefer, the default
		{remote + "?sslmode=disable", ErrPlaintext, ErrUnverified, nil},
		{remote + "?sslmode=allow", ErrPlaintext, ErrUnverified, nil},
		{remote + "?sslmode=require", nil, ErrUnverified, nil},
		{remote + "?sslmode=verify-full", nil, nil, nil},
		{"postgres://writer:fixture-secret@127.0.0.1/at?sslmode=disable", nil, nil, nil},
		{"postgres://writer:fixture-secret@localhost/at", nil, nil, nil},
		{"host=/var/run/postgresql dbname=at", nil, nil, nil},
		{"host=localhost,db.example.com sslmode=disable", ErrPlaintext, ErrUnverified, nil},
	} {
		for transport, want := range map[Transport]error{RequireTLS: tc.tls, RequireVerifiedTLS: tc.verified, AllowPlaintext: tc.plaintext} {
			_, poolErr := ParsePool(tc.dsn, transport)
			_, connErr := ParseConn(tc.dsn, transport)
			for _, err := range []error{poolErr, connErr} {
				if !errors.Is(err, want) {
					t.Errorf("%q transport %d: got %v, want %v", tc.dsn, transport, err, want)
				}
				if err != nil && strings.Contains(err.Error(), "fixture-secret") {
					t.Errorf("error leaks the DSN: %v", err)
				}
			}
		}
	}
}

type session struct {
	setErr, readErr error
	current         string
	sql             string
}

func (s *session) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	s.sql = sql
	return pgconn.CommandTag{}, s.setErr
}
func (s *session) QueryRow(context.Context, string, ...any) pgx.Row { return s }
func (s *session) Scan(dest ...any) error {
	*dest[0].(*string) = s.current
	return s.readErr
}

func TestAssumeRole(t *testing.T) {
	refused := &pgconn.PgError{Code: "42501"}
	lost := errors.New("connection reset")
	for name, tc := range map[string]struct {
		session session
		step    RoleStep
		cause   error
	}{
		"set refused": {session{setErr: refused}, SetRole, refused},
		"read failed": {session{readErr: lost}, ReadRole, lost},
		"other role":  {session{current: "login"}, OtherRole, nil},
	} {
		var role *RoleError
		err := AssumeRole(t.Context(), &tc.session, "writer")
		if !errors.As(err, &role) || role.Step != tc.step || role.Role != "writer" || role.Err != tc.cause || role.Current != tc.session.current {
			t.Errorf("%s: %#v", name, err)
		}
	}
	ok := session{current: `we"ird`}
	if err := AssumeRole(t.Context(), &ok, `we"ird`); err != nil || ok.sql != `SET ROLE "we""ird"` {
		t.Errorf("quoted role: %q %v", ok.sql, err)
	}
}

func TestOpErrorKeepsOnlyTheSQLState(t *testing.T) {
	if got := OpError("insert", &pgconn.PgError{Code: "23514", Message: "secret"}).Error(); got != "insert: SQLSTATE 23514" {
		t.Error(got)
	}
	if err := OpError("insert", context.Canceled); !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	if got := OpError("insert", errors.New("dial db.example.com")).Error(); got != "insert failed" {
		t.Error(got)
	}
}
