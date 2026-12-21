package bracketjournal

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type lockServer struct {
	backend           int64
	free              bool
	calls             int
	sessionConfigured bool
}

type lockRow func(...any) error

func (f lockRow) Scan(dst ...any) error { return f(dst...) }

func (s *lockServer) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	if s.calls != 1 {
		return pgconn.CommandTag{}, errors.New("session parameters outside PID check and lock acquisition")
	}
	s.sessionConfigured = strings.Contains(sql, "'tcp_keepalives_idle', '15', false") &&
		strings.Contains(sql, "'tcp_keepalives_interval', '5', false") &&
		strings.Contains(sql, "'tcp_keepalives_count', '3', false") &&
		strings.Contains(sql, "'tcp_user_timeout', '30s', false")
	return pgconn.CommandTag{}, nil
}

func (s *lockServer) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	s.calls++
	return lockRow(func(dst ...any) error {
		if len(args) == 0 {
			*dst[0].(*int64) = s.backend
		} else {
			*dst[0].(*bool) = s.free
		}
		return nil
	})
}

func TestLockRefusesAPoolerBeforeLocking(t *testing.T) {
	pooled := &lockServer{backend: 41, free: true}
	if err := lock(t.Context(), pooled, 7); !errors.Is(err, ErrPooled) || pooled.calls != 1 {
		t.Fatalf("pooled session: %v after %d statements", err, pooled.calls)
	}
	if err := lock(t.Context(), &lockServer{backend: 7, free: true}, 7); err != nil {
		t.Fatal(err)
	}
	if err := lock(t.Context(), &lockServer{backend: 7}, 7); !errors.Is(err, ErrLocked) {
		t.Fatalf("held lock: %v", err)
	}
}

func TestSenderLockConfiguresSessionKeepalivesBeforeLocking(t *testing.T) {
	server := &lockServer{backend: 7, free: true}
	if err := lock(t.Context(), server, 7); err != nil {
		t.Fatal(err)
	}
	if !server.sessionConfigured {
		t.Fatal("sender lock acquired without session-level TCP limits")
	}
}
