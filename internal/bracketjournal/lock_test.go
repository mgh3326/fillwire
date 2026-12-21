package bracketjournal

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

type lockServer struct {
	backend int64
	free    bool
	calls   int
}

type lockRow func(...any) error

func (f lockRow) Scan(dst ...any) error { return f(dst...) }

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
