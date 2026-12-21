package bracketjournal

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

var (
	ErrLocked = errors.New("다른 bracketrun이 이 실행 저널을 사용 중입니다")
	ErrPooled = errors.New("실행 저널 DSN은 연결 풀러가 아닌 Postgres에 직접 연결해야 합니다")
)

// journalLock is the advisory lock that keeps one sender per journal.
const journalLock int32 = 9561

type senderSession interface {
	Execer
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Lock makes conn the only sender of its journal for as long as it lives. The
// lock belongs to a server session, so a pooler, which may give every
// statement another session, is refused.
func Lock(ctx context.Context, conn *pgx.Conn) error {
	return lock(ctx, conn, conn.PgConn().PID())
}

// lock compares the process id the endpoint announced at login with the
// server process that runs the statement. They differ behind a pooler.
func lock(ctx context.Context, conn senderSession, announced uint32) error {
	var backend int64
	if err := conn.QueryRow(ctx, "SELECT pg_backend_pid()::bigint").Scan(&backend); err != nil {
		return fmt.Errorf("실행 저널 세션 확인 실패: %w", err)
	}
	if backend != int64(announced) {
		return ErrPooled
	}
	// These settings belong to the session that owns the lock, including
	// periods outside transactions while it is waiting for broker I/O.
	if _, err := conn.Exec(ctx, `
SELECT set_config('application_name', 'fillwire-bracketrun-sender', false),
       set_config('tcp_keepalives_idle', '15', false),
       set_config('tcp_keepalives_interval', '5', false),
       set_config('tcp_keepalives_count', '3', false),
       set_config('tcp_user_timeout', '30s', false)`); err != nil {
		return fmt.Errorf("실행 저널 세션 연결 제한 설정 실패: %w", err)
	}
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1::int, 1)", journalLock).Scan(&locked); err != nil {
		return fmt.Errorf("실행 저널 잠금 실패: %w", err)
	}
	if !locked {
		return ErrLocked
	}
	return nil
}
