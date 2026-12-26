package chartstore

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mgh3326/fillwire/internal/chartapi"
	"github.com/mgh3326/fillwire/internal/dbconn"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

// History reads the research minute tables. It has no writer.
type History struct{ db queryer }

// OpenHistory uses a separate read-only pool, even when the supplied role has
// write grants.
func OpenHistory(ctx context.Context, dsn string) (*History, *pgxpool.Pool, error) {
	cfg, err := dbconn.ParsePool(dsn, dbconn.AllowPlaintext)
	if err != nil {
		return nil, nil, errors.New("chartstore: the history DSN does not parse")
	}
	cfg.MaxConns = 4
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, nil, errors.New("chartstore: cannot configure the history pool")
	}
	return &History{db: pool}, pool, nil
}

func (h *History) Read(ctx context.Context, s chartapi.Series, r chartapi.Range) (chartapi.StoredRead, error) {
	if s.Interval != chartapi.Interval1m {
		return chartapi.StoredRead{}, nil
	}
	// Match the unqualified writer tables on the research DSN search path.
	table, value, receipt := "", "NULL::text", "NULL::timestamptz"
	args := []any{s.Symbol, r.From, r.Until}
	filter, order := "", "time_utc"
	switch s.Market {
	case "crypto":
		table, value, receipt = "crypto_minute_bars", "quote_volume::text", "first_received_at"
		switch s.Venue {
		case "upbit":
			market, _, _ := strings.Cut(s.Symbol, "-")
			filter = "venue = $4 AND market = $5"
			args = append(args, "UPBIT", market)
		case "binance":
			filter = "venue = $4"
			order += ", market"
			args = append(args, "BINANCE_SPOT")
		default:
			return chartapi.StoredRead{}, nil
		}
	case "kr":
		table, value = "kr_minute_bars", "value::text"
		venue := s.Venue
		switch venue {
		case "NTX":
			venue = "NXT"
		case "KRX":
		default:
			return chartapi.StoredRead{}, nil
		}
		// The same minute may have multiple sources. Prefer the backfill
		// reference, then choose a source deterministically.
		filter = "venue = $4 AND venue_pure AND is_padding IS NOT TRUE"
		order += ", (source = 'KIS') DESC, source"
		args = append(args, venue)
	case "us":
		table = "us_minute_bars"
		switch s.Venue {
		case "NASD", "NYSE", "AMEX":
			segment := marketminute.SegmentUSRegular
			switch s.Session {
			case chartapi.SessionPre:
				segment = marketminute.SegmentUSPre
			case chartapi.SessionPost:
				segment = marketminute.SegmentUSPost
			}
			filter = "venue IN ($4, 'COMBINED', 'SIP') AND session_segment = $5"
			order += ", (venue = $4) DESC, (venue = 'SIP') DESC, source"
			args = append(args, s.Venue, segment)
		default:
			// Consolidated sessions are not the KIS day-market feed.
			return chartapi.StoredRead{}, nil
		}
	default:
		return chartapi.StoredRead{}, nil
	}
	sql := `SELECT DISTINCT ON (time_utc) time_utc, open::text, high::text, low::text, close::text,
       volume::text, ` + value + `, source, ` + receipt + `, true
FROM ` + table + `
WHERE symbol = $1 AND time_utc >= $2 AND time_utc < $3 AND ` + filter + `
ORDER BY ` + order
	bars, err := readBarRows(ctx, h.db, table, sql, args...)
	return chartapi.StoredRead{Bars: bars}, err
}
