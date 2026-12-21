package marketevents

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

var errWriterNotReady = errors.New("market events writer requires AT hk 9645 grants and hk 9648 update grants and guard")

type tableGrant struct {
	table                      string
	insert, update, selectCols string
}

var writerGrants = []tableGrant{
	{"market_events", "source category market country symbol company_name title event_date published_date published_precision group_key source_timezone time_hint status source_event_id source_url raw_payload_json first_received_at fiscal_year fiscal_quarter",
		"category market country symbol company_name title event_date published_date published_precision published_at published_offset group_key release_time_utc release_time_local source_timezone time_hint importance status source_url raw_payload_json updated_at", ""},
	{"market_event_values", "event_id metric_name period actual forecast unit value_details", "actual forecast unit value_details updated_at", "event_id metric_name period actual forecast unit value_details"},
	{"market_event_ingestion_partitions", "source category market partition_date", "status started_at finished_at event_count last_error retry_count updated_at", "id source category market partition_date status started_at finished_at event_count retry_count"},
}

var errKSDWriterNotReady = errors.New("KSD writer requires AT column grants, value DELETE and active kis_ksd update and value-delete guards")

var ksdWriterGrants = []tableGrant{
	{"market_events", "source category market country currency symbol company_name title event_date source_timezone time_hint status source_event_id raw_payload_json first_received_at fetched_at",
		"country currency symbol company_name title event_date source_timezone time_hint status raw_payload_json fetched_at updated_at", ""},
	writerGrants[1],
}

// CheckWriter verifies the grants and known AT trigger before operator-enabled
// polling can spend provider quota. It requires no database mutations.
func (s PGStore) CheckWriter(ctx context.Context) error {
	return checkWriter(ctx, s.Pool.QueryRow, false)
}

func (s PGStore) CheckKSDWriter(ctx context.Context) error {
	return checkWriter(ctx, s.Pool.QueryRow, true)
}

func checkWriter(ctx context.Context, query func(context.Context, string, ...any) pgx.Row, ksd bool) error {
	if ksd {
		if err := checkEventWriter(ctx, query, ksdWriterGrants, errKSDWriterNotReady, true, KISKSD); err != nil {
			return err
		}
		return checkKSDValueDeleteGuard(ctx, query)
	}
	return checkEventWriter(ctx, query, writerGrants, errWriterNotReady, false, "")
}

func checkEventWriter(ctx context.Context, query func(context.Context, string, ...any) pgx.Row, grants []tableGrant, refusal error, deleteValues bool, additionalSource string) error {
	for _, grant := range grants {
		var permitted bool
		err := query(ctx, `SELECT current_user='at_marketdata_writer'
AND coalesce(pg_catalog.has_sequence_privilege(pg_catalog.to_regclass($1 || '_id_seq'),'USAGE'),false)
AND (cardinality($4::text[])<>0 OR coalesce(pg_catalog.has_table_privilege(pg_catalog.to_regclass($1),'SELECT'),false))
AND NOT EXISTS (
 SELECT 1 FROM (SELECT unnest($2::text[]) AS column_name, 'INSERT' AS privilege
 UNION ALL SELECT unnest($3::text[]), 'UPDATE'
 UNION ALL SELECT unnest($4::text[]), 'SELECT') AS required
 WHERE NOT coalesce(pg_catalog.has_column_privilege(pg_catalog.to_regclass($1),column_name,privilege),false)
)`, "public."+grant.table, grantColumns(grant.insert), grantColumns(grant.update), grantColumns(grant.selectCols)).Scan(&permitted)
		if err != nil || !permitted {
			return refusal
		}
	}
	if deleteValues {
		var permitted bool
		err := query(ctx, `SELECT pg_catalog.has_table_privilege(
pg_catalog.to_regclass('public.market_event_values'),'DELETE')`).Scan(&permitted)
		if err != nil || !permitted {
			return refusal
		}
	}
	var guard string
	err := query(ctx, `SELECT p.prosrc FROM pg_catalog.pg_trigger t
JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid
WHERE t.tgrelid=pg_catalog.to_regclass('public.market_events')
AND t.tgname='trg_market_events_writer_notice_source_guard' AND t.tgenabled IN ('O','A')
AND (t.tgtype & 19)=19`).Scan(&guard)
	if err != nil || !guardSupportsAdditionalSource(guard, additionalSource) {
		return refusal
	}
	return nil
}

// checkKSDValueDeleteGuard verifies the BEFORE DELETE row trigger AT hk 9663
// installed on market_event_values: present and enabled, and its function
// names kis_ksd in code so writer deletes stay limited to KSD event values.
func checkKSDValueDeleteGuard(ctx context.Context, query func(context.Context, string, ...any) pgx.Row) error {
	var body string
	err := query(ctx, `SELECT p.prosrc FROM pg_catalog.pg_trigger t
JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid
WHERE t.tgrelid=pg_catalog.to_regclass('public.market_event_values')
AND t.tgname='trg_market_event_values_writer_ksd_delete_guard' AND t.tgenabled IN ('O','A')
AND (t.tgtype & 11)=11`).Scan(&body)
	if err != nil || !ksdDeleteGuard(body) {
		return errKSDWriterNotReady
	}
	return nil
}

// ksdDeleteGuard reports whether the guard function names kis_ksd in code.
// sqlTokens drops comments and keeps each literal whole, so only a real
// 'kis_ksd' literal outside comments and other literals qualifies.
func ksdDeleteGuard(body string) bool {
	tokens, ok := sqlTokens(body)
	return ok && slices.Contains(tokens, "'"+KISKSD+"'")
}

func grantColumns(raw string) []string {
	return append([]string{}, strings.Fields(raw)...)
}

// The guard contract shared with the AT migration (hk 9607, widened by hk
// 9648). The active function body, read as SQL tokens so that comments and
// other string literals cannot name a source, must hold exactly one
// "OLD.source NOT IN" and it must be in this form, with plain literals only:
//
//	AND (OLD.source NOT IN ('upbit_notice', 'bithumb_notice', 'dart', 'finnhub')
//	     OR NEW.source IS DISTINCT FROM OLD.source) THEN RAISE EXCEPTION
//
// Anything else is refused. The check proves the source list, not that no other
// statement in the function rejects a row.
func guardSupportsDailyEvents(body string) bool {
	return guardSupportsSources(body, false)
}

func guardSupportsSources(body string, ksd bool) bool {
	if ksd {
		return guardSupportsAdditionalSource(body, KISKSD)
	}
	return guardSupportsAdditionalSource(body, "")
}

func guardSupportsAdditionalSource(body, additionalSource string) bool {
	tokens, ok := sqlTokens(body)
	if !ok {
		return false
	}
	head := []string{"old", ".", "source", "not", "in", "("}
	at := -1
	for i := range tokens {
		if startsWith(tokens[i:], head) {
			if at >= 0 {
				return false
			}
			at = i
		}
	}
	if at < 2 || tokens[at-2] != "and" || tokens[at-1] != "(" {
		return false
	}
	allowed := map[string]bool{}
	rest := tokens[at+len(head):]
	for len(rest) >= 2 && strings.HasPrefix(rest[0], "'") {
		allowed[rest[0]] = true
		separator := rest[1]
		rest = rest[2:]
		if separator == "," {
			continue
		}
		if separator != ")" || !startsWith(rest, []string{"or", "new", ".", "source", "is", "distinct", "from",
			"old", ".", "source", ")", "then", "raise", "exception"}) {
			return false
		}
		return allowed["'upbit_notice'"] && allowed["'bithumb_notice'"] && allowed["'dart'"] && allowed["'finnhub'"] && (additionalSource == "" || allowed["'"+additionalSource+"'"])
	}
	return false
}

func startsWith(tokens, prefix []string) bool {
	return len(tokens) >= len(prefix) && slices.Equal(tokens[:len(prefix)], prefix)
}

// One token per match: comment openers, quoted text, words, then any other rune.
var sqlToken = regexp.MustCompile(`^(?:\s+|--[^\r\n]*|/\*|[eE]'(?:[^'\\]|\\.|'')*'|'(?:[^']|'')*'|"(?:[^"]|"")*"|\$(?:[A-Za-z_]\w*)?\$|[A-Za-z_][\w$]*|.)`)

// sqlTokens drops whitespace and comments and lowercases words; string
// literals keep their quotes. An unterminated comment or string is not ok.
func sqlTokens(body string) (tokens []string, ok bool) {
	for body != "" {
		token := sqlToken.FindString(body)
		if token == "" {
			return nil, false
		}
		body = body[len(token):]
		switch {
		case token == "/*": // PostgreSQL block comments nest.
			for depth := 1; depth > 0; {
				opened, closed := strings.Index(body, "/*"), strings.Index(body, "*/")
				if closed < 0 {
					return nil, false
				}
				if opened >= 0 && opened < closed {
					depth, body = depth+1, body[opened+2:]
				} else {
					depth, body = depth-1, body[closed+2:]
				}
			}
		case token == "'" || token == `"`:
			return nil, false
		case strings.HasPrefix(token, "--") || strings.TrimSpace(token) == "":
		case token[0] == '$' && len(token) > 1: // Dollar-quoted text is one literal.
			end := strings.Index(body, token)
			if end < 0 {
				return nil, false
			}
			tokens = append(tokens, token+body[:end]+token)
			body = body[end+len(token):]
		case token[0] == '\'' || token[0] == '"':
			tokens = append(tokens, token)
		default:
			tokens = append(tokens, strings.ToLower(token))
		}
	}
	return tokens, true
}
