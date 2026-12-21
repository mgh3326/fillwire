package symboluniverse

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/encoding/korean"
)

type Market string

const (
	KR    Market = "kr"
	US    Market = "us"
	Upbit Market = "upbit"

	masterURL  = "https://new.real.download.dws.co.kr/common/master/"
	upbitURL   = "https://api.upbit.com/v1/market/all?isDetails=true"
	upbitFile  = "upbit-market-all.json"
	maxPayload = 32 << 20
)

// Fetch takes a capture filename and its corresponding public URL.
type Fetch func(ctx context.Context, filename, url string) ([]byte, error)

func HTTPFetcher() Fetch {
	client := &http.Client{
		Timeout:       30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, _ string, url string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		return readPayload(resp.Body)
	}
}

func readPayload(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxPayload+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxPayload {
		return nil, errors.New("payload exceeds size limit")
	}
	return data, nil
}

func masterPayload(ctx context.Context, fetch Fetch, file string) ([]byte, error) {
	data, err := fetch(ctx, file, masterURL+file)
	if err != nil {
		return nil, err
	}
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	memberName := strings.TrimSuffix(file, ".zip")
	extension := memberName[strings.LastIndexByte(memberName, '.'):]
	var exact, fallback []*zip.File
	for _, member := range archive.File {
		if member.Name == memberName {
			exact = append(exact, member)
		}
		if strings.HasSuffix(strings.ToLower(member.Name), extension) {
			fallback = append(fallback, member)
		}
	}
	if len(exact) == 0 {
		exact = fallback
	}
	if len(exact) != 1 {
		return nil, errors.New("missing or ambiguous master archive member")
	}
	reader, err := exact[0].Open()
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return readPayload(reader)
}

func decodeMaster(raw []byte) (string, error) {
	decoded, err := korean.EUCKR.NewDecoder().Bytes(raw)
	if err != nil || strings.ContainsRune(string(decoded), unicode.ReplacementChar) {
		return "", errors.New("invalid CP949 master")
	}
	return string(decoded), nil
}

// Snapshot returns rows only after every required response has been fetched and parsed.
func Snapshot(ctx context.Context, market Market, fetch Fetch, clock func() time.Time) (map[string]Row, error) {
	switch market {
	case KR:
		return krSnapshot(ctx, fetch)
	case US:
		return usSnapshot(ctx, fetch)
	case Upbit:
		data, err := fetch(ctx, upbitFile, upbitURL)
		if err != nil {
			return nil, err
		}
		return upbitSnapshot(data, clock().UTC().Truncate(time.Microsecond))
	default:
		return nil, errors.New("unknown symbol universe")
	}
}

func krSnapshot(ctx context.Context, fetch Fetch) (map[string]Row, error) {
	rows := make(map[string]Row)
	nxt := make(map[string]bool)
	for _, feed := range []struct {
		file, exchange string
		suffix         int
		nxt            bool
	}{
		{"kospi_code.mst.zip", "KOSPI", 228, false},
		{"kosdaq_code.mst.zip", "KOSDAQ", 222, false},
		{"nxt_kospi_code.mst.zip", "KOSPI", 228, true},
		{"nxt_kosdaq_code.mst.zip", "KOSDAQ", 222, true},
	} {
		content, err := masterPayload(ctx, fetch, feed.file)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", feed.file, err)
		}
		valid := 0
		for line := range bytes.SplitSeq(content, []byte("\n")) {
			line = bytes.TrimSuffix(line, []byte("\r"))
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			// KIS uses a 60-byte CP949 header followed by the exchange-specific suffix.
			const headerWidth = 60
			if len(line) != headerWidth+feed.suffix {
				return nil, fmt.Errorf("%s: invalid master record width %d", feed.file, len(line))
			}
			head, err := decodeMaster(line[:headerWidth])
			if err != nil {
				return nil, fmt.Errorf("%s: %w", feed.file, err)
			}
			// The symbol and standard-code fields are ASCII.
			chars := []rune(head)
			symbol := strings.ToUpper(strings.TrimRightFunc(string(chars[:9]), unicode.IsSpace))
			length := len([]rune(symbol))
			if length == 0 || length > 6 || strings.IndexFunc(symbol, func(r rune) bool {
				return !unicode.IsLetter(r) && !unicode.IsNumber(r)
			}) >= 0 {
				// The provider includes non-symbol codes longer than six characters.
				continue
			}
			symbol = strings.Repeat("0", 6-length) + symbol
			if feed.nxt {
				nxt[symbol] = true
				valid++
				continue
			}
			name := strings.TrimSpace(string(chars[21:]))
			if name == "" || len([]rune(name)) > 100 {
				return nil, fmt.Errorf("%s: invalid symbol name", feed.file)
			}
			if prior, ok := rows[symbol]; ok && (prior.Name != name || prior.Exchange != feed.exchange) {
				return nil, fmt.Errorf("%s: conflicting symbol %s", feed.file, symbol)
			}
			rows[symbol] = Row{Symbol: symbol, Name: name, Exchange: feed.exchange, Active: true}
			valid++
		}
		if valid == 0 {
			return nil, fmt.Errorf("%s: no valid symbols", feed.file)
		}
	}
	for symbol := range nxt {
		row, ok := rows[symbol]
		if !ok {
			return nil, fmt.Errorf("NXT symbol missing from KR master: %s", symbol)
		}
		row.NXTEligible = true
		rows[symbol] = row
	}
	return rows, nil
}

func usSnapshot(ctx context.Context, fetch Fetch) (map[string]Row, error) {
	rows := make(map[string]Row)
	for _, feed := range []struct{ file, exchange string }{
		{"nasmst.cod.zip", "NASD"},
		{"nysmst.cod.zip", "NYSE"},
		{"amsmst.cod.zip", "AMEX"},
	} {
		raw, err := masterPayload(ctx, fetch, feed.file)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", feed.file, err)
		}
		content, err := decodeMaster(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", feed.file, err)
		}
		reader := csv.NewReader(strings.NewReader(content))
		reader.Comma = '\t'
		reader.FieldsPerRecord = 24
		valid := 0
		for {
			fields, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("%s: malformed master row", feed.file)
			}
			symbol := strings.NewReplacer("-", ".", "/", ".").Replace(strings.ToUpper(strings.TrimSpace(fields[4])))
			kr, en := strings.TrimSpace(fields[6]), strings.TrimSpace(fields[7])
			if symbol == "" || len([]rune(symbol)) > 20 || len([]rune(kr)) > 200 || len([]rune(en)) > 200 {
				return nil, fmt.Errorf("%s: invalid master row", feed.file)
			}
			// Auto Trader processes NASD, NYSE then AMEX. Later listings win.
			rows[symbol] = Row{Symbol: symbol, Exchange: feed.exchange, NameKR: kr, NameEN: en, Active: true}
			valid++
		}
		if valid == 0 {
			return nil, fmt.Errorf("%s: no valid symbols", feed.file)
		}
	}
	return rows, nil
}

func upbitSnapshot(data []byte, observedAt time.Time) (map[string]Row, error) {
	var items []struct {
		Market      string          `json:"market"`
		KoreanName  string          `json:"korean_name"`
		EnglishName string          `json:"english_name"`
		Event       json.RawMessage `json:"market_event"`
	}
	if err := json.Unmarshal(data, &items); err != nil || len(items) == 0 {
		return nil, errors.New("invalid or empty Upbit market list")
	}
	rows := make(map[string]Row, len(items))
	for _, item := range items {
		market := strings.ToUpper(strings.TrimSpace(item.Market))
		quote, base, _ := strings.Cut(market, "-")
		quote, base = strings.TrimSpace(quote), strings.TrimSpace(base)
		kr, en := strings.TrimSpace(item.KoreanName), strings.TrimSpace(item.EnglishName)
		if quote == "" || base == "" || kr == "" || en == "" || len([]rune(market)) > 20 ||
			len([]rune(quote)) > 10 || len([]rune(kr)) > 100 || len([]rune(en)) > 100 {
			return nil, errors.New("malformed Upbit market row")
		}
		if _, exists := rows[market]; exists {
			return nil, fmt.Errorf("duplicate Upbit market: %s", market)
		}
		event := parseEvent(item.Event)
		warning := "UNKNOWN"
		if event != nil {
			warning = "NONE"
			if event.Warning {
				warning = "CAUTION"
			}
		}
		rows[market] = Row{
			Market: market, QuoteCurrency: quote, BaseCurrency: base, KoreanName: kr, EnglishName: en,
			MarketWarning: warning, Event: event, ObservedAt: &observedAt, Active: true,
		}
	}
	return rows, nil
}

func parseEvent(raw json.RawMessage) *MarketEvent {
	var event struct {
		Warning *bool            `json:"warning"`
		Caution map[string]*bool `json:"caution"`
	}
	// Decode the top-level object separately because JSON struct matching
	// otherwise accepts case-insensitive field names, unlike the AT parser.
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil ||
		json.Unmarshal(fields["warning"], &event.Warning) != nil ||
		json.Unmarshal(fields["caution"], &event.Caution) != nil ||
		event.Warning == nil || event.Caution == nil {
		return nil
	}
	result := &MarketEvent{Warning: *event.Warning, Caution: make(map[string]bool, len(event.Caution))}
	for key, value := range event.Caution {
		if value == nil {
			return nil
		}
		result.Caution[key] = *value
	}
	return result
}
