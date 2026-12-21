package krdisclosure

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// The public 기간별 공시 list (dsac001/search.ax) is the only key-less DART page
// with the HH:MM receipt column (auto_trader hk 7434). The page lists the day
// newest first.
const (
	receiptSearchURL = "https://dart.fss.or.kr/dsac001/search.ax"
	// Same browser string as auto_trader dart_helpers.DART_SCRAPE_USER_AGENT.
	receiptUserAgent = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/105.0.3904.108 Safari/537.36"
	// auto_trader DART_SCRAPE_PAGE_ATTEMPTS, DART_SCRAPE_PAGE_SLEEP_SECONDS,
	// SCRAPE_CEILING_PAGES and DART_SCRAPE_TIMEOUT_SECONDS.
	receiptPageAttempts = 3
	receiptPagePause    = 500 * time.Millisecond
	receiptCeilingPages = 99
	receiptTimeout      = 15 * time.Second
	maxPageBytes        = 8 << 20
	emptyPageText       = "검색된 자료가 없습니다"
)

var (
	receiptLinkRE = regexp.MustCompile(`rcpNo=([0-9]{8,})`)
	corpCodeRE    = regexp.MustCompile(`openCorpInfoNew\('([0-9]{8})'`)
	hhmmRE        = regexp.MustCompile(`^(?:[01][0-9]|2[0-3]):[0-5][0-9]$`)
	declaredRE    = regexp.MustCompile(`id="txtCB"[^>]*>\s*([0-9][0-9,]*)\s*<`)
	rowRE         = regexp.MustCompile(`(?s)<tr[^>]*>(.*?)</tr>`)
	cellRE        = regexp.MustCompile(`(?s)<td[^>]*>(.*?)</td>`)
	tagRE         = regexp.MustCompile(`(?s)<[^>]*>`)
)

// Receipt is one dsac001 row: the receipt number, its HH:MM receipt time ("" when
// the cell is not a time) and the filer's 8-digit DART corp code ("" when absent).
type Receipt struct {
	No       string
	Time     string
	CorpCode string
}

type receiptPage struct {
	declared    int
	hasDeclared bool
	rows        []Receipt
	empty       bool
}

// parseReceiptPage reads one search.ax page. A structural surprise (no result
// table on a non-empty page, or neither rows nor a declared count) is an error,
// so a truncated page is retried instead of read as the end of the list.
func parseReceiptPage(body []byte) (receiptPage, error) {
	text := string(body)
	if strings.Contains(text, emptyPageText) {
		return receiptPage{empty: true}, nil
	}
	var page receiptPage
	if m := declaredRE.FindStringSubmatch(text); m != nil {
		n, err := strconv.Atoi(strings.ReplaceAll(m[1], ",", ""))
		if err == nil {
			page.declared, page.hasDeclared = n, true
		}
	}
	start := strings.Index(text, "<tbody")
	end := strings.Index(text, "</tbody>")
	if start < 0 || end < start {
		return receiptPage{}, errors.New("receipt page has no result table")
	}
	for _, row := range rowRE.FindAllStringSubmatch(text[start:end], -1) {
		link := receiptLinkRE.FindStringSubmatch(row[1])
		if link == nil {
			continue
		}
		r := Receipt{No: link[1]}
		if cell := cellRE.FindStringSubmatch(row[1]); cell != nil {
			hhmm := strings.TrimSpace(html.UnescapeString(tagRE.ReplaceAllString(cell[1], "")))
			if hhmmRE.MatchString(hhmm) {
				r.Time = hhmm
			}
		}
		if corp := corpCodeRE.FindStringSubmatch(row[1]); corp != nil {
			r.CorpCode = corp[1]
		}
		page.rows = append(page.rows, r)
	}
	if len(page.rows) == 0 && !page.hasDeclared {
		return receiptPage{}, errors.New("receipt page has neither rows nor a row count")
	}
	return page, nil
}

// receiptReader reads the newest part of one day's dsac001 list.
type receiptReader struct {
	countOccurrences bool
	base             string
	http             *http.Client
	sleep            func(context.Context, time.Duration) error
}

func newReceiptReader() *receiptReader {
	return &receiptReader{
		base: receiptSearchURL,
		http: &http.Client{
			Timeout:       receiptTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		sleep: sleepCtx,
	}
}

func (r *receiptReader) fetchPage(ctx context.Context, day time.Time, page int) (receiptPage, error) {
	q := url.Values{}
	q.Set("selectDate", day.Format("2006.01.02"))
	q.Set("pageGrouping", "A")
	q.Set("currentPage", strconv.Itoa(page))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+"?"+q.Encode(), nil)
	if err != nil {
		return receiptPage{}, errors.New("build receipt request")
	}
	req.Header.Set("User-Agent", receiptUserAgent)
	resp, err := r.http.Do(req)
	if err != nil {
		return receiptPage{}, failure(transportCode(err), "receipt page request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return receiptPage{}, failure(httpCode(resp.StatusCode), fmt.Sprintf("receipt page HTTP %d", resp.StatusCode))
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPageBytes+1))
	if err != nil {
		return receiptPage{}, failure(transportCode(err), "receipt page read failed")
	}
	if len(body) > maxPageBytes {
		return receiptPage{}, failure(codeBadResponse, "receipt page exceeds size limit")
	}
	page2, err := parseReceiptPage(body)
	if err != nil {
		return receiptPage{}, failure(codeBadResponse, err.Error())
	}
	return page2, nil
}

// readNewest returns the day's receipts from the top of the list down to the
// first page whose last row is already known (the list is newest first), or
// until the distinct receipt numbers read reach the server-declared count.
// Offsets shift while the list grows, so a row can repeat on the next page;
// repeats never count toward the declared total. As in auto_trader hk 7434, an
// empty, row-less or unreadable page before that count is retried and then
// fails the read; it is never taken as the end of the list, and neither is the
// page ceiling. A first page that is empty or declares zero rows is a day with
// no filings yet.
func (r *receiptReader) readNewest(ctx context.Context, day time.Time, known func(string) bool) ([]Receipt, error) {
	var collected []Receipt
	count := 0
	seen := map[string]bool{}
	declared := -1
	for page := 1; page <= receiptCeilingPages; page++ {
		if page > 1 {
			if err := r.sleep(ctx, receiptPagePause); err != nil {
				return nil, err
			}
		}
		var parsed receiptPage
		var lastErr error
		ok := false
		for attempt := 0; attempt < receiptPageAttempts; attempt++ {
			if attempt > 0 {
				if err := r.sleep(ctx, receiptPagePause); err != nil {
					return nil, err
				}
			}
			p, err := r.fetchPage(ctx, day, page)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				lastErr = err
				continue
			}
			want := declared
			if page == 1 && !p.empty {
				if !p.hasDeclared {
					lastErr = failure(codeBadResponse, "receipt page did not declare a row count")
					continue
				}
				want = p.declared
			}
			if page > 1 && p.empty || !p.empty && len(p.rows) == 0 && count < want {
				lastErr = failure(codeBadResponse, "receipt list ended before its declared count")
				continue
			}
			parsed, ok = p, true
			break
		}
		if !ok {
			return nil, lastErr
		}
		if page == 1 {
			if parsed.empty || parsed.declared == 0 {
				return nil, nil
			}
			declared = parsed.declared
		}
		collected = append(collected, parsed.rows...)
		for _, row := range parsed.rows {
			seen[row.No] = true
		}
		count = len(seen)
		if r.countOccurrences {
			count = len(collected)
		}
		if count >= declared || known(parsed.rows[len(parsed.rows)-1].No) {
			return collected, nil
		}
	}
	return nil, failure(codeBadResponse, "receipt list exceeds the page ceiling before its declared count")
}

// receiptTimes keeps one HH:MM per receipt number. Occurrences that agree are
// the same filing seen twice; conflicting times make the receipt's time
// ambiguous, and it is dropped (auto_trader read_dart_receipt_times_for_date).
func receiptTimes(rows []Receipt) (order []Receipt) {
	times := make(map[string]map[string]bool)
	first := make(map[string]Receipt)
	for _, row := range rows {
		if _, seen := first[row.No]; !seen {
			first[row.No] = row
			order = append(order, row)
			times[row.No] = map[string]bool{}
		}
		if row.Time != "" {
			times[row.No][row.Time] = true
		}
		if first[row.No].CorpCode == "" && row.CorpCode != "" {
			r := first[row.No]
			r.CorpCode = row.CorpCode
			first[row.No] = r
		}
	}
	for i, row := range order {
		r := first[row.No]
		r.Time = ""
		if len(times[row.No]) == 1 {
			for t := range times[row.No] {
				r.Time = t
			}
		}
		order[i] = r
	}
	return order
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
