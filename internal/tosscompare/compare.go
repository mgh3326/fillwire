// Package tosscompare measures agreement between Toss WebSocket fill
// observations and an offline export of REST observations.
package tosscompare

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/exitcode"
	"github.com/mgh3326/fillwire/internal/tossws"
)

type observation struct {
	OrderID        string    `json:"order_id"`
	At             time.Time `json:"observed_at"`
	FilledQuantity string    `json:"filled_quantity"`
}

type history struct {
	First        time.Time `json:"first_observed_at"`
	Latest       time.Time `json:"latest_observed_at"`
	Quantity     string    `json:"cumulative_filled_quantity"`
	lastQuantity *big.Rat
}

type orderResult struct {
	OrderID       string   `json:"order_id"`
	WS            *history `json:"ws,omitempty"`
	REST          *history `json:"rest,omitempty"`
	Result        string   `json:"result"`
	QuantityAgree *bool    `json:"quantity_agree,omitempty"`
	LeadMS        *float64 `json:"ws_lead_ms,omitempty"`
}

type summary struct {
	WSOrders      int      `json:"ws_orders"`
	RESTOrders    int      `json:"rest_orders"`
	Matched       int      `json:"matched"`
	QuantityAgree int      `json:"quantity_agree"`
	QuantityDiff  int      `json:"quantity_disagree"`
	WSOnly        int      `json:"ws_only"`
	RESTOnly      int      `json:"rest_only"`
	WSUnverified  int      `json:"ws_unverified"`
	MedianLeadMS  *float64 `json:"median_ws_lead_ms"`
	P95LeadMS     *float64 `json:"p95_ws_lead_ms"`
}

type report struct {
	From       time.Time     `json:"from"`
	To         time.Time     `json:"to"`
	AccountSeq string        `json:"account_seq"`
	WSFiles    int           `json:"ws_files"`
	WSNotice   string        `json:"ws_notice,omitempty"`
	RESTStatus string        `json:"rest_status"`
	RESTNotice string        `json:"rest_notice,omitempty"`
	Orders     []orderResult `json:"orders"`
	Summary    summary       `json:"summary"`
}

var quantityPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func gather(orders map[string]*history, row observation, from, to time.Time) error {
	if row.At.IsZero() || row.OrderID == "" {
		return errors.New("주문 ID 또는 관측 시각이 없습니다")
	}
	if row.At.Before(from) || !row.At.Before(to) {
		return nil
	}
	if len(row.FilledQuantity) > 64 || !quantityPattern.MatchString(row.FilledQuantity) {
		return errors.New("누적 체결 수량이 올바른 십진 문자열이 아닙니다")
	}
	quantity, _ := new(big.Rat).SetString(row.FilledQuantity)
	if quantity.Sign() == 0 {
		return nil
	}
	at := row.At.UTC()
	entry := orders[row.OrderID]
	if entry == nil {
		orders[row.OrderID] = &history{at, at, row.FilledQuantity, quantity}
		return nil
	}
	if at.Before(entry.First) {
		entry.First = at
	}
	if at.After(entry.Latest) || (at.Equal(entry.Latest) && quantity.Cmp(entry.lastQuantity) > 0) {
		entry.Latest, entry.Quantity, entry.lastQuantity = at, row.FilledQuantity, quantity
	}
	return nil
}

func scanJSONL(path string, file *os.File, allowUnfinishedLast bool, visit func([]byte) error) (bool, error) {
	var input io.Reader = file
	if strings.HasSuffix(path, ".gz") {
		compressed, err := gzip.NewReader(file)
		if err != nil {
			return false, fmt.Errorf("%s: %w", path, err)
		}
		defer compressed.Close()
		input = compressed
		allowUnfinishedLast = false
	}
	scan := bufio.NewScanner(input)
	scan.Buffer(make([]byte, 64<<10), 2<<20)
	terminated := false
	scan.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		terminated = false
		if atEOF && len(data) == 0 {
			return 0, nil, nil
		}
		if i := bytes.IndexByte(data, '\n'); i >= 0 {
			terminated = true
			return i + 1, dropCR(data[:i]), nil
		}
		if atEOF {
			return len(data), dropCR(data), nil
		}
		return 0, nil, nil
	})
	skipped := false
	for line := 1; scan.Scan(); line++ {
		if !terminated && allowUnfinishedLast && !json.Valid(scan.Bytes()) {
			skipped = true
			continue
		}
		if err := visit(scan.Bytes()); err != nil {
			return skipped, fmt.Errorf("%s:%d: %w", path, line, err)
		}
	}
	if err := scan.Err(); err != nil {
		return skipped, fmt.Errorf("%s: %w", path, err)
	}
	return skipped, nil
}

func dropCR(data []byte) []byte {
	if len(data) > 0 && data[len(data)-1] == '\r' {
		return data[:len(data)-1]
	}
	return data
}

type provenRange struct {
	first time.Time
	last  time.Time
}

type wsReading struct {
	files   int
	ranges  map[string]provenRange
	notices []string
}

func readWS(directory, account string, from, to time.Time, orders map[string]*history) (wsReading, error) {
	reading := wsReading{ranges: make(map[string]provenRange)}
	root := filepath.Join(directory, "toss-order")
	days, err := os.ReadDir(root)
	if err != nil {
		return reading, err
	}
	for _, day := range days {
		date, err := time.Parse(time.DateOnly, day.Name())
		// DailyWriter can store a backward timestamp in a later open
		// partition, so an upper cutoff on the directory date is unsafe.
		if !day.IsDir() || err != nil || !date.AddDate(0, 0, 1).After(from) {
			continue
		}
		for _, suffix := range []string{".jsonl", ".jsonl.gz"} {
			path := filepath.Join(root, day.Name(), account+suffix)
			file, err := os.Open(path)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return reading, err
			}
			inWindow := false
			skipped, err := scanJSONL(path, file, suffix == ".jsonl", func(line []byte) error {
				var record tossws.Record
				if err := json.Unmarshal(line, &record); err != nil {
					return errors.New("잘못된 WS JSONL")
				}
				if record.ReceivedAt.Before(from) || !record.ReceivedAt.Before(to) {
					return nil
				}
				if record.Kind == "resync_needed" {
					inWindow = true
					return nil
				}
				if record.Kind != "order" {
					return nil
				}
				order, ok := record.OrderObservation()
				if !ok || order.AccountSeq != account {
					return errors.New("잘못된 WS 주문 레코드 또는 계좌 불일치")
				}
				inWindow = true
				at := record.ReceivedAt.UTC()
				span, seen := reading.ranges[record.SessionID]
				if !seen {
					reading.ranges[record.SessionID] = provenRange{first: at, last: at}
				} else {
					if at.Before(span.first) {
						span.first = at
					}
					if at.After(span.last) {
						span.last = at
					}
					reading.ranges[record.SessionID] = span
				}
				if !order.IsFill() {
					return nil
				}
				return gather(orders, observation{order.Order.ID, record.ReceivedAt, order.Order.Execution.FilledQuantity}, from, to)
			})
			_ = file.Close()
			if err != nil {
				return reading, err
			}
			if skipped {
				reading.notices = append(reading.notices, fmt.Sprintf("%s: 마지막 줄이 완성되지 않은 JSON이어서 건너뛰었습니다. 기록 범위가 불완전할 수 있습니다.", path))
			}
			if inWindow {
				reading.files++
			}
		}
	}
	return reading, nil
}

func readREST(path string, from, to time.Time, orders map[string]*history) (string, error) {
	if path == "" {
		return "REST 폴러 내보내기 파일이 제공되지 않았습니다. WS 관측만 표시합니다.", nil
	}
	stat, err := os.Stat(path)
	if err != nil || !stat.Mode().IsRegular() {
		return "REST 폴러 내보내기 경로에서 일반 파일을 읽을 수 없습니다. WS 관측만 표시합니다.", nil
	}
	file, err := os.Open(path)
	if err != nil {
		return fmt.Sprintf("REST 폴러 내보내기 파일을 열 수 없습니다. WS 관측만 표시합니다. (%v)", err), nil
	}
	defer file.Close()
	return "", func() error {
		_, err := scanJSONL(path, file, false, func(line []byte) error {
			var row observation
			if err := json.Unmarshal(line, &row); err != nil {
				return errors.New("잘못된 REST JSONL")
			}
			return gather(orders, row, from, to)
		})
		return err
	}()
}

func provenByWS(t time.Time, ranges map[string]provenRange) bool {
	for _, span := range ranges {
		if !t.Before(span.first) && !t.After(span.last) {
			return true
		}
	}
	return false
}

func (r *report) compare(ws, rest map[string]*history, ranges map[string]provenRange) {
	ids := make([]string, 0, len(ws)+len(rest))
	for id := range ws {
		ids = append(ids, id)
	}
	for id := range rest {
		if ws[id] == nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)

	r.Orders = make([]orderResult, 0, len(ids))
	r.Summary.WSOrders, r.Summary.RESTOrders = len(ws), len(rest)
	var leads []float64
	for _, id := range ids {
		row := orderResult{OrderID: id, WS: ws[id], REST: rest[id]}
		switch {
		case r.RESTStatus == "unavailable":
			row.Result = "rest_unavailable"
		case row.REST == nil:
			row.Result = "ws_only"
			r.Summary.WSOnly++
		case row.WS == nil:
			if provenByWS(row.REST.First, ranges) {
				row.Result = "rest_only"
				r.Summary.RESTOnly++
			} else {
				row.Result = "ws_unverified"
				r.Summary.WSUnverified++
			}
		default:
			row.Result = "matched"
			r.Summary.Matched++
			agree := row.WS.lastQuantity.Cmp(row.REST.lastQuantity) == 0
			row.QuantityAgree = &agree
			if agree {
				r.Summary.QuantityAgree++
			} else {
				r.Summary.QuantityDiff++
			}
			lead := float64(row.REST.First.Sub(row.WS.First)) / float64(time.Millisecond)
			row.LeadMS = &lead
			leads = append(leads, lead)
		}
		r.Orders = append(r.Orders, row)
	}
	if n := len(leads); n > 0 {
		slices.Sort(leads)
		median := (leads[(n-1)/2] + leads[n/2]) / 2
		p95 := leads[n-n/20-1] // Nearest rank: ceil(0.95*n) - 1.
		r.Summary.MedianLeadMS, r.Summary.P95LeadMS = &median, &p95
	}
}

func Run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("toss-ws-compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromStr := flags.String("from", "", "시작 시각 (RFC3339, 포함)")
	toStr := flags.String("to", "", "종료 시각 (RFC3339, 제외)")
	directory := flags.String("directory", "var/toss-ws", "[toss_ws] 기록 디렉터리")
	account := flags.String("account-seq", "", "대조할 Toss account_seq")
	restFile := flags.String("rest", "", "같은 계좌의 REST 관측 내보내기 (.jsonl 또는 .jsonl.gz)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return exitcode.Usage
	}
	from, fromErr := time.Parse(time.RFC3339, *fromStr)
	to, toErr := time.Parse(time.RFC3339, *toStr)
	if fromErr != nil || toErr != nil || !from.Before(to) || !tossws.ValidAccountSeq(*account) || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "--from, --to에는 시간대가 포함된 RFC3339 범위를, --account-seq에는 숫자 계좌 번호를 지정하세요")
		return exitcode.Usage
	}

	ws, rest := make(map[string]*history), make(map[string]*history)
	reading, err := readWS(*directory, *account, from, to, ws)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitcode.Failure
	}
	if reading.files == 0 {
		fmt.Fprintf(stderr, "계좌 %s의 지정 범위에 WS 관측 기록이 없습니다\n", *account)
		return exitcode.Failure
	}
	notice, err := readREST(*restFile, from, to, rest)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitcode.Failure
	}
	r := report{From: from.UTC(), To: to.UTC(), AccountSeq: *account, WSFiles: reading.files, WSNotice: strings.Join(reading.notices, "\n"), RESTStatus: "available", RESTNotice: notice}
	if notice != "" {
		r.RESTStatus = "unavailable"
	}
	r.compare(ws, rest, reading.ranges)
	output := json.NewEncoder(stdout)
	output.SetIndent("", "  ")
	if err := output.Encode(r); err != nil {
		fmt.Fprintln(stderr, err)
		return exitcode.Failure
	}
	return 0
}
