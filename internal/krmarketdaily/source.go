// Package krmarketdaily collects market-wide Naver observations using AT's row contracts.
package krmarketdaily

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/kst"
	"github.com/mgh3326/fillwire/internal/marketminute"
)

const (
	Daily               = "daily"
	Confirm             = "confirm"
	Intraday            = "intraday"
	sourceName          = "naver"
	dailyRecoveryWindow = 15 * time.Minute
)

var markets = [...]string{"KOSPI", "KOSDAQ"}
var venues = [...]string{"KRX", "NXT"}

type Receipt struct {
	Source     string    `json:"source"`
	ReceivedAt time.Time `json:"first_received_at"`
}
type Breadth struct {
	Receipt
	Market     string    `json:"market"`
	Day        string    `json:"trade_date"`
	Label      string    `json:"session_label"`
	ObservedAt time.Time `json:"observed_at"`
	Up         int       `json:"up_count"`
	Down       int       `json:"down_count"`
	Flat       int       `json:"flat_count"`
	Total      int       `json:"total_count"`
	Fetched    int       `json:"fetched_count"`
	Complete   bool      `json:"complete"`
}
type Group struct {
	Code         string  `json:"investor_code"`
	Name         *string `json:"investor_name"`
	Net          string  `json:"net_amount"`
	Buy          string  `json:"buy_amount"`
	Sell         string  `json:"sell_amount"`
	BuyQuantity  string  `json:"buy_quantity"`
	SellQuantity string  `json:"sell_quantity"`
	AmountUnit   string  `json:"amount_unit"`
	QuantityUnit string  `json:"quantity_unit"`
}

func (g Group) values() [5]string {
	return [5]string{g.Net, g.Buy, g.Sell, g.BuyQuantity, g.SellQuantity}
}

func sameValues(a, b [5]string) bool {
	for i, left := range a {
		if left == b[i] {
			continue
		}
		x, xOK := new(big.Rat).SetString(left)
		y, yOK := new(big.Rat).SetString(b[i])
		if !xOK || !yOK || x.Cmp(y) != 0 {
			return false
		}
	}
	return true
}

func sameGroups(a, b []Group) bool {
	if len(a) != len(b) {
		return false
	}
	for i, group := range a {
		if group.Code != b[i].Code || !sameValues(group.values(), b[i].values()) {
			return false
		}
	}
	return true
}

func uniqueGroups(groups []Group) error {
	seen := make(map[string]bool, len(groups))
	for _, g := range groups {
		if seen[g.Code] {
			return errors.New("observation repeats an investor group")
		}
		seen[g.Code] = true
	}
	return nil
}

type Investor struct {
	Receipt
	Group
	Market string `json:"market"`
	Day    string `json:"trade_date"`
}
type Deposit struct {
	Receipt
	Bizdate     string  `json:"bizdate"`
	Customer    string  `json:"customer_deposit"`
	Credit      string  `json:"credit_loan"`
	Diff        string  `json:"credit_loan_diff"`
	Beneficiary *string `json:"beneficiary_certificate"`
	AmountUnit  string  `json:"amount_unit"`
}
type Snapshot struct {
	Receipt
	Group
	Venue      string    `json:"venue"`
	Market     string    `json:"market"`
	Day        string    `json:"trade_date"`
	ProviderAt time.Time `json:"provider_at"`
	RawTime    string    `json:"provider_time_raw"`
}
type Confirmation struct {
	Market   string     `json:"market"`
	Basis    string     `json:"basis"`
	Observed []Investor `json:"observed"`
}
type Capture struct {
	Mode          string         `json:"mode"`
	Slot          time.Time      `json:"slot"`
	Day           string         `json:"trade_date"`
	Status        string         `json:"status"`
	Breadth       []Breadth      `json:"breadth,omitempty"`
	Investors     []Investor     `json:"investor_groups,omitempty"`
	Deposits      []Deposit      `json:"deposit_credit,omitempty"`
	Snapshots     []Snapshot     `json:"investor_intraday,omitempty"`
	Confirmations []Confirmation `json:"confirmations,omitempty"`
	Errors        []string       `json:"errors,omitempty"`
}

type Provider interface {
	Breadth(context.Context, string) (Breadth, error)
	Investors(context.Context, string, time.Time) ([]Group, error)
	Deposits(context.Context) ([]Deposit, error)
	Intraday(context.Context, string, string) ([]Snapshot, error)
}

type Writer interface {
	Save(context.Context, Capture) error
}

// SlotBreadthReader is implemented by writers that can read back the breadth
// receipts of a daily slot. A daily save commits breadth, investor and
// deposit rows in one transaction, so a receipt for every market means the
// slot already completed, whatever checkpoint recorded it.
type SlotBreadthReader interface {
	HasSlotBreadth(ctx context.Context, slot time.Time, day string) (bool, error)
}

type Calendar struct {
	*marketminute.Calendar
	From, To time.Time
}

func (c Calendar) covers(day time.Time) bool {
	return !day.Before(c.From) && !day.After(c.To)
}
func (c Calendar) adjacent(day time.Time, step int) (time.Time, bool) {
	if !c.covers(day) {
		return time.Time{}, false
	}
	for day = day.AddDate(0, 0, step); c.covers(day); day = day.AddDate(0, 0, step) {
		if c.KRTradingDay(day) {
			return day, true
		}
	}
	return time.Time{}, false
}

type Source struct {
	Mode        string
	Calendar    Calendar
	Provider    Provider
	Enabled     bool
	Write       bool
	Writer      Writer
	Clock       func() time.Time
	SkipBreadth bool
}

func dayOf(at time.Time) time.Time {
	y, m, d := at.In(kst.Zone).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, kst.Zone)
}

func (s *Source) NextPoll(after time.Time) time.Time {
	for day := dayOf(after); ; day = day.AddDate(0, 0, 1) {
		if day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
			continue
		}
		switch s.Mode {
		case Confirm:
			if slot := day.Add(10*time.Hour + 5*time.Minute); slot.After(after) {
				return slot
			}
		case Intraday:
			slot := day.Add(8 * time.Hour)
			if !slot.After(after) {
				slot = after.In(kst.Zone).Truncate(2 * time.Minute).Add(2 * time.Minute)
			}
			if !slot.After(day.Add(20 * time.Hour)) {
				return slot
			}
		default:
			for _, minute := range []int{15*60 + 40, 18*60 + 30} {
				if slot := day.Add(time.Duration(minute) * time.Minute); slot.After(after) {
					return slot
				}
			}
		}
	}
}
func (s *Source) RecoveryWindow() time.Duration {
	if s.Mode == Intraday {
		return 2 * time.Minute
	}
	return dailyRecoveryWindow
}

func (s *Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	slot, ok := eventscheduler.ScheduledSlot(ctx)
	if !ok {
		return nil, nil, errors.New("missing KR market daily slot")
	}
	timeout := 5 * time.Minute
	if s.Mode == Intraday {
		timeout = 100 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	capture, err := s.CollectSlot(ctx, slot)
	return nil, map[string]any{
		"slot": slot, "status": capture.Status, "trade_date": capture.Day,
		"breadth": len(capture.Breadth), "investor_groups": len(capture.Investors),
		"deposit_credit": len(capture.Deposits), "investor_intraday": len(capture.Snapshots),
		"errors": capture.Errors,
	}, err
}

func (s *Source) now() time.Time {
	if s.Clock != nil {
		return s.Clock().UTC()
	}
	return time.Now().UTC()
}
func (s *Source) receipt() Receipt { return Receipt{Source: sourceName, ReceivedAt: s.now()} }

// CollectSlot bounds the poll and its receipts by the scheduled recovery window.
func (s *Source) CollectSlot(ctx context.Context, slot time.Time) (Capture, error) {
	end := slot.Add(s.RecoveryWindow())
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	return s.collect(ctx, slot, time.Time{}, end)
}

func (s *Source) Collect(ctx context.Context, slot, target time.Time) (Capture, error) {
	return s.collect(ctx, slot, target, time.Time{})
}

func (s *Source) collect(ctx context.Context, slot, target, slotEnd time.Time) (Capture, error) {
	today := dayOf(s.now())
	explicit := !target.IsZero()
	if target.IsZero() {
		target = today
	} else {
		target = dayOf(target)
	}
	out := Capture{Mode: s.Mode, Slot: slot, Day: target.Format(time.DateOnly), Status: "ok"}
	if !s.Enabled {
		out.Status = "disabled"
		return out, nil
	}
	if s.Write && s.Writer == nil {
		return out, errors.New("missing KR market writer")
	}
	if s.Mode != Daily && !(s.Mode == Confirm && explicit) {
		if !s.Calendar.covers(today) {
			out.Status = "calendar_unknown"
			return out, errors.New("XKRX calendar does not cover today")
		}
		if !s.Calendar.KRTradingDay(today) {
			out.Status = "not_a_session"
			return out, nil
		}
	}
	var fetchErr, resultErr error
	switch s.Mode {
	case Daily:
		if collected, err := s.slotCollected(ctx, slot, slotEnd, out.Day); err != nil {
			out.Status = "failed"
			return out, err
		} else if collected {
			out.Status = "already_collected"
			return out, nil
		}
		fetchErr = s.collectDaily(ctx, target, today, &out)
	case Confirm:
		resultErr, fetchErr = s.collectConfirm(ctx, target, explicit, &out)
	case Intraday:
		fetchCtx := ctx
		if s.Write || !slotEnd.IsZero() {
			var cancel context.CancelFunc
			deadline := time.Now().Add(100 * time.Second)
			if parentDeadline, ok := ctx.Deadline(); ok && parentDeadline.Before(deadline) {
				deadline = parentDeadline
			}
			reserve := min(time.Until(deadline)/5, 10*time.Second)
			fetchCtx, cancel = context.WithDeadline(ctx, deadline.Add(-max(reserve, 0)))
			defer cancel()
		}
		resultErr = s.collectIntraday(fetchCtx, &out)
	default:
		fetchErr = errors.New("invalid KR market daily mode")
	}
	if fetchErr != nil {
		if out.Status == "ok" {
			out.Status = "failed"
		}
		return out, fetchErr
	}
	if !slotEnd.IsZero() && (ctx.Err() != nil || !out.receiptsInSlot(slotEnd)) {
		out.Status = "outside_slot"
		return out, errors.New("KR market daily receipt outside scheduled slot")
	}
	if s.Write {
		if err := s.Writer.Save(ctx, out); err != nil {
			out.Status = "write_failed"
			return out, err
		}
	}
	return out, resultErr
}

// slotCollected reports whether a scheduled daily slot already holds a breadth
// receipt for every market, so the provider need not be asked again. It needs
// the breadth SELECT grant that SkipBreadth runs lack.
func (s *Source) slotCollected(ctx context.Context, slot, slotEnd time.Time, day string) (bool, error) {
	reader, ok := s.Writer.(SlotBreadthReader)
	if !ok || !s.Write || s.SkipBreadth || slotEnd.IsZero() {
		return false, nil
	}
	collected, err := reader.HasSlotBreadth(ctx, slot, day)
	if err != nil {
		return false, fmt.Errorf("breadth receipts: %w", err)
	}
	return collected, nil
}

func inSlot[T any](rows []T, from, to time.Time, at func(T) time.Time) bool {
	for _, row := range rows {
		received := at(row)
		if received.Before(from) || !received.Before(to) {
			return false
		}
	}
	return true
}

func (c Capture) receiptsInSlot(end time.Time) bool {
	for _, confirmation := range c.Confirmations {
		if !inSlot(confirmation.Observed, c.Slot, end, func(row Investor) time.Time { return row.ReceivedAt }) {
			return false
		}
	}
	return inSlot(c.Breadth, c.Slot, end, func(row Breadth) time.Time { return row.ReceivedAt }) &&
		inSlot(c.Investors, c.Slot, end, func(row Investor) time.Time { return row.ReceivedAt }) &&
		inSlot(c.Deposits, c.Slot, end, func(row Deposit) time.Time { return row.ReceivedAt }) &&
		inSlot(c.Snapshots, c.Slot, end, func(row Snapshot) time.Time { return row.ReceivedAt })
}

func (s *Source) label(at time.Time) string {
	if !s.Calendar.covers(dayOf(at)) {
		return ""
	}
	switch s.Calendar.Segment("kr", "KRX", at) {
	case marketminute.SegmentKRXRegular:
		return "intraday"
	case marketminute.SegmentKRXAfter:
		return "after_close"
	default:
		return ""
	}
}

func (s *Source) collectDaily(ctx context.Context, target, today time.Time, out *Capture) error {
	if target.Equal(today) {
		if !s.Calendar.covers(today) {
			return errors.New("XKRX calendar does not cover today")
		}
		for _, market := range markets {
			if s.SkipBreadth || s.label(s.now()) == "" {
				continue
			}
			row, err := s.Provider.Breadth(ctx, market)
			if err != nil {
				return fmt.Errorf("breadth %s: %w", market, err)
			}
			receipt := s.receipt()
			if label := s.label(receipt.ReceivedAt); label != "" && dayOf(receipt.ReceivedAt).Equal(target) {
				row.Receipt, row.Day, row.Label, row.ObservedAt = receipt, out.Day, label, receipt.ReceivedAt
				out.Breadth = append(out.Breadth, row)
			}
		}
	}
	for _, market := range markets {
		rows, err := s.investors(ctx, market, target)
		if err != nil {
			return err
		}
		out.Investors = append(out.Investors, rows...)
	}
	deposits, err := s.Provider.Deposits(ctx)
	if err != nil {
		return fmt.Errorf("deposits: %w", err)
	}
	receipt := s.receipt()
	for i := range deposits {
		deposits[i].Receipt = receipt
	}
	out.Deposits = deposits
	return nil
}

func (s *Source) investors(ctx context.Context, market string, target time.Time) ([]Investor, error) {
	rows, err := s.Provider.Investors(ctx, market, target)
	if err != nil {
		return nil, fmt.Errorf("investors %s: %w", market, err)
	}
	receipt := s.receipt()
	var out []Investor
	for _, row := range rows {
		out = append(out, Investor{Receipt: receipt, Group: row, Market: market, Day: target.Format(time.DateOnly)})
	}
	return out, nil
}

func (s *Source) collectConfirm(ctx context.Context, target time.Time, explicit bool, out *Capture) (resultErr, fetchErr error) {
	if !explicit {
		var ok bool
		target, ok = s.Calendar.adjacent(target, -1)
		if !ok {
			out.Status = "calendar_unknown"
			return nil, errors.New("previous XKRX session unknown")
		}
		out.Day = target.Format(time.DateOnly)
	}
	boundary, known := s.Calendar.adjacent(target, 1)
	for _, market := range markets {
		rows, err := s.investors(ctx, market, target)
		if err != nil {
			return nil, err
		}
		basis := "daily_row_absent"
		if len(rows) > 0 {
			basis = "tentative"
			if known && !rows[0].ReceivedAt.Before(boundary.Add(10*time.Hour)) {
				basis = "confirmed"
			}
			groups := make([]Group, 0, len(rows))
			for _, row := range rows {
				groups = append(groups, row.Group)
			}
			if err := uniqueGroups(groups); err != nil {
				return nil, err
			}
		}
		out.Confirmations = append(out.Confirmations, Confirmation{Market: market, Basis: basis, Observed: rows})
		if basis == "daily_row_absent" || (basis == "tentative" && out.Status == "ok") {
			out.Status = basis
		}
	}
	if out.Status != "ok" {
		return fmt.Errorf("confirm: %s", out.Status), nil
	}
	return nil, nil
}

func (s *Source) collectIntraday(ctx context.Context, out *Capture) error {
	for _, venue := range venues {
		for _, market := range markets {
			rows, err := s.Provider.Intraday(ctx, venue, market)
			if err != nil {
				out.Errors = append(out.Errors, fmt.Sprintf("%s_%s: %s", venue, market, err))
				continue
			}
			receipt := s.receipt()
			for i := range rows {
				rows[i].Venue, rows[i].Market, rows[i].Receipt = venue, market, receipt
			}
			out.Snapshots = append(out.Snapshots, rows...)
		}
	}
	if len(out.Errors) != 0 {
		out.Status = "partial"
		return errors.New("one or more intraday series failed")
	}
	return nil
}
