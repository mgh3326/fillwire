package marketevents

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/krdisclosure"
	"github.com/mgh3326/fillwire/internal/kst"
)

const (
	DART            = "dart"
	FinnhubEarnings = "finnhub_earnings"
)

type Filing struct {
	Event          krdisclosure.Event `json:"event"`
	Values         []Value            `json:"values"`
	PreserveDetail bool               `json:"preserve_detail"`
}

type Partition struct {
	Category       string          `json:"category,omitempty"`
	BenzingaEvents []BenzingaEvent `json:"benzinga_events,omitempty"`
	KSDEvents      []KSDEvent      `json:"ksd_events,omitempty"`
	Date           string          `json:"partition_date"`
	Status         string          `json:"status"`
	Error          string          `json:"last_error,omitempty"`
	Started        bool            `json:"-"`
	Earnings       []Earnings      `json:"earnings,omitempty"`
	Filings        []Filing        `json:"filings,omitempty"`
}

func (p Partition) EventCount() int {
	return len(p.Earnings) + len(p.Filings) + len(p.KSDEvents) + len(p.BenzingaEvents)
}

type Capture struct {
	KSDResults []KSDKindResult `json:"ksd_results,omitempty"`
	Source     string          `json:"source"`
	Slot       time.Time       `json:"slot"`
	From       string          `json:"from"`
	To         string          `json:"to"`
	Partitions []Partition     `json:"partitions"`
}

type Store interface {
	Succeeded(ctx context.Context, from, to string) (map[string]bool, error)
	Save(ctx context.Context, source string, partition Partition, skipSucceeded bool) error
}

type DartProvider interface {
	List(context.Context, time.Time) ([]map[string]any, error)
	Times(context.Context, time.Time, []map[string]any) (map[string]string, int, int, error)
	Registry(context.Context) (krdisclosure.Registry, error)
	Capital(context.Context, string, map[string]any, *krdisclosure.Event, krdisclosure.Registry, map[string]string) ([]krdisclosure.CapitalValue, error)
}

type Source struct {
	KSD       KSDFetch
	Name      string
	Dart      DartProvider
	Earnings  func(context.Context, string, string) ([]Earnings, error)
	Session   func(time.Time) (open, known bool)
	Clock     func() time.Time
	Reference Store
	Writer    Store
	Logger    *slog.Logger
}

func slotOn(day time.Time, hour, minute int) time.Time {
	y, m, d := day.In(kst.Zone).Date()
	return time.Date(y, m, d, hour, minute, 0, 0, kst.Zone)
}

func (s *Source) NextPoll(after time.Time) time.Time {
	if s.Name == DART {
		for _, hour := range []int{7, 18} {
			minute := 0
			if hour == 18 {
				minute = 30
			}
			if slot := slotOn(after, hour, minute); slot.After(after) {
				return slot
			}
		}
		return slotOn(after.In(kst.Zone).AddDate(0, 0, 1), 7, 0)
	}
	hour, minute := 15, 41
	if s.Name == KISKSD {
		hour, minute = 6, 15
	}
	if slot := slotOn(after, hour, minute); slot.After(after) {
		return slot
	}
	return slotOn(after.In(kst.Zone).AddDate(0, 0, 1), hour, minute)
}

func (s *Source) RecoveryWindow() time.Duration { return 15 * time.Minute }

func (s *Source) Poll(ctx context.Context, _ json.RawMessage) (json.RawMessage, any, error) {
	slot, ok := eventscheduler.ScheduledSlot(ctx)
	if !ok {
		return nil, nil, errors.New("missing daily slot")
	}
	capture, err := s.Collect(ctx, slot, false)
	summary := struct {
		KSDResults []KSDKindResult `json:"ksd_results,omitempty"`
		From       string          `json:"from"`
		To         string          `json:"to"`
		Succeeded  int             `json:"succeeded"`
		Pending    int             `json:"pending"`
		Failed     int             `json:"failed"`
	}{From: capture.From, To: capture.To, KSDResults: capture.KSDResults}
	for _, p := range capture.Partitions {
		switch p.Status {
		case "succeeded":
			summary.Succeeded++
		case "pending":
			summary.Pending++
		case "failed":
			summary.Failed++
		}
	}
	return nil, summary, err
}

func (s *Source) Collect(ctx context.Context, slot time.Time, force bool) (Capture, error) {
	slot = slot.In(kst.Zone)
	today := slotOn(slot, 0, 0)
	from, to := today, today
	switch s.Name {
	case DART:
		if slot.Hour() == 7 {
			from = today.AddDate(0, 0, -1)
		}
	case KISKSD:
		from = today.AddDate(0, 0, -7)
	case FinnhubEarnings:
		from, to = today.AddDate(0, 0, -7), today.AddDate(0, 0, 60)
	default:
		return Capture{}, errors.New("unknown market events source")
	}
	capture := Capture{Source: s.Name, Slot: slot, From: from.Format(dateLayout), To: to.Format(dateLayout), Partitions: []Partition{}}
	if s.Name == KISKSD {
		return s.collectKSD(ctx, capture, from, to)
	}
	if s.Name == FinnhubEarnings {
		return s.collectEarnings(ctx, capture, from, to, force)
	}
	var runErr error
	for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
		if ctx.Err() != nil {
			return capture, ctx.Err()
		}
		p := s.collectDART(ctx, day, today)
		capture.Partitions = append(capture.Partitions, p)
		if s.Writer != nil {
			if err := s.Writer.Save(ctx, s.Name, p, false); err != nil {
				runErr = errors.Join(runErr, err)
			}
		}
		if p.Status == "failed" {
			runErr = errors.Join(runErr, errors.New(p.Error))
		}
	}
	return capture, runErr
}

func (s *Source) collectEarnings(ctx context.Context, capture Capture, from, to time.Time, force bool) (Capture, error) {
	var done map[string]bool
	reference := s.Reference
	if s.Writer != nil {
		reference = s.Writer
	}
	if !force && reference != nil {
		var err error
		done, err = reference.Succeeded(ctx, capture.From, capture.To)
		if err != nil {
			return capture, err
		}
	}
	days := map[string][]Earnings{}
	var dates []string
	for day := from; !day.After(to); day = day.AddDate(0, 0, 1) {
		date := day.Format(dateLayout)
		if !done[date] {
			days[date] = nil
			dates = append(dates, date)
		}
	}
	if len(dates) == 0 {
		return capture, nil
	}
	rows, err := s.Earnings(ctx, dates[0], dates[len(dates)-1])
	if err != nil {
		return capture, err
	}
	for _, row := range rows {
		if _, ok := days[row.Date]; ok {
			row.Payload = redact(row.Payload).(map[string]any)
			days[row.Date] = append(days[row.Date], row)
		}
	}
	var runErr error
	for _, date := range dates {
		if ctx.Err() != nil {
			return capture, ctx.Err()
		}
		p := Partition{Date: date, Status: "succeeded", Started: true, Earnings: days[date]}
		if s.Writer != nil {
			if err := s.Writer.Save(ctx, s.Name, p, !force); err != nil {
				runErr = errors.Join(runErr, err)
			}
		}
		capture.Partitions = append(capture.Partitions, p)
	}
	return capture, runErr
}

func text(row map[string]any, key string) string {
	value, _ := row[key].(string)
	return value
}

func (s *Source) collectDART(ctx context.Context, day, today time.Time) Partition {
	p := Partition{Date: day.Format(dateLayout), Status: "succeeded", Started: true}
	rows, err := s.Dart.List(ctx, day)
	if err != nil {
		p.Status, p.Error, p.Started = "failed", dartCode(err), false
		return p
	}
	times, required, other, timesErr := s.Dart.Times(ctx, day, rows)
	if timesErr != nil {
		times, required, other = nil, 0, 0
	}
	if required > 0 || other > 0 {
		logger := s.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Info("DART receipt coverage incomplete", "partition_date", p.Date, "required_absent", required, "other_absent", other)
	}
	clock := s.Clock
	if clock == nil {
		clock = time.Now
	}
	received := clock().UTC()
	var registry krdisclosure.Registry
	for _, row := range rows {
		if text(row, "corp_name") != "" && (text(row, "stock_code") == "" && text(row, "corp_cls_stock_code") == "" || text(row, "corp_code") == "" && krdisclosure.CapitalEndpoint(text(row, "report_nm")) != "") {
			registry, _ = s.Dart.Registry(ctx)
			break
		}
	}
	months := map[string]string{}
	refused := false
	for _, row := range rows {
		event, err := krdisclosure.NormalizeDaily(row, day, times[strings.TrimSpace(text(row, "rcept_no"))], received, registry)
		if err != nil {
			continue
		}
		endpoint := krdisclosure.CapitalEndpoint(text(row, "report_nm"))
		var values []Value
		if endpoint != "" && !refused {
			details, err := s.Dart.Capital(ctx, endpoint, row, &event, registry, months)
			if err != nil {
				var failure *krdisclosure.Failure
				refused = errors.As(err, &failure) && failure.Credential
				if p.Error == "" || refused {
					p.Status, p.Error = "failed", dartCode(err)
				}
			}
			for _, item := range details {
				fields := map[string]*string{"actual": item.Actual}
				if item.Reason != "" {
					reason := item.Reason
					fields["reason"] = &reason
				}
				values = append(values, Value{Metric: item.Metric, Unit: item.Unit, Details: fields})
			}
		}
		event.RawPayload = redact(event.RawPayload).(map[string]any)
		p.Filings = append(p.Filings, Filing{Event: event, Values: values, PreserveDetail: endpoint != "" && len(values) == 0})
	}
	if p.Status == "failed" {
		return p
	}
	if len(p.Filings) == 0 {
		open, known := false, false
		if s.Session != nil {
			open, known = s.Session(day)
		}
		switch {
		case known && !open:
		case known && len(rows) == 0 && !day.Before(today):
			p.Status = "pending"
		default:
			p.Status, p.Error, p.Started = "failed", "unparseable", false
		}
	} else if timesErr != nil || required > 0 {
		p.Status, p.Error = "pending", "receipt_time_unavailable"
	}
	return p
}

func dartCode(err error) string {
	if code := krdisclosure.FailureCode(err); code != "" {
		return code
	}
	return transportCode(err)
}
