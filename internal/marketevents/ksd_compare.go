package marketevents

import (
	"errors"
	"time"
)

func ksdSnapshot(c Capture) (snapshot, error) {
	source := Source{Name: KISKSD}
	if !source.NextPoll(c.Slot.Add(-time.Nanosecond)).Equal(c.Slot) {
		return nil, errors.New("invalid KSD capture slot")
	}
	today := slotOn(c.Slot, 0, 0)
	if c.To != today.Format(dateLayout) || c.From != today.AddDate(0, 0, -7).Format(dateLayout) ||
		len(c.Partitions) != 1 || len(c.KSDResults) != len(ksdSpecs) {
		return nil, errors.New("capture must include the entire KSD window")
	}
	malformed := 0
	for i, kind := range c.KSDResults {
		if kind.Kind != ksdSpecs[i].kind || len(kind.Truncated) > 0 {
			return nil, errors.New("capture has missing kinds or truncated KSD windows")
		}
		malformed += kind.Malformed
	}
	p := c.Partitions[0]
	if malformed > ksdMalformedThreshold || p.Date != c.To || p.Status != "succeeded" || len(p.Filings)+len(p.Earnings) > 0 {
		return nil, errors.New("capture contains failed or mismatched KSD data")
	}
	latest := map[string]KSDEvent{}
	for _, event := range p.KSDEvents {
		if (event.Category != "dividend" && event.Category != "corporate_event") || event.SourceEventID == "" || ksdDate(event.EventDate) != event.EventDate || event.EventDate == "" {
			return nil, errors.New("invalid KSD event")
		}
		latest[event.SourceEventID] = event
	}
	result := newSnapshot()
	for key, event := range latest {
		result[eventsTable][key] = map[string]any{
			"category": event.Category, "market": "kr", "country": "KR", "currency": "KRW", "symbol": event.Symbol,
			"company_name": event.CompanyName, "title": event.Title, "event_date": event.EventDate,
			"source_timezone": "Asia/Seoul", "time_hint": "unknown", "status": "scheduled",
			"source_url": nil, "fiscal_year": nil, "fiscal_quarter": nil,
			"raw_payload_json": event.Payload, "published_date": nil, "published_precision": nil, "group_key": nil,
			"first_received": !event.FirstReceivedAt.IsZero(),
		}
		addCompareValues(result, key, event.Values)
		for _, value := range event.Values {
			if value.Unit == "" {
				result[valuesTable][compoundKey(key, value.Metric, value.Period)]["unit"] = nil
			}
		}
	}
	return result, nil
}
