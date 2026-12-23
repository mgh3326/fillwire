package zonedemo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
	"github.com/mgh3326/fillwire/internal/zoneplan"
)

const ruleName = "zone-fvg-1h-long-v1"

// report is a signal file that was not refused.
type report struct {
	asOf    time.Time
	zones   []zoneplan.Candidate       // the valid zones, in file order
	records map[string]zoneplan.Record // the same records by zone name
	skipped []string                   // why a zone of the file was left out
}

// The wire types name only what is used; other fields are ignored. A JSON null
// leaves a string empty.
type wireReport struct {
	Rule    string       `json:"rule"`
	AsOf    string       `json:"as_of"`
	DryRun  bool         `json:"dry_run"`
	Symbols []wireSymbol `json:"symbols"`
}

type wireSymbol struct {
	Symbol  string            `json:"symbol"`
	Open    []json.RawMessage `json:"open"`
	Skipped json.RawMessage   `json:"skipped"`
	Error   json.RawMessage   `json:"error"`
}

type wireZone struct {
	FormedOpen  string `json:"formed_open"`
	ConfirmedAt string `json:"confirmed_at"`
	ExpiresAt   string `json:"expires_at"`
	Top         string `json:"top"`
	Mid         string `json:"mid"`
	Bottom      string `json:"bottom"`
	Stop        string `json:"stop"`
	T1          string `json:"t1"`
	Eligible    bool   `json:"eligible"`
	State       string `json:"state"`
	TouchOpen   string `json:"touch_open"`
}

// zoneName names a zone in the journal.
func zoneName(z zoneplan.Zone) string {
	return z.Symbol + "/" + z.FormedOpen.UTC().Format(time.RFC3339)
}

// readReport reads the signal file. An error refuses the whole file. A symbol
// with error or skipped gives no zones, and one invalid zone is left out alone.
func readReport(path string) (report, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return report{}, err
	}
	var wire wireReport
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&wire); err != nil {
		return report{}, fmt.Errorf("not a zone report: %w", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return report{}, errors.New("not a zone report: more than one value")
	}
	switch {
	case wire.Rule != ruleName:
		return report{}, fmt.Errorf("the rule is %q, not %q", wire.Rule, ruleName)
	case wire.DryRun:
		return report{}, errors.New("the report is a dry run")
	}
	asOf, err := time.Parse(time.RFC3339, wire.AsOf)
	if err != nil {
		return report{}, fmt.Errorf("as_of: %w", err)
	}
	out := report{asOf: asOf, records: map[string]zoneplan.Record{}}
	for _, symbol := range wire.Symbols {
		if set(symbol.Error) || set(symbol.Skipped) {
			continue
		}
		for i, raw := range symbol.Open {
			zone, record, err := parseZone(symbol.Symbol, raw)
			if err == nil {
				if _, twice := out.records[zoneName(zone)]; twice {
					err = errors.New("the zone is listed twice")
				}
			}
			if err != nil {
				out.skipped = append(out.skipped, fmt.Sprintf("%s open[%d]: %v", symbol.Symbol, i, err))
				continue
			}
			record.AsOf = asOf
			out.records[zoneName(zone)] = record
			out.zones = append(out.zones, zoneplan.Candidate{Zone: zone, Record: record})
		}
	}
	return out, nil
}

// set reports that a symbol's error or skipped field says something.
func set(raw json.RawMessage) bool {
	switch string(bytes.TrimSpace(raw)) {
	case "", "null", "false", `""`, "0", "[]", "{}":
		return false
	}
	return true
}

// parseZone reads one open zone. Its record has no AsOf yet.
func parseZone(symbol string, raw json.RawMessage) (zoneplan.Zone, zoneplan.Record, error) {
	fail := func(err error) (zoneplan.Zone, zoneplan.Record, error) {
		return zoneplan.Zone{}, zoneplan.Record{}, err
	}
	var wire wireZone
	if err := json.Unmarshal(raw, &wire); err != nil {
		return fail(err)
	}
	var err error
	at := func(name, text string) (out time.Time) {
		if err == nil {
			if out, err = time.Parse(time.RFC3339, text); err != nil {
				err = fmt.Errorf("%s: %w", name, err)
			}
		}
		return out
	}
	price := func(name, text string) (out binancespotdemo.Decimal) {
		if err == nil {
			if out, err = binancespotdemo.ParseDecimal(text); err != nil {
				err = fmt.Errorf("%s: %w", name, err)
			}
		}
		return out
	}
	zone := zoneplan.Zone{
		Symbol:     symbol,
		FormedOpen: at("formed_open", wire.FormedOpen), ConfirmedAt: at("confirmed_at", wire.ConfirmedAt),
		ExpiresAt: at("expires_at", wire.ExpiresAt),
		Top:       price("top", wire.Top), Mid: price("mid", wire.Mid), Bottom: price("bottom", wire.Bottom),
		Stop: price("stop", wire.Stop),
	}
	record := zoneplan.Record{State: wire.State, Eligible: wire.Eligible}
	if wire.T1 != "" {
		record.T1 = price("t1", wire.T1)
	}
	if wire.TouchOpen != "" {
		record.TouchOpen = at("touch_open", wire.TouchOpen)
	}
	if err != nil {
		return fail(err)
	}
	if symbol == "" {
		return fail(errors.New("the symbol is empty"))
	}
	// Summarize without fills checks the zone facts by zoneplan's own rule.
	if _, err := zoneplan.Summarize(zone, nil, nil); err != nil {
		return fail(err)
	}
	return zone, record, nil
}
