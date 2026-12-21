package fnguide

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"
)

var expectedSymbolPattern = regexp.MustCompile(`^[0-9]{6}$`)

// ParseExpectedUniverse decodes the compare-time manifest mapping each KST
// collection date to its expected symbols. A manifest that could approve an
// incomplete capture is rejected rather than interpreted: a repeated date key
// (encoding/json would silently keep the last entry), a key that is not a
// YYYY-MM-DD date, a symbol that is not six digits, a repeated symbol within a
// date, or trailing content after the object.
func ParseExpectedUniverse(data []byte) (map[string][]string, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, errors.New("fnguide: expected universe must be a JSON object")
	}
	universe := map[string][]string{}
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return nil, errors.New("fnguide: expected universe is not valid JSON")
		}
		date, _ := keyToken.(string)
		if parsed, err := time.Parse(time.DateOnly, date); err != nil || parsed.Format(time.DateOnly) != date {
			return nil, fmt.Errorf("fnguide: expected universe key %q is not a YYYY-MM-DD date", date)
		}
		if _, repeated := universe[date]; repeated {
			return nil, fmt.Errorf("fnguide: expected universe repeats date %s", date)
		}
		var symbols []string
		if err := decoder.Decode(&symbols); err != nil {
			return nil, fmt.Errorf("fnguide: expected universe for %s must be a list of symbols", date)
		}
		seen := map[string]bool{}
		for _, symbol := range symbols {
			if !expectedSymbolPattern.MatchString(symbol) {
				return nil, fmt.Errorf("fnguide: expected universe symbol %q on %s is not six digits", symbol, date)
			}
			if seen[symbol] {
				return nil, fmt.Errorf("fnguide: expected universe repeats symbol %s on %s", symbol, date)
			}
			seen[symbol] = true
		}
		universe[date] = symbols
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return nil, errors.New("fnguide: expected universe is not valid JSON")
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("fnguide: expected universe has trailing content")
	}
	return universe, nil
}
