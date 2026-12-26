// Package jsonx holds the strict JSON decoding every contract reader uses:
// unknown fields are refused and exactly one value may be present.
package jsonx

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// ErrTrailingData reports bytes after the one JSON value.
var ErrTrailingData = errors.New("trailing data")

// DecodeStrict decodes exactly one JSON value from data into v and refuses
// unknown object fields. A decode error is returned as encoding/json reports
// it; anything after the value is ErrTrailingData.
func DecodeStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return ErrTrailingData
	}
	return nil
}

// UniqueFields splits raw, exactly one JSON object, into its fields. It reports
// false for anything else and for a repeated key, which encoding/json would
// otherwise resolve silently to the last value.
func UniqueFields(raw string) (map[string]json.RawMessage, bool) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	opening, err := decoder.Token()
	if err != nil || opening != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		keyToken, err := decoder.Token()
		key, isString := keyToken.(string)
		if err != nil || !isString {
			return nil, false
		}
		if _, duplicate := fields[key]; duplicate {
			return nil, false
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return nil, false
		}
		fields[key] = value
	}
	closing, err := decoder.Token()
	if err != nil || closing != json.Delim('}') {
		return nil, false
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, false
	}
	return fields, true
}
