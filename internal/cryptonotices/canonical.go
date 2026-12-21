package cryptonotices

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"

	"golang.org/x/crypto/blake2b"
)

// canonicalJSON renders the subset of JSON values provider rows decode into
// the way auto_trader's json.dumps(value, sort_keys=True,
// separators=(",", ":"), ensure_ascii=True) does. It is used for
// content_hash and for reproducible fixtures; JSONB itself is order and
// escape independent.
func canonicalJSON(value any) ([]byte, error) {
	var out strings.Builder
	if err := writeCanonical(&out, value); err != nil {
		return nil, err
	}
	return []byte(out.String()), nil
}

func writeCanonical(out *strings.Builder, value any) error {
	switch v := value.(type) {
	case nil:
		out.WriteString("null")
	case bool:
		if v {
			out.WriteString("true")
		} else {
			out.WriteString("false")
		}
	case string:
		writePythonString(out, v)
	case json.Number:
		return writePythonNumber(out, v)
	case int:
		out.WriteString(strconv.Itoa(v))
	case int64:
		out.WriteString(strconv.FormatInt(v, 10))
	case float64:
		out.WriteString(pythonFloat(v))
	case []string:
		out.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			writePythonString(out, item)
		}
		out.WriteByte(']')
	case []any:
		out.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				out.WriteByte(',')
			}
			if err := writeCanonical(out, item); err != nil {
				return err
			}
		}
		out.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				out.WriteByte(',')
			}
			writePythonString(out, k)
			out.WriteByte(':')
			if err := writeCanonical(out, v[k]); err != nil {
				return err
			}
		}
		out.WriteByte('}')
	default:
		return fmt.Errorf("canonical JSON: unsupported type %T", value)
	}
	return nil
}

// writePythonString writes ensure_ascii=True escaping: only printable ASCII
// stays literal; control bytes and every non-ASCII code point become lower
// case \uXXXX (non-BMP as a surrogate pair).
func writePythonString(out *strings.Builder, s string) {
	out.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			out.WriteString(`\"`)
		case '\\':
			out.WriteString(`\\`)
		case '\b':
			out.WriteString(`\b`)
		case '\f':
			out.WriteString(`\f`)
		case '\n':
			out.WriteString(`\n`)
		case '\r':
			out.WriteString(`\r`)
		case '\t':
			out.WriteString(`\t`)
		default:
			if r >= 0x20 && r < 0x7f {
				out.WriteRune(r)
				continue
			}
			if r <= 0xffff {
				fmt.Fprintf(out, `\u%04x`, r)
				continue
			}
			r1, r2 := utf16.EncodeRune(r)
			fmt.Fprintf(out, `\u%04x\u%04x`, r1, r2)
		}
	}
	out.WriteByte('"')
}

func writePythonNumber(out *strings.Builder, n json.Number) error {
	raw := string(n)
	if !strings.ContainsAny(raw, ".eE") {
		out.WriteString(raw)
		return nil
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return errors.New("canonical JSON: invalid number")
	}
	out.WriteString(pythonFloat(f))
	return nil
}

// pythonFloat matches Python's repr(float) for finite JSON numbers: fixed
// notation in [1e-4, 1e16), scientific otherwise, with a trailing ".0" for
// integral fixed values and a two-digit signed exponent.
func pythonFloat(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "null"
	}
	if f == 0 {
		if math.Signbit(f) {
			return "-0.0"
		}
		return "0.0"
	}
	abs := math.Abs(f)
	if abs >= 1e-4 && abs < 1e16 {
		s := strconv.FormatFloat(f, 'f', -1, 64)
		if !strings.ContainsRune(s, '.') {
			s += ".0"
		}
		return s
	}
	s := strconv.FormatFloat(f, 'e', -1, 64)
	mantissa, exponent, _ := strings.Cut(s, "e")
	exp, err := strconv.Atoi(exponent)
	if err != nil {
		return s
	}
	sign := "+"
	if exp < 0 {
		sign = "-"
		exp = -exp
	}
	return fmt.Sprintf("%se%s%02d", mantissa, sign, exp)
}

// contentHash is auto_trader _write_notice's digest:
// sha256(json.dumps(raw_provider_row, sort_keys=True, separators=(",", ":"),
// ensure_ascii=True).encode()).hexdigest().
func contentHash(raw map[string]any) (string, error) {
	encoded, err := canonicalJSON(raw)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// revisionLockID is auto_trader lock_revision_identity:
// int.from_bytes(blake2b("\0".join((source, category, market,
// source_event_id)), digest_size=8).digest(), "big", signed=True).
func revisionLockID(source, category, market, sourceEventID string) int64 {
	identity := source + "\x00" + category + "\x00" + market + "\x00" + sourceEventID
	h, _ := blake2b.New(8, nil)
	h.Write([]byte(identity))
	return int64(binary.BigEndian.Uint64(h.Sum(nil)))
}
