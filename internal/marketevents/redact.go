package marketevents

import "regexp"

const sensitiveNames = `api[_-]?key|secret|token|account[_-]?no|account[_-]?number|account[_-]?id|account[_-]?identifier|email|passwd|password|credential`

var (
	sensitiveKey  = regexp.MustCompile(`(?i)` + sensitiveNames + `|authorization`)
	sensitiveText = regexp.MustCompile(`(?i)(\b(?:` + sensitiveNames + `)\b\s*[:=]\s*)[^\s,;]+`)
	sensitiveJSON = regexp.MustCompile(`(?i)("(?:` + sensitiveNames + `)"\s*:\s*")[^"]*(")`)
	sensitiveAuth = regexp.MustCompile(`(?i)(\b(?:authorization|bearer)\b\s*[:=]?\s*)(?:bearer\s+)?\S+`)
)

func redact(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			if sensitiveKey.MatchString(key) {
				out[key] = "[REDACTED]"
			} else {
				out[key] = redact(item)
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = redact(item)
		}
		return out
	case string:
		v = sensitiveAuth.ReplaceAllString(v, "${1}[REDACTED]")
		v = sensitiveJSON.ReplaceAllString(v, "${1}[REDACTED]${2}")
		return sensitiveText.ReplaceAllString(v, "${1}[REDACTED]")
	default:
		return v
	}
}
