package chartapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

// BarsPath is the chart endpoint.
const BarsPath = "/v1/bars"

// Handler serves GET /v1/bars behind a bearer token and GET /healthz without
// one. The listener's loopback rule is the caller's (chartapicmd refuses a
// non-loopback address).
func Handler(svc *Service, token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"state": "ok", "write_mode": string(svc.WriteMode())})
	})
	mux.HandleFunc(BarsPath, func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r, token) {
			writeError(w, http.StatusUnauthorized, "unauthorized", "a valid bearer token is required")
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "use GET")
			return
		}
		q, err := parseQuery(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		resp, err := svc.Bars(r.Context(), q)
		switch {
		case err == nil:
			writeJSON(w, http.StatusOK, encodeResponse(resp))
		case errors.Is(err, ErrUnsupported):
			writeError(w, http.StatusNotFound, "unsupported_series", err.Error())
		case errors.Is(err, ErrInvalid):
			writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		case errors.Is(err, ErrStore):
			writeError(w, http.StatusServiceUnavailable, "store_unavailable", "the database read failed; read the database directly and mark the range not collected")
		case errors.Is(err, context.Canceled):
			// The client went away; nobody reads the answer.
		default:
			writeError(w, http.StatusInternalServerError, "internal", "chart request failed")
		}
	})
	return mux
}

func authorized(r *http.Request, token string) bool {
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(token)) == 1
}

func parseQuery(r *http.Request) (Query, error) {
	values := r.URL.Query()
	for name := range values {
		switch name {
		case "market", "venue", "symbol", "interval", "session", "from", "to", "fill":
		default:
			return Query{}, errors.New("unknown parameter " + name)
		}
	}
	q := Query{
		Market:   values.Get("market"),
		Venue:    values.Get("venue"),
		Symbol:   values.Get("symbol"),
		Interval: Interval(values.Get("interval")),
		Session:  values.Get("session"),
	}
	if q.Market == "" || q.Venue == "" || q.Symbol == "" || q.Interval == "" || values.Get("from") == "" {
		return Query{}, errors.New("market, venue, symbol, interval and from are required")
	}
	var err error
	if q.From, err = time.Parse(time.RFC3339, values.Get("from")); err != nil {
		return Query{}, errors.New("from must be RFC3339 with an offset")
	}
	if raw := values.Get("to"); raw != "" {
		if q.To, err = time.Parse(time.RFC3339, raw); err != nil {
			return Query{}, errors.New("to must be RFC3339 with an offset")
		}
	}
	if fill, present := values["fill"]; present {
		if len(fill) != 1 {
			return Query{}, errors.New("fill may be given only once")
		}
		switch fill[0] {
		case "wait":
		case "none":
			q.NoFill = true
		default:
			return Query{}, errors.New("fill must be wait or none")
		}
	}
	return q, nil
}

type wireBar struct {
	Time            string  `json:"time"`
	Status          Status  `json:"status"`
	Open            *string `json:"open"`
	High            *string `json:"high"`
	Low             *string `json:"low"`
	Close           *string `json:"close"`
	Volume          *string `json:"volume"`
	Value           *string `json:"value"`
	Source          *string `json:"source"`
	FirstReceivedAt *string `json:"first_received_at"`
	Stored          bool    `json:"stored"`
	Store           *string `json:"store,omitempty"`
	MinutesExpected int     `json:"minutes_expected,omitempty"`
	MinutesPresent  *int    `json:"minutes_present,omitempty"`
}

type wireFill struct {
	Continuing bool      `json:"continuing,omitempty"`
	State      FillState `json:"state"`
	Source     string    `json:"source,omitempty"`
	SpanFrom   string    `json:"span_from,omitempty"`
	SpanUntil  string    `json:"span_until,omitempty"`
	Inserted   int       `json:"inserted"`
	Error      string    `json:"error,omitempty"`
	WriteError string    `json:"write_error,omitempty"`
}

type wireResponse struct {
	Market    string    `json:"market"`
	Venue     string    `json:"venue"`
	Symbol    string    `json:"symbol"`
	Interval  Interval  `json:"interval"`
	Session   string    `json:"session,omitempty"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	AsOf      string    `json:"as_of"`
	WriteMode WriteMode `json:"write_mode"`
	Fill      wireFill  `json:"fill"`
	Bars      []wireBar `json:"bars"`
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func encodeResponse(r *Response) wireResponse {
	out := wireResponse{
		Market:    r.Series.Market,
		Venue:     r.Series.Venue,
		Symbol:    r.Series.Symbol,
		Interval:  r.Series.Interval,
		Session:   r.Series.Session,
		From:      stamp(r.From),
		To:        stamp(r.To),
		AsOf:      stamp(r.AsOf),
		WriteMode: r.WriteMode,
		Fill: wireFill{
			Continuing: r.Fill.Continuing,
			State:      r.Fill.State,
			Source:     r.Fill.Source,
			Inserted:   r.Fill.Inserted,
			Error:      r.Fill.Error,
			WriteError: r.Fill.WriteError,
		},
		Bars: make([]wireBar, 0, len(r.Bars)),
	}
	if r.Fill.Span != nil {
		out.Fill.SpanFrom = stamp(r.Fill.Span.From)
		out.Fill.SpanUntil = stamp(r.Fill.Span.Until)
	}
	for _, b := range r.Bars {
		wb := wireBar{Time: stamp(b.Time), Status: b.Status, Stored: b.Stored}
		if r.includeStore {
			wb.Store = optional(b.Store)
		}
		if b.MinutesExpected > 0 {
			wb.MinutesExpected = b.MinutesExpected
			wb.MinutesPresent = new(b.MinutesPresent)
		}
		if b.Bar != nil {
			wb.Open, wb.High, wb.Low, wb.Close = optional(b.Bar.Open), optional(b.Bar.High), optional(b.Bar.Low), optional(b.Bar.Close)
			wb.Volume, wb.Value, wb.Source = optional(b.Bar.Volume), optional(b.Bar.Value), optional(b.Bar.Source)
			if !b.Bar.FirstReceivedAt.IsZero() {
				wb.FirstReceivedAt = optional(stamp(b.Bar.FirstReceivedAt))
			}
		}
		out.Bars = append(out.Bars, wb)
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}
