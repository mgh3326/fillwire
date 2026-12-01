package krdiscovery

import (
	"math"
	"sort"
	"time"
)

// Defaults for Config.
const (
	DefaultThreshold  = 3.0
	DefaultQuietAfter = 30 * time.Minute
	DefaultMax        = 30
)

// Config is the promotion rule.
type Config struct {
	// Threshold is the absolute change in percent that promotes a symbol,
	// against the previous close or against the session open.
	Threshold float64
	// QuietAfter demotes a symbol that has not crossed for this long.
	QuietAfter time.Duration
	// Max bounds the promoted set; a crossing symbol past it is recorded as
	// capped and not promoted.
	Max int
}

func (c Config) withDefaults() Config {
	if c.Threshold <= 0 {
		c.Threshold = DefaultThreshold
	}
	if c.QuietAfter <= 0 {
		c.QuietAfter = DefaultQuietAfter
	}
	if c.Max <= 0 {
		c.Max = DefaultMax
	}
	return c
}

// Promoted is one symbol in the promoted set.
type Promoted struct {
	Symbol string `json:"symbol"`
	Name   string `json:"name,omitempty"`
	// NXT is true once the symbol appeared on an NXT ranking today, which
	// proves it trades on NXT.
	NXT        bool      `json:"nxt_eligible"`
	PromotedAt time.Time `json:"promoted_at"`
	LastCross  time.Time `json:"last_cross"`
	// Strength is the larger absolute change (percent) of the last crossing;
	// consumers admit the strongest first.
	Strength float64 `json:"strength"`
	// gen identifies this promotion: its promote event carries the same
	// value, so a record writer can tell two promotions of one symbol apart.
	gen uint64
}

// Event kinds and reasons written to the records.
const (
	KindPromote = "promote"
	KindDemote  = "demote"
	KindCapped  = "capped"

	ReasonPrevClose     = "crossed_prev_close"
	ReasonOpen          = "crossed_open"
	ReasonPrevCloseOpen = "crossed_prev_close_and_open"
	ReasonQuiet         = "quiet"
	// ReasonQuietUncovered demotes a symbol quiet for twice QuietAfter
	// whose venue reads kept failing, so a broken surface cannot hold a
	// promotion (and its tape slots) for the rest of the day.
	ReasonQuietUncovered = "quiet_uncovered"
	ReasonSessionDay     = "session_day"
	ReasonMax            = "max_promoted"
)

// Event is one promotion, demotion or capped symbol: a record line.
type Event struct {
	Kind   string    `json:"kind"`
	At     time.Time `json:"at"`
	Symbol string    `json:"symbol"`
	Name   string    `json:"name,omitempty"`
	Reason string    `json:"reason"`
	Window string    `json:"window,omitempty"`
	// The crossing row (promote and capped).
	Venue             Venue    `json:"venue,omitempty"`
	Surface           string   `json:"surface,omitempty"`
	Rank              int      `json:"rank,omitempty"`
	Price             *float64 `json:"price,omitempty"`
	PrevClose         *float64 `json:"prev_close,omitempty"`
	ChangeVsPrevClose *float64 `json:"change_vs_prev_close,omitempty"`
	Open              *float64 `json:"open,omitempty"`
	ChangeVsOpen      *float64 `json:"change_vs_open,omitempty"`
	KISRate           string   `json:"kis_prdy_ctrt,omitempty"`
	Threshold         float64  `json:"threshold,omitempty"`
	// Demotion context.
	PromotedAt   *time.Time `json:"promoted_at,omitempty"`
	LastCross    *time.Time `json:"last_cross,omitempty"`
	QuietMinutes int        `json:"quiet_minutes,omitempty"`
	// gen is the promotion this event belongs to (not recorded).
	gen uint64
}

// Promoter is the promotion state machine. It is not safe for concurrent
// use; Runner serializes it.
type Promoter struct {
	cfg    Config
	day    string
	active map[string]*Promoted
	capped map[string]bool
	nxt    map[string]bool
	// seen is, per symbol, every venue whose ranking listed it today: the
	// reads that can show whether it is still moving.
	seen map[string]map[Venue]bool
	// gens numbers promotions.
	gens uint64
}

// NewPromoter builds an empty promoter.
func NewPromoter(cfg Config) *Promoter {
	return &Promoter{cfg: cfg.withDefaults(), active: map[string]*Promoted{}, capped: map[string]bool{}, nxt: map[string]bool{}, seen: map[string]map[Venue]bool{}}
}

// Config returns the effective rule.
func (p *Promoter) Config() Config { return p.cfg }

type crossing struct {
	mover    Mover
	strength float64
	reason   string
}

// Observe applies one pass over window w. movers are every row the pass
// read; failed names the venues with a read that failed or was cut short.
//
// A failed read is not evidence that a symbol stopped moving, so a quiet
// symbol is kept while a venue it was listed on today is open and failed
// this pass. Reads of other venues do not hold it: a KRX-only mover is
// demoted on schedule while the NXT ranking is refused. A symbol held this
// way is demoted anyway (quiet_uncovered) after twice QuietAfter.
func (p *Promoter) Observe(now time.Time, w Window, movers []Mover, failed map[Venue]bool) []Event {
	window := w.Label
	var events []Event
	if day := sessionDay(now); p.day != day {
		if p.day != "" {
			for _, symbol := range p.sortedActive() {
				events = append(events, p.demote(now, symbol, ReasonSessionDay))
			}
			p.capped, p.nxt, p.seen = map[string]bool{}, map[string]bool{}, map[string]map[Venue]bool{}
		}
		p.day = day
	}
	best := map[string]crossing{}
	for _, m := range movers {
		if m.Venue == VenueNXT {
			p.nxt[m.Symbol] = true
		}
		if p.seen[m.Symbol] == nil {
			p.seen[m.Symbol] = map[Venue]bool{}
		}
		p.seen[m.Symbol][m.Venue] = true
		c, ok := p.cross(m)
		if !ok {
			continue
		}
		if prior, seen := best[m.Symbol]; !seen || c.strength > prior.strength {
			best[m.Symbol] = c
		}
	}
	order := make([]crossing, 0, len(best))
	for _, c := range best {
		order = append(order, c)
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].strength != order[j].strength {
			return order[i].strength > order[j].strength
		}
		return order[i].mover.Symbol < order[j].mover.Symbol
	})
	for _, c := range order {
		symbol := c.mover.Symbol
		if entry := p.active[symbol]; entry != nil {
			entry.LastCross, entry.Strength = now, round2(c.strength)
			if c.mover.Name != "" {
				entry.Name = c.mover.Name
			}
			continue
		}
		if len(p.active) >= p.cfg.Max {
			if !p.capped[symbol] {
				p.capped[symbol] = true
				event := p.crossEvent(now, window, KindCapped, c)
				event.Reason = ReasonMax
				events = append(events, event)
			}
			continue
		}
		delete(p.capped, symbol)
		p.gens++
		p.active[symbol] = &Promoted{Symbol: symbol, Name: c.mover.Name, PromotedAt: now, LastCross: now, Strength: round2(c.strength), gen: p.gens}
		event := p.crossEvent(now, window, KindPromote, c)
		event.gen = p.gens
		events = append(events, event)
	}
	for symbol, entry := range p.active {
		entry.NXT = entry.NXT || p.nxt[symbol]
	}
	for _, symbol := range p.sortedActive() {
		quiet := now.Sub(p.active[symbol].LastCross)
		if quiet < p.cfg.QuietAfter {
			continue
		}
		if !p.uncovered(symbol, w, failed) {
			events = append(events, p.demote(now, symbol, ReasonQuiet))
		} else if quiet >= 2*p.cfg.QuietAfter {
			events = append(events, p.demote(now, symbol, ReasonQuietUncovered))
		}
	}
	return events
}

// uncovered reports whether a venue that listed symbol today is open in w
// and failed this pass.
func (p *Promoter) uncovered(symbol string, w Window, failed map[Venue]bool) bool {
	for _, venue := range w.Venues {
		if failed[venue] && p.seen[symbol][venue] {
			return true
		}
	}
	return false
}

func (p *Promoter) cross(m Mover) (crossing, bool) {
	prev := math.Abs(m.ChangePrev) >= p.cfg.Threshold
	open := m.HasOpen && math.Abs(m.ChangeOpen) >= p.cfg.Threshold
	c := crossing{mover: m, strength: math.Abs(m.ChangePrev)}
	if m.HasOpen {
		c.strength = math.Max(c.strength, math.Abs(m.ChangeOpen))
	}
	switch {
	case prev && open:
		c.reason = ReasonPrevCloseOpen
	case prev:
		c.reason = ReasonPrevClose
	case open:
		c.reason = ReasonOpen
	default:
		return crossing{}, false
	}
	return c, true
}

func (p *Promoter) crossEvent(now time.Time, window, kind string, c crossing) Event {
	m := c.mover
	price, prev, change := round2(m.Price), round2(m.PrevClose), round2(m.ChangePrev)
	event := Event{
		Kind: kind, At: now.UTC(), Symbol: m.Symbol, Name: m.Name, Reason: c.reason, Window: window,
		Venue: m.Venue, Surface: m.Surface, Rank: m.Rank,
		Price: &price, PrevClose: &prev, ChangeVsPrevClose: &change, KISRate: m.KISRate,
		Threshold: p.cfg.Threshold,
	}
	if m.HasOpen {
		open, changeOpen := round2(m.Open), round2(m.ChangeOpen)
		event.Open, event.ChangeVsOpen = &open, &changeOpen
	}
	return event
}

func (p *Promoter) demote(now time.Time, symbol, reason string) Event {
	entry := p.active[symbol]
	delete(p.active, symbol)
	promoted, last := entry.PromotedAt.UTC(), entry.LastCross.UTC()
	return Event{
		Kind: KindDemote, At: now.UTC(), Symbol: symbol, Name: entry.Name, Reason: reason,
		PromotedAt: &promoted, LastCross: &last, QuietMinutes: int(now.Sub(entry.LastCross) / time.Minute),
		gen: entry.gen,
	}
}

func (p *Promoter) sortedActive() []string {
	out := make([]string, 0, len(p.active))
	for symbol := range p.active {
		out = append(out, symbol)
	}
	sort.Strings(out)
	return out
}

// Active returns the promoted set, strongest first, ties by symbol.
func (p *Promoter) Active() []Promoted {
	out := make([]Promoted, 0, len(p.active))
	for _, entry := range p.active {
		out = append(out, *entry)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Strength != out[j].Strength {
			return out[i].Strength > out[j].Strength
		}
		return out[i].Symbol < out[j].Symbol
	})
	return out
}
