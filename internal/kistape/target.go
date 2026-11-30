package kistape

import (
	"errors"
	"fmt"
	"strings"

	"github.com/mgh3326/fillwire/internal/book"
	"github.com/mgh3326/fillwire/internal/bookfeed"
)

// KIS realtime transaction IDs the recorder subscribes on the shared session.
const (
	TRNXTBook = book.TRNXTBook
	TRKRBook  = "H0STASP0" // domestic order book (KRX)
	TRKRTrade = "H0STCNT0" // domestic trade (KRX)
	TRUSBook  = "HDFSASP0" // overseas order book
	TRUSTrade = "HDFSCNT0" // overseas trade
)

// Stream names under the recording root: <root>/<stream>/<UTC day>/<name>.jsonl.
const (
	StreamBook  = "kis-book"
	StreamTrade = "kis-trade"
)

// Market names are also the file names inside each stream's day directory.
const (
	MarketKR = "kr"
	MarketUS = "us"
)

// Target is one symbol on the subscription list. The list itself comes from
// auto_trader's research-minutes targets endpoint (hk 6343) or a static file;
// the recorder never selects symbols. Symbol is the DB form: domestic issue
// code for kr, the dot format for us (BRK.B).
type Target struct {
	Market      string `json:"market"`
	Symbol      string `json:"symbol"`
	Venue       string `json:"venue"`
	NXTEligible bool   `json:"nxt_eligible,omitempty"`
}

// overseasKeyCodes maps the target venue names (shared with the market-tap
// target list) to the three-letter realtime subscription key prefixes. The
// overseas realtime key is "D" + exchange code + symbol, as in the official
// sample ("DNASAAPL"); see frame.go for the citation.
var overseasKeyCodes = map[string]string{
	"NASD": "NAS",
	"NYSE": "NYS",
	"AMEX": "AMS",
}

// ValidateTarget checks one target entry. KR targets use KRX as the base
// venue and may also opt into recording NXT books.
func ValidateTarget(t Target) error {
	switch t.Market {
	case MarketKR:
		if t.Venue != "KRX" {
			return fmt.Errorf("kistape: KR venue %q must be KRX", t.Venue)
		}
		if !bookfeed.SymbolOK(t.Symbol) {
			return fmt.Errorf("kistape: invalid KR symbol %q", t.Symbol)
		}
	case MarketUS:
		if t.NXTEligible {
			return errors.New("kistape: nxt_eligible applies only to KR targets")
		}
		if _, ok := overseasKeyCodes[t.Venue]; !ok {
			return fmt.Errorf("kistape: US venue %q is not NASD, NYSE or AMEX", t.Venue)
		}
		if !ussymbolOK(t.Symbol) {
			return fmt.Errorf("kistape: invalid US symbol %q", t.Symbol)
		}
	default:
		return fmt.Errorf("kistape: market %q must be kr or us", t.Market)
	}
	return nil
}

// ussymbolOK accepts the DB dot format a US target arrives in (letters,
// digits, '.', '-', '/').
func ussymbolOK(symbol string) bool {
	if symbol == "" || len(symbol) > 16 {
		return false
	}
	for _, c := range symbol {
		if !(c >= 'A' && c <= 'Z') && !(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9') && c != '.' && c != '-' && c != '/' {
			return false
		}
	}
	return true
}

// DBSymbol returns the symbol in the DB dot format auto_trader uses: '-' and
// '/' both become '.', matching app/core/symbol.py to_db_symbol.
func DBSymbol(symbol string) string {
	return strings.NewReplacer("-", ".", "/", ".").Replace(symbol)
}

// kisSymbol returns the symbol in the form the subscription key and the SYMB
// frame field carry: '/' separators.
func kisSymbol(symbol string) string {
	return strings.NewReplacer("-", "/", ".", "/").Replace(symbol)
}

// registrations is the (tr, key) pair list one target subscribes. Every
// target costs exactly two session registrations.
func (t Target) registrations() [][2]string {
	if t.Market == MarketUS {
		key := "D" + overseasKeyCodes[t.Venue] + kisSymbol(t.Symbol)
		return [][2]string{{TRUSBook, key}, {TRUSTrade, key}}
	}
	return [][2]string{{TRKRBook, t.Symbol}, {TRKRTrade, t.Symbol}}
}

var errNoStream = errors.New("kistape: transaction is not a recorded stream")

// streamOf maps a transaction to its output stream and file market.
func streamOf(tr string) (stream, market string, err error) {
	switch tr {
	case TRKRBook, TRNXTBook:
		return StreamBook, MarketKR, nil
	case TRKRTrade:
		return StreamTrade, MarketKR, nil
	case TRUSBook:
		return StreamBook, MarketUS, nil
	case TRUSTrade:
		return StreamTrade, MarketUS, nil
	}
	return "", "", errNoStream
}
