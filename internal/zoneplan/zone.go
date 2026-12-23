package zoneplan

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// Zone is the fixed facts of one zone, as factortrail publishes them. They are
// valid when every time is set and top > mid > bottom > stop > 0.
type Zone struct {
	Symbol      string
	FormedOpen  time.Time
	ConfirmedAt time.Time
	ExpiresAt   time.Time
	Top         binancespotdemo.Decimal
	Mid         binancespotdemo.Decimal
	Bottom      binancespotdemo.Decimal
	Stop        binancespotdemo.Decimal
}

// ErrInvalidZone reports zone facts that are not valid.
var ErrInvalidZone = errors.New("zoneplan: invalid zone facts")

func (z Zone) check() error {
	switch {
	case z.FormedOpen.IsZero() || z.ConfirmedAt.IsZero() || z.ExpiresAt.IsZero():
		return fmt.Errorf("%w: a time is missing", ErrInvalidZone)
	case z.Top.Cmp(z.Mid) <= 0 || z.Mid.Cmp(z.Bottom) <= 0 || z.Bottom.Cmp(z.Stop) <= 0 || z.Stop.Sign() == 0:
		return fmt.Errorf("%w: want top > mid > bottom > stop > 0", ErrInvalidZone)
	}
	return nil
}

// average is the planned average price, top/4 + mid/4 + bottom/2.
func (z Zone) average() *big.Rat {
	sum := new(big.Rat).Add(z.Top.Rat(), z.Mid.Rat())
	sum.Add(sum, new(big.Rat).Add(z.Bottom.Rat(), z.Bottom.Rat()))
	return sum.Quo(sum, big.NewRat(4, 1))
}

// Record is one reading of a zone from factortrail's report.
type Record struct {
	AsOf      time.Time // the report's as_of
	State     string    // waiting, open or gap_minutes
	TouchOpen time.Time // zero when the record has no touch_open
	Eligible  bool
	T1        binancespotdemo.Decimal
}

// Quote is the best bid and ask and when the caller received them. The zero
// value is no quote.
type Quote struct {
	Bid        binancespotdemo.Decimal
	Ask        binancespotdemo.Decimal
	ReceivedAt time.Time
}

// MaxQuoteAge is how long after it was received a quote stays usable.
const MaxQuoteAge = 15 * time.Second

// usable reports whether the quote was received at most MaxQuoteAge before now,
// not after it, and has 0 < bid < ask.
func (q Quote) usable(now time.Time) bool {
	return !q.ReceivedAt.After(now) && now.Sub(q.ReceivedAt) <= MaxQuoteAge &&
		q.Bid.Sign() > 0 && q.Bid.Cmp(q.Ask) < 0
}

// places is finer than any tick or step, so cutting a value here changes
// nothing that Filters.Fit returns for it.
const places = 18

// decimal cuts a non-negative value to places decimal places, never up.
func decimal(value *big.Rat) (binancespotdemo.Decimal, error) {
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(places), nil)
	units := new(big.Int).Quo(new(big.Int).Mul(value.Num(), scale), value.Denom())
	return binancespotdemo.ParseDecimal(new(big.Rat).SetFrac(units, scale).FloatString(places))
}
