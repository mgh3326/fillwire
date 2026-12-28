package dailycandle

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
)

// Market is one daily table. Markets never share a run or a table.
type Market string

const (
	MarketKR     Market = "kr"
	MarketUS     Market = "us"
	MarketCrypto Market = "crypto"
	// MarketBinanceUSDM is Binance USD-M perpetual daily bars in
	// crypto_candles_1d (crypto_instruments venue binance, product
	// usdm_futures), the rows auto_trader's
	// scripts/collect_binance_usdm_daily.py writes (hk 7584, hk 7644).
	MarketBinanceUSDM Market = "binance-usdm"
)

// ParseMarket accepts the three Python --market values and binance-usdm.
func ParseMarket(raw string) (Market, error) {
	switch Market(raw) {
	case MarketKR, MarketUS, MarketCrypto, MarketBinanceUSDM:
		return Market(raw), nil
	}
	return "", fmt.Errorf("dailycandle: market must be kr, us, crypto or binance-usdm")
}

// EveryDay reports a market that trades every UTC day (no calendar).
func (m Market) EveryDay() bool { return m == MarketCrypto || m == MarketBinanceUSDM }

// Source labels, exactly as the Python writer stores them.
const (
	SourceKIS           = "kis"
	SourceToss          = "toss"          // KR Toss fallback
	SourceTossFallback  = "toss_fallback" // US Toss lane
	SourceYahooFallback = "yahoo_fallback"
	SourceUpbit         = "upbit"
	// SourceBinanceUSDMDemoKlines is the hk 7584 collector's label: the bars
	// come from the Futures Demo public data host.
	SourceBinanceUSDMDemoKlines = "binance_usdm_demo_klines"
)

// Partition values. KR writes only KRX (the Python universe has no NTX
// target); US uses the universe exchange; crypto the Upbit quote partition.
const (
	PartitionKRX      = "KRX"
	PartitionUpbitKRW = "upbit_krw"
	// PartitionBinance is the hk 7584 collector's DailyCandleRow partition.
	// crypto_candles_1d has no partition column; it only names the target.
	PartitionBinance = "binance"
)

var usExchanges = map[string]bool{"NASD": true, "NYSE": true, "AMEX": true}

// Target is one (symbol, partition) of a market.
type Target struct {
	Market    Market `json:"market"`
	Symbol    string `json:"symbol"`
	Partition string `json:"partition"`
}

var (
	krCode       = regexp.MustCompile(`^[0-9A-Z]{6}$`)
	usSymbol     = regexp.MustCompile(`^[A-Z0-9][A-Z0-9.]{0,15}$`)
	upbitBaseRaw = regexp.MustCompile(`^[A-Z0-9]+$`)
)

// Validate refuses a target that would put a bar under another market's
// identity or into a partition the table does not accept.
func (t Target) Validate() error {
	switch t.Market {
	case MarketKR:
		if !krCode.MatchString(t.Symbol) || t.Partition != PartitionKRX {
			return fmt.Errorf("dailycandle: KR target must be a 6-character code on KRX")
		}
	case MarketUS:
		if !usSymbol.MatchString(t.Symbol) || !usExchanges[t.Partition] {
			return fmt.Errorf("dailycandle: US target must be an upper-case symbol on NASD, NYSE or AMEX")
		}
	case MarketCrypto:
		if t.Symbol != strings.TrimSpace(t.Symbol) || t.Symbol != strings.ToUpper(t.Symbol) {
			return fmt.Errorf("dailycandle: crypto 대상은 대문자 업비트 마켓 코드(KRW-/USDT-<base>)여야 합니다")
		}
		partition, err := UpbitPartition(t.Symbol)
		if err != nil {
			return err
		}
		if t.Partition != partition {
			return fmt.Errorf("dailycandle: crypto partition must match the Upbit market code")
		}
	case MarketBinanceUSDM:
		if !usdmSymbol(t.Symbol) || t.Partition != PartitionBinance {
			return fmt.Errorf("dailycandle: binance-usdm target must be an upper-case USD-M symbol on partition binance")
		}
	default:
		return fmt.Errorf("dailycandle: unknown market")
	}
	return nil
}

// usdmSymbol accepts an exchangeInfo symbol as the hk 7584 collector keeps
// it: upper case (it upper-cases --symbols), no blank or control character,
// and at most 64 bytes. Whether it is a trading USDT perpetual is decided by
// exchangeInfo at run time, not here: Binance lists non-ASCII symbols, and the
// collector stores whatever exchangeInfo calls tradable.
func usdmSymbol(symbol string) bool {
	if symbol == "" || len(symbol) > 64 || symbol != strings.ToUpper(symbol) {
		return false
	}
	for _, r := range symbol {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '|' {
			return false
		}
	}
	return true
}

// UpbitPartition is auto_trader's upbit_daily_candle_partition: KRW-<base> or
// USDT-<base> only; anything else is refused rather than guessed.
func UpbitPartition(symbol string) (string, error) {
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	quote, base, ok := strings.Cut(normalized, "-")
	if !ok || base == "" || strings.Contains(base, "-") || !upbitBaseRaw.MatchString(base) ||
		(quote != "KRW" && quote != "USDT") {
		return "", errors.New("dailycandle: Upbit daily-candle symbols must use a KRW-/USDT- market code")
	}
	return "upbit_" + strings.ToLower(quote), nil
}

// Bar is one daily candle as the writer stores it. Numbers are the decimal
// text the Python writer binds (see pyRepr); AdjClose is US only and nil from
// every current source.
type Bar struct {
	Market         Market    `json:"market"`
	Symbol         string    `json:"symbol"`
	Partition      string    `json:"partition"`
	Date           string    `json:"date"`
	Open           string    `json:"open"`
	High           string    `json:"high"`
	Low            string    `json:"low"`
	Close          string    `json:"close"`
	AdjClose       *string   `json:"adj_close"`
	Volume         string    `json:"volume"`
	Value          string    `json:"value"`
	Source         string    `json:"source"`
	FetchStartedAt time.Time `json:"fetch_started_at"`
}

// Time is the stored bar time: the bar date at 00:00 UTC, as pandas makes it
// from a naive date.
func (b Bar) Time() time.Time {
	day, _ := time.Parse("2006-01-02", b.Date)
	return day.UTC()
}

// Key identifies a bar within its market.
func (b Bar) Key() string { return b.Symbol + "|" + b.Partition + "|" + b.Date }

// rawBar is a provider row before conversion. Missing open/high/low take the
// close, a missing volume is 0, and a missing value is close*volume, as
// frame_to_rows does.
type rawBar struct {
	date            string
	open, high, low *string
	close           string
	volume, value   *string
}

func (r rawBar) toBar(target Target, source string, started time.Time) (Bar, error) {
	closeText, closeValue, err := numberText(r.close)
	if err != nil {
		return Bar{}, err
	}
	pick := func(raw *string) (string, error) {
		if raw == nil {
			return closeText, nil
		}
		text, _, err := numberText(*raw)
		return text, err
	}
	bar := Bar{
		Market: target.Market, Symbol: target.Symbol, Partition: target.Partition,
		Date: r.date, Close: closeText, Source: source, FetchStartedAt: started.UTC(),
	}
	if bar.Open, err = pick(r.open); err != nil {
		return Bar{}, err
	}
	if bar.High, err = pick(r.high); err != nil {
		return Bar{}, err
	}
	if bar.Low, err = pick(r.low); err != nil {
		return Bar{}, err
	}
	volume := 0.0
	if r.volume != nil {
		if bar.Volume, volume, err = numberText(*r.volume); err != nil {
			return Bar{}, err
		}
	} else {
		bar.Volume = pyRepr(0)
	}
	if r.value != nil {
		if bar.Value, _, err = numberText(*r.value); err != nil {
			return Bar{}, err
		}
	} else {
		bar.Value = pyRepr(closeValue * volume)
	}
	if _, err := time.Parse("2006-01-02", bar.Date); err != nil {
		return Bar{}, errNumber
	}
	return bar, nil
}

// lastByDate keeps the first row per date (pandas drop_duplicates keep=first),
// sorts by date and keeps the newest n (tail(n)).
func lastByDate(rows []rawBar, n int) []rawBar {
	seen := map[string]bool{}
	unique := make([]rawBar, 0, len(rows))
	for _, row := range rows {
		if seen[row.date] {
			continue
		}
		seen[row.date] = true
		unique = append(unique, row)
	}
	sort.SliceStable(unique, func(i, j int) bool { return unique[i].date < unique[j].date })
	if n > 0 && len(unique) > n {
		unique = unique[len(unique)-n:]
	}
	return unique
}

func convert(rows []rawBar, target Target, source string, started time.Time) ([]Bar, error) {
	bars := make([]Bar, 0, len(rows))
	for _, row := range rows {
		bar, err := row.toBar(target, source, started)
		if err != nil {
			return nil, fmt.Errorf("%w: %s row %s", ErrMalformed, source, row.date)
		}
		bars = append(bars, bar)
	}
	return bars, nil
}

// yyyymmdd turns "20261127" into "2026-11-27".
func yyyymmdd(raw string) (string, bool) {
	if len(raw) != 8 {
		return "", false
	}
	day, err := time.Parse("20060102", raw)
	if err != nil {
		return "", false
	}
	return day.Format("2006-01-02"), true
}
