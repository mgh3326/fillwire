package dailycandle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// bars builds closed daily bars for target on the given dates.
func bars(target Target, source string, dates ...string) []Bar {
	out := make([]Bar, 0, len(dates))
	for _, date := range dates {
		out = append(out, Bar{Market: target.Market, Symbol: target.Symbol, Partition: target.Partition, Date: date,
			Open: "1.0", High: "2.0", Low: "0.5", Close: "1.5", Volume: "10.0", Value: "15.0", Source: source})
	}
	return out
}

type fakeKIS struct {
	mu       sync.Mutex
	kr       map[string][]Bar
	krErr    map[string]error
	us       map[string][]Bar
	usErr    map[string]error
	krRun    []time.Time
	usCalled []string
}

func (f *fakeKIS) KRDaily(_ context.Context, target Target, _ int, runDate time.Time) ([]Bar, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.krRun = append(f.krRun, runDate)
	return f.kr[target.Symbol], f.krErr[target.Symbol]
}

func (f *fakeKIS) USDaily(_ context.Context, target Target, _ int) ([]Bar, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usCalled = append(f.usCalled, target.Symbol)
	return f.us[target.Symbol], f.usErr[target.Symbol]
}

type fakeToss struct {
	mu      sync.Mutex
	rows    map[string][]Bar
	err     map[string]error
	sources []string
}

func (f *fakeToss) Daily(_ context.Context, target Target, _ int, source string) ([]Bar, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sources = append(f.sources, source)
	out := append([]Bar(nil), f.rows[target.Symbol]...)
	for index := range out {
		out[index].Source = source
	}
	return out, f.err[target.Symbol]
}

type fakeDaily struct {
	mu     sync.Mutex
	rows   map[string][]Bar
	err    map[string]error
	called []string
}

func (f *fakeDaily) Daily(_ context.Context, target Target, _ int) ([]Bar, error) {
	f.mu.Lock()
	f.called = append(f.called, target.Symbol)
	f.mu.Unlock()
	return f.rows[target.Symbol], f.err[target.Symbol]
}

func TestFakeDailyConcurrentCallsAreRecorded(t *testing.T) {
	fake := &fakeDaily{}
	start := make(chan struct{})
	var wg sync.WaitGroup
	const calls = 32
	for index := 0; index < calls; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			_, _ = fake.Daily(context.Background(), Target{Symbol: fmt.Sprintf("SYM-%d", index)}, 1)
		}(index)
	}
	close(start)
	wg.Wait()
	if len(fake.called) != calls {
		t.Fatalf("recorded %d calls, want %d", len(fake.called), calls)
	}
}

type fakeStore struct {
	mu          sync.Mutex
	inserted    map[string][]Bar
	result      WriteResult
	insertErr   map[string]error
	instruments map[string]int64
	// seeded records USDMInstrument calls as symbol -> base asset.
	seeded  map[string]string
	seedErr map[string]error
	// upbitSeeded records UpbitInstrument calls as symbol -> base asset;
	// upbitErr fails the seed of one symbol.
	upbitSeeded map[string]string
	upbitErr    map[string]error
	// insertedIDs is the instrument id each symbol's bars were written with.
	insertedIDs map[string]int64
}

func (f *fakeStore) USDMInstrument(_ context.Context, symbol, base string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.seedErr[symbol]; err != nil {
		return 0, err
	}
	if f.seeded == nil {
		f.seeded = map[string]string{}
	}
	f.seeded[symbol] = base
	return int64(1000 + len(f.seeded)), nil
}

func (f *fakeStore) UpbitInstrument(_ context.Context, symbol, base string) (int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.upbitErr[symbol]; err != nil {
		return 0, false, err
	}
	if f.upbitSeeded == nil {
		f.upbitSeeded = map[string]string{}
	}
	f.upbitSeeded[symbol] = base
	return int64(2000 + len(f.upbitSeeded)), true, nil
}

func (f *fakeStore) Universe(context.Context, Market) ([]Target, error) { return nil, nil }
func (f *fakeStore) CryptoInstruments(context.Context, []string) (map[string]int64, error) {
	return f.instruments, nil
}
func (f *fakeStore) Insert(_ context.Context, _ Market, bars []Bar, instruments map[string]int64) (WriteResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.insertErr[bars[0].Symbol]; err != nil {
		return WriteResult{}, err
	}
	if f.inserted == nil {
		f.inserted = map[string][]Bar{}
		f.insertedIDs = map[string]int64{}
	}
	if id, ok := instruments[bars[0].Symbol]; ok {
		f.insertedIDs[bars[0].Symbol] = id
	}
	f.inserted[bars[0].Symbol] = append(f.inserted[bars[0].Symbol], bars...)
	result := f.result
	if result.Inserted == 0 && result.Differs == 0 && result.Same == 0 {
		result.Inserted = len(bars)
	}
	return result, nil
}
func (f *fakeStore) Rows(context.Context, Market, []string, string, string) ([]StoredBar, error) {
	return nil, nil
}
func (f *fakeStore) Close() {}

// at 2026-11-30 16:30 KST, the scheduled KR run.
var krRunAt = time.Date(2026, 11, 30, 7, 30, 0, 0, time.UTC)

func kr(symbol string) Target {
	return Target{Market: MarketKR, Symbol: symbol, Partition: PartitionKRX}
}

// KR is KIS only (hk 7495 owner scope): a KIS error fails the symbol and an
// empty answer writes nothing, even with a Toss reader wired (it serves the
// US lane only); the KST same-day cutoff drops the still-trading day.
func TestKRRunIsKISOnlyWithSameDayCutoff(t *testing.T) {
	samsung, hynix, naver := kr("005930"), kr("000660"), kr("035420")
	kis := &fakeKIS{
		kr:    map[string][]Bar{"005930": bars(samsung, SourceKIS, "2026-11-26", "2026-11-27", "2026-11-30")},
		krErr: map[string]error{"000660": ErrRateLimited},
	}
	toss := &fakeToss{rows: map[string][]Bar{
		"000660": bars(hynix, "", "2026-11-27"),
		"035420": bars(naver, "", "2026-11-27"),
	}}
	store := &fakeStore{}
	var shadow bytes.Buffer
	sink := NewJSONLSink(&shadow, "run-1")
	runner, err := NewRunner(Config{Market: MarketKR, Mode: ModeWrite, Store: store, Sink: sink, KIS: kis, Toss: toss,
		Now: func() time.Time { return krRunAt }})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := runner.Run(context.Background(), []Target{samsung, hynix, naver})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(toss.sources) != 0 {
		t.Fatalf("KR called Toss %d time(s)", len(toss.sources))
	}
	if summary.Status != "partial" || summary.ExitCode() != 3 || summary.FailedCount != 1 ||
		summary.FailedSymbols[0] != (Failure{Symbol: "000660", ErrorClass: "rate_limited"}) {
		t.Fatalf("summary %+v", summary)
	}
	if summary.FallbackCount != 0 || summary.InProgressDropped != 1 || summary.RowsFetched != 3 || summary.RowsKept != 2 {
		t.Fatalf("counts %+v", summary)
	}
	if summary.SourceCounts[SourceKIS] != 2 || len(summary.SourceCounts) != 1 {
		t.Fatalf("sources %v", summary.SourceCounts)
	}
	for symbol, written := range store.inserted {
		for _, bar := range written {
			if bar.Date >= "2026-11-30" {
				t.Fatalf("%s: the still-trading KST day was written", symbol)
			}
		}
	}
	if kis.krRun[0] != time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("run date %s", kis.krRun[0])
	}
	if summary.Write == nil || summary.Write.Inserted != 2 {
		t.Fatalf("write %+v", summary.Write)
	}
	sink.Flush()
	if lines := bytes.Count(shadow.Bytes(), []byte("\n")); lines != 2 || !bytes.Contains(shadow.Bytes(), []byte(`"run_id":"run-1"`)) {
		t.Fatalf("shadow lines %d: %s", lines, shadow.String())
	}
}

func TestKRNextMorningRunWritesThePreviousDay(t *testing.T) {
	target := kr("005930")
	kis := &fakeKIS{kr: map[string][]Bar{"005930": bars(target, SourceKIS, "2026-11-27", "2026-11-30")}}
	var shadow bytes.Buffer
	sink := NewJSONLSink(&shadow, "run-1")
	// 2026-12-01 07:10 KST, the confirm run.
	runner, err := NewRunner(Config{Market: MarketKR, Mode: ModeShadow, Sink: sink, KIS: kis,
		Now: func() time.Time { return time.Date(2026, 11, 30, 22, 10, 0, 0, time.UTC) }})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := runner.Run(context.Background(), []Target{target})
	if err != nil || summary.RowsKept != 2 || summary.InProgressDropped != 0 || summary.Write != nil {
		t.Fatalf("summary %+v err %v", summary, err)
	}
}

func TestKRFailsTheSymbolOnAKISError(t *testing.T) {
	kis := &fakeKIS{krErr: map[string]error{"005930": ErrRefused}}
	runner, _ := NewRunner(Config{Market: MarketKR, Mode: ModeDry, KIS: kis, Now: func() time.Time { return krRunAt }})
	summary, err := runner.Run(context.Background(), []Target{kr("005930")})
	if err != nil || summary.Status != "failed" || summary.ExitCode() != 1 {
		t.Fatalf("summary %+v err %v", summary, err)
	}
}

func TestRunRefusesAnotherMarketsTarget(t *testing.T) {
	runner, _ := NewRunner(Config{Market: MarketKR, Mode: ModeDry, KIS: &fakeKIS{}})
	if _, err := runner.Run(context.Background(), []Target{{Market: MarketUS, Symbol: "AAPL", Partition: "NASD"}}); err == nil {
		t.Fatal("a US target ran in a KR run")
	}
}

func TestInvalidTargetIsASymbolFailure(t *testing.T) {
	runner, _ := NewRunner(Config{Market: MarketKR, Mode: ModeDry, KIS: &fakeKIS{}})
	summary, err := runner.Run(context.Background(), []Target{{Market: MarketKR, Symbol: "005930", Partition: "NTX"}})
	if err != nil || summary.FailedSymbols[0].ErrorClass != "malformed_response" {
		t.Fatalf("summary %+v err %v", summary, err)
	}
}

func TestAssignedLaneMatchesPython(t *testing.T) {
	// int.from_bytes(sha256(symbol)[:8], "big") % 2, computed in Python.
	want := map[string]int{"AAPL": 1, "MSFT": 1, "NVDA": 0, "TSLA": 1, "BRK.B": 1, "SPY": 0}
	for symbol, lane := range want {
		if got := AssignedLane(symbol, 2); got != lane {
			t.Errorf("AssignedLane(%s) = %d, Python %d", symbol, got, lane)
		}
	}
}

func us(symbol string) Target { return Target{Market: MarketUS, Symbol: symbol, Partition: "NASD"} }

func TestUSRunUsesOneSourcePerSymbol(t *testing.T) {
	// Python lanes: kis first for NVDA and SPY; toss first for AAPL, MSFT,
	// TSLA and BRK.B (TestAssignedLaneMatchesPython).
	aapl, msft, nvda, tsla, brk, spy := us("AAPL"), us("MSFT"), us("NVDA"), us("TSLA"), us("BRK.B"), us("SPY")
	kis := &fakeKIS{
		us: map[string][]Bar{
			"NVDA": bars(nvda, SourceKIS, "2026-11-27"),
			"MSFT": bars(msft, SourceKIS, "2026-11-27"),
		},
		usErr: map[string]error{"BRK.B": ErrRefused},
	}
	toss := &fakeToss{
		rows: map[string][]Bar{
			"AAPL": bars(aapl, "", "2026-11-27"),
			"SPY":  bars(spy, "", "2026-11-27"),
		},
		err: map[string]error{"MSFT": ErrRateLimited},
	}
	yahoo := &fakeDaily{rows: map[string][]Bar{"TSLA": bars(tsla, SourceYahooFallback, "2026-11-27")},
		err: map[string]error{"BRK.B": ErrRefused}}
	store := &fakeStore{}
	runner, err := NewRunner(Config{Market: MarketUS, Mode: ModeWrite, Store: store, KIS: kis, Toss: toss, Yahoo: yahoo})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := runner.Run(context.Background(), []Target{aapl, brk, msft, nvda, spy, tsla})
	if err != nil {
		t.Fatal(err)
	}
	sources := map[string]string{}
	for symbol, written := range store.inserted {
		for _, bar := range written {
			if prior, ok := sources[symbol]; ok && prior != bar.Source {
				t.Fatalf("%s mixed sources %s and %s in one run", symbol, prior, bar.Source)
			}
			sources[symbol] = bar.Source
		}
	}
	want := map[string]string{
		"NVDA": SourceKIS,           // assigned kis
		"SPY":  SourceTossFallback,  // kis empty, then toss
		"AAPL": SourceTossFallback,  // assigned toss: labelled toss_fallback even first
		"MSFT": SourceKIS,           // toss error, then kis
		"TSLA": SourceYahooFallback, // toss empty, kis empty, yahoo
	}
	if len(sources) != len(want) {
		t.Fatalf("written symbols %v", sources)
	}
	for symbol, source := range want {
		if sources[symbol] != source {
			t.Errorf("%s source = %q, want %q", symbol, sources[symbol], source)
		}
	}
	// BRK.B: toss empty, kis error, yahoo error: the yahoo error is reported.
	if summary.FailedCount != 1 || summary.FailedSymbols[0] != (Failure{Symbol: "BRK.B", ErrorClass: "fetch_error"}) {
		t.Fatalf("failures %+v", summary.FailedSymbols)
	}
	// fallback_used with rows: SPY, MSFT (second lane) and TSLA (yahoo).
	if summary.FallbackCount != 3 || summary.Status != "partial" {
		t.Fatalf("summary %+v", summary)
	}
	if summary.LaneCounts["kis"] != (LaneCount{Attempted: 5, Rows: 2, Empty: 2, Errors: 1}) {
		t.Fatalf("kis lane %+v", summary.LaneCounts["kis"])
	}
	if summary.LaneCounts["toss"] != (LaneCount{Attempted: 5, Rows: 2, Empty: 2, Errors: 1}) {
		t.Fatalf("toss lane %+v", summary.LaneCounts["toss"])
	}
	if summary.LaneFallbacks["kis"] != 3 || summary.LaneFallbacks["toss"] != 1 {
		t.Fatalf("lane fallbacks %v", summary.LaneFallbacks)
	}
}

func TestUSNoDataFromAllSourcesIsSkipped(t *testing.T) {
	runner, _ := NewRunner(Config{Market: MarketUS, Mode: ModeDry, KIS: &fakeKIS{}, Yahoo: &fakeDaily{}})
	summary, err := runner.Run(context.Background(), []Target{us("AAPL")})
	if err != nil || summary.Status != "ok" || summary.Skipped != 1 || summary.FailedCount != 0 || summary.FallbackCount != 1 {
		t.Fatalf("summary %+v err %v", summary, err)
	}
}

func TestUSChunksPastOneHundred(t *testing.T) {
	kis := &fakeKIS{us: map[string][]Bar{}}
	var targets []Target
	for index := range 250 {
		target := us(fmt.Sprintf("S%03d", index))
		targets = append(targets, target)
		kis.us[target.Symbol] = bars(target, SourceKIS, "2026-11-27")
	}
	runner, _ := NewRunner(Config{Market: MarketUS, Mode: ModeDry, KIS: kis, Yahoo: &fakeDaily{},
		USLanes: []*Lane{{Name: "kis", Source: SourceKIS, Concurrency: 10, Fetch: kis.USDaily}}})
	summary, err := runner.Run(context.Background(), targets)
	if err != nil || summary.RowsKept != 250 || summary.Status != "ok" || summary.ExitCode() != 0 {
		t.Fatalf("summary %+v err %v", summary, err)
	}
}

func crypto(symbol string) Target {
	partition, _ := UpbitPartition(symbol)
	return Target{Market: MarketCrypto, Symbol: symbol, Partition: partition}
}

// A KRW target with a closed bar and no crypto_instruments row is seeded
// before its bars (base asset = the part after KRW-), and the bars carry the
// seeded id. An existing row is never seeded again.
func TestCryptoWriteSeedsAMissingUpbitInstrument(t *testing.T) {
	btc, dia := crypto("KRW-BTC"), crypto("KRW-DIA")
	upbit := &fakeDaily{rows: map[string][]Bar{
		"KRW-BTC": bars(btc, SourceUpbit, "2026-12-23"),
		"KRW-DIA": bars(dia, SourceUpbit, "2026-12-23", "2026-12-24"),
	}}
	store := &fakeStore{instruments: map[string]int64{"KRW-BTC": 1}}
	runner, _ := NewRunner(Config{Market: MarketCrypto, Mode: ModeWrite, Store: store, Upbit: upbit})
	summary, err := runner.Run(context.Background(), []Target{btc, dia})
	if err != nil || summary.Status != "ok" || summary.ExitCode() != 0 {
		t.Fatalf("summary %+v err %v", summary, err)
	}
	if len(store.upbitSeeded) != 1 || store.upbitSeeded["KRW-DIA"] != "DIA" {
		t.Fatalf("seeds %v; only KRW-DIA, base DIA, may be seeded", store.upbitSeeded)
	}
	if summary.Write == nil || summary.Write.InstrumentsSeeded != 1 || summary.Write.Inserted != 3 {
		t.Fatalf("write %+v", summary.Write)
	}
	if len(store.inserted["KRW-DIA"]) != 2 || len(store.inserted["KRW-BTC"]) != 1 {
		t.Fatalf("inserted %v", store.inserted)
	}
	if store.insertedIDs["KRW-DIA"] != 2001 || store.insertedIDs["KRW-BTC"] != 1 {
		t.Fatalf("bars written with ids %v", store.insertedIDs)
	}
}

// Dry and shadow runs never reach the database: no seed, whatever the
// target's instrument state.
func TestCryptoNonWriteModesNeverSeed(t *testing.T) {
	dia := crypto("KRW-DIA")
	upbit := &fakeDaily{rows: map[string][]Bar{"KRW-DIA": bars(dia, SourceUpbit, "2026-12-24")}}
	for _, mode := range []Mode{ModeDry, ModeShadow} {
		store := &fakeStore{}
		cfg := Config{Market: MarketCrypto, Mode: mode, Store: store, Upbit: upbit}
		if mode == ModeShadow {
			cfg.Sink = NewJSONLSink(&bytes.Buffer{}, "run-1")
		}
		runner, err := NewRunner(cfg)
		if err != nil {
			t.Fatal(err)
		}
		summary, err := runner.Run(context.Background(), []Target{dia})
		if err != nil || summary.Status != "ok" || summary.Write != nil {
			t.Fatalf("%s: summary %+v err %v", mode, summary, err)
		}
		if len(store.upbitSeeded) != 0 || len(store.inserted) != 0 {
			t.Fatalf("%s wrote: seeds %v inserted %v", mode, store.upbitSeeded, store.inserted)
		}
	}
}

// A target without a row and without a closed bar is not seeded.
func TestCryptoWithoutAClosedBarIsNotSeeded(t *testing.T) {
	dia := crypto("KRW-DIA")
	upbit := &fakeDaily{rows: map[string][]Bar{}}
	store := &fakeStore{}
	runner, _ := NewRunner(Config{Market: MarketCrypto, Mode: ModeWrite, Store: store, Upbit: upbit})
	summary, err := runner.Run(context.Background(), []Target{dia})
	if err != nil || summary.Status != "ok" || len(store.upbitSeeded) != 0 || summary.Write.InstrumentsSeeded != 0 {
		t.Fatalf("summary %+v seeds %v err %v", summary, store.upbitSeeded, err)
	}
}

// A seed the database refuses fails only that symbol; the others are written.
func TestCryptoSeedErrorFailsOnlyThatSymbol(t *testing.T) {
	btc, eth, dia := crypto("KRW-BTC"), crypto("KRW-ETH"), crypto("KRW-DIA")
	upbit := &fakeDaily{rows: map[string][]Bar{
		"KRW-BTC": bars(btc, SourceUpbit, "2026-12-24"),
		"KRW-ETH": bars(eth, SourceUpbit, "2026-12-24"),
		"KRW-DIA": bars(dia, SourceUpbit, "2026-12-24"),
	}}
	store := &fakeStore{
		instruments: map[string]int64{"KRW-BTC": 1},
		upbitErr:    map[string]error{"KRW-ETH": &pgconn.PgError{Code: "42501"}},
	}
	runner, _ := NewRunner(Config{Market: MarketCrypto, Mode: ModeWrite, Store: store, Upbit: upbit})
	summary, err := runner.Run(context.Background(), []Target{btc, eth, dia})
	if err != nil || summary.Status != "partial" || summary.ExitCode() != 3 {
		t.Fatalf("summary %+v err %v", summary, err)
	}
	if len(summary.FailedSymbols) != 1 || summary.FailedSymbols[0] != (Failure{Symbol: "KRW-ETH", ErrorClass: "fetch_error"}) {
		t.Fatalf("failed symbols %+v", summary.FailedSymbols)
	}
	if len(store.inserted["KRW-ETH"]) != 0 || len(store.inserted["KRW-BTC"]) != 1 || len(store.inserted["KRW-DIA"]) != 1 {
		t.Fatalf("inserted %v", store.inserted)
	}
	if summary.Write.InstrumentsSeeded != 1 {
		t.Fatalf("instruments_seeded %d, want 1 (KRW-DIA)", summary.Write.InstrumentsSeeded)
	}
}

// A lost connection during a seed is job-wide, like any other write.
func TestCryptoSeedConnectionFailureStopsTheRun(t *testing.T) {
	dia := crypto("KRW-DIA")
	upbit := &fakeDaily{rows: map[string][]Bar{"KRW-DIA": bars(dia, SourceUpbit, "2026-12-24")}}
	store := &fakeStore{upbitErr: map[string]error{"KRW-DIA": &pgconn.PgError{Code: "08006"}}}
	runner, _ := NewRunner(Config{Market: MarketCrypto, Mode: ModeWrite, Store: store, Upbit: upbit})
	summary, err := runner.Run(context.Background(), []Target{dia})
	if err == nil || summary.Status != "failed" || len(store.inserted) != 0 {
		t.Fatalf("summary %+v err %v inserted %v", summary, err, store.inserted)
	}
}

func TestCryptoPartitionMustBeCanonical(t *testing.T) {
	runner, _ := NewRunner(Config{Market: MarketCrypto, Mode: ModeDry, Upbit: &fakeDaily{}})
	summary, _ := runner.Run(context.Background(), []Target{{Market: MarketCrypto, Symbol: "KRW-BTC", Partition: "upbit_usdt"}})
	if summary.FailedCount != 1 {
		t.Fatalf("a non-canonical partition ran: %+v", summary)
	}
	for _, symbol := range []string{"BTC", "BTC-KRW", "KRW-", "KRW-BT-C", "EUR-BTC"} {
		if _, err := UpbitPartition(symbol); err == nil {
			t.Errorf("UpbitPartition(%q) accepted", symbol)
		}
	}
}

func TestCryptoTargetRequiresCanonicalUpbitMarketCode(t *testing.T) {
	for _, tc := range []struct {
		symbol string
		valid  bool
	}{
		{symbol: "krw-dia"},
		{symbol: "Krw-DIA"},
		{symbol: "KRW-dia"},
		{symbol: "KRW-DIA", valid: true},
		{symbol: "KRW-BTC", valid: true},
		{symbol: "USDT-BTC", valid: true},
	} {
		t.Run(tc.symbol, func(t *testing.T) {
			partition, err := UpbitPartition(tc.symbol)
			if err != nil {
				t.Fatal(err)
			}
			err = (Target{Market: MarketCrypto, Symbol: tc.symbol, Partition: partition}).Validate()
			if tc.valid && err != nil {
				t.Fatalf("Validate() error = %v, want nil", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("Validate() accepted a non-canonical Upbit market code")
			}
			if !tc.valid && !strings.Contains(err.Error(), "대문자 업비트 마켓 코드") {
				t.Fatalf("Validate() error = %q, want message naming the upper-case Upbit market code rule in Korean", err)
			}
		})
	}
}

func TestCryptoWriteRefusesLowerCaseTargetBeforeFetchOrWrite(t *testing.T) {
	target := crypto("krw-dia")
	upbit := &fakeDaily{rows: map[string][]Bar{target.Symbol: bars(target, SourceUpbit, "2026-12-24")}}
	store := &fakeStore{}
	runner, err := NewRunner(Config{Market: MarketCrypto, Mode: ModeWrite, Store: store, Upbit: upbit})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := runner.Run(context.Background(), []Target{target})
	if err != nil {
		t.Fatal(err)
	}
	if len(upbit.called) != 0 || len(store.upbitSeeded) != 0 || len(store.inserted) != 0 {
		t.Fatalf("lower-case target reached fetch or write: fetches %v seeds %v inserts %v", upbit.called, store.upbitSeeded, store.inserted)
	}
	if summary.FailedCount != 1 || summary.FailedSymbols[0].Symbol != target.Symbol {
		t.Fatalf("lower-case target not reported as failed: %+v", summary.FailedSymbols)
	}
}

func TestSeedUpbitRefusesLowerCaseSymbolWithoutStoreCall(t *testing.T) {
	store := &fakeStore{}
	runner, err := NewRunner(Config{Market: MarketCrypto, Mode: ModeWrite, Store: store, Upbit: &fakeDaily{}})
	if err != nil {
		t.Fatal(err)
	}
	err = runner.seedUpbit(context.Background(), crypto("krw-dia"), map[string]int64{})
	if !errors.Is(err, ErrNotSeeded) {
		t.Fatalf("seedUpbit() error = %v, want ErrNotSeeded", err)
	}
	if len(store.upbitSeeded) != 0 || len(store.upbitErr) != 0 {
		t.Fatalf("seedUpbit called the store: seeds %v errors %v", store.upbitSeeded, store.upbitErr)
	}
}

func TestWriteResultsAccumulate(t *testing.T) {
	target := kr("005930")
	kis := &fakeKIS{kr: map[string][]Bar{"005930": bars(target, SourceKIS, "2026-11-26", "2026-11-27")}}
	store := &fakeStore{result: WriteResult{Inserted: 1, Differs: 1, PythonWouldChange: 1, DifferingDates: []string{"2026-11-26"}}}
	runner, _ := NewRunner(Config{Market: MarketKR, Mode: ModeWrite, Store: store, KIS: kis, Now: func() time.Time { return krRunAt }})
	summary, err := runner.Run(context.Background(), []Target{target})
	if err != nil || summary.Write.Inserted != 1 || summary.Write.Differs != 1 || summary.Write.PythonWouldChange != 1 {
		t.Fatalf("summary %+v err %v", summary.Write, err)
	}
}

func TestJobWideDatabaseFailureStopsTheRun(t *testing.T) {
	first, second := kr("000660"), kr("005930")
	kis := &fakeKIS{kr: map[string][]Bar{
		"000660": bars(first, SourceKIS, "2026-11-27"),
		"005930": bars(second, SourceKIS, "2026-11-27"),
	}}
	store := &fakeStore{insertErr: map[string]error{"000660": errors.New("connection reset")}}
	runner, _ := NewRunner(Config{Market: MarketKR, Mode: ModeWrite, Store: store, KIS: kis, Now: func() time.Time { return krRunAt }})
	summary, err := runner.Run(context.Background(), []Target{first, second})
	if err == nil || len(store.inserted) != 0 {
		t.Fatalf("err %v inserted %v; a dropped database must stop the job", err, store.inserted)
	}
	// No symbol-local failure was recorded, yet the job failed: the status
	// must say so rather than "ok".
	if summary.Status != "failed" || summary.ExitCode() != 1 {
		t.Fatalf("status %q after a job-wide failure", summary.Status)
	}
}

func TestNewRunnerRefusesIncompleteConfiguration(t *testing.T) {
	for name, cfg := range map[string]Config{
		"off":             {Market: MarketKR, Mode: ModeOff, KIS: &fakeKIS{}},
		"write no store":  {Market: MarketKR, Mode: ModeWrite, KIS: &fakeKIS{}},
		"shadow no sink":  {Market: MarketKR, Mode: ModeShadow, KIS: &fakeKIS{}},
		"us no yahoo":     {Market: MarketUS, Mode: ModeDry, KIS: &fakeKIS{}},
		"crypto no upbit": {Market: MarketCrypto, Mode: ModeDry},
	} {
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
