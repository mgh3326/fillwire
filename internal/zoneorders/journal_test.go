package zoneorders

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

func TestTornLastLineIsCutAndReported(t *testing.T) {
	id := clientOrderID("z", Entry1, 1)
	whole := lines(t, claimLine(t, "z", Entry1, 1, "1"), acceptedLine(id, 7))
	for name, c := range map[string]struct{ whole, torn []byte }{
		"after whole lines": {whole, []byte(`{"seq":3,"at":"2026-01-02T03:04:05Z","kind":"fi`)},
		"complete JSON without a newline": {whole,
			bytes.TrimSuffix(lines(t, record{Kind: kindTornTail, Bytes: 1}), []byte("\n"))},
		"the only line": {nil, []byte(`{"seq":1,`)},
	} {
		t.Run(name, func(t *testing.T) {
			dir := writeJournal(t, append(bytes.Clone(c.whole), c.torn...))
			m := openManager(t, dir, &fake{}, &testClock{now: start})
			data := readFile(t, dir)
			if !bytes.HasPrefix(data, c.whole) {
				t.Fatalf("earlier lines changed: %q", data)
			}
			records := readLines(t, dir)
			last := records[len(records)-1]
			if last.Kind != kindTornTail || last.Bytes != len(c.torn) || !last.At.Equal(start) {
				t.Fatalf("last line %+v, want torn_tail of %d bytes", last, len(c.torn))
			}
			// The repaired file opens again with nothing more to cut.
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			openManager(t, dir, &fake{}, &testClock{now: start})
			if !bytes.Equal(readFile(t, dir), data) {
				t.Fatal("a second open changed a whole file")
			}
		})
	}
}

func TestOpenRefusesAndLeavesTheFile(t *testing.T) {
	entry := clientOrderID("z", Entry1, 1)
	exit := clientOrderID("z", Exit, 1)
	claim := claimLine(t, "z", Entry1, 1, "1")
	accepted := acceptedLine(entry, 7)
	bought := fillsLine(t, entry, fill(t, 1, "1", "0", "USDT"))
	done := doneLine(t, entry, "FILLED", "1")
	note := record{Kind: kindNote, Zone: "z", Key: "k", Note: json.RawMessage(`1`)}
	wrongID := claim
	wrongID.ClientOrderID = "zn1-00000000000000000000000000000000"
	wrongSide := claim
	wrongSide.Side = "SELL"

	good := lines(t, claim, accepted, bought, done)
	// The gap and the repeat are on the last line, so no later line trips them.
	gap := bytes.Replace(good, []byte(`{"seq":4,`), []byte(`{"seq":5,`), 1)
	repeated := bytes.Replace(good, []byte(`{"seq":4,`), []byte(`{"seq":3,`), 1)
	noFirst := good[bytes.IndexByte(good, '\n')+1:]
	damaged := bytes.Replace(good, []byte(`"kind":"accepted"`), []byte(`"kind":"accepted`), 1)
	unknownField := bytes.Replace(good, []byte(`"kind":"accepted"`), []byte(`"kind":"accepted","x":1`), 1)
	twoValues := bytes.Replace(good, []byte("}\n"), []byte("} {}\n"), 1)
	noTime := bytes.Replace(good, []byte(`"at":"2026-01-02T03:04:05Z",`), nil, 1)
	blank := bytes.Replace(good, []byte("}\n"), []byte("}\n\n"), 1)

	cases := map[string][]byte{
		"damaged middle line":         damaged,
		"seq gap":                     gap,
		"seq repeated":                repeated,
		"seq not starting at one":     noFirst,
		"unknown field":               unknownField,
		"two values on a line":        twoValues,
		"line without a time":         noTime,
		"blank line":                  blank,
		"unknown kind":                lines(t, claim, orderLine("sent", entry)),
		"result without a claim":      lines(t, accepted),
		"accepted after rejected":     lines(t, claim, orderLine(StateRejected, entry), accepted),
		"claimed to absent":           lines(t, claim, orderLine(StateAbsent, entry)),
		"accepted twice":              lines(t, claim, accepted, accepted),
		"not_sent after uncertain":    lines(t, claim, orderLine(StateUncertain, entry), orderLine(StateNotSent, entry)),
		"accepted without an id":      lines(t, claim, orderLine(StateAccepted, entry)),
		"fills before accepted":       lines(t, claim, bought),
		"fills after done":            lines(t, claim, accepted, bought, done, fillsLine(t, entry, fill(t, 2, "1", "0", "USDT"))),
		"repeated trade id":           lines(t, claim, accepted, fillsLine(t, entry, fill(t, 1, "0.5", "0", "USDT")), fillsLine(t, entry, fill(t, 1, "0.5", "0", "USDT"))),
		"fills above the quantity":    lines(t, claim, accepted, fillsLine(t, entry, fill(t, 1, "2", "0", "USDT"))),
		"done before accepted":        lines(t, claim, doneLine(t, entry, "CANCELED", "0")),
		"done without its fills":      lines(t, claim, accepted, done),
		"done with an open status":    lines(t, claim, accepted, doneLine(t, entry, "NEW", "0")),
		"wrong client order id":       lines(t, wrongID),
		"entry leg that sells":        lines(t, wrongSide),
		"skipped attempt":             lines(t, claimLine(t, "z", Entry1, 2, "1")),
		"claim beside a claim":        lines(t, claim, claimLine(t, "z", Entry2, 1, "1")),
		"second entry":                lines(t, claim, accepted, bought, done, claimLine(t, "z", Entry1, 2, "1")),
		"exit above the held":         lines(t, claim, accepted, bought, done, claimLine(t, "z", Exit, 1, "2")),
		"note rewritten":              lines(t, note, note),
		"torn_tail without a count":   lines(t, record{Kind: kindTornTail}),
		"not a JSON object at all":    []byte("hello\n"),
		"open exit beside an exit":    lines(t, claim, accepted, bought, done, claimLine(t, "z", Exit, 1, "0.5"), acceptedLine(exit, 8), claimLine(t, "z", Exit, 2, "0.5")),
		"claim of another symbol":     bytes.Replace(lines(t, claim, accepted, bought, done, claimLine(t, "z", Exit, 1, "1")), []byte(`"BTCUSDT","side":"SELL"`), []byte(`"ETHUSDT","side":"SELL"`), 1),
		"client order id of no order": lines(t, claim, orderLine(StateUncertain, exit)),
	}
	// The unchanged file is good, so each case fails for its own change.
	openManager(t, writeJournal(t, good), &fake{}, &testClock{now: start})
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if bytes.Equal(data, good) {
				t.Fatal("the case did not change the good journal")
			}
			// A torn tail must not be cut from a file that does not replay.
			data = append(bytes.Clone(data), `{"seq":`...)
			dir := writeJournal(t, data)
			m, err := Open(dir, &fake{}, nil)
			if !errors.Is(err, ErrCorruptJournal) {
				if err == nil {
					_ = m.Close()
				}
				t.Fatalf("Open: %v, want ErrCorruptJournal", err)
			}
			if got := readFile(t, dir); !bytes.Equal(got, data) {
				t.Fatalf("file changed to %q", got)
			}
		})
	}
}

func TestReplayOfExitClaimsAfterThreeFailures(t *testing.T) {
	entry := clientOrderID("z", Entry1, 1)
	at := func(d time.Duration, r record) record {
		r.At = start.Add(d)
		return r
	}
	// Three exit claims, each rejected half a minute after it was made: the
	// latest failure is at failed, long after its claim.
	const failed = 150 * time.Second
	threeFailures := []record{
		claimLine(t, "z", Entry1, 1, "1"), acceptedLine(entry, 7),
		fillsLine(t, entry, fill(t, 1, "1", "0", "USDT")), doneLine(t, entry, "FILLED", "1"),
	}
	for attempt := 1; attempt <= 3; attempt++ {
		claimed := time.Duration(attempt-1) * time.Minute
		threeFailures = append(threeFailures,
			at(claimed, claimLine(t, "z", Exit, attempt, "1")),
			at(claimed+30*time.Second, orderLine(StateRejected, clientOrderID("z", Exit, attempt))))
	}
	// with appends a fourth claim made at fourth, then more lines.
	with := func(fourth time.Duration, more ...record) []byte {
		records := append(slices.Clone(threeFailures), at(fourth, claimLine(t, "z", Exit, 4, "1")))
		return lines(t, append(records, more...)...)
	}
	const fourthFailed = failed + 2*time.Minute
	fourthFailure := at(fourthFailed, orderLine(StateNotSent, clientOrderID("z", Exit, 4)))
	fifth := func(d time.Duration) record { return at(d, claimLine(t, "z", Exit, 5, "1")) }

	for name, data := range map[string][]byte{
		"the fourth a minute after": with(failed + time.Minute),
		"the fifth a minute after":  with(failed+time.Minute, fourthFailure, fifth(fourthFailed+time.Minute)),
		"the fourth much later":     with(failed + 24*time.Hour),
	} {
		t.Run(name, func(t *testing.T) {
			openManager(t, writeJournal(t, data), &fake{}, &testClock{now: start})
		})
	}
	for name, data := range map[string][]byte{
		"the fourth too soon":           with(failed + 59999*time.Millisecond),
		"the fourth before the failure": with(failed - time.Second),
		"the fifth too soon":            with(failed+time.Minute, fourthFailure, fifth(fourthFailed+59999*time.Millisecond)),
	} {
		t.Run(name, func(t *testing.T) {
			dir := writeJournal(t, data)
			m, err := Open(dir, &fake{}, nil)
			if err == nil {
				_ = m.Close()
			}
			if !errors.Is(err, ErrCorruptJournal) || !errors.Is(err, ErrThreeFailures) {
				t.Fatalf("Open: %v, want ErrCorruptJournal for ErrThreeFailures", err)
			}
			if !bytes.Equal(readFile(t, dir), data) {
				t.Fatal("the file changed")
			}
		})
	}
}

func TestSecondOpenFailsWhileTheFirstIsOpen(t *testing.T) {
	dir := t.TempDir()
	clock := &testClock{now: start}
	first := openManager(t, dir, &fake{}, clock)
	if _, err := Open(dir, &fake{}, clock.Now); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Open: %v, want ErrLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	openManager(t, dir, &fake{}, clock)
}

func TestJournalModeAndTimes(t *testing.T) {
	dir := writeJournal(t, nil)
	if err := os.Chmod(journalPath(dir), 0o644); err != nil {
		t.Fatal(err)
	}
	m := openManager(t, dir, &fake{}, &testClock{now: start.In(time.FixedZone("KST", 9*3600))})
	if err := m.Note("z", "k", json.RawMessage(`1`)); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(journalPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v, want 0600", info.Mode().Perm())
	}
	if !strings.Contains(string(readFile(t, dir)), `"at":"2026-01-02T03:04:05Z"`) {
		t.Fatalf("time is not UTC: %s", readFile(t, dir))
	}
}

func TestOpenNeedsAnExistingDirectory(t *testing.T) {
	if _, err := Open(t.TempDir()+"/missing", &fake{}, nil); err == nil {
		t.Fatal("Open made a journal in a directory that did not exist")
	}
}

func TestNotesSurviveAReopen(t *testing.T) {
	dir := t.TempDir()
	clock := &testClock{now: start}
	m := openManager(t, dir, &fake{}, clock)
	content := json.RawMessage(" { \"why\": \"<a&b>\u2028\", \"n\": 1.50 } ")
	if err := m.Note("zone", "entry", content); err != nil {
		t.Fatal(err)
	}
	written := readFile(t, dir)
	same := func(m *Manager) {
		t.Helper()
		for _, c := range []json.RawMessage{content, json.RawMessage("{\n\"why\":\"<a&b>\u2028\",\"n\":1.50}")} {
			if err := m.Note("zone", "entry", c); err != nil {
				t.Fatalf("same content: %v", err)
			}
		}
		if err := m.Note("zone", "entry", json.RawMessage(`{"why":"<a&b>","n":1.5}`)); !errors.Is(err, ErrNoteConflict) {
			t.Fatalf("other content: %v, want ErrNoteConflict", err)
		}
		if !bytes.Equal(readFile(t, dir), written) {
			t.Fatal("a repeated note wrote a line")
		}
	}
	same(m)
	stored, ok := m.ReadNote("zone", "entry")
	if !ok {
		t.Fatal("note is missing")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openManager(t, dir, &fake{}, clock)
	again, ok := reopened.ReadNote("zone", "entry")
	if !ok || !bytes.Equal(again, stored) {
		t.Fatalf("after reopen %q, want %q", again, stored)
	}
	var value struct {
		Why string  `json:"why"`
		N   float64 `json:"n"`
	}
	if err := json.Unmarshal(again, &value); err != nil || value.Why != "<a&b>\u2028" || value.N != 1.5 {
		t.Fatalf("note %q: %v", again, err)
	}
	same(reopened)
	// The same key in another zone is another note.
	if err := reopened.Note("other", "entry", json.RawMessage(`2`)); err != nil {
		t.Fatal(err)
	}
	if _, ok := reopened.ReadNote("zone", "exit"); ok {
		t.Fatal("read a note that was never written")
	}
}

func TestNoteRefusesBadInput(t *testing.T) {
	dir := t.TempDir()
	m := openManager(t, dir, &fake{}, &testClock{now: start})
	for name, c := range map[string]struct {
		zone, key string
		content   string
	}{
		"empty zone":    {"", "k", `1`},
		"long zone":     {strings.Repeat("z", 121), "k", `1`},
		"bad zone text": {"z\xff", "k", `1`},
		"empty key":     {"z", "", `1`},
		"bad key text":  {"z", "k\xff", `1`},
		"not JSON":      {"z", "k", `{`},
		"two values":    {"z", "k", `1 2`},
		"empty content": {"z", "k", ``},
		"bad UTF-8":     {"z", "k", "\"\xff\""},
	} {
		if err := m.Note(c.zone, c.key, json.RawMessage(c.content)); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: %v, want ErrInvalidRequest", name, err)
		}
	}
	if len(readFile(t, dir)) != 0 {
		t.Fatal("a refused note wrote a line")
	}
}

func TestAClosedManagerDoesNothing(t *testing.T) {
	dir := t.TempDir()
	ex := &fake{}
	next := int64(0)
	ex.place = accepts(&next)
	m := openManager(t, dir, ex, &testClock{now: start})
	o, err := m.Place(ctx, binancespotdemo.Filters{}, request(t, "z", Entry1, "1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	ex.seen()
	before := readFile(t, dir)
	_, errPlace := m.Place(ctx, binancespotdemo.Filters{}, request(t, "y", Entry1, "1"))
	_, errRefresh := m.Refresh(ctx, o.ClientOrderID)
	_, errCancel := m.Cancel(ctx, o.ClientOrderID)
	for i, err := range []error{errPlace, errRefresh, errCancel, m.Note("z", "k", json.RawMessage(`1`))} {
		if !errors.Is(err, ErrClosed) {
			t.Errorf("operation %d: %v, want ErrClosed", i, err)
		}
	}
	if calls := ex.seen(); len(calls) != 0 || !bytes.Equal(before, readFile(t, dir)) {
		t.Errorf("a closed manager acted: %v", calls)
	}
}

func TestZonesListsNotedAndClaimedZones(t *testing.T) {
	dir, clock := t.TempDir(), &testClock{now: start}
	var next int64
	m := openManager(t, dir, &fake{place: accepts(&next)}, clock)
	if got := m.Zones(); len(got) != 0 {
		t.Fatalf("zones of an empty journal: %v", got)
	}
	note := func(zone, key string) {
		t.Helper()
		if err := m.Note(zone, key, json.RawMessage(`1`)); err != nil {
			t.Fatal(err)
		}
	}
	place := func(zone string) {
		t.Helper()
		if _, err := m.Place(context.Background(), binancespotdemo.Filters{Symbol: "BTCUSDT"}, Request{
			Zone: zone, Leg: Entry1, Symbol: "BTCUSDT", Side: binancespotdemo.Buy,
			Price: dec(t, "100"), Quantity: dec(t, "1"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// In journal order, whether the zone's first line is a note or a claim, and
	// each zone once. "noted" never has an order.
	note("noted", "admitted")
	place("claimed")
	note("noted", "declined")
	note("claimed", "admitted")
	place("claimed-after-note")

	want := []string{"noted", "claimed", "claimed-after-note"}
	got := m.Zones()
	if !slices.Equal(got, want) {
		t.Fatalf("zones %v, want %v", got, want)
	}
	got[0] = "changed"
	if again := m.Zones(); !slices.Equal(again, want) {
		t.Fatalf("zones after changing the result: %v", again)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if reopened := openManager(t, dir, &fake{}, clock).Zones(); !slices.Equal(reopened, want) {
		t.Fatalf("zones after a reopen %v, want %v", reopened, want)
	}
}
