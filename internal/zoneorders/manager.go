package zoneorders

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

// Manager sends and follows the orders of one journal directory. It is safe for
// concurrent use. Resolve, Refresh and Cancel hold its lock while they call the
// exchange, so one order is not reconciled twice at once. Place holds it only
// to write the claim and the answer.
type Manager struct {
	client Client
	now    func() time.Time

	mu      sync.Mutex // guards journal and book
	journal journal
	book    book
}

// Open reads and locks the journal in dir, an existing directory, and creates
// the journal file when there is none. now stamps every line; nil is time.Now.
func Open(dir string, client Client, now func() time.Time) (*Manager, error) {
	return OpenChecked(dir, client, now, nil)
}

// OpenChecked runs check with the locked, replayed journal before creating or
// repairing files. hasOrders includes claims without results. On a first open
// the directory lock serializes checks and creation of the journal inode.
func OpenChecked(dir string, client Client, now func() time.Time, check func(hasOrders bool) error) (*Manager, error) {
	if client == nil {
		return nil, errors.New("zoneorders: no client")
	}
	if now == nil {
		now = time.Now
	}
	directory, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer directory.Close()
	if err := lock(directory); err != nil {
		return nil, err
	}

	m := &Manager{client: client, now: now, book: newBook()}
	file, err := openJournal(dir, false)
	missing := errors.Is(err, os.ErrNotExist)
	var end, torn int
	if !missing {
		if err != nil {
			return nil, err
		}
		end, torn, err = m.replay(file)
		if err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	if check != nil {
		if err := check(len(m.book.orders) != 0); err != nil {
			if file != nil {
				_ = file.Close()
			}
			return nil, err
		}
	}
	if missing {
		file, err = openJournal(dir, true)
		if err != nil {
			return nil, err
		}
	}
	m.journal.file = file
	if err := m.recover(dir, file, end, torn); err != nil {
		_ = file.Close()
		return nil, err
	}
	return m, nil
}

// replay builds the order book from complete lines without changing the file.
func (m *Manager) replay(file *os.File) (end, torn int, err error) {
	data, err := io.ReadAll(file)
	if err != nil {
		return 0, 0, fmt.Errorf("%w: %w", ErrCorruptJournal, err)
	}
	end = bytes.LastIndexByte(data, '\n') + 1
	for i, line := range bytes.SplitAfter(data[:end], []byte{'\n'}) {
		if len(line) == 0 {
			break // after the last newline
		}
		r, err := decodeLine(line)
		if err == nil {
			err = m.book.check(r)
		}
		if err != nil {
			return 0, 0, fmt.Errorf("%w: line %d: %w", ErrCorruptJournal, i+1, err)
		}
		m.book.apply(r)
	}
	return end, len(data) - end, nil
}

// recover cuts a torn last line and marks claims without results uncertain.
func (m *Manager) recover(dir string, file *os.File, end, torn int) error {
	if err := file.Chmod(0o600); err != nil {
		return fmt.Errorf("zoneorders: journal mode: %w", err)
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	if torn > 0 {
		if err := file.Truncate(int64(end)); err != nil {
			return fmt.Errorf("zoneorders: cut the torn line: %w", err)
		}
		if err := file.Sync(); err != nil {
			return fmt.Errorf("zoneorders: cut the torn line: %w", err)
		}
		if err := m.record(record{Kind: kindTornTail, Bytes: torn}); err != nil {
			return err
		}
	}
	for _, o := range m.book.orders {
		if o.State != StateClaimed {
			continue
		}
		if err := m.record(record{Kind: string(StateUncertain), ClientOrderID: o.ClientOrderID,
			Reason: "no result was recorded before the journal was opened"}); err != nil {
			return err
		}
	}
	return nil
}

// Close releases the journal and its lock. A closed Manager writes nothing and,
// except for a Place already under way, calls nothing.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if errors.Is(m.journal.failed, ErrClosed) {
		return nil
	}
	m.journal.failed = ErrClosed
	return m.journal.file.Close()
}

// record appends one line and applies it. A line that a replay would refuse is
// never written: r is checked before it is encoded, which would replace text
// that is not UTF-8, and the state takes the line as it reads back. The caller
// holds mu.
func (m *Manager) record(r record) error {
	if m.journal.failed != nil {
		return m.journal.failed
	}
	r.Seq, r.At = m.book.seq+1, m.now().UTC()
	if err := m.book.check(r); err != nil {
		return err
	}
	line, err := encodeLine(r)
	if err != nil {
		return fmt.Errorf("zoneorders: encode %s line: %w", r.Kind, err)
	}
	written, err := decodeLine(line)
	if err != nil {
		return fmt.Errorf("zoneorders: encode %s line: %w", r.Kind, err)
	}
	if err := m.journal.append(line); err != nil {
		return err
	}
	m.book.apply(written)
	return nil
}

// Orders lists every order of the journal in claim order.
func (m *Manager) Orders() []Order {
	m.mu.Lock()
	defer m.mu.Unlock()
	orders := make([]Order, len(m.book.orders))
	for i, o := range m.book.orders {
		orders[i] = o.clone()
	}
	return orders
}

// Zones lists every zone named by a claim or a note, in journal order, so that
// a zone with a note and no order is found after a restart.
func (m *Manager) Zones() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.book.zones)
}

// Held is what the zone's fills leave in the base asset: bought, minus sold,
// minus the commissions paid in that asset. The account balance is never read.
func (m *Manager) Held(zone string) (binancespotdemo.Decimal, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	held := m.book.held(zone)
	if held.Sign() < 0 {
		return binancespotdemo.Decimal{}, ErrNegativeHeld
	}
	// Every term is a decimal, so this many places hold the sum exactly.
	places, _ := held.FloatPrec()
	return binancespotdemo.ParseDecimal(held.FloatString(places))
}

// Note stores content, a JSON value, under a key of a zone. Writing the same
// content again, ignoring space between tokens, does nothing; other content
// under the same key is ErrNoteConflict.
func (m *Manager) Note(zone, key string, content json.RawMessage) error {
	if !json.Valid(content) || !utf8.Valid(content) {
		return fmt.Errorf("%w: note content is not JSON", ErrInvalidRequest)
	}
	line, err := encodeLine(content)
	if err != nil {
		return fmt.Errorf("%w: note content: %w", ErrInvalidRequest, err)
	}
	content = bytes.TrimSuffix(line, []byte{'\n'})

	m.mu.Lock()
	defer m.mu.Unlock()
	if stored, ok := m.book.notes[noteKey{zone, key}]; ok {
		if bytes.Equal(stored, content) {
			return nil
		}
		return ErrNoteConflict
	}
	return m.record(record{Kind: kindNote, Zone: zone, Key: key, Note: content})
}

// ReadNote returns the content stored under a key of a zone.
func (m *Manager) ReadNote(zone, key string) (json.RawMessage, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.book.notes[noteKey{zone, key}]
	return bytes.Clone(stored), ok
}
