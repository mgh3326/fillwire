package zoneorders

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"time"

	"github.com/mgh3326/fillwire/internal/binancespotdemo"
)

const fileName = "orders.jsonl"

// Line kinds. A kind that moves an order to a state is that state's name.
const (
	kindClaim    = "claim"
	kindFills    = "fills"
	kindNote     = "note"
	kindTornTail = "torn_tail"
)

// record is one journal line.
type record struct {
	Seq  int64     `json:"seq"`
	At   time.Time `json:"at"`
	Kind string    `json:"kind"`

	ClientOrderID string                   `json:"client_order_id,omitempty"`
	Zone          string                   `json:"zone,omitempty"` // claim, note
	Leg           Leg                      `json:"leg,omitempty"`
	Attempt       int                      `json:"attempt,omitempty"`
	Symbol        string                   `json:"symbol,omitempty"`
	Side          binancespotdemo.Side     `json:"side,omitempty"`
	Price         *binancespotdemo.Decimal `json:"price,omitempty"`
	Quantity      *binancespotdemo.Decimal `json:"quantity,omitempty"`
	OrderID       *int64                   `json:"order_id,omitempty"` // accepted
	Reason        string                   `json:"reason,omitempty"`   // rejected, not_sent, uncertain
	Trades        []Fill                   `json:"trades,omitempty"`   // fills
	Status        string                   `json:"status,omitempty"`   // done
	Executed      *binancespotdemo.Decimal `json:"executed,omitempty"` // done
	Key           string                   `json:"key,omitempty"`      // note
	Note          json.RawMessage          `json:"note,omitempty"`     // note
	Bytes         int                      `json:"bytes,omitempty"`    // torn_tail
}

// encodeLine writes v as one line. HTML characters are not escaped, so that a
// note reads back with the bytes it was written with.
func encodeLine(v any) ([]byte, error) {
	var line bytes.Buffer
	encoder := json.NewEncoder(&line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return line.Bytes(), nil
}

func decodeLine(line []byte) (record, error) {
	var r record
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&r); err != nil {
		return record{}, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return record{}, errors.New("more than one value on the line")
	}
	return r, nil
}

// appendFile is what an append needs; a test replaces it to make one fail.
type appendFile interface {
	io.Writer
	Sync() error
	Close() error
}

type journal struct {
	file   appendFile
	failed error // set by the first failed append and never cleared
}

// append is one write followed by fsync. The caller has checked failed.
func (j *journal) append(line []byte) error {
	_, err := j.file.Write(line)
	if err == nil {
		err = j.file.Sync()
	}
	if err != nil {
		j.failed = fmt.Errorf("%w: %w", ErrJournalFailed, err)
	}
	return j.failed
}

// openJournal opens dir's journal and takes its lock.
func openJournal(dir string, create bool) (*os.File, error) {
	flags := os.O_RDWR | os.O_APPEND
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(dir+string(os.PathSeparator)+fileName, flags, 0o600)
	if err != nil {
		return nil, fmt.Errorf("zoneorders: open journal: %w", err)
	}
	if err := lock(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func lock(file *os.File) error {
	err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return ErrLocked
	}
	if err != nil {
		return fmt.Errorf("zoneorders: lock %s: %w", file.Name(), err)
	}
	return nil
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("zoneorders: sync directory: %w", err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return fmt.Errorf("zoneorders: sync directory: %w", err)
	}
	return nil
}
