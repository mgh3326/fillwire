package dailycandle

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"time"
)

// ShadowRow is one bar line: the bar, its stored time and the sync run that
// produced it.
type ShadowRow struct {
	Bar
	Time  time.Time `json:"time"`
	RunID string    `json:"run_id"`
}

// RunRecord closes one sync run in a JSONL file. Its targets are every
// (symbol, partition) the run attempted, including those that failed or
// produced no bar, so a compare can query the stored side for all of them.
type RunRecord struct {
	Kind          string    `json:"kind"` // always "run"
	RunID         string    `json:"run_id"`
	Market        Market    `json:"market"`
	Mode          Mode      `json:"mode"`
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
	Status        string    `json:"status"`
	JobError      string    `json:"job_error,omitempty"`
	Targets       []Target  `json:"targets"`
	FailedSymbols []Failure `json:"failed_symbols"`
	RowsKept      int       `json:"rows_kept"`
}

// JSONLSink appends one ShadowRow per line for one run, then the run's
// RunRecord. Flush before exit.
type JSONLSink struct {
	buffer *bufio.Writer
	runID  string
}

// NewJSONLSink wraps w for the run runID.
func NewJSONLSink(w io.Writer, runID string) *JSONLSink {
	return &JSONLSink{buffer: bufio.NewWriterSize(w, 64*1024), runID: runID}
}

// WriteBars implements Sink. The runner serialises calls.
func (s *JSONLSink) WriteBars(bars []Bar) error {
	for _, bar := range bars {
		data, err := json.Marshal(ShadowRow{Bar: bar, Time: bar.Time(), RunID: s.runID})
		if err != nil {
			return err
		}
		if _, err := s.buffer.Write(append(data, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// WriteRun appends the run's closing record.
func (s *JSONLSink) WriteRun(record RunRecord) error {
	record.Kind, record.RunID = "run", s.runID
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	_, err = s.buffer.Write(append(data, '\n'))
	return err
}

// Flush writes buffered lines.
func (s *JSONLSink) Flush() error { return s.buffer.Flush() }

// ShadowFile is a parsed JSONL file: bar lines and run records.
type ShadowFile struct {
	Rows []ShadowRow
	Runs []RunRecord
}

var errShadowLine = errors.New("dailycandle: shadow line is neither a daily bar nor a run record")

// ReadShadow reads a JSONL file. Blank lines are skipped; any other
// unreadable line is an error, so a truncated file is not compared silently.
func ReadShadow(r io.Reader) (ShadowFile, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var file ShadowFile
	for scanner.Scan() {
		raw := scanner.Bytes()
		if len(raw) == 0 {
			continue
		}
		var probe struct {
			Kind string `json:"kind"`
		}
		if err := json.Unmarshal(raw, &probe); err != nil {
			return ShadowFile{}, errShadowLine
		}
		if probe.Kind == "run" {
			var record RunRecord
			if err := json.Unmarshal(raw, &record); err != nil || record.RunID == "" {
				return ShadowFile{}, errShadowLine
			}
			if _, err := ParseMarket(string(record.Market)); err != nil {
				return ShadowFile{}, errShadowLine
			}
			file.Runs = append(file.Runs, record)
			continue
		}
		var row ShadowRow
		if err := json.Unmarshal(raw, &row); err != nil || probe.Kind != "" {
			return ShadowFile{}, errShadowLine
		}
		if _, err := ParseMarket(string(row.Market)); err != nil || row.Symbol == "" || row.Date == "" || row.RunID == "" {
			return ShadowFile{}, errShadowLine
		}
		file.Rows = append(file.Rows, row)
	}
	return file, scanner.Err()
}

// ErrNoRun reports a file without a completed run of the market (or of the
// requested id): bars without their run record are not compared.
var ErrNoRun = errors.New("dailycandle: the shadow file has no completed run to compare")

// Run selects one completed run of market: runID when given, otherwise the
// last run record of that market in the file. It returns the run and only
// that run's bars, so an older observation of the same key never stands in
// for the newest one.
func (f ShadowFile) Run(market Market, runID string) (RunRecord, []Bar, error) {
	var selected *RunRecord
	for index := range f.Runs {
		run := &f.Runs[index]
		if run.Market != market || (runID != "" && run.RunID != runID) {
			continue
		}
		selected = run
	}
	if selected == nil {
		return RunRecord{}, nil, ErrNoRun
	}
	var bars []Bar
	for _, row := range f.Rows {
		if row.RunID == selected.RunID && row.Market == market {
			bars = append(bars, row.Bar)
		}
	}
	return *selected, bars, nil
}
