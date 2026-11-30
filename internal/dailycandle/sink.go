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
// Targets and failures are written before it in bounded chunk lines
// (run_targets, run_failures) so no line outgrows the reader; the closing
// line carries their counts, and a run whose chunks do not add up is not
// complete.
type RunRecord struct {
	Kind          string    `json:"kind"` // always "run"
	RunID         string    `json:"run_id"`
	Market        Market    `json:"market"`
	Mode          Mode      `json:"mode"`
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
	Status        string    `json:"status"`
	JobError      string    `json:"job_error,omitempty"`
	TargetsTotal  int       `json:"targets_total"`
	FailedCount   int       `json:"failed_count"`
	RowsKept      int       `json:"rows_kept"`
	Targets       []Target  `json:"-"`
	FailedSymbols []Failure `json:"-"`
}

// runChunk is one bounded line of a run's targets or failures.
type runChunk struct {
	Kind          string    `json:"kind"` // run_targets or run_failures
	RunID         string    `json:"run_id"`
	Targets       []Target  `json:"targets,omitempty"`
	FailedSymbols []Failure `json:"failed_symbols,omitempty"`
}

// runChunkSize keeps a chunk line far below the reader's 1 MiB line limit:
// a target is under 100 bytes of JSON.
const runChunkSize = 500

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

// WriteRun appends the run's target and failure chunks, then its closing
// record.
func (s *JSONLSink) WriteRun(record RunRecord) error {
	record.Kind, record.RunID = "run", s.runID
	record.TargetsTotal, record.FailedCount = len(record.Targets), len(record.FailedSymbols)
	var lines []any
	for start := 0; start < len(record.Targets); start += runChunkSize {
		lines = append(lines, runChunk{Kind: "run_targets", RunID: s.runID, Targets: record.Targets[start:min(start+runChunkSize, len(record.Targets))]})
	}
	for start := 0; start < len(record.FailedSymbols); start += runChunkSize {
		lines = append(lines, runChunk{Kind: "run_failures", RunID: s.runID, FailedSymbols: record.FailedSymbols[start:min(start+runChunkSize, len(record.FailedSymbols))]})
	}
	lines = append(lines, record)
	for _, line := range lines {
		data, err := json.Marshal(line)
		if err != nil {
			return err
		}
		if _, err := s.buffer.Write(append(data, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// Flush writes buffered lines.
func (s *JSONLSink) Flush() error { return s.buffer.Flush() }

var errShadowLine = errors.New("dailycandle: shadow line is neither a daily bar nor a run record")

// ErrNoRun reports a file without its completed run record (an interrupted
// run, or chunks that do not add up): it is never compared.
var ErrNoRun = errors.New("dailycandle: the shadow file holds no completed run")

// ErrMixedRun reports a file with more than one run, or lines of another
// run: a shadow file holds exactly one run.
var ErrMixedRun = errors.New("dailycandle: the shadow file mixes runs")

// ReadRun reads a per-run JSONL file: bar lines, chunk lines and exactly one
// closing run record, all of one run_id. Any unreadable line is an error, so
// a truncated file is never compared.
func ReadRun(r io.Reader) (RunRecord, []Bar, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var (
		record  *RunRecord
		bars    []Bar
		runIDs  = map[string]bool{}
		targets []Target
		failed  []Failure
	)
	for scanner.Scan() {
		raw := scanner.Bytes()
		if len(raw) == 0 {
			continue
		}
		var probe struct {
			Kind  string `json:"kind"`
			RunID string `json:"run_id"`
		}
		if err := json.Unmarshal(raw, &probe); err != nil || probe.RunID == "" {
			return RunRecord{}, nil, errShadowLine
		}
		runIDs[probe.RunID] = true
		switch probe.Kind {
		case "run_targets", "run_failures":
			var chunk runChunk
			if err := json.Unmarshal(raw, &chunk); err != nil {
				return RunRecord{}, nil, errShadowLine
			}
			targets = append(targets, chunk.Targets...)
			failed = append(failed, chunk.FailedSymbols...)
		case "run":
			if record != nil {
				return RunRecord{}, nil, ErrMixedRun
			}
			var closing RunRecord
			if err := json.Unmarshal(raw, &closing); err != nil {
				return RunRecord{}, nil, errShadowLine
			}
			if _, err := ParseMarket(string(closing.Market)); err != nil {
				return RunRecord{}, nil, errShadowLine
			}
			record = &closing
		case "":
			var row ShadowRow
			if err := json.Unmarshal(raw, &row); err != nil {
				return RunRecord{}, nil, errShadowLine
			}
			if _, err := ParseMarket(string(row.Market)); err != nil || row.Symbol == "" || row.Date == "" {
				return RunRecord{}, nil, errShadowLine
			}
			bars = append(bars, row.Bar)
		default:
			return RunRecord{}, nil, errShadowLine
		}
	}
	if err := scanner.Err(); err != nil {
		return RunRecord{}, nil, err
	}
	if len(runIDs) > 1 {
		return RunRecord{}, nil, ErrMixedRun
	}
	if record == nil || len(targets) != record.TargetsTotal || len(failed) != record.FailedCount {
		return RunRecord{}, nil, ErrNoRun
	}
	for _, bar := range bars {
		if bar.Market != record.Market {
			return RunRecord{}, nil, ErrMixedRun
		}
	}
	record.Targets, record.FailedSymbols = targets, failed
	if record.Targets == nil {
		record.Targets = []Target{}
	}
	if record.FailedSymbols == nil {
		record.FailedSymbols = []Failure{}
	}
	return *record, bars, nil
}
