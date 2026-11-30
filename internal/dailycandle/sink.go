package dailycandle

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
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

// RepairTail truncates file after its last newline. A run that died in the
// middle of a line (a full disk, a crash) leaves an unterminated fragment; the
// next run would append to it and make the file unreadable. The fragment
// belongs to a run without a closing record, which compare never selects.
func RepairTail(file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}
	const block = 64 * 1024
	buffer := make([]byte, block)
	end := size
	for end > 0 {
		start := max(end-block, 0)
		chunk := buffer[:end-start]
		if _, err := file.ReadAt(chunk, start); err != nil {
			return err
		}
		if index := bytes.LastIndexByte(chunk, '\n'); index >= 0 {
			keep := start + int64(index) + 1
			if keep == size {
				return nil
			}
			return file.Truncate(keep)
		}
		end = start
	}
	return file.Truncate(0)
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
	chunks := map[string]*runChunk{}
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
		switch probe.Kind {
		case "run_targets", "run_failures":
			var chunk runChunk
			if err := json.Unmarshal(raw, &chunk); err != nil || chunk.RunID == "" {
				return ShadowFile{}, errShadowLine
			}
			if chunks[chunk.RunID] == nil {
				chunks[chunk.RunID] = &runChunk{}
			}
			chunks[chunk.RunID].Targets = append(chunks[chunk.RunID].Targets, chunk.Targets...)
			chunks[chunk.RunID].FailedSymbols = append(chunks[chunk.RunID].FailedSymbols, chunk.FailedSymbols...)
			continue
		case "run":
			var record RunRecord
			if err := json.Unmarshal(raw, &record); err != nil || record.RunID == "" {
				return ShadowFile{}, errShadowLine
			}
			if _, err := ParseMarket(string(record.Market)); err != nil {
				return ShadowFile{}, errShadowLine
			}
			collected := chunks[record.RunID]
			if collected == nil {
				collected = &runChunk{}
			}
			if len(collected.Targets) != record.TargetsTotal || len(collected.FailedSymbols) != record.FailedCount {
				// The chunks do not add up: the run is not complete.
				continue
			}
			record.Targets, record.FailedSymbols = collected.Targets, collected.FailedSymbols
			if record.Targets == nil {
				record.Targets = []Target{}
			}
			if record.FailedSymbols == nil {
				record.FailedSymbols = []Failure{}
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
