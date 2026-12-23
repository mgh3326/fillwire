package markettapcmd

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestShadowRotatesBeforeCrossingSizeOrUTCDay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.jsonl")
	now := time.Date(2026, 12, 16, 8, 59, 59, 0, time.FixedZone("KST", 9*3600))
	line := []byte("{\"time_utc\":\"2026-12-15T23:59:00Z\"}\n")
	s, err := openRotatingShadow(path, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.cap != 128*1024*1024 {
		t.Fatalf("default cap = %d", s.cap)
	}
	s.cap = int64(2 * len(line))
	for i := 0; i < 5; i++ {
		if n, err := s.Write(line); n != len(line) || err != nil {
			t.Fatalf("write %d: n=%d err=%v", i, n, err)
		}
		if i == 1 {
			assertFileBytes(t, path, bytes.Repeat(line, 2))
			if _, err := os.Stat(path + ".20261215"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rotated at exact cap: %v", err)
			}
		}
	}
	now = now.Add(time.Second)
	next := []byte("{\"time_utc\":\"2026-12-16T00:00:00Z\"}\n")
	if _, err := s.Write(next); err != nil {
		t.Fatal(err)
	}
	assertFileBytes(t, path+".20261215", bytes.Repeat(line, 2))
	assertFileBytes(t, path+".20261215.1", bytes.Repeat(line, 2))
	assertFileBytes(t, path+".20261215.2", line)
	assertFileBytes(t, path, next)
	if _, err := s.Write(bytes.Repeat(next, 3)); err == nil {
		t.Fatal("oversized row accepted")
	}
	assertFileBytes(t, path, next)
}

func TestShadowOpeningUsesModificationDay(t *testing.T) {
	for _, tc := range []struct {
		name, data, day string
		mtime           time.Time
	}{
		{"mtime over first row time", "{\"time_utc\":\"2026-12-16T06:59:00+09:00\"}\n{\"time_utc\":\"2026-12-16T00:00:00Z\"}\n", "20261214", time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)},
		{"unreadable first row", "{\"time_utc\":\"unreadable\"}\n", "20261214", time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)},
		{"complete without newline", `{"time_utc":"2026-12-15T00:00:00Z"}`, "20261216", time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "out")
			if err := os.WriteFile(path, []byte(tc.data), 0o600); err != nil {
				t.Fatal(err)
			}
			mtime := tc.mtime
			if err := os.Chtimes(path, mtime, mtime); err != nil {
				t.Fatal(err)
			}
			now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
			// A retained numbered part still determines the next number
			// after the earlier unnumbered file has been removed.
			base := path + "." + tc.day
			writeFile(t, base+".10", "retained\n")
			s, err := openRotatingShadow(path, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			assertFileBytes(t, path, []byte(tc.data))
			if info, err := os.Stat(path); err != nil || !info.ModTime().Equal(mtime) {
				t.Fatalf("open changed mtime: %v %v", info, err)
			}
			line := []byte("{}\n")
			if _, err := s.Write(line); err != nil {
				t.Fatal(err)
			}
			assertFileBytes(t, base+".10", []byte("retained\n"))
			assertFileBytes(t, base+".11", []byte(tc.data))
			assertFileBytes(t, path, line)
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("rotation changed file permissions: %v %v", info, err)
			}
		})
	}
}

type shortShadowWrite struct {
	io.WriteCloser
	calls int
	got   []byte
}

func (w *shortShadowWrite) Write(line []byte) (int, error) {
	w.calls++
	w.got = append([]byte(nil), line...)
	n, err := w.WriteCloser.Write(line[:len(line)/2])
	if err != nil {
		return n, err
	}
	return n, io.ErrShortWrite
}

func TestShadowShortWriteIsTerminalAndRestartPreservesPrefix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out")
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	line := []byte("{\"time_utc\":\"2026-12-16T11:59:00Z\"}\n")
	clock := func() time.Time { return now }
	s, err := openRotatingShadow(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(line); err != nil {
		s.Close()
		t.Fatal(err)
	}
	short := &shortShadowWrite{WriteCloser: s.file}
	s.file = short
	for i := 0; i < 2; i++ {
		if _, err := s.Write(line); !errors.Is(err, io.ErrShortWrite) {
			s.Close()
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, now, now); err != nil {
		t.Fatal(err)
	}
	if short.calls != 1 || !bytes.Equal(short.got, line) {
		t.Fatalf("write calls=%d line=%q", short.calls, short.got)
	}
	original := append(bytes.Clone(line), line[:len(line)/2]...)
	assertFileBytes(t, path, original)
	restarted, err := openRotatingShadow(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	assertFileBytes(t, path, original)
	if _, err := restarted.Write(line); err != nil {
		t.Fatal(err)
	}
	assertFileBytes(t, path+".20261216", original)
	assertFileBytes(t, path, line)
}

func TestOutputAliasesRefusedBeforeAnyOutputOpens(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "targets")
	calendar := filepath.Join(dir, "calendar")
	fresh := filepath.Join(dir, "fresh")
	targets := `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`
	writeFile(t, input, targets)
	writeFile(t, calendar, "{}")
	hard, sym, linkedDir := filepath.Join(dir, "hard"), filepath.Join(dir, "sym"), filepath.Join(dir, "alias")
	for _, err := range []error{os.Link(input, hard), os.Symlink(input, sym), os.Symlink(dir, linkedDir)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		flags []string
		both  string
	}{
		{[]string{"-out", hard}, "-out and -targets"},
		{[]string{"-out", sym}, "-out and -targets"},
		{[]string{"-out", calendar}, "-out and -calendar"},
		{[]string{"-out", fresh, "-kr-writer", "shadow", "-kr-writer-out", hard}, "-kr-writer-out and -targets"},
		{[]string{"-out", fresh, "-kr-writer", "shadow", "-kr-writer-out", filepath.Join(linkedDir, "fresh")}, "-kr-writer-out and -out"},
		{[]string{"-out", fresh, "-db-writer", "shadow", "-db-shadow-out", fresh}, "-db-shadow-out and -out"},
	} {
		args := append([]string{"-enabled", "-targets", input, "-calendar", calendar}, tc.flags...)
		var stderr bytes.Buffer
		if code := Run(args, io.Discard, &stderr); code != ExitConfiguration || !strings.Contains(stderr.String(), tc.both) {
			t.Fatalf("%q: code=%d stderr=%q", args, code, &stderr)
		}
		if _, err := os.Stat(fresh); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("created an output before rejecting the alias: %v", err)
		}
		assertFileBytes(t, input, []byte(targets))
	}
	venues := filepath.Join(dir, "venues")
	writeFile(t, venues, "{}")
	alias := filepath.Join(dir, "venues-link")
	if err := os.Link(venues, alias); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	args := []string{"-enabled", "-targets-url", "https://example.invalid/targets", "-targets-token-env", "FIXTURE",
		"-calendar", calendar, "-us-venues", venues, "-db-writer", "shadow", "-db-shadow-out", alias}
	if code := Run(args, io.Discard, &stderr); code != ExitConfiguration || !strings.Contains(stderr.String(), "-db-shadow-out and -us-venues") {
		t.Fatalf("venues alias: code=%d stderr=%q", code, &stderr)
	}
}

func TestMarketTapRotatesRawAndKROutput(t *testing.T) {
	const old = "{\"time_utc\":\"2001-01-02T00:00:00Z\"}\n"
	f := newKRFixture(t, `{"market":"kr","targeted_symbols":["005930"],"nxt_eligible":[]}`)
	raw, kr := filepath.Join(f.dir, "raw"), filepath.Join(f.dir, "kr")
	writeFile(t, raw, old)
	writeFile(t, kr, old)
	oldDay := time.Date(2001, 1, 2, 12, 0, 0, 0, time.UTC)
	for _, path := range []string{raw, kr} {
		if err := os.Chtimes(path, oldDay, oldDay); err != nil {
			t.Fatal(err)
		}
	}
	if code, _, stderr := f.run(t, "-out", raw, "-kr-writer", "shadow", "-kr-writer-out", kr,
		"-kr-targets-url", f.at.URL+"/trading/api/research-minutes/targets", "-kr-targets-token-env", "FILLWIRE_TEST_TARGETS_TOKEN"); code != 0 {
		t.Fatalf("raw/KR exit %d: %s", code, stderr)
	}
	assertRotatedRows(t, raw, old)
	assertRotatedRows(t, kr, old)
}

func TestShadowRestartKeepsUTCDayAcrossMidnight(t *testing.T) {
	day := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	before := []byte("{\"time_utc\":\"2026-12-16T23:59:00Z\"}\n")
	after := []byte("{\"time_utc\":\"2026-12-17T00:01:00Z\"}\n")
	nextDay := []byte("{\"time_utc\":\"2026-12-18T00:01:00Z\"}\n")
	write := func(t *testing.T, path string, now time.Time, line []byte) {
		t.Helper()
		s, err := openRotatingShadow(path, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		if n, err := s.Write(line); n != len(line) || err != nil {
			s.Close()
			t.Fatalf("write: n=%d err=%v", n, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now, now); err != nil {
			t.Fatal(err)
		}
	}
	restartedDir := t.TempDir()
	restarted := filepath.Join(restartedDir, "out.jsonl")
	write(t, restarted, day.Add(30*time.Second), before)
	write(t, restarted, day.Add(time.Minute), after)
	if names := strings.Join(readDirNames(t, restartedDir), ","); names != "out.jsonl" {
		t.Fatalf("restart created an archive: %s", names)
	}
	want := append(bytes.Clone(before), after...)
	assertFileBytes(t, restarted, want)

	continuousDir := t.TempDir()
	continuous := filepath.Join(continuousDir, "out.jsonl")
	now := day.Add(30 * time.Second)
	s, err := openRotatingShadow(continuous, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(before); err != nil {
		t.Fatal(err)
	}
	now = day.Add(time.Minute)
	if _, err := s.Write(after); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if names := strings.Join(readDirNames(t, continuousDir), ","); names != "out.jsonl" {
		t.Fatalf("continuous run created an archive: %s", names)
	}
	assertFileBytes(t, continuous, want)

	write(t, restarted, day.AddDate(0, 0, 1).Add(time.Minute), nextDay)
	assertFileBytes(t, restarted+".20261217", want)
	assertFileBytes(t, restarted, nextDay)
}

func TestShadowRestartArchivesLastWriteDay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.jsonl")
	existing := []byte("{\"time_utc\":\"2026-12-15T12:00:00Z\"}\n{\"time_utc\":\"2026-12-16T12:00:00Z\"}\n")
	if err := os.WriteFile(path, existing, 0o644); err != nil {
		t.Fatal(err)
	}
	last := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	if err := os.Chtimes(path, last, last); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 17, 0, 1, 0, 0, time.UTC)
	s, err := openRotatingShadow(path, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	line := []byte("{\"time_utc\":\"2026-12-17T00:01:00Z\"}\n")
	if _, err := s.Write(line); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileBytes(t, path+".20261216", existing)
	assertFileBytes(t, path, line)
}

func TestShadowUnfinishedLastRowRotatesSameDay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out.jsonl")
	existing := []byte("{\"a\":1}\n{\"a\":")
	if err := os.WriteFile(path, existing, 0o644); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	if err := os.Chtimes(path, now, now); err != nil {
		t.Fatal(err)
	}
	s, err := openRotatingShadow(path, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	line := []byte("{\"a\":2}\n")
	if _, err := s.Write(line); err != nil {
		s.Close()
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	assertFileBytes(t, path+".20261217", existing)
	assertFileBytes(t, path, line)
}

func TestShadowPathCreatesMissingSymlinkTargets(t *testing.T) {
	for _, tc := range []struct {
		name  string
		links func(t *testing.T, dir string) (link, target string)
	}{
		{"one hop relative", func(t *testing.T, dir string) (string, string) {
			link := filepath.Join(dir, "out.jsonl")
			if err := os.Symlink("target.jsonl", link); err != nil {
				t.Fatal(err)
			}
			return link, filepath.Join(dir, "target.jsonl")
		}},
		{"one hop absolute", func(t *testing.T, dir string) (string, string) {
			target := filepath.Join(dir, "target.jsonl")
			link := filepath.Join(dir, "out.jsonl")
			if err := os.Symlink(target, link); err != nil {
				t.Fatal(err)
			}
			return link, target
		}},
		{"two hops", func(t *testing.T, dir string) (string, string) {
			link := filepath.Join(dir, "out.jsonl")
			if err := os.Symlink("mid.jsonl", link); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("target.jsonl", filepath.Join(dir, "mid.jsonl")); err != nil {
				t.Fatal(err)
			}
			return link, filepath.Join(dir, "target.jsonl")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			link, target := tc.links(t, dir)
			raw, err := os.Readlink(link)
			if err != nil {
				t.Fatal(err)
			}
			if err := validateOutputPaths(&options{out: link}); err != nil {
				t.Fatalf("validate: %v", err)
			}
			if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("validation created target: %v", err)
			}
			day := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
			now := day
			s, err := openRotatingShadow(link, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			first := []byte("{\"time_utc\":\"2026-12-17T11:59:00Z\"}\n")
			if _, err := s.Write(first); err != nil {
				s.Close()
				t.Fatal(err)
			}
			now = day.Add(24 * time.Hour)
			second := []byte("{\"time_utc\":\"2026-12-18T12:00:00Z\"}\n")
			if _, err := s.Write(second); err != nil {
				s.Close()
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("link is no longer a symlink: %v %v", info, err)
			}
			if got, err := os.Readlink(link); err != nil || got != raw {
				t.Fatalf("link target changed: %q %v", got, err)
			}
			assertFileBytes(t, target+".20261217", first)
			assertFileBytes(t, target, second)
			assertFileBytes(t, link, second)
			if _, err := os.Stat(link + ".20261217"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("archive at the link, not the target: %v", err)
			}
		})
	}
}

func TestShadowPathRefusesLoopAndMissingParent(t *testing.T) {
	t.Run("loop", func(t *testing.T) {
		dir := t.TempDir()
		a, b := filepath.Join(dir, "a.jsonl"), filepath.Join(dir, "b.jsonl")
		for _, err := range []error{os.Symlink("b.jsonl", a), os.Symlink("a.jsonl", b)} {
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := validateOutputPaths(&options{out: a}); err == nil {
			t.Fatal("loop accepted")
		}
		if _, err := openRotatingShadow(a, time.Now); err == nil {
			t.Fatal("loop opened")
		}
		if names := strings.Join(readDirNames(t, dir), ","); names != "a.jsonl,b.jsonl" {
			t.Fatalf("loop created files: %s", names)
		}
	})
	t.Run("missing parent", func(t *testing.T) {
		dir := t.TempDir()
		link := filepath.Join(dir, "out.jsonl")
		if err := os.Symlink("missing/target.jsonl", link); err != nil {
			t.Fatal(err)
		}
		if err := validateOutputPaths(&options{out: link}); err == nil {
			t.Fatal("missing parent accepted")
		}
		if _, err := openRotatingShadow(link, time.Now); err == nil {
			t.Fatal("missing parent opened")
		}
		if names := strings.Join(readDirNames(t, dir), ","); names != "out.jsonl" {
			t.Fatalf("missing parent created files: %s", names)
		}
		if _, err := os.Stat(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing parent was created: %v", err)
		}
		if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("link was replaced: %v %v", info, err)
		}
	})
}

func TestShadowPathResolvesDotDotAfterSymlinks(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(dir, "b", "c", "logs")
	data := filepath.Join(dir, "b", "c", "data")
	aliasDir := filepath.Join(dir, "a")
	for _, path := range []string{logs, data, aliasDir} {
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("../b/c/logs", filepath.Join(aliasDir, "logs")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../data/x.jsonl", filepath.Join(logs, "out.jsonl")); err != nil {
		t.Fatal(err)
	}
	canonicalData, err := filepath.EvalSymlinks(data)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(canonicalData, "x.jsonl")
	alias := filepath.Join(aliasDir, "logs", "out.jsonl")
	got, info, err := shadowPath(alias)
	if err != nil || got != want || info != nil {
		t.Fatalf("dangling link: got=%q info=%v err=%v, want=%q", got, info, err, want)
	}
	if err := os.WriteFile(want, []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, info, err = shadowPath(alias)
	if err != nil || got != want || info == nil || info.Size() != 3 {
		t.Fatalf("existing target: got=%q info=%v err=%v, want=%q", got, info, err, want)
	}
	raw := filepath.Join(aliasDir, "logs") + "/../data/new.jsonl"
	wantNew := filepath.Join(canonicalData, "new.jsonl")
	got, info, err = shadowPath(raw)
	if err != nil || got != wantNew || info != nil {
		t.Fatalf("dot-dot input: got=%q info=%v err=%v, want=%q", got, info, err, wantNew)
	}
}

func TestShadowMissingOutputNamesDifferingOnlyInCase(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "targets")
	calendar := filepath.Join(dir, "calendar")
	writeFile(t, input, `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`)
	writeFile(t, calendar, "{}")
	one, two, link := filepath.Join(dir, "one"), filepath.Join(dir, "two"), filepath.Join(dir, "link")
	for _, err := range []error{os.Mkdir(one, 0o755), os.Mkdir(two, 0o755), os.Symlink("one", link)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(one, "rows.jsonl")
	assertNothingCreated := func(t *testing.T) {
		t.Helper()
		if names := append(readDirNames(t, one), readDirNames(t, two)...); len(names) != 0 {
			t.Fatalf("created output files: %q", names)
		}
	}
	for name, second := range map[string]string{
		"one directory":                    filepath.Join(one, "ROWS.jsonl"),
		"two paths to one directory":       filepath.Join(link, "ROWS.jsonl"),
		"same name through a linked alias": filepath.Join(link, "rows.jsonl"),
	} {
		t.Run("refused/"+name, func(t *testing.T) {
			var stderr bytes.Buffer
			args := []string{"-enabled", "-targets", input, "-calendar", calendar, "-out", out, "-db-writer", "shadow", "-db-shadow-out", second}
			if code := Run(args, io.Discard, &stderr); code != ExitConfiguration || !strings.Contains(stderr.String(), "-db-shadow-out and -out") {
				t.Fatalf("code=%d stderr=%q", code, &stderr)
			}
			assertNothingCreated(t)
		})
	}
	for name, second := range map[string]string{
		"two directories":               filepath.Join(two, "ROWS.jsonl"),
		"different names one directory": filepath.Join(one, "other.jsonl"),
	} {
		t.Run("accepted/"+name, func(t *testing.T) {
			if err := validateOutputPaths(&options{out: out, dbShadowOut: second}); err != nil {
				t.Fatalf("distinct outputs refused: %v", err)
			}
			assertNothingCreated(t)
		})
	}
}

func TestShadowOutputsThroughLinksDifferingOnlyInCaseRefused(t *testing.T) {
	dir := t.TempDir()
	realDir := filepath.Join(dir, "real")
	if err := os.MkdirAll(filepath.Join(realDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("jump/../rows.jsonl", filepath.Join(dir, "a")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real/sub", filepath.Join(dir, "jump")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real/ROWS.jsonl", filepath.Join(dir, "b")); err != nil {
		t.Fatal(err)
	}
	err := validateOutputPaths(&options{out: filepath.Join(dir, "a"), dbShadowOut: filepath.Join(dir, "b")})
	if err == nil || !strings.Contains(err.Error(), "-db-shadow-out and -out") {
		t.Fatalf("outputs differing only in case accepted: %v", err)
	}
	for _, name := range []string{"rows.jsonl", "ROWS.jsonl"} {
		if _, err := os.Lstat(filepath.Join(realDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("validation created %s: %v", name, err)
		}
	}
}

func TestShadowOutputsToSameMissingTargetRefused(t *testing.T) {
	dir := t.TempDir()
	input := filepath.Join(dir, "targets")
	calendar := filepath.Join(dir, "calendar")
	targets := `{"targets":[{"market":"kr","symbol":"005930","venue":"KRX"}]}`
	writeFile(t, input, targets)
	writeFile(t, calendar, "{}")
	missing := filepath.Join(dir, "missing.jsonl")
	linkA, linkB := filepath.Join(dir, "a.jsonl"), filepath.Join(dir, "b.jsonl")
	if err := os.Symlink("missing.jsonl", linkA); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(missing, linkB); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	args := []string{"-enabled", "-targets", input, "-calendar", calendar, "-out", linkA, "-db-writer", "shadow", "-db-shadow-out", linkB}
	if code := Run(args, io.Discard, &stderr); code != ExitConfiguration || !strings.Contains(stderr.String(), "-db-shadow-out and -out") {
		t.Fatalf("code=%d stderr=%q", code, &stderr)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target was created before refusing: %v", err)
	}

	toInput := filepath.Join(dir, "to-input.jsonl")
	if err := os.Symlink("targets", toInput); err != nil {
		t.Fatal(err)
	}
	stderr.Reset()
	args = []string{"-enabled", "-targets", input, "-calendar", calendar, "-out", toInput}
	if code := Run(args, io.Discard, &stderr); code != ExitConfiguration || !strings.Contains(stderr.String(), "-out and -targets") {
		t.Fatalf("input alias: code=%d stderr=%q", code, &stderr)
	}
	assertFileBytes(t, input, []byte(targets))
}

func readDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names
}

func assertRotatedRows(t *testing.T, path, old string) {
	t.Helper()
	assertFileBytes(t, path+".20010102", []byte(old))
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) == 0 || data[len(data)-1] != '\n' {
		t.Fatalf("%s has no complete lines: %q", path, data)
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		if !json.Valid(scanner.Bytes()) || bytes.Equal(scanner.Bytes(), []byte(strings.TrimSpace(old))) {
			t.Fatalf("broken or old row in active output: %s", scanner.Bytes())
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
}

func assertFileBytes(t *testing.T, path string, want []byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, want) {
		t.Fatalf("%s: got %q, want %q, err %v", path, data, want, err)
	}
}
