package markettapcmd

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const shadowFileCap int64 = 128 << 20
const shadowDayLayout = "20060102"

// validateOutputPaths runs before any of the output openers. Stat follows
// links, so a second name for an existing inode is also a conflict.
func validateOutputPaths(opts *options) error {
	type namedFile struct {
		flag, path string
		info       os.FileInfo
	}
	var seen []namedFile
	for _, input := range []namedFile{
		{flag: "-targets", path: opts.targets},
		{flag: "-calendar", path: opts.calendar},
		{flag: "-us-venues", path: opts.usVenues},
	} {
		if input.path == "" {
			continue
		}
		info, err := os.Stat(input.path)
		if err != nil {
			return fmt.Errorf("%s input is unreadable: %w", input.flag, err)
		}
		input.info = info
		seen = append(seen, input)
	}
	for _, output := range []namedFile{
		{flag: "-out", path: opts.out},
		{flag: "-db-shadow-out", path: opts.dbShadowOut},
		{flag: "-kr-writer-out", path: opts.krWriterOut},
	} {
		if output.path == "" {
			continue
		}
		path, info, err := shadowPath(output.path)
		if err != nil {
			return fmt.Errorf("%s: %w", output.flag, err)
		}
		for _, other := range seen {
			if path == other.path || (info != nil && other.info != nil && os.SameFile(info, other.info)) {
				return fmt.Errorf("%s and %s refer to the same file", output.flag, other.flag)
			}
		}
		seen = append(seen, namedFile{flag: output.flag, path: path, info: info})
	}
	return nil
}

// Resolve existing symlinks so rotation takes place at the actual file. A
// dangling link resolves to its missing target, whose parent must exist. For
// new files, resolve the parent too, to catch aliases before creating either.
func shadowPath(path string) (string, os.FileInfo, error) {
	if path == "" || strings.HasSuffix(path, string(os.PathSeparator)) {
		return "", nil, fmt.Errorf("%s is not a file path", path)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", nil, err
	}
	seen := make(map[string]struct{})
	for range 255 {
		info, err := os.Lstat(abs)
		if errors.Is(err, os.ErrNotExist) {
			dir, name := filepath.Split(abs)
			if name == "" {
				return "", nil, fmt.Errorf("%s is not a file path", path)
			}
			resolvedDir, err := filepath.EvalSymlinks(dir)
			if err != nil {
				return "", nil, err
			}
			return filepath.Join(resolvedDir, name), nil, nil
		} else if err != nil {
			return "", nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			if _, ok := seen[abs]; ok {
				return "", nil, fmt.Errorf("%s: symlink loop", path)
			}
			seen[abs] = struct{}{}
			target, err := os.Readlink(abs)
			if err != nil {
				return "", nil, err
			}
			if filepath.IsAbs(target) {
				abs = filepath.Clean(target)
			} else {
				abs = filepath.Join(filepath.Dir(abs), target)
			}
			continue
		}
		resolved, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return "", nil, err
		}
		resolved, err = filepath.Abs(resolved)
		if err != nil {
			return "", nil, err
		}
		info, err = os.Stat(resolved)
		if err != nil {
			return "", nil, err
		}
		if !info.Mode().IsRegular() {
			return "", nil, fmt.Errorf("%s is not a regular file", path)
		}
		return resolved, info, nil
	}
	return "", nil, fmt.Errorf("%s: too many symlink hops", path)
}

// rotatingShadow receives one complete JSONL line per Write. Each caller
// serializes its writes. The first failure is terminal for this handle.
type rotatingShadow struct {
	path         string
	file         io.WriteCloser
	clock        func() time.Time
	cap          int64
	perm         os.FileMode
	day          string
	size         int64
	unterminated bool
	err          error
}

func openRotatingShadow(path string, clock func() time.Time) (*rotatingShadow, error) {
	path, _, err := shadowPath(path)
	if err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		file.Close()
		return nil, fmt.Errorf("cannot stat regular output %s", path)
	}
	s := &rotatingShadow{path: path, file: file, clock: clock, cap: shadowFileCap, size: info.Size(), perm: info.Mode().Perm()}
	if s.size > 0 {
		s.day, s.unterminated = existingShadow(path, info)
	}
	return s, nil
}

// Label the file by its last write day and check only the last byte. An
// unknown last byte also rules out appending: a failed read must not turn a
// torn tail into an interior row.
func existingShadow(path string, info os.FileInfo) (day string, unterminated bool) {
	day = info.ModTime().UTC().Format(shadowDayLayout)
	file, err := os.Open(path)
	if err != nil {
		return day, true
	}
	defer file.Close()
	var last [1]byte
	_, err = file.ReadAt(last[:], info.Size()-1)
	unterminated = err != nil || last[0] != '\n'
	return day, unterminated
}

func (s *rotatingShadow) Write(line []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	size := int64(len(line))
	if size > s.cap {
		s.err = fmt.Errorf("JSONL row exceeds the %d-byte output cap", s.cap)
		return 0, s.err
	}
	day := s.clock().UTC().Format(shadowDayLayout)
	if s.size > 0 && (s.day != day || size > s.cap-s.size || s.unterminated) {
		if err := s.rotate(); err != nil {
			s.err = fmt.Errorf("rotate %s: %w", s.path, err)
			return 0, s.err
		}
	}
	if s.size == 0 {
		s.day = day
	}
	n, err := s.file.Write(line)
	s.size += int64(n)
	if err == nil && n != len(line) {
		err = io.ErrShortWrite
	}
	s.err = err
	return n, err
}

func (s *rotatingShadow) rotate() error {
	archive, err := nextShadowPart(s.path + "." + s.day)
	if err != nil {
		return err
	}
	if err := s.Close(); err != nil {
		return err
	}
	if err := os.Rename(s.path, archive); err != nil {
		return err
	}
	file, err := os.OpenFile(s.path, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_WRONLY, s.perm)
	if err != nil {
		return err
	}
	s.file, s.size, s.unterminated = file, 0, false
	return nil
}

func nextShadowPart(base string) (string, error) {
	entries, err := os.ReadDir(filepath.Dir(base))
	if err != nil {
		return "", err
	}
	stem := filepath.Base(base)
	last := -1
	for _, entry := range entries {
		if entry.Name() == stem {
			last = max(last, 0)
		}
		if suffix, ok := strings.CutPrefix(entry.Name(), stem+"."); ok {
			if part, err := strconv.Atoi(suffix); err == nil && part > last {
				last = part
			}
		}
	}
	if last < 0 {
		return base, nil
	}
	if last == int(^uint(0)>>1) {
		return "", errors.New("JSONL part number exhausted")
	}
	return base + "." + strconv.Itoa(last+1), nil
}

func (s *rotatingShadow) Close() error {
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}
