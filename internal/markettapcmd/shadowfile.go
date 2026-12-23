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
// links, so a second name for an existing inode is also a conflict, and a
// case-insensitive directory folds two missing names into one file.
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
			if path == other.path ||
				(info != nil && other.info != nil && os.SameFile(info, other.info)) ||
				(info == nil && other.info == nil && sameMissingShadowPath(path, other.path)) {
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
// Parents are resolved by EvalSymlinks before unresolved names or link targets
// are appended, so `..` is applied after directory links, not lexically.
func shadowPath(path string) (string, os.FileInfo, error) {
	sep := string(os.PathSeparator)
	if path == "" || strings.HasSuffix(path, sep) {
		return "", nil, fmt.Errorf("%s is not a file path", path)
	}
	current := path
	if !filepath.IsAbs(current) {
		cwd, err := os.Getwd()
		if err != nil {
			return "", nil, err
		}
		if cwd == sep {
			current = sep + current
		} else {
			current = cwd + sep + current
		}
	}
	seen := make(map[string]struct{})
	for range 255 {
		split := strings.LastIndexByte(current, os.PathSeparator)
		if split < 0 || split == len(current)-1 {
			return "", nil, fmt.Errorf("%s is not a file path", path)
		}
		dir, name := current[:split+1], current[split+1:]
		resolvedDir, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return "", nil, err
		}
		if resolvedDir == sep {
			current = sep + name
		} else {
			current = resolvedDir + sep + name
		}
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			return current, nil, nil
		} else if err != nil {
			return "", nil, err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			if !info.Mode().IsRegular() {
				return "", nil, fmt.Errorf("%s is not a regular file", path)
			}
			return current, info, nil
		}
		if _, ok := seen[current]; ok {
			return "", nil, fmt.Errorf("%s: symlink loop", path)
		}
		seen[current] = struct{}{}
		target, err := os.Readlink(current)
		if err != nil {
			return "", nil, err
		}
		if filepath.IsAbs(target) {
			current = target
		} else if resolvedDir == sep {
			current = sep + target
		} else {
			current = resolvedDir + sep + target
		}
	}
	return "", nil, fmt.Errorf("%s: too many symlink hops", path)
}

// sameMissingShadowPath reports whether two missing output paths name one file.
// The parents are resolved regular directories; a case-insensitive directory
// also folds names that differ only by case.
func sameMissingShadowPath(a, b string) bool {
	dirA, nameA := filepath.Split(a)
	dirB, nameB := filepath.Split(b)
	if nameA == "" || nameB == "" {
		return false
	}
	sameName := nameA == nameB
	if !sameName && !strings.EqualFold(nameA, nameB) {
		return false
	}
	infoA, err := os.Stat(dirA)
	if err != nil {
		return false
	}
	infoB, err := os.Stat(dirB)
	if err != nil || !os.SameFile(infoA, infoB) {
		return false
	}
	return sameName || shadowDirCaseInsensitive(dirA)
}

// shadowDirCaseInsensitive checks the filesystem holding dir by comparing an
// existing path component with its case-swapped spelling.
func shadowDirCaseInsensitive(dir string) bool {
	sep := string(os.PathSeparator)
	for p := filepath.Clean(dir); ; {
		parent := filepath.Dir(p)
		if parent == p {
			break
		}
		if alt, ok := swapASCIICase(filepath.Base(p)); ok {
			original, err := os.Stat(p)
			if err != nil {
				return false
			}
			altPath := parent + sep + alt
			if parent == sep {
				altPath = sep + alt
			}
			matched, err := os.Stat(altPath)
			if err != nil {
				return false
			}
			return os.SameFile(original, matched)
		}
		p = parent
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		alt, ok := swapASCIICase(entry.Name())
		if !ok {
			continue
		}
		original, err := os.Stat(dir + sep + entry.Name())
		if err != nil {
			continue
		}
		altPath := dir + sep + alt
		if dir == sep {
			altPath = sep + alt
		}
		matched, err := os.Stat(altPath)
		if err != nil {
			return false
		}
		return os.SameFile(original, matched)
	}
	return false
}

func swapASCIICase(name string) (string, bool) {
	for i := range len(name) {
		switch c := name[i]; {
		case 'a' <= c && c <= 'z':
			return name[:i] + string(c-'a'+'A') + name[i+1:], true
		case 'A' <= c && c <= 'Z':
			return name[:i] + string(c-'A'+'a') + name[i+1:], true
		}
	}
	return "", false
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
