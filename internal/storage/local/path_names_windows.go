package local

import (
	"fmt"
	"path/filepath"
	"strings"
	"syscall"
)

// Only trusted root paths call this; GetLongPathName retains junction names.
func normalizePathNames(p string) (string, error) {
	ptr, err := syscall.UTF16PtrFromString(p)
	if err != nil {
		return "", err
	}
	buf := make([]uint16, 260)
	for {
		n, err := syscall.GetLongPathName(ptr, &buf[0], uint32(len(buf)))
		if err != nil {
			return "", err
		}
		if n == 0 {
			return "", fmt.Errorf("local: empty normalized root")
		}
		if n < uint32(len(buf)) {
			return filepath.Clean(syscall.UTF16ToString(buf[:n])), nil
		}
		if n > 32768 {
			return "", fmt.Errorf("local: normalized root too long")
		}
		buf = make([]uint16, n+1)
	}
}

func alternateRoot(root, candidate string) (string, bool) {
	return alternateWindowsRoot(root, candidate, longBaseName)
}

func longBaseName(p string) (string, error) {
	ptr, err := syscall.UTF16PtrFromString(p)
	if err != nil {
		return "", err
	}
	var data syscall.Win32finddata
	handle, err := syscall.FindFirstFile(ptr, &data)
	if err != nil {
		return "", err
	}
	defer syscall.FindClose(handle)
	return syscall.UTF16ToString(data.FileName[:]), nil
}

func pathComponents(p, volume string) []string {
	return strings.FieldsFunc(p[len(volume):], func(r rune) bool { return r == '\\' || r == '/' })
}

func alternateWindowsRoot(root, candidate string, lookup func(string) (string, error)) (string, bool) {
	rv, cv := filepath.VolumeName(root), filepath.VolumeName(candidate)
	if rv == "" || !strings.EqualFold(rv, cv) || !filepath.IsAbs(candidate) {
		return "", false
	}
	expected, actual := pathComponents(root, rv), pathComponents(candidate, cv)
	prefix := cv + string(filepath.Separator)
	for i := 0; i < min(len(expected), len(actual)); i++ {
		prefix = filepath.Join(prefix, actual[i])
		if expected[i] == actual[i] {
			continue
		}
		// Ordinary name mismatches are not aliases. Resolve an 8.3 leaf only
		// after every ancestor has matched an authorized root component.
		if !strings.EqualFold(expected[i], actual[i]) && !strings.Contains(actual[i], "~") {
			return "", false
		}
		name, err := lookup(prefix)
		if err != nil || name != expected[i] {
			return "", false
		}
	}
	display := cv + string(filepath.Separator)
	for i := range expected {
		if i < len(actual) {
			display = filepath.Join(display, actual[i])
		} else {
			display = filepath.Join(display, expected[i])
		}
	}
	return display, true
}

// EvalSymlinks returns actual component casing. Keep that casing for the
// physical boundary, including NTFS directories with case sensitivity enabled.
func withinResolvedRoot(root, candidate string) bool {
	rv, cv := filepath.VolumeName(root), filepath.VolumeName(candidate)
	if !strings.EqualFold(rv, cv) {
		return false
	}
	r, c := filepath.Clean(root[len(rv):]), filepath.Clean(candidate[len(cv):])
	return r == c || strings.HasPrefix(c, strings.TrimSuffix(r, string(filepath.Separator))+string(filepath.Separator))
}
