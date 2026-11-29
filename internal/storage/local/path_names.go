package local

import (
	"errors"
	"os"
	"path/filepath"
)

// Resolve the existing prefix, including 8.3 names and ancestor directory
// aliases. Missing destination/prefix suffixes are appended without accessing
// them. Callers must validate the resulting path against the physical root.
func normalizePathNames(p string) (string, error) {
	current := filepath.Clean(p)
	var suffix []string
	for {
		expanded, err := filepath.EvalSymlinks(current)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				expanded = filepath.Join(expanded, suffix[i])
			}
			return filepath.Clean(expanded), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", err
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}
