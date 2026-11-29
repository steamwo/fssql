//go:build !windows

package local

import "path/filepath"

func normalizePathNames(p string) (string, error)         { return filepath.Clean(p), nil }
func alternateRoot(root, candidate string) (string, bool) { return "", false }
func withinResolvedRoot(root, candidate string) bool      { return withinRoot(root, candidate) }
