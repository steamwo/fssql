package local

import (
	"path/filepath"
	"strings"
)

// Alias authorization is based on the resolved boundary, including aliases
// in ancestors such as macOS /var -> /private/var. localPath checks the final
// target or creation parent again before returning a filesystem path.
func (d *Driver) withinRootNamespace(p string) bool {
	if withinRoot(d.root, p) || d.configuredRoot != "" && withinRoot(d.configuredRoot, p) {
		return true
	}
	normalized, err := normalizePathNames(p)
	return err == nil && withinRoot(d.root, normalized)
}

// Walk the resolved tree, but emit URIs in the namespace used by the glob's
// literal prefix. Otherwise a valid short-name or symlink-root glob lists zero
// files because the matcher compares its prefix with unrelated canonical text.
func (d *Driver) listingRoot(prefix string) string {
	for _, root := range []string{d.configuredRoot, d.root} {
		if root == "" {
			continue
		}
		uri, err := URIFromPath(root)
		if err != nil {
			continue
		}
		key := uri.ObjectKey()
		if prefix != "" && (strings.HasPrefix(prefix, key+"/") || prefix == key || strings.HasPrefix(key, prefix)) {
			return root
		}
	}
	// Handle a Windows alias different from both spellings saved on the driver.
	candidate := filepath.FromSlash("/" + prefix)
	if len(prefix) >= 2 && prefix[1] == ':' {
		candidate = filepath.FromSlash(prefix)
	}
	normalized, err := normalizePathNames(candidate)
	if err != nil {
		return d.root
	}
	for _, root := range []string{d.configuredRoot, d.root} {
		if root == "" {
			continue
		}
		normalizedRoot, err := normalizePathNames(root)
		if err != nil {
			continue
		}
		display := candidate
		if withinRoot(normalizedRoot, normalized) {
			rel, err := filepath.Rel(normalizedRoot, normalized)
			if err != nil {
				continue
			}
			if rel != "." {
				for range strings.Split(rel, string(filepath.Separator)) {
					display = filepath.Dir(display)
				}
			}
		} else if withinRoot(normalized, normalizedRoot) {
			rel, err := filepath.Rel(normalized, normalizedRoot)
			if err != nil {
				continue
			}
			display = filepath.Join(display, rel)
		} else {
			continue
		}
		resolved, err := filepath.EvalSymlinks(display)
		if err == nil && withinRoot(d.root, resolved) && withinRoot(resolved, d.root) {
			return display
		}
	}
	return d.root
}
