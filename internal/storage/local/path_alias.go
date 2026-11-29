package local

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/steamwo/fssql/internal/storage/vfs"
)

// Build the authorized namespace from trusted root/ancestor paths once. Never
// discover new root aliases by resolving a caller-supplied out-of-root path.
func rootNamespaces(configured, resolved string) []string {
	var roots []string
	add := func(p string) {
		for _, r := range roots {
			if p == r {
				return
			}
		}
		roots = append(roots, p)
	}
	add(configured)
	add(resolved)
	for ancestor := filepath.Dir(configured); ; ancestor = filepath.Dir(ancestor) {
		physical, err := filepath.EvalSymlinks(ancestor)
		if err == nil && withinResolvedRoot(physical, resolved) {
			if rel, err := filepath.Rel(physical, resolved); err == nil {
				add(filepath.Join(ancestor, rel))
			}
		}
		if next := filepath.Dir(ancestor); next == ancestor {
			break
		}
	}
	originals := append([]string(nil), roots...)
	for _, root := range originals {
		if p, err := normalizePathNames(root); err == nil {
			add(p)
		}
	}
	return roots
}

func (d *Driver) withinRootNamespace(p string) bool {
	for _, root := range d.namespaces {
		if withinResolvedRoot(root, p) {
			return true
		}
	}
	// Windows short names are checked component-by-component, before a lookup
	// can traverse any untrusted component or contact another UNC volume.
	for _, root := range d.namespaces {
		if display, ok := alternateRoot(root, p); ok && withinResolvedRoot(display, p) {
			return true
		}
	}
	return false
}

// Walk the resolved tree but return names matching the authorized glob prefix.
func (d *Driver) listingRoot(prefix string) string {
	for _, root := range d.namespaces {
		uri, err := URIFromPath(root)
		if err != nil {
			continue
		}
		key := uri.ObjectKey()
		if prefix != "" && (strings.HasPrefix(prefix, key+"/") || prefix == key || strings.HasPrefix(key, prefix)) {
			return root
		}
	}
	candidate := filepath.FromSlash("/" + prefix)
	if len(prefix) >= 2 && prefix[1] == ':' {
		candidate = filepath.FromSlash(prefix)
	}
	for _, root := range d.namespaces {
		if display, ok := alternateRoot(root, candidate); ok {
			return display
		}
	}
	return d.root
}

// SameFile compares identities only after both URI namespaces and physical
// paths are authorized. Directory views use this to hide catalog aliases.
func (d *Driver) SameFile(ctx context.Context, a, b vfs.URI) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	pa, err := d.localPath(a, true)
	if err != nil {
		return false, err
	}
	pb, err := d.localPath(b, true)
	if err != nil {
		return false, err
	}
	ai, err := os.Stat(pa)
	if err != nil {
		return false, err
	}
	bi, err := os.Stat(pb)
	if err != nil {
		return false, err
	}
	return os.SameFile(ai, bi), nil
}
