package remote

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/steamwo/fssql/internal/storage/vfs"
)

// ListDirectoryPrefix splits a filter's literal path prefix into the directory
// to fetch once and the filename prefix to match locally.
func ListDirectoryPrefix(base vfs.URI, prefix string) (vfs.URI, string) {
	prefix = strings.TrimPrefix(prefix, "/")
	if i := strings.LastIndexByte(prefix, '/'); i >= 0 {
		base.Path = path.Join("/", base.Path, prefix[:i])
		prefix = prefix[i+1:]
	} else {
		base.Path = path.Join("/", base.Path)
	}
	base.Raw = base.String()
	return base, prefix
}

// ListChildURI preserves literal URI punctuation in remote file names.
func ListChildURI(dir vfs.URI, name string) (vfs.URI, error) {
	if name == "" || name == "." || name == ".." || path.Base(name) != name {
		return vfs.URI{}, fmt.Errorf("remote: expected a directory entry name, got %q", name)
	}
	dir.Path = path.Join("/", dir.Path, name)
	dir.Raw = dir.String()
	return dir, nil
}

func FilterDirectoryEntries(entries []vfs.ListEntry, dir vfs.URI, prefix string) []vfs.ListEntry {
	parent := path.Clean(dir.Path)
	n := 0
	for _, entry := range entries {
		if path.Dir(entry.URI.Path) == parent && strings.HasPrefix(path.Base(entry.URI.Path), prefix) {
			entries[n] = entry
			n++
		}
	}
	clear(entries[n:])
	return entries[:n]
}

func WalkDirectoryEntries(ctx context.Context, entries []vfs.ListEntry, visit func(vfs.ListEntry) error) error {
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(entry); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func PageDirectoryEntries(entries []vfs.ListEntry, opts vfs.ListOptions) (vfs.ListPage, error) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].URI.Path < entries[j].URI.Path })
	start := 0
	if opts.ContinuationToken != "" {
		n, err := strconv.Atoi(opts.ContinuationToken)
		if err != nil || n < 0 || n > len(entries) {
			return vfs.ListPage{}, fmt.Errorf("remote: invalid directory continuation token")
		}
		start = n
	}
	limit := opts.MaxKeys
	if limit <= 0 {
		limit = 1000
	}
	end := start + min(limit, len(entries)-start)
	page := vfs.ListPage{Entries: entries[start:end]}
	if end < len(entries) {
		page.Truncated, page.NextContinuationToken = true, strconv.Itoa(end)
	}
	return page, nil
}
