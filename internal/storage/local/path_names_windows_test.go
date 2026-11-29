package local

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestWindowsLongAndShortRootNames(t *testing.T) {
	raw := filepath.Join(t.TempDir(), "Long directory name for short aliases")
	if err := os.Mkdir(raw, 0700); err != nil {
		t.Fatal(err)
	}
	long, err := normalizePathNames(raw)
	if err != nil {
		t.Fatal(err)
	}
	ptr, err := syscall.UTF16PtrFromString(long)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]uint16, 32768)
	n, err := syscall.GetShortPathName(ptr, &buf[0], uint32(len(buf)))
	if err != nil {
		t.Fatal(err)
	}
	short := syscall.UTF16ToString(buf[:n])
	if strings.EqualFold(long, short) {
		t.Skip("filesystem does not expose an 8.3 alias")
	}
	if err := os.WriteFile(filepath.Join(long, "input.csv"), []byte("id\n1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, configured := range []string{short, long} {
		driver, err := NewDriver(configured)
		if err != nil {
			t.Fatal(err)
		}
		scope, bm := managed(t, 1<<20)
		for _, requested := range []string{short, long} {
			if _, err := driver.Stat(context.Background(), mustURI(t, filepath.Join(requested, "input.csv"))); err != nil {
				t.Fatal(err)
			}
			prefix := mustURI(t, requested).ObjectKey() + "/"
			page, err := driver.List(context.Background(), mustURI(t, requested), vfs.ListOptions{Prefix: prefix})
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Entries) != 1 || !strings.HasPrefix(page.Entries[0].URI.ObjectKey(), prefix) {
				t.Fatalf("short/long listing=%+v", page)
			}
			destination := mustURI(t, filepath.Join(requested, "new.csv"))
			handle, err := driver.OpenAtomicPublishWrite(context.Background(), destination, vfs.WriteOptions{IfNoneMatch: true}, scope, bm)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = handle.Write(context.Background(), []byte("ok")); err != nil {
				t.Fatal(err)
			}
			if _, err = handle.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(filepath.Join(long, "new.csv")); err != nil {
				t.Fatal(err)
			}
		}
		if err := scope.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWindowsAliasAuthorizationStopsBeforeUntrustedLookup(t *testing.T) {
	cases := []struct {
		candidate   string
		lookupNames []string
		want        bool
		calls       int
	}{
		{`\\untrusted-host\share\fssql.json`, nil, false, 0},
		{`C:\outside\fssql.json`, nil, false, 0},
		{`D:\allowed\data\fssql.json`, nil, false, 0},
		{`C:\ALLOWE~1\data\fssql.json`, []string{"outside"}, false, 1},
		{`C:\ALLOWE~1\data\fssql.json`, []string{"allowed"}, true, 1},
		{`C:\ALLOWED\data\fssql.json`, []string{"allowed"}, true, 1},
		{`C:\ALLOWED\data\fssql.json`, []string{"ALLOWED"}, false, 1},
	}
	for _, tc := range cases {
		calls := 0
		_, ok := alternateWindowsRoot(`C:\allowed\data`, tc.candidate, func(p string) (string, error) {
			if calls >= len(tc.lookupNames) {
				t.Fatalf("unexpected lookup: %s", p)
			}
			name := tc.lookupNames[calls]
			calls++
			return name, nil
		})
		if ok != tc.want || calls != tc.calls {
			t.Fatalf("candidate=%s authorized=%v calls=%d", tc.candidate, ok, calls)
		}
	}
}

func TestWindowsResolvedRootUsesActualComponentCase(t *testing.T) {
	if !withinResolvedRoot(`C:\Data`, `c:\Data\file`) {
		t.Fatal("drive case changed physical root")
	}
	if withinResolvedRoot(`C:\Data`, `C:\data\file`) {
		t.Fatal("case-sensitive sibling crossed physical root")
	}
	if withinResolvedRoot(`C:\Data`, `C:\DataOutside\file`) {
		t.Fatal("sibling prefix crossed physical root")
	}
	if !withinResolvedRoot(`\\server\share\Data`, `\\SERVER\SHARE\Data\file`) {
		t.Fatal("UNC volume case changed physical root")
	}
}
