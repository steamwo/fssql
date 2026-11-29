package local

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/storage/vfs"
)

func testDirectoryAlias(t *testing.T, alias, target string) {
	t.Helper()
	var err error
	if runtime.GOOS == "windows" {
		err = exec.Command("cmd.exe", "/c", "mklink", "/J", alias, target).Run()
	} else {
		err = os.Symlink(target, alias)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestConfiguredRootAliasReadListPublishAndEscape(t *testing.T) {
	parent := t.TempDir()
	real := filepath.Join(parent, "real data")
	alias := filepath.Join(parent, "alias data")
	if err := os.Mkdir(real, 0700); err != nil {
		t.Fatal(err)
	}
	testDirectoryAlias(t, alias, real)
	for _, name := range []string{"a.csv", "b.csv"} {
		if err := os.WriteFile(filepath.Join(real, name), []byte("id\n1\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	driver, err := NewDriver(alias)
	if err != nil {
		t.Fatal(err)
	}
	scope, bm := managed(t, 1<<20)
	defer scope.Close()
	for _, root := range []string{alias, real} {
		t.Run(filepath.Base(root), func(t *testing.T) {
			uri := mustURI(t, filepath.Join(root, "a.csv"))
			if _, err := driver.Stat(context.Background(), uri); err != nil {
				t.Fatal(err)
			}
			result, err := driver.ReadRange(context.Background(), vfs.RangeRequest{URI: uri, Offset: 0, Length: 5}, scope, bm)
			if err != nil {
				t.Fatal(err)
			}
			if string(result.Buffer.Bytes()) != "id\n1\n" {
				t.Fatal("wrong alias data")
			}
			result.Buffer.Release()
			prefix := mustURI(t, root).ObjectKey() + "/"
			page, err := driver.List(context.Background(), mustURI(t, root), vfs.ListOptions{Prefix: prefix})
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Entries) != 2 {
				t.Fatalf("alias listing matched %d files", len(page.Entries))
			}
			for _, e := range page.Entries {
				if !strings.HasPrefix(e.URI.ObjectKey(), prefix) {
					t.Fatalf("listing changed URI namespace: %s", e.URI.String())
				}
			}
		})
	}
	output := mustURI(t, filepath.Join(alias, "out.csv"))
	writer, err := driver.OpenAtomicPublishWrite(context.Background(), output, vfs.WriteOptions{IfNoneMatch: true}, scope, bm)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = writer.Write(context.Background(), []byte("result")); err != nil {
		t.Fatal(err)
	}
	if _, err = writer.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(real, "out.csv")); err != nil || string(data) != "result" {
		t.Fatalf("publish=%q err=%v", data, err)
	}
	outside := t.TempDir()
	escape := filepath.Join(real, "escape")
	testDirectoryAlias(t, escape, outside)
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := driver.Stat(context.Background(), mustURI(t, filepath.Join(alias, "escape", "secret"))); err == nil {
		t.Fatal("read escaped alias root")
	}
	if _, err := driver.OpenWrite(context.Background(), mustURI(t, filepath.Join(alias, "escape", "new")), vfs.WriteOptions{}, scope, bm); err == nil {
		t.Fatal("write escaped alias root")
	}
	sibling := alias + "-outside"
	if err := os.Mkdir(sibling, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := driver.localPath(mustURI(t, filepath.Join(sibling, "new")), false); err == nil {
		t.Fatal("prefix sibling escaped root")
	}
}

func TestDanglingFileSymlinkCannotCreateOutsideRoot(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	target := filepath.Join(outside, "must-not-exist.csv")
	link := filepath.Join(root, "dangling.csv")
	if err := os.Symlink(target, link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("file symlink privilege unavailable: %v", err)
		}
		t.Fatal(err)
	}
	driver, err := NewDriver(root)
	if err != nil {
		t.Fatal(err)
	}
	scope, bm := managed(t, 1<<20)
	defer scope.Close()
	uri := mustURI(t, link)
	for _, atomic := range []bool{false, true} {
		var handle vfs.WriteHandle
		if atomic {
			handle, err = driver.OpenAtomicPublishWrite(context.Background(), uri, vfs.WriteOptions{}, scope, bm)
		} else {
			handle, err = driver.OpenWrite(context.Background(), uri, vfs.WriteOptions{}, scope, bm)
		}
		if err == nil {
			handle.Abort(context.Background())
			t.Fatal("write followed dangling symlink")
		}
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("outside target was touched: %v", err)
	}
}

func TestRootAndAncestorAliasesShareOnePhysicalBoundary(t *testing.T) {
	parent := t.TempDir()
	realParent := filepath.Join(parent, "physical")
	aliasParent := filepath.Join(parent, "ancestor")
	if err := os.Mkdir(realParent, 0700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(realParent, "data")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	testDirectoryAlias(t, aliasParent, realParent)
	testDirectoryAlias(t, filepath.Join(realParent, "configured"), root)
	if err := os.WriteFile(filepath.Join(root, "input.csv"), []byte("ok"), 0600); err != nil {
		t.Fatal(err)
	}
	driver, err := NewDriver(filepath.Join(aliasParent, "configured"))
	if err != nil {
		t.Fatal(err)
	}
	requested := filepath.Join(aliasParent, "data")
	if _, err := driver.Stat(context.Background(), mustURI(t, filepath.Join(requested, "input.csv"))); err != nil {
		t.Fatal(err)
	}
	prefix := mustURI(t, requested).ObjectKey() + "/"
	page, err := driver.List(context.Background(), mustURI(t, requested), vfs.ListOptions{Prefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Entries) != 1 || !strings.HasPrefix(page.Entries[0].URI.ObjectKey(), prefix) {
		t.Fatalf("ancestor alias listing=%+v", page)
	}
}

func TestUndeclaredOutsideAliasIsNotAnAuthorizedNamespace(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "input.csv"), []byte("ok"), 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(outside, "undeclared")
	testDirectoryAlias(t, alias, root)
	driver, err := NewDriver(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := driver.Stat(context.Background(), mustURI(t, filepath.Join(alias, "input.csv"))); err == nil {
		t.Fatal("outside alias was implicitly authorized")
	}
	if _, err := driver.SameFile(context.Background(), mustURI(t, filepath.Join(alias, "input.csv")), mustURI(t, filepath.Join(root, "input.csv"))); err == nil {
		t.Fatal("identity comparison bypassed namespace authorization")
	}
}
