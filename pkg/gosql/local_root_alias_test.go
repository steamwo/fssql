package gosql

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestLocalRootAliasGlobReadAndCopy(t *testing.T) {
	parent := t.TempDir()
	real := filepath.Join(parent, "real data")
	alias := filepath.Join(parent, "linked data")
	if err := os.Mkdir(real, 0700); err != nil {
		t.Fatal(err)
	}
	var err error
	if runtime.GOOS == "windows" {
		err = exec.Command("cmd.exe", "/c", "mklink", "/J", alias, real).Run()
	} else {
		err = os.Symlink(real, alias)
	}
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{"a.csv": "id\n1\n", "b.csv": "id\n2\n"} {
		if err := os.WriteFile(filepath.Join(real, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := OpenSQLDB(Config{LocalFiles: &LocalFileConfig{RootDir: alias}, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, root := range []string{alias, real} {
		uri, err := FileURI(filepath.Join(root, "*.csv"))
		if err != nil {
			t.Fatal(err)
		}
		var sum int64
		if err := db.QueryRow("SELECT sum(id) FROM read_csv(?, header=true)", uri).Scan(&sum); err != nil {
			t.Fatal(err)
		}
		if sum != 3 {
			t.Fatalf("sum=%d root=%s", sum, root)
		}
	}
	uri, err := FileURI(filepath.Join(alias, "out.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("COPY (SELECT 7 AS id) TO ? (FORMAT CSV, HEADER true)", uri); err != nil {
		t.Fatal(err)
	}
	var id int64
	if err := db.QueryRow("SELECT id FROM read_csv(?, header=true)", uri).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id != 7 {
		t.Fatalf("copied id=%d", id)
	}
}

func TestReadOnlyLocalDriverHidesCatalogThroughRootAliases(t *testing.T) {
	parent := t.TempDir()
	real := filepath.Join(parent, "real")
	alias := filepath.Join(parent, "alias")
	if err := os.Mkdir(real, 0700); err != nil {
		t.Fatal(err)
	}
	var err error
	if runtime.GOOS == "windows" {
		err = exec.Command("cmd.exe", "/c", "mklink", "/J", alias, real).Run()
	} else {
		err = os.Symlink(real, alias)
	}
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{directoryCatalogFile: `{"tables":[]}`, "rows.json": `[{"id":1}]`} {
		if err := os.WriteFile(filepath.Join(real, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	driver, err := publicLocalDriver(LocalFileConfig{RootDir: alias}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{alias, real} {
		raw, err := FileURI(filepath.Join(root, directoryCatalogFile))
		if err != nil {
			t.Fatal(err)
		}
		uri, err := vfs.ParseURI(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := driver.Stat(context.Background(), uri); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("catalog visible through %s: %v", root, err)
		}
		base, err := vfs.ParseURI("file:///")
		if err != nil {
			t.Fatal(err)
		}
		rootRaw, err := FileURI(root)
		if err != nil {
			t.Fatal(err)
		}
		rootURI, err := vfs.ParseURI(rootRaw)
		if err != nil {
			t.Fatal(err)
		}
		page, err := driver.List(context.Background(), base, vfs.ListOptions{Prefix: rootURI.ObjectKey() + "/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Entries) != 1 || !strings.HasSuffix(page.Entries[0].URI.Path, "rows.json") {
			t.Fatalf("catalog leaked in alias listing: %+v", page)
		}
	}
}
