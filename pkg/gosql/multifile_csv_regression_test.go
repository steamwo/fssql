package gosql

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMultifileCSVHeaderDriftRejected(t *testing.T) {
	root := t.TempDir()
	write := func(name, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("00.csv", "")
	write("a.csv", "id,\"amount\"\r\n11,21\r\n")
	write("b.csv", "\ufeffamount,id\r\n22,12\r\n")
	db, err := OpenSQLDB(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	uri, err := FileURI(filepath.Join(root, "a.csv"))
	if err != nil {
		t.Fatal(err)
	}
	glob := strings.TrimSuffix(uri, "a.csv") + "*.csv"
	count := func(options string) (int, error) {
		var n int
		err := db.QueryRow("SELECT count(*) FROM read_csv(?, header=true"+options+")", glob).Scan(&n)
		return n, err
	}
	if _, err := count(""); err == nil || !strings.Contains(err.Error(), "b.csv") || !strings.Contains(err.Error(), "header column 1") {
		t.Fatalf("wanted a file/column-specific drift error, got %v", err)
	}
	if n, err := count(", columns={'left':'BIGINT','right':'BIGINT'}, auto_detect=false"); err != nil || n != 2 {
		t.Fatalf("explicit positional columns got %d: %v", n, err)
	}
	write("b.csv", "\ufeffid,amount\r")
	if n, err := count(""); err != nil || n != 1 {
		t.Fatalf("header-only second file got %d: %v", n, err)
	}
	write("b.csv", "id,amount")
	if n, err := count(""); err != nil || n != 1 {
		t.Fatalf("header terminated by EOF should contribute no rows, got %d: %v", n, err)
	}
	write("b.csv", "\"id\",amount\r\n12,22")
	var sum sql.NullInt64
	if err := db.QueryRow("SELECT sum(id) FROM read_csv(?, header=true)", glob).Scan(&sum); err != nil || !sum.Valid || sum.Int64 != 23 {
		t.Fatalf("matching second file got %v: %v", sum, err)
	}
}
