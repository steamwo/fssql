package gosql

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStrictJSONSourceSchema(t *testing.T) {
	for _, format := range []string{"json", "ndjson"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "data."+format)
			writeRecord := func(record string) {
				t.Helper()
				if format == "json" {
					record = "[" + record + "]"
				} else {
					record += "\n"
				}
				if err := os.WriteFile(path, []byte(record), 0600); err != nil {
					t.Fatal(err)
				}
			}
			u, err := FileURI(path)
			if err != nil {
				t.Fatal(err)
			}
			db, err := OpenSQLDB(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			declared := " FROM read_" + format + "(?, columns={'id':'BIGINT','label':'VARCHAR'}"
			scan := func(selected, suffix string) (int, error) {
				t.Helper()
				var n int
				err := db.QueryRow("SELECT "+selected+declared+suffix+")", u).Scan(&n)
				return n, err
			}
			writeRecord("{\"id\":1,\"extra\":true}")
			if n, err := scan("id", ", strict_schema=false"); err != nil || n != 1 {
				t.Fatalf("default explicit schema must remain permissive: id=%d, err=%v", n, err)
			}
			for _, tc := range []struct{ record, projection, want string }{
				{"{\"id\":1,\"label\":\"ok\",\"extra\":true}", "count(*)", "unexpected field \"extra\""},
				{"{}", "count(*)", "missing field \"id\""},
				{"{\"id\":1}", "id", "missing field \"label\""},
				{"{\"id\":\"wrong\",\"label\":\"ok\"}", "count(*)", "expected BIGINT"},
				{"{\"id\":1,\"label\":42}", "id", "expected VARCHAR string"},
				{"{\"id\":1,\"id\":2,\"label\":\"ok\"}", "count(*)", "duplicate field \"id\""},
			} {
				writeRecord(tc.record)
				if _, err := scan(tc.projection, ", strict_schema=true"); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("record=%s projection=%s error=%v, want %q", tc.record, tc.projection, err, tc.want)
				}
			}
			writeRecord("{\"label\":null,\"id\":9}")
			if n, err := scan("id", ", strict_schema=true"); err != nil || n != 9 {
				t.Fatalf("reordered keys and explicit NULL: id=%d, err=%v", n, err)
			}
			if err := db.QueryRow("SELECT count(*) FROM read_"+format+"(?, strict_schema=true)", u).Scan(new(int)); err == nil || !strings.Contains(err.Error(), "requires explicit columns") {
				t.Fatalf("strict without explicit schema: %v", err)
			}
			writeRecord("{\"id\":9007199254740993}")
			query := "SELECT id FROM read_" + format + "(?, columns={'id':'DOUBLE'}"
			var approximated float64
			if err := db.QueryRow(query+")", u).Scan(&approximated); err != nil || approximated != 9007199254740992 {
				t.Fatalf("explicit approximate DOUBLE changed: got %g, err=%v", approximated, err)
			}
			if err := db.QueryRow(query+", strict_schema=true)", u).Scan(&approximated); err == nil || !strings.Contains(err.Error(), "cannot be represented exactly as DOUBLE") {
				t.Fatalf("strict approximate DOUBLE must reject a rounded integer: %v", err)
			}
		})
	}
}

func TestStrictCSVSourceSchema(t *testing.T) {
	root := t.TempDir()
	write := func(name, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("a.csv", "id,amount\n1,20\n")
	write("b.csv", "amount,id\n30,2\n")
	db, err := OpenSQLDB(Config{LocalFiles: &LocalFileConfig{RootDir: root}, TempDir: t.TempDir(), ManifestDir: t.TempDir(), Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	glob, err := FileURI(filepath.Join(root, "*.csv"))
	if err != nil {
		t.Fatal(err)
	}
	count := func(suffix string) (int, error) {
		t.Helper()
		var n int
		err := db.QueryRow("SELECT count(*) FROM read_csv(?, header=true, columns={'id':'BIGINT','amount':'BIGINT'}"+suffix+")", glob).Scan(&n)
		return n, err
	}
	if n, err := count(""); err != nil || n != 2 {
		t.Fatalf("default explicit schema must remain positional: count=%d, err=%v", n, err)
	}
	for _, tc := range []struct{ data, want string }{
		{"amount,id\n30,2\n", "header column 1"},
		{"id,amount\n2,wrong\n", "column 2: invalid BIGINT"},
		{"id,id\n2,30\n", "header column 2"},
	} {
		write("b.csv", tc.data)
		if _, err := count(", strict_schema=true"); err == nil || !strings.Contains(err.Error(), "b.csv") || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("CSV %q: error=%v, want filename and %q", tc.data, err, tc.want)
		}
	}
	write("b.csv", "\"id\",amount\n2,\n")
	if n, err := count(", strict_schema=true"); err != nil || n != 2 {
		t.Fatalf("strict identical headers and typed NULL: count=%d, err=%v", n, err)
	}
	if err := db.QueryRow("SELECT count(*) FROM read_csv(?, columns={'id':'BIGINT'}, strict_schema=true)", glob).Scan(new(int)); err == nil || !strings.Contains(err.Error(), "requires header=true and explicit columns") {
		t.Fatalf("strict without header: %v", err)
	}
}

func TestStrictDirectorySchemaValidatesUnselectedColumnsAtOpen(t *testing.T) {
	root := t.TempDir()
	manifest := "{\"tables\":[{\"name\":\"orders\",\"format\":\"ndjson\",\"pattern\":\"*.ndjson\",\"options\":{\"columns\":\"id BIGINT\",\"strict_schema\":true,\"validate_schema\":true}}]}"
	for name, content := range map[string]string{directoryCatalogFile: manifest, "a.ndjson": "{\"id\":1}\n", "b.ndjson": "{\"id\":2,\"extra\":true}\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := OpenDirectorySQLDB(context.Background(), root, Config{TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if db != nil {
		defer db.Close()
		t.Fatal("strict validation must not return a database")
	}
	if err == nil || !strings.Contains(err.Error(), "b.ndjson") || !strings.Contains(err.Error(), "unexpected field \"extra\"") {
		t.Fatalf("open with strict schema and an unexpected field: %v", err)
	}
}
