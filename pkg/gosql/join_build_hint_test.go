package gosql

import "testing"

// An unused string must not hide the fact that the filtered input is cheap
// to build. The former right-side fallback exceeds the tiny temporary quota.
func TestJoinBuildHintWithUnusedVarcharAvoidsUnnecessarySpill(t *testing.T) {
	db, err := OpenSQLDB(Config{Workers: 1, MemoryLimitBytes: 64 << 20, SpillMemoryBudgetBytes: 4096, TempLimitBytes: 1024, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sql := `SELECT count(*) FROM
 (SELECT id,'unused' payload FROM range(4096) t(id) WHERE id<4) l JOIN
 (SELECT id,'unused' payload FROM range(4096) t(id)) r ON l.id=r.id+1`
	var count int64
	if err := db.QueryRow(sql).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("count=%d", count)
	}
}
