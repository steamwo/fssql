package gosql

import (
	"context"
	"testing"
)

func TestInferredJoinFilterPreservesProjectionErrors(t *testing.T) {
	for _, sql := range []string{
		`SELECT l.id FROM (SELECT CAST(1 AS BIGINT) id) l JOIN (SELECT CAST(9223372036854775807 AS BIGINT) id) r ON l.id=r.id+1 WHERE l.id<100`,
		`SELECT l.id FROM (SELECT CAST(1 AS BIGINT) id) l JOIN (SELECT id,CAST(CASE WHEN id=2 THEN 'bad' ELSE '1' END AS BIGINT) unused FROM range(3) t(id)) r ON l.id=r.id WHERE l.id=1`,
	} {
		db, err := Open(Config{Workers: 1, TempDir: t.TempDir(), ManifestDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.QueryChunks(context.Background(), sql, func(*Chunk) error { return nil })
		if err == nil {
			t.Errorf("inferred filter hid an evaluation error: %s", sql)
		}
		if db.MemoryUsed() != 0 || db.temporary.Used() != 0 {
			t.Error("query error retained managed resources")
		}
		db.Close()
	}
}
