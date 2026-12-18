package webdav

import (
	"context"
	"testing"

	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestWebDAVGlobListsFixedDirectoryOnce(t *testing.T) {
	fixture := newDAVFixture()
	fixture.files["/data/2026/part-a.csv"] = []byte("a")
	fixture.files["/data/2026/part-b.csv"] = []byte("b")
	fixture.files["/data/2026/not-a-match.csv"] = []byte("c")
	fixture.files["/data/2026/sub/part-c.csv"] = []byte("d")
	driver, _ := newTestDriver(t, fixture, 1)
	reg, err := vfs.NewRegistry(driver)
	if err != nil {
		t.Fatal(err)
	}
	set, err := fileset.NewPlanner(reg.WithObjectViews(nil)).Plan(context.Background(), "webdav://"+driver.Key.Endpoint+"/data/2026/part-*.csv", fileset.PlanOptions{ListPageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	files := set.Files()
	if len(files) != 2 || files[0].URI.Path != "/data/2026/part-a.csv" || files[1].URI.Path != "/data/2026/part-b.csv" {
		t.Fatalf("files=%v", files)
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.propfindCalls != 1 || fixture.propfindPath != "/data/2026/" {
		t.Fatalf("PROPFIND calls=%d path=%q", fixture.propfindCalls, fixture.propfindPath)
	}
}
