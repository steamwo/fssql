package ftp

import (
	"context"
	"fmt"
	"testing"

	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/remote"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

type listGlobFTPSession struct {
	*fakeSession
	calls int
}

func (s *listGlobFTPSession) List(ctx context.Context, dir string) ([]DirEntry, error) {
	s.calls++
	if dir != "/data/2026" {
		return nil, fmt.Errorf("wrong MLSD directory %q", dir)
	}
	return []DirEntry{
		{Name: "part-b.csv", Info: FileInfo{Size: 1}},
		{Name: "part-a.csv", Info: FileInfo{Size: 1}},
		{Name: "part-folder.csv", Info: FileInfo{IsDir: true}},
	}, ctx.Err()
}

func TestFTPGlobListsFixedDirectoryOnce(t *testing.T) {
	ctx := context.Background()
	sess := &listGlobFTPSession{fakeSession: newFakeSession()}
	key := remote.ClientKey{Endpoint: "example.com:990", CredentialScope: "test", SecurityProfile: "tls"}
	mgr := NewManager(2, 2, SessionFactoryFunc(func(context.Context, remote.ClientKey) (Session, error) { return sess, nil }))
	driver, err := NewDriver("ftps", key, mgr, 1)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := vfs.NewRegistry(driver)
	if err != nil {
		t.Fatal(err)
	}
	p := fileset.NewPlanner(reg.WithObjectViews(nil))
	set, err := p.Plan(ctx, "ftps://example.com:990/data/2026/part-*.csv", fileset.PlanOptions{ListPageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	files := set.Files()
	if sess.calls != 1 || len(files) != 2 || files[0].URI.Path != "/data/2026/part-a.csv" || files[1].URI.Path != "/data/2026/part-b.csv" {
		t.Fatalf("calls=%d files=%v", sess.calls, files)
	}
	if _, err := p.Plan(ctx, "ftps://example.com:990/data/**/*.csv", fileset.PlanOptions{}); err == nil || sess.calls != 1 {
		t.Fatalf("expected clear rejection without another MLSD: calls=%d err=%v", sess.calls, err)
	}
}
