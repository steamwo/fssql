package sftp_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/remote"
	sftp "github.com/steamwo/fssql/internal/storage/remote/sftp"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

type listGlobSFTPSession struct {
	*fakeSession
	calls int
}

func (s *listGlobSFTPSession) List(ctx context.Context, dir string) ([]sftp.DirEntry, error) {
	s.calls++
	if dir != "/data/2026" {
		return nil, fmt.Errorf("wrong SFTP directory %q", dir)
	}
	return []sftp.DirEntry{
		{Name: "part-b.csv", Info: sftp.FileInfo{Size: 1}},
		{Name: "part-a#.csv", Info: sftp.FileInfo{Size: 1}},
		{Name: "part-folder.csv", Info: sftp.FileInfo{IsDir: true}},
	}, ctx.Err()
}

func TestSFTPGlobListsFixedDirectoryOnce(t *testing.T) {
	ctx := context.Background()
	sess := &listGlobSFTPSession{fakeSession: &fakeSession{}}
	mgr := sftp.NewManager(2, 2, sftp.SessionFactoryFunc(func(context.Context, remote.ClientKey) (sftp.Session, error) { return sess, nil }))
	driver, err := sftp.NewDriver(key(), mgr, 1)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := vfs.NewRegistry(driver)
	if err != nil {
		t.Fatal(err)
	}
	set, err := fileset.NewPlanner(reg.WithObjectViews(nil)).Plan(ctx, "sftp://host.test:22/data/2026/part-*.csv", fileset.PlanOptions{ListPageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	files := set.Files()
	if sess.calls != 1 || len(files) != 2 || files[0].URI.Path != "/data/2026/part-a#.csv" || files[1].URI.Path != "/data/2026/part-b.csv" {
		t.Fatalf("calls=%d files=%v", sess.calls, files)
	}
}
