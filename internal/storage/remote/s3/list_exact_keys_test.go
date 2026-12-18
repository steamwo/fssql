package s3

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestS3GlobReadsExactObjectKeys(t *testing.T) {
	keys := []string{"items/a/b.csv", "items/a//b.csv", "items/part#2.csv", "items/part?.csv", "items/part*.csv", "items/part[1].csv", "items/part%23.csv", "items/part+1.csv"}
	contents := make(map[string]string, len(keys))
	for i, k := range keys {
		contents[k] = fmt.Sprintf("%02d", i)
	}
	d, ts := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			if r.URL.Query().Get("encoding-type") != "url" {
				t.Error("URL-encoded listing not requested")
			}
			fmt.Fprint(w, "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>")
			for _, key := range keys {
				if !strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
					continue
				}
				fmt.Fprint(w, "<Contents><Key>")
				_ = xml.EscapeText(w, []byte(url.PathEscape(key)))
				fmt.Fprint(w, "</Key><Size>2</Size><ETag>etag</ETag></Contents>")
			}
			fmt.Fprint(w, "</ListBucketResult>")
			return
		}
		key := strings.TrimPrefix(r.URL.Path, "/bucket/")
		data, ok := contents[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", "etag")
		w.Header().Set("Content-Length", "2")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Range", "bytes 0-1/2")
		w.WriteHeader(http.StatusPartialContent)
		fmt.Fprint(w, data)
	}))
	defer ts.Close()
	ctx := context.Background()
	reg, err := vfs.NewRegistry(d)
	if err != nil {
		t.Fatal(err)
	}
	planner := fileset.NewPlanner(reg)
	set, err := planner.Plan(ctx, "s3://bucket/items/**/*.csv", fileset.PlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if set.MatchedFiles() != len(keys) {
		t.Fatalf("files=%v", set.Files())
	}
	scope := memory.NewManager(1 << 20).NewScope()
	defer func() {
		if err := scope.Close(); err != nil {
			t.Error(err)
		}
	}()
	bm := memory.NewBufferManager(nil)
	seen := make(map[string]bool)
	for _, file := range set.Files() {
		u, err := vfs.ParseURI(file.URI.String())
		if err != nil || u.HasGlob() {
			t.Fatalf("literal %v became a glob: %v", file.URI, err)
		}
		key := u.ObjectKey()
		if seen[key] {
			t.Fatalf("duplicate key %q", key)
		}
		seen[key] = true
		obj, err := d.Stat(ctx, u)
		if err != nil {
			t.Fatal(err)
		}
		res, err := d.ReadRange(ctx, vfs.RangeRequest{URI: u, Length: 2, Expected: &obj.Identity}, scope, bm)
		if err != nil {
			t.Fatal(err)
		}
		got := string(res.Buffer.Bytes())
		res.Buffer.Release()
		if got != contents[key] {
			t.Fatalf("key %q read %q, want %q", key, got, contents[key])
		}
	}
	literal, err := planner.Plan(ctx, "s3://bucket/items/part%3F.csv", fileset.PlanOptions{})
	if err != nil || literal.MatchedFiles() != 1 || literal.Files()[0].URI.ObjectKey() != "items/part?.csv" {
		t.Fatalf("literal plan=%v err=%v", literal, err)
	}
	glob, err := planner.Plan(ctx, "s3://bucket/items/part?.csv", fileset.PlanOptions{})
	if err != nil || glob.MatchedFiles() != 2 {
		t.Fatalf("single-character glob=%v err=%v", glob, err)
	}
}

func TestS3GlobRejectsDuplicateIdenticalListedKey(t *testing.T) {
	d, ts := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "<ListBucketResult><Contents><Key>data/one.csv</Key><Size>1</Size><ETag>e</ETag></Contents><Contents><Key>data/one.csv</Key><Size>1</Size><ETag>e</ETag></Contents></ListBucketResult>")
	}))
	defer ts.Close()
	reg, err := vfs.NewRegistry(d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fileset.NewPlanner(reg).Plan(context.Background(), "s3://bucket/data/*.csv", fileset.PlanOptions{}); !errors.Is(err, fileset.ErrInvalidListing) {
		t.Fatalf("expected invalid listing, got %v", err)
	}
}

// Exercise publishing as well as listing and reads: this key is a single
// literal S3 address even though the final name contains a question mark.
func TestS3WritePublishesExactObjectKey(t *testing.T) {
	key := "out//part#1?%.csv"
	var published atomic.Bool
	d, ts := newTestDriver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bucket/"+key {
			t.Errorf("method %s addressed %q, want %q", r.Method, r.URL.Path, "/bucket/"+key)
			http.NotFound(w, r)
			return
		}
		switch r.Method {
		case http.MethodPut:
			published.Store(true)
			w.Header().Set("ETag", "exact")
			w.WriteHeader(http.StatusOK)
		case http.MethodHead, http.MethodGet:
			if !published.Load() {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Length", "0")
			w.Header().Set("ETag", "exact")
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer ts.Close()
	ctx := context.Background()
	u, err := vfs.ParseURI("s3://bucket/out//part%231%3F%25.csv")
	if err != nil {
		t.Fatal(err)
	}
	scope := memory.NewManager(32 << 20).NewScope()
	defer func() {
		if err := scope.Close(); err != nil {
			t.Error(err)
		}
	}()
	h, err := d.OpenWrite(ctx, u, vfs.WriteOptions{}, scope, memory.NewBufferManager(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Abort(ctx)
	if _, err := h.Close(ctx); err != nil || !published.Load() {
		t.Fatalf("published=%v err=%v", published.Load(), err)
	}
}
