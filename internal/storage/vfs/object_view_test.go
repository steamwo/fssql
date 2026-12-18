package vfs

import (
	"context"
	"errors"
	"testing"
)

type objectViewWalkDriver struct {
	Driver
	calls int
}

func (*objectViewWalkDriver) Scheme() string { return "mem" }
func (d *objectViewWalkDriver) WalkList(_ context.Context, u URI, prefix string, visit func(ListEntry) error) error {
	d.calls++
	if prefix != "dir/" {
		return errors.New("wrong directory prefix")
	}
	u.Path = "/dir/test"
	return visit(ListEntry{URI: u})
}

type objectViewNonWalkDriver struct{ Driver }

func (*objectViewNonWalkDriver) Scheme() string { return "other" }

func TestObjectViewRegistryPreservesOptionalListWalker(t *testing.T) {
	walk := &objectViewWalkDriver{}
	r, err := NewRegistry(walk, &objectViewNonWalkDriver{})
	if err != nil {
		t.Fatal(err)
	}
	wrapped := r.WithObjectViews(nil)
	base, err := ParseURI("mem://root/")
	if err != nil {
		t.Fatal(err)
	}
	d, err := wrapped.DriverFor(base)
	if err != nil {
		t.Fatal(err)
	}
	w, ok := d.(ListWalker)
	if !ok {
		t.Fatal("object-view wrapper dropped optional ListWalker")
	}
	sentinel := errors.New("stop")
	if err := w.WalkList(context.Background(), base, "dir/", func(e ListEntry) error {
		if e.URI.ObjectKey() != "dir/test" {
			t.Fatalf("entry = %v", e.URI)
		}
		return sentinel
	}); !errors.Is(err, sentinel) || walk.calls != 1 {
		t.Fatalf("forwarded calls=%d, error=%v", walk.calls, err)
	}
	d, err = wrapped.DriverFor(URI{Scheme: "other"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := d.(ListWalker); ok {
		t.Fatal("wrapper advertised a missing optional ListWalker")
	}
}
