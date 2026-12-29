package parquet

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"
	"time"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/format/scan"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

func TestS3ReadAheadPreservesPruning(t *testing.T) {
	zero, one := int64(0), int64(1)
	for _, tc := range []struct {
		name    string
		nulls   *int64
		indexed bool
		op      scan.CompareOp
		want    bool
	}{
		{"no-nulls", &zero, false, scan.GreaterEqual, true},
		{"unknown", nil, false, scan.GreaterEqual, false},
		{"nullable", &one, false, scan.GreaterEqual, false},
		{"index", &zero, true, scan.GreaterEqual, false},
		{"null-check", &zero, false, scan.IsNull, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &ColumnCursor{
				uri: vfs.URI{Scheme: "s3"}, identity: vfs.ObjectIdentity{ETag: "frozen"},
				meta: &ColumnMetaData{Statistics: &Statistics{NullCount: tc.nulls}},
				leaf: &SchemaNode{MaxDef: 1, Logical: types.LogicalType{ID: types.Double}},
				end:  2 * copyReadWindow,
			}
			if tc.indexed {
				c.index = &cursorPageIndex{}
			}
			s := RowGroupScanner{
				readers: []projectedColumnReader{&scalarColumnReader{cursor: c}},
				filters: []scanBatchFilter{{source: scan.Filter{Op: tc.op}}},
			}
			s.configureScanReadAhead(true)
			if c.scanReadAhead != tc.want || (s.prefetch != nil) != tc.want {
				t.Fatalf("read ahead=%v parallel=%v want=%v", c.scanReadAhead, s.prefetch != nil, tc.want)
			}
		})
	}
}

func TestS3FilteredScanReadAhead(t *testing.T) {
	const rows, pages = 8192, 40
	body := make([]byte, rows*8)
	for i := 0; i < rows; i++ {
		binary.LittleEndian.PutUint64(body[i*8:], math.Float64bits(float64(i)))
	}
	data := []byte("PAR1")
	for i := 0; i < pages; i++ {
		data = append(data, cursorDataPageHeader(rows, len(body), EncodingPlain)...)
		data = append(data, body...)
	}
	for _, mode := range []string{"parallel", "serial", "low-budget", "close", "changed", "short", "budget", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			driver := &copyPrefetchDriver{data: data, fault: mode}
			if mode == "parallel" {
				driver.started = make(chan struct{}) // First GET waits for the second.
			}
			uri, _ := vfs.ParseURI("s3://bucket/test.parquet")
			leaf := requiredInt32Leaf()
			*leaf.Element.Type, leaf.Logical.ID = TypeDouble, types.Double
			meta := &ColumnMetaData{Type: TypeDouble, Codec: CodecUncompressed, NumValues: rows * pages,
				PathInSchema: leaf.Path, DataPageOffset: 4, TotalCompressedSize: int64(len(data) - 4)}
			limit := int64(64 << 20)
			if mode == "low-budget" {
				limit = 2 << 20
			}
			scope := memory.NewManager(limit).NewScope()
			filter := scan.Filter{Column: "x", Op: scan.GreaterEqual, Value: scan.Literal{Type: leaf.Logical, Float64: rows - 3}}
			s, err := NewRowGroupScanner(driver, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))},
				&SchemaTree{Leaves: []*SchemaNode{leaf}}, RowGroup{NumRows: rows * pages, Columns: []ColumnChunk{{MetaData: meta}}},
				[]string{"x"}, []scan.Filter{filter}, scope, memory.NewBufferManager(nil), 1024)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			s.configureScanReadAhead(mode != "serial")
			seen := 0
			for {
				chunk, nextErr := s.Next(ctx)
				if nextErr != nil {
					err = nextErr
					break
				}
				for row := 0; row < chunk.Cardinality; row++ {
					v, valid := chunk.Columns[0].Float64(row)
					if !valid || v != float64(rows-3+seen%3) {
						t.Fatalf("unexpected filtered value %v/%v at %d", v, valid, seen)
					}
					seen++
				}
				chunk.Release()
				if mode == "close" {
					break
				}
				if mode == "cancel" {
					cancel()
				}
			}
			s.Close()
			if scope.Used() != 0 || driver.active != 0 {
				t.Fatalf("managed bytes=%d active reads=%d", scope.Used(), driver.active)
			}
			want := map[string]error{"short": vfs.ErrShortRead, "changed": vfs.ErrObjectChanged, "cancel": context.Canceled}
			if expected, ok := want[mode]; ok {
				if !errors.Is(err, expected) {
					t.Fatalf("error=%v want %v", err, expected)
				}
				return
			}
			if mode == "close" {
				if seen != 3 || err != nil {
					t.Fatalf("early close rows=%d err=%v", seen, err)
				}
				return
			}
			m := s.Metrics()
			if err != io.EOF || seen != pages*3 || m.TransferredBytes != int64(len(data)-4) || m.Requests != int64(driver.calls) {
				t.Fatalf("rows=%d err=%v calls=%d metrics=%+v", seen, err, driver.calls, m)
			}
			if mode == "parallel" && (driver.peak != 2 || driver.calls != 3) {
				t.Fatalf("peak=%d calls=%d", driver.peak, driver.calls)
			}
			if mode == "serial" && (driver.peak != 1 || driver.calls > 5) {
				t.Fatalf("peak=%d calls=%d", driver.peak, driver.calls)
			}
			if mode == "low-budget" && driver.peak != 1 {
				t.Fatalf("low-budget peak=%d", driver.peak)
			}
		})
	}
}

func TestPlainTextCountAndDictionaryFallback(t *testing.T) {
	c, _ := dictionaryBatchCursor(t, []string{"", "b", "c", "d"}, []dictionaryBatchTestPage{
		{plain: true, indices: []int{-1, 0, 1, 2, 3, 1}},
		{indices: []int{1, -1, 2, 3}},
	}, false, nil)
	s := &RowGroupScanner{tree: &SchemaTree{Leaves: []*SchemaNode{c.leaf}}, readers: []projectedColumnReader{&scalarColumnReader{cursor: c}},
		rowGroup: RowGroup{NumRows: 10}, batchSize: 4, countRows: true}
	defer s.Close()
	s.initFilters([]scan.Filter{
		{Column: "s", Op: scan.GreaterEqual, Value: scan.Literal{Type: c.leaf.Logical, String: "b"}},
		{Column: "s", Op: scan.LessThan, Value: scan.Literal{Type: c.leaf.Logical, String: "d"}},
	}, c.scope, c.bm)
	if !canCountPlainStrings(s.filters) {
		t.Fatal("missing text predicates")
	}
	count := 0
	for {
		chunk, err := s.Next(context.Background())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		count += chunk.Cardinality
		chunk.Release()
	}
	if count != 5 || c.Consumed() != 10 || c.Metrics().DataValues != 8 {
		t.Fatalf("count=%d consumed=%d metrics=%+v", count, c.Consumed(), c.Metrics())
	}
}

func TestS3MultiColumnStreams(t *testing.T) {
	const rows = 16384
	const pages = 18
	data := []byte("PAR1")
	tree := &SchemaTree{}
	rg := RowGroup{NumRows: rows * pages}
	for col, name := range []string{"x", "y"} {
		leaf := requiredInt32Leaf()
		leaf.Name, leaf.Path, leaf.Element.Name = name, []string{name}, name
		tree.Leaves = append(tree.Leaves, leaf)
		start := len(data)
		body := make([]byte, rows*4)
		for i := 0; i < rows; i++ {
			binary.LittleEndian.PutUint32(body[i*4:], uint32(col*rows+i))
		}
		for i := 0; i < pages; i++ {
			data = append(data, cursorDataPageHeader(rows, len(body), EncodingPlain)...)
			data = append(data, body...)
		}
		rg.Columns = append(rg.Columns, ColumnChunk{MetaData: &ColumnMetaData{PathInSchema: leaf.Path, Type: TypeInt32, Codec: CodecUncompressed,
			NumValues: rg.NumRows, DataPageOffset: int64(start), TotalCompressedSize: int64(len(data) - start)}})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	driver := &copyPrefetchDriver{data: data, started: make(chan struct{})}
	uri, _ := vfs.ParseURI("s3://bucket/multi.parquet")
	scope := memory.NewManager(64 << 20).NewScope()
	s, err := NewRowGroupScanner(driver, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))}, tree, rg, []string{"x", "y"}, nil, scope, memory.NewBufferManager(nil), 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.configureScanReadAhead(true)
	for n := 0; n < rows*pages; n += 1024 {
		chunk, err := s.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for i, col := range chunk.Columns {
			if v, ok := col.Int32(0); !ok || int(v) != i*rows+n%rows {
				t.Fatalf("column %d row %d: %d", i, n, v)
			}
		}
		chunk.Release()
	}
	s.Close()
	if driver.peak != 2 || driver.calls != 4 || scope.Used() != 0 || s.Metrics().TransferredBytes != int64(len(data)-4) {
		t.Fatalf("peak=%d calls=%d used=%d metrics=%+v", driver.peak, driver.calls, scope.Used(), s.Metrics())
	}
}

func TestS3DenseTextStillPrunes(t *testing.T) {
	const rows, pages = 1024, 12
	data := []byte("PAR1")
	for page := 0; page < pages; page++ {
		value := "keep"
		if page == 5 {
			value = "skip"
		}
		var body []byte
		for i := 0; i < rows; i++ {
			body = append(body, byteArrayValue(value)...)
		}
		zero := int64(0)
		header, err := EncodePageHeader(PageHeader{Type: PageData, CompressedPageSize: int32(len(body)), UncompressedPageSize: int32(len(body)),
			Data: &DataPageHeader{NumValues: rows, Encoding: EncodingPlain, DefinitionLevelEncoding: EncodingRLE, RepetitionLevelEncoding: EncodingRLE,
				Statistics: &Statistics{NullCount: &zero, MinValue: []byte(value), MaxValue: []byte(value)}}})
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, header...)
		data = append(data, body...)
	}
	driver := &copyPrefetchDriver{data: data}
	uri, _ := vfs.ParseURI("s3://bucket/dense.parquet")
	scope := memory.NewManager(64 << 20).NewScope()
	leaf := requiredVarcharLeaf()
	meta := &ColumnMetaData{Type: TypeByteArray, Codec: CodecUncompressed, PathInSchema: leaf.Path, DataPageOffset: 4, NumValues: rows * pages, TotalCompressedSize: int64(len(data) - 4)}
	filter := scan.Filter{Column: "s", Op: scan.Equal, Value: scan.Literal{Type: leaf.Logical, String: "keep"}}
	s, err := NewRowGroupScanner(driver, uri, vfs.ObjectIdentity{ETag: "frozen", Size: int64(len(data))}, &SchemaTree{Leaves: []*SchemaNode{leaf}},
		RowGroup{NumRows: rows * pages, Columns: []ColumnChunk{{MetaData: meta}}}, []string{"s"}, []scan.Filter{filter}, scope, memory.NewBufferManager(nil), 512)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.configureScanReadAhead(true)
	for {
		chunk, err := s.Next(context.Background())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		chunk.Release()
	}
	s.Close()
	m := s.Metrics()
	if m.RowsProduced != (pages-1)*rows || m.PagesSkipped != 1 || m.Requests > 5 || m.TransferredBytes != int64(len(data)-4) || scope.Used() != 0 {
		t.Fatalf("metrics=%+v used=%d", m, scope.Used())
	}
}
