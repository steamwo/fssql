package session

import (
	"errors"

	"github.com/steamwo/fssql/internal/execution/pipeline"
	"github.com/steamwo/fssql/internal/format/parquet"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/query"
	"github.com/steamwo/fssql/internal/sql/binder"
)

func (p *PreparedSQLQuery) compressedParquetFile(q *query.Context, compression string) (*parquet.CompressedFile, error) {
	if p.scans == nil || len(p.subqueries) != 0 {
		return nil, nil
	}
	plan := p.physical
	for plan != nil && plan.Kind == planner.PhysicalProject {
		if len(plan.Children) != 1 || len(plan.Projection) != len(plan.Children[0].Output) {
			return nil, nil
		}
		for i, expr := range plan.Projection {
			if expr == nil || expr.Kind != binder.BoundColumn || expr.ColumnIndex != i {
				return nil, nil
			}
		}
		plan = plan.Children[0]
	}
	if plan == nil || plan.Kind != planner.PhysicalScan || plan.Scan == nil || plan.Scan.Function != "read_parquet" ||
		len(plan.Scan.Pushdown.Filters) != 0 || plan.Scan.Pushdown.Limit != 0 {
		return nil, nil
	}
	if len(plan.Scan.Pushdown.Projection) != 0 {
		if len(plan.Scan.Pushdown.Projection) != len(plan.Output) {
			return nil, nil
		}
		for i, col := range plan.Scan.Pushdown.Projection {
			if col != i {
				return nil, nil
			}
		}
	}
	source, err := p.scans.Open(q.Context(), *plan.Scan)
	if err != nil {
		return nil, err
	}
	provider, ok := source.(interface {
		CompressedFile() *parquet.CompressedFile
	})
	var file *parquet.CompressedFile
	if ok {
		file = provider.CompressedFile()
	}
	if closer, ok := source.(pipeline.CloseableSource); ok {
		if err := closer.Close(); err != nil {
			return nil, err
		}
	}
	if file == nil || len(file.Metadata.Schema) != len(p.physical.Output)+1 {
		return nil, nil
	}
	for i, col := range p.physical.Output {
		if file.Metadata.Schema[i+1].Name != col.Name {
			return nil, nil
		}
	}
	codec := parquet.CodecSnappy
	if compression == "identity" || compression == "none" {
		codec = parquet.CodecUncompressed
	} else if compression != "" && compression != "snappy" {
		return nil, nil
	}
	for _, group := range file.Metadata.RowGroups {
		for _, chunk := range group.Columns {
			if chunk.MetaData.Codec != codec {
				return nil, nil
			}
		}
	}
	return file, nil
}

func runCopyPrepared(q *query.Context, prepared *PreparedSQLQuery, sink pipeline.CloseableSink, source *parquet.CompressedFile) error {
	if source == nil {
		return prepared.Run(q, sink)
	}
	return errors.Join(sink.Finalize(q.Context()), sink.Close())
}
