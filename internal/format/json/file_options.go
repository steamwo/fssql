package json

import (
	"fmt"
	"strconv"

	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
	"github.com/steamwo/fssql/internal/tablefunc"
)

type sourceSchemaOptions struct {
	columns []types.StructField
	strict  bool
}

func fileOptions(pattern string, opts fileset.PlanOptions, registry *vfs.Registry) (string, fileset.PlanOptions, sourceSchemaOptions, error) {
	decoded, raw, encoded, err := tablefunc.Decode(pattern)
	if err != nil {
		return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: decode source options: %w", err)
	}
	var schema sourceSchemaOptions
	if encoded {
		pattern = decoded
		for key, value := range raw {
			switch key {
			case "compression":
				mode, err := vfs.ParseFileCompression(value)
				if err != nil {
					return "", opts, sourceSchemaOptions{}, err
				}
				if mode == "" {
					return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: compression must not be empty")
				}
				opts.View.FileCompression = mode
			case "strict_schema":
				schema.strict, err = strconv.ParseBool(value)
				if err != nil {
					return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: strict_schema requires a boolean")
				}
			case "columns":
				schema.columns, err = tablefunc.ParseColumns(value)
				if err != nil {
					return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: %w", err)
				}
				for _, column := range schema.columns {
					t := column.Type
					switch t.ID {
					case types.Boolean, types.Integer, types.BigInt, types.Float, types.Double, types.Varchar:
						if !t.Unsigned && !t.Binary {
							continue
						}
					}
					return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: column %q uses an unsupported explicit type", column.Name)
				}
			default:
				return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: unsupported reader option %q", key)
			}
		}
	}
	if opts.View.FileCompression == "" && registry.HasObjectViews() {
		opts.View.FileCompression = "auto"
	}
	if schema.strict && len(schema.columns) == 0 {
		return "", opts, sourceSchemaOptions{}, fmt.Errorf("json: strict_schema requires explicit columns")
	}
	return pattern, opts, schema, nil
}
