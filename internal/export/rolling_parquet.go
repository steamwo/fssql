package export

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"sync"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/vector"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// RollingParquetConsistency 标识可独立恢复清单提交的滚动作业
const RollingParquetConsistency = "rolling_parquet_v1"

// RollingParquetWriter 顺序滚动 Parquet 文件，仅保留一个活跃 writer，每个文件拥有独立加密身份
// 已完成文件保留在作业专属名称下，最终清单提交前不构成已提交的数据集
type RollingParquetWriter struct {
	// mu 串行化写入与终态操作，保持池化 writer 的并发生命周期约束
	mu sync.Mutex
	// manifest 保存当前作业的文件状态和行数
	manifest *Manifest
	// store 持久化文件写入意图与完成状态
	store ManifestStore
	// factory 复用既有格式、内存和 VFS 写出路径
	factory *FileWriterFactory
	// root 是数据集目录或对象前缀
	root vfs.URI
	// groupsPerFile 是每个文件允许写出的行组数
	groupsPerFile int
	// current 是唯一活跃的池化 writer
	current *PooledWriter
	// parquet 指向当前文件的格式 writer，供精确切分输入批次
	parquet *ParquetWriter
	// currentPath 是当前文件在清单中的相对路径
	currentPath string
	// metadata 计入持续增长的文件清单内存
	metadata *memory.Reservation
	// closed 表示输入已经终止
	closed bool
}

// NewRollingParquetWriter 校验文件行组上限，并为清单申请受管内存
func NewRollingParquetWriter(manifest *Manifest, store ManifestStore, factory *FileWriterFactory, groupsPerFile int) (*RollingParquetWriter, error) {
	if manifest == nil || store == nil || factory == nil || factory.config.Format != FormatParquet {
		return nil, errors.New("export: rolling Parquet requires manifest, store and Parquet factory")
	}
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	if manifest.ExportState != ExportStateWriting || !validSegmentID(manifest.JobID) || groupsPerFile <= 0 {
		return nil, errors.New("export: invalid rolling Parquet job or row-group limit")
	}
	if factory.config.Parquet.Encryption != nil && groupsPerFile > math.MaxInt16+1 {
		return nil, errors.New("export: encrypted Parquet ROW_GROUPS_PER_FILE must not exceed 32768")
	}
	root, err := vfs.ParseURI(manifest.Destination.URI)
	if err != nil {
		return nil, err
	}
	reservation, err := factory.scope.Reserve(memory.TagMetadata, 0)
	if err != nil {
		return nil, err
	}
	return &RollingParquetWriter{manifest: manifest, store: store, factory: factory, root: root, groupsPerFile: groupsPerFile, metadata: reservation}, nil
}

// WriteChunk 在行组边界精确拆开输入批次，避免并行过冲或重复执行源查询
func (w *RollingParquetWriter) WriteChunk(ctx context.Context, chunk *vector.DataChunk) error {
	if w == nil {
		return ErrWriterClosed
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrWriterClosed
	}
	if err := validateChunkSchema(w.factory.config.Schema, chunk); err != nil {
		return err
	}
	for start := 0; start < chunk.Cardinality; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if w.current == nil {
			if err := w.openFile(ctx); err != nil {
				return err
			}
		}
		next, err := w.parquet.writeChunk(ctx, chunk, start, w.groupsPerFile)
		if err != nil {
			return err
		}
		start = next
		if len(w.parquet.rowGroups) == w.groupsPerFile {
			if err := w.closeFile(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

// openFile 先持久化写入意图，再使用条件原子发布打开唯一文件名
func (w *RollingParquetWriter) openFile(ctx context.Context) error {
	if err := w.metadata.Resize(int64(len(w.manifest.FileStates)+1) * 1024); err != nil {
		return err
	}
	filePath := fmt.Sprintf("part-%s-%08d.parquet", w.manifest.JobID, len(w.manifest.FileStates))
	if err := w.manifest.PlanFile(filePath); err != nil {
		return err
	}
	if err := w.manifest.TransitionFile(filePath, FileStateWriting, 0, ""); err != nil {
		return err
	}
	if err := w.store.Save(ctx, w.manifest); err != nil {
		return err
	}
	uri := w.root
	uri.Path = path.Join(uri.Path, filePath)
	uri.Raw = uri.String()
	writer, err := w.factory.OpenAtomicPublish(ctx, uri, vfs.WriteOptions{IfNoneMatch: true})
	if err != nil {
		return err
	}
	parquetWriter, ok := writer.writer.(*ParquetWriter)
	if !ok {
		return errors.Join(errors.New("export: rolling writer requires Parquet"), writer.Abort(context.Background()))
	}
	w.current, w.parquet, w.currentPath = writer, parquetWriter, filePath
	return nil
}

// closeFile 完成当前文件并持久化其行数、校验和与发布身份
func (w *RollingParquetWriter) closeFile(ctx context.Context) error {
	writer, filePath, rows := w.current, w.currentPath, w.parquet.totalRows
	w.current, w.parquet, w.currentPath = nil, nil, ""
	result, err := writer.Close(ctx)
	if err != nil {
		if !errors.Is(err, ErrCommitUncertain) {
			_ = w.manifest.TransitionFile(filePath, FileStateFailed, 0, "")
		}
		return err
	}
	if result.PublishedIdentity == nil {
		return errors.New("export: rolling file completed without stable publication identity")
	}
	if err := w.manifest.TransitionFilePublished(filePath, result.Bytes, result.Checksum, *result.PublishedIdentity); err != nil {
		return err
	}
	w.manifest.FileStates[len(w.manifest.FileStates)-1].Rows = rows
	return w.store.Save(ctx, w.manifest)
}

// Close 完成尾文件；零行查询也输出一个合法空 Parquet 文件
func (w *RollingParquetWriter) Close(ctx context.Context) error {
	if w == nil {
		return ErrWriterClosed
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrWriterClosed
	}
	w.closed = true
	if w.current == nil && len(w.manifest.FileStates) == 0 {
		if err := w.openFile(ctx); err != nil {
			return err
		}
	}
	if w.current != nil {
		return w.closeFile(ctx)
	}
	return nil
}

// Abort 清理当前未完成文件并释放预算，已完成文件由作业清单保留所有权记录
func (w *RollingParquetWriter) Abort(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	w.metadata.Release()
	if w.current == nil {
		return nil
	}
	writer, filePath := w.current, w.currentPath
	w.current, w.parquet, w.currentPath = nil, nil, ""
	err := writer.Abort(ctx)
	stateErr := w.manifest.TransitionFile(filePath, FileStateFailed, 0, "")
	return errors.Join(err, stateErr)
}
