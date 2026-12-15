package session

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"strings"

	"github.com/steamwo/fssql/internal/core/vector"
	exportpkg "github.com/steamwo/fssql/internal/export"
	"github.com/steamwo/fssql/internal/query"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// CopyExportFile 描述多文件导出的物理产物
type CopyExportFile struct {
	// URI 是文件的完整地址
	URI string
	// Rows 是文件包含的行数
	Rows int64
	// Bytes 是文件的物理字节数
	Bytes int64
	// Checksum 是完整文件的校验和
	Checksum string
}

// validateCopyFileLimit 在解析密钥或打开目标前校验滚动选项
func validateCopyFileLimit(config exportpkg.FileWriterConfig, groupsPerFile int) error {
	if groupsPerFile < 0 || (groupsPerFile != 0 && config.Format != exportpkg.FormatParquet) {
		return errors.New("session: ROW_GROUPS_PER_FILE requires Parquet and a non-negative value")
	}
	if config.Parquet.Encryption != nil && groupsPerFile > math.MaxInt16+1 {
		return errors.New("session: encrypted Parquet ROW_GROUPS_PER_FILE must not exceed 32768")
	}
	return nil
}

// runRolling 将单次查询的输入写为多个原子发布文件，最后通过条件创建提交数据集清单
func (e *ExportCopyExecutor) runRolling(q *query.Context, prepared *PreparedSQLQuery, destination string, config exportpkg.FileWriterConfig, publishMode, queryText string, groupsPerFile int, pool *exportpkg.WriterPool, factory *exportpkg.FileWriterFactory) (out CopyExportResult, runErr error) {
	mode := strings.ToLower(strings.TrimSpace(publishMode))
	if mode != "" && mode != "strict" && mode != "compatible" {
		return out, errors.New("session: unsupported COPY PUBLISH_MODE")
	}
	root, err := vfs.ParseURI(strings.TrimSpace(destination))
	if err != nil || root.HasGlob() {
		return out, errors.New("session: rolling COPY destination must be one VFS directory or prefix")
	}
	finalURI := root
	finalURI.Path = path.Join(root.Path, "manifest.json")
	finalURI.Raw = finalURI.String()
	driver, caps, err := e.config.Registry.AtomicPublishDriverFor(q.Context(), finalURI)
	if err != nil {
		return out, err
	}
	if !caps.Has(vfs.ConditionalWrite) {
		return out, fmt.Errorf("%w: rolling COPY requires ConditionalWrite", vfs.ErrWriteUnsupported)
	}
	if _, err := driver.Stat(q.Context(), finalURI); err == nil {
		return out, exportpkg.ErrCommitConflict
	} else if !errors.Is(err, os.ErrNotExist) {
		return out, err
	}
	if err := q.Context().Err(); err != nil {
		return out, err
	}
	job, err := exportpkg.NewJobID()
	if err != nil {
		return out, err
	}
	// v1 清单使用 64 个十六进制字符，随机种子避免不同尝试共用文件身份
	job = exportpkg.JobID(fingerprintText(string(job)))
	if e.config.ManifestDir != "" {
		unlock, err := exportpkg.LockJob(q.Context(), e.config.ManifestDir, string(job))
		if err != nil {
			return out, err
		}
		defer unlock()
	}
	snapshot, _ := q.SourceSnapshot()
	manifest, err := exportpkg.NewManifest(string(job), fingerprintText(queryText), snapshot.Fingerprint, root.String(), string(config.Format), config.Compression, exportpkg.RollingParquetConsistency, nil)
	if err != nil {
		return out, err
	}
	manifest.Codec = config.Compression
	if config.Parquet.Encryption != nil {
		manifest.EncryptionAlgorithm = config.Parquet.Encryption.Algorithm
		manifest.KeyID = config.Parquet.Encryption.KeyID
	}
	if err := manifest.TransitionExport(exportpkg.ExportStateWriting); err != nil {
		return out, err
	}
	store, err := e.config.ManifestStore(q, string(job))
	if err != nil {
		return out, err
	}
	if store == nil {
		return out, errors.New("session: COPY ManifestStore factory returned nil")
	}
	if err := store.Save(q.Context(), manifest); err != nil {
		return out, err
	}
	writer, err := exportpkg.NewRollingParquetWriter(manifest, store, factory, groupsPerFile)
	if err != nil {
		return out, err
	}
	defer func() {
		if err := writer.Abort(context.Background()); err != nil {
			out = CopyExportResult{}
			runErr = errors.Join(runErr, err)
		}
	}()
	committer, err := exportpkg.NewDurableCommitter(manifest, e.config.Registry, q.Memory, e.config.Buffers, exportpkg.CommitOptions{FinalManifestURI: finalURI.String()}, store)
	if err != nil {
		return out, err
	}
	sink := &rollingCopySink{writer: writer, manifest: manifest, store: store, commit: committer}
	if err := prepared.Run(q, sink); err != nil {
		return out, &exportpkg.ExportJobError{JobID: string(job), Err: err}
	}
	if pool.Active() != 0 || manifest.ExportState != exportpkg.ExportStateCommitted {
		return out, errors.New("session: rolling COPY completed without committed dataset and released writers")
	}
	out = CopyExportResult{JobID: string(job), Rows: sink.rows, Schema: append([]exportpkg.Column(nil), config.Schema...), ManifestURI: finalURI.String()}
	for _, file := range manifest.FileStates {
		uri := root
		uri.Path = path.Join(root.Path, file.Path)
		uri.Raw = uri.String()
		out.Files = append(out.Files, CopyExportFile{URI: uri.String(), Rows: file.Rows, Bytes: file.Size, Checksum: file.Checksum})
		out.Bytes += file.Size
	}
	return out, nil
}

// rollingCopySink 把流水线终态绑定到尾文件关闭和清单提交
type rollingCopySink struct {
	// writer 是唯一的滚动格式 writer
	writer *exportpkg.RollingParquetWriter
	// manifest 记录数据集状态
	manifest *exportpkg.Manifest
	// store 保存可诊断的作业快照
	store exportpkg.ManifestStore
	// commit 负责最终清单的条件提交
	commit *exportpkg.Committer
	// rows 是完整消费的输入行数
	rows int64
	// terminal 防止已提交作业被标记失败
	terminal bool
}

// Consume 将当前批次交给滚动 writer，不重复执行源查询
func (s *rollingCopySink) Consume(ctx context.Context, chunk *vector.DataChunk) error {
	if s.terminal {
		return exportpkg.ErrWriterClosed
	}
	if err := s.writer.WriteChunk(ctx, chunk); err != nil {
		return err
	}
	s.rows += int64(chunk.Cardinality)
	return nil
}

// Finalize 关闭尾文件后提交最终清单，文件存在不等同于数据集已提交
func (s *rollingCopySink) Finalize(ctx context.Context) error {
	if err := s.writer.Close(ctx); err != nil {
		return err
	}
	if err := s.commit.Commit(ctx); err != nil {
		return err
	}
	s.terminal = true
	return nil
}

// Close 清理当前文件，并保留已完成文件和不确定提交的作业记录
func (s *rollingCopySink) Close() error {
	if s.terminal {
		return nil
	}
	s.terminal = true
	abortErr := s.writer.Abort(context.Background())
	var stateErr error
	if s.manifest.ExportState == exportpkg.ExportStateWriting {
		stateErr = s.manifest.TransitionExport(exportpkg.ExportStateFailed)
	}
	return errors.Join(abortErr, stateErr, s.store.Save(context.Background(), s.manifest))
}
