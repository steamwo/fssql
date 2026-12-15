package export

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/storage/vfs"
)

// recoverRollingParquet 仅恢复已结束查询的清单提交，不重新执行查询或接受未完成的数据集
func (c *PublishCoordinator) recoverRollingParquet(ctx context.Context, store ManifestStore, manifest *Manifest) (ExportRecoveryResult, error) {
	if (manifest.ExportState != ExportStateCommitting && manifest.ExportState != ExportStateCommitted) || len(manifest.FileStates) == 0 || !manifest.AllFilesComplete() {
		return ExportRecoveryResult{}, jobError(manifest, ErrExportNotRecoverable)
	}
	root, err := vfs.ParseURI(manifest.Destination.URI)
	if err != nil || root.HasGlob() {
		return ExportRecoveryResult{}, jobError(manifest, ErrInvalidManifest)
	}
	verifier := SingleFileCommitter{Manifest: manifest, Store: store, Registry: c.Registry}
	for i, entry := range manifest.FileStates {
		if entry.Path != fmt.Sprintf("part-%s-%08d.parquet", manifest.JobID, i) || entry.PublishedIdentity == nil || !entry.PublishedIdentity.Stable() {
			return ExportRecoveryResult{}, jobError(manifest, ErrInvalidManifest)
		}
		uri := root
		uri.Path = path.Join(root.Path, entry.Path)
		uri.Raw = uri.String()
		caps, err := c.Registry.EffectiveCapabilities(ctx, uri)
		if err != nil || !caps.Has(vfs.AtomicPublishWrite) {
			return ExportRecoveryResult{}, jobError(manifest, errors.Join(ErrExportNotRecoverable, err))
		}
		if err := verifier.reconcile(ctx, entry, uri); err != nil {
			return ExportRecoveryResult{}, jobError(manifest, err)
		}
	}
	finalURI := root
	finalURI.Path = path.Join(root.Path, "manifest.json")
	finalURI.Raw = finalURI.String()
	committer, err := NewDurableCommitter(manifest, c.Registry, c.Scope, c.Buffers, CommitOptions{FinalManifestURI: finalURI.String()}, store)
	if err != nil {
		return ExportRecoveryResult{}, jobError(manifest, err)
	}
	if manifest.ExportState == ExportStateCommitting {
		if err := committer.Commit(ctx); err != nil {
			return ExportRecoveryResult{}, jobError(manifest, err)
		}
	}
	payload, reservation, err := marshalCommittedManifest(manifest, c.Scope)
	if err != nil {
		return ExportRecoveryResult{}, jobError(manifest, err)
	}
	defer reservation.Release()
	driver, err := c.Registry.DriverFor(finalURI)
	if err != nil {
		return ExportRecoveryResult{}, jobError(manifest, err)
	}
	info, err := driver.Stat(ctx, finalURI)
	if err != nil {
		return ExportRecoveryResult{}, jobError(manifest, err)
	}
	if info.Size != int64(len(payload)) {
		return ExportRecoveryResult{}, jobError(manifest, ErrCommitConflict)
	}
	data, err := driver.ReadRange(ctx, vfs.RangeRequest{URI: finalURI, Offset: 0, Length: info.Size, Expected: &info.Identity, Tag: memory.TagMetadata}, c.Scope, c.Buffers)
	if err != nil {
		return ExportRecoveryResult{}, jobError(manifest, err)
	}
	defer data.Buffer.Release()
	if !bytes.Equal(data.Buffer.Bytes(), payload) {
		return ExportRecoveryResult{}, jobError(manifest, ErrCommitConflict)
	}
	sum := sha256.Sum256(payload)
	return ExportRecoveryResult{JobID: manifest.JobID, Destination: finalURI.String(), PublishMode: vfs.PublishStrict, Bytes: int64(len(payload)), Checksum: hex.EncodeToString(sum[:])}, nil
}
