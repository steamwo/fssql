package parquet

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"

	"github.com/golang/snappy"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/format/compression"
)

func DecompressManaged(scope *memory.Scope, bm *memory.BufferManager, codec CompressionCodec, src []byte, expected int) (*memory.Buffer, error) {
	if scope == nil || bm == nil {
		return nil, errors.New("parquet: managed decompression requires scope and buffer manager")
	}
	if expected < 0 {
		return nil, errors.New("parquet: negative expected decompressed size")
	}
	out, err := bm.Allocate(scope, memory.TagParquetDecode, expected)
	if err != nil {
		return nil, err
	}
	if err := decompressInto(codec, out.Bytes(), src); err != nil {
		out.Release()
		return nil, err
	}
	return out, nil
}

// decompressInto never grows the caller's managed destination. Page readers
// can retain that destination across pages without bypassing memory accounting.
func decompressInto(codec CompressionCodec, dst, src []byte) error {
	expected := len(dst)
	switch codec {
	case CodecUncompressed:
		if len(src) != expected {
			return fmt.Errorf("parquet: uncompressed size %d want %d", len(src), expected)
		}
		copy(dst, src)
	case CodecGzip:
		zr, err := gzip.NewReader(bytes.NewReader(src))
		if err != nil {
			return err
		}
		n, readErr := io.ReadFull(zr, dst)
		if readErr != nil {
			_ = zr.Close()
			return fmt.Errorf("parquet: gzip short decode %d/%d: %w", n, expected, readErr)
		}
		var extra [1]byte
		extraN, extraErr := zr.Read(extra[:])
		closeErr := zr.Close()
		if extraN != 0 || (extraErr != nil && extraErr != io.EOF) {
			return errors.New("parquet: gzip decoded more than expected")
		}
		if closeErr != nil {
			return closeErr
		}
	case CodecSnappy:
		if err := decodeSnappyInto(dst, src); err != nil {
			return err
		}
	case CodecZSTD:
		if err := readExactDecoded("zstd", compression.NewZstdReader(bytes.NewReader(src)), dst); err != nil {
			return err
		}
	default:
		return fmt.Errorf("parquet: unsupported compression codec %d", codec)
	}
	return nil
}

func readExactDecoded(name string, r io.Reader, dst []byte) error {
	n, err := io.ReadFull(r, dst)
	if err != nil {
		return fmt.Errorf("parquet: %s short decode %d/%d: %w", name, n, len(dst), err)
	}
	var extra [1]byte
	extraN, extraErr := r.Read(extra[:])
	if extraN != 0 || (extraErr != nil && extraErr != io.EOF) {
		return fmt.Errorf("parquet: %s decoded more than expected", name)
	}
	return nil
}

// Like DuckDB's GetUncompressedLength + RawUncompress path, validate the
// declared size before invoking the optimized decoder on caller-owned storage.
func decodeSnappyInto(dst, src []byte) error {
	size, err := snappy.DecodedLen(src)
	if err != nil {
		return fmt.Errorf("parquet: snappy length: %w", err)
	}
	if size != len(dst) {
		return fmt.Errorf("parquet: snappy decoded size %d want %d", size, len(dst))
	}
	decoded, err := snappy.Decode(dst, src)
	if err != nil {
		return fmt.Errorf("parquet: snappy decode: %w", err)
	}
	if len(decoded) != len(dst) {
		return errors.New("parquet: snappy output size mismatch")
	}
	return nil
}
