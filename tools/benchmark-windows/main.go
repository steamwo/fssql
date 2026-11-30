//go:build linux

// benchmark-windows measures SQL submission through complete native consumption.
// Setup and the separate keyed result digest are excluded from query timing.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"syscall"
	"time"

	"github.com/steamwo/fssql/pkg/gosql"
)

type request struct {
	Rows           int     `json:"rows"`
	SQL            string  `json:"sql"`
	Setup          string  `json:"setup"`
	Mode           string  `json:"mode"`
	MinimumSeconds float64 `json:"minimum_seconds"`
	TempRoot       string  `json:"temp_root"`
	MemoryBytes    int64   `json:"memory_bytes"`
	SpillBytes     int64   `json:"spill_bytes"`
	CPUProfile     string  `json:"cpu_profile,omitempty"`
}

func cpu() float64 {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		panic(err)
	}
	return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
}

func run() error {
	var job request
	if err := json.NewDecoder(os.Stdin).Decode(&job); err != nil {
		return err
	}
	temp, err := os.MkdirTemp(job.TempRoot, "fssql-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temp)
	db, err := gosql.Open(gosql.Config{Workers: 1, MemoryLimitBytes: job.MemoryBytes, TempLimitBytes: 2 << 30, SpillMemoryBudgetBytes: job.SpillBytes, TempDir: filepath.Join(temp, "spill"), ManifestDir: filepath.Join(temp, "manifest")})
	if err != nil {
		return err
	}
	defer db.Close()
	ctx := context.Background()
	if err := db.Exec(ctx, job.Setup); err != nil {
		return err
	}
	fixtureBytes := db.MemoryUsed()
	verify := job.Mode == "verify"
	var hashes []byte
	var seen []bool
	if verify {
		hashes = make([]byte, job.Rows*sha256.Size)
		seen = make([]bool, job.Rows)
	}
	var peakManaged, peakTemp int64
	var rows, iterations int
	var outputTypes []string
	var firstTotal float64
	execute := func(check bool) error {
		count := 0
		start := time.Now()
		first := 0.0
		columns, stats, err := db.QueryChunksWithStats(ctx, job.SQL, func(chunk *gosql.Chunk) error {
			if count == 0 {
				first = time.Since(start).Seconds()
			}
			count += chunk.RowCount()
			if !check {
				return nil
			}
			for row := 0; row < chunk.RowCount(); row++ {
				id, valid, err := chunk.Int64(row, 0)
				if err != nil || !valid || id < 0 || id >= int64(job.Rows) || seen[id] {
					return fmt.Errorf("invalid/duplicate id=%d valid=%v error=%v", id, valid, err)
				}
				seen[id] = true
				var buf [128]byte
				data := buf[:0]
				data = binary.LittleEndian.AppendUint64(data, uint64(id))
				for col := 1; col < chunk.ColumnCount(); col++ {
					null, err := chunk.IsNull(row, col)
					if err != nil {
						return err
					}
					if null {
						data = append(data, 0)
						continue
					}
					data = append(data, 1)
					typ, err := chunk.Type(col)
					if err != nil {
						return err
					}
					switch typ.ID {
					case "BIGINT":
						v, _, err := chunk.Int64(row, col)
						if err != nil {
							return err
						}
						data = binary.LittleEndian.AppendUint64(data, uint64(v))
					case "HUGEINT":
						v, _, err := chunk.Int128(row, col)
						if err != nil {
							return err
						}
						data = binary.LittleEndian.AppendUint64(data, v.Lo)
						data = binary.LittleEndian.AppendUint64(data, uint64(v.Hi))
					case "DOUBLE":
						v, _, err := chunk.Float64(row, col)
						if err != nil {
							return err
						}
						data = binary.LittleEndian.AppendUint64(data, math.Float64bits(v))
					default:
						return fmt.Errorf("unhandled verification type %s", typ.ID)
					}
				}
				hash := sha256.Sum256(data)
				copy(hashes[int(id)*sha256.Size:], hash[:])
			}
			return nil
		})
		if err != nil {
			return err
		}
		if count != job.Rows {
			return fmt.Errorf("rows=%d expected=%d", count, job.Rows)
		}
		if check {
			for _, column := range columns {
				outputTypes = append(outputTypes, column.Type.ID)
			}
		}
		if db.MemoryUsed() != fixtureBytes {
			return fmt.Errorf("query leaked managed memory: before=%d after=%d", fixtureBytes, db.MemoryUsed())
		}
		rows = count
		firstTotal += first
		peakManaged = max(peakManaged, stats.PeakManagedBytes)
		peakTemp = max(peakTemp, stats.PeakTempBytes)
		return nil
	}
	if verify {
		if err := execute(true); err != nil {
			return err
		}
		hash := sha256.Sum256(hashes)
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"rows": rows, "types": outputTypes, "digest": hex.EncodeToString(hash[:]), "fixture_managed_bytes": fixtureBytes})
	}
	if err := execute(false); err != nil {
		return err
	} // identical untimed query warmup in both engines
	firstTotal = 0
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if job.CPUProfile != "" {
		file, err := os.Create(job.CPUProfile)
		if err != nil {
			return err
		}
		if err := pprof.StartCPUProfile(file); err != nil {
			file.Close()
			return err
		}
		defer file.Close()
		defer pprof.StopCPUProfile()
	}
	cpuBefore := cpu()
	start := time.Now()
	for {
		if err := execute(false); err != nil {
			return err
		}
		iterations++
		if time.Since(start).Seconds() >= job.MinimumSeconds {
			break
		}
	}
	elapsed := time.Since(start).Seconds()
	cpuSeconds := cpu() - cpuBefore
	runtime.ReadMemStats(&after)
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return err
	}
	if err := db.Close(); err != nil {
		return err
	}
	if db.MemoryUsed() != 0 {
		return fmt.Errorf("DB close leaked %d managed bytes", db.MemoryUsed())
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"rows": rows, "iterations": iterations, "batch_seconds": elapsed, "seconds": elapsed / float64(iterations), "cpu_seconds": cpuSeconds / float64(iterations), "first_batch_seconds": firstTotal / float64(iterations),
		"process_max_rss_bytes": usage.Maxrss * 1024, "managed_peak_bytes": peakManaged, "temp_peak_bytes": peakTemp, "fixture_managed_bytes": fixtureBytes,
		"allocated_bytes": float64(after.TotalAlloc-before.TotalAlloc) / float64(iterations), "gc_cycles_per_query": float64(after.NumGC-before.NumGC) / float64(iterations), "heap_before_bytes": before.HeapAlloc, "heap_after_bytes": after.HeapAlloc, "version": runtime.Version(),
	})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
