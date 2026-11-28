# Local 100M logical-row JOIN / TopN retest

This Linux diagnostic harness builds unchanged against both the baseline
`00f4f56295a5d89619ed64eea4030cae3daa8c8b` and PR #81's engine commit
`0c6f45dfb2d9c102ef6fb3b0854fbf9719df4a70`. It uses full repository sources,
not a reduced source closure. No benchmark runs in GitHub Actions.

The scripts describe this workspace's prepared data and development tools:

- Existing input: `/workspace/fssql-data/wide-100m-v1`, with its manifest and
  50 Parquet shards containing 100,000,000 physical rows (16 columns).
- Development Python: `/workspace/.fssql-dev/duckdb-venv/bin/python`.
- Working directory: `/workspace/work/join-100m`.
- Local S3 endpoint: `http://127.0.0.1:19000`, dedicated development bucket
  `fssql-agent-test-cloud`. Credentials stay in the environment.

`prepare.py` reads the first 1,000,000 existing Parquet IDs, creates a compact
shared binary fixture and a 64-column DuckDB seed database, and records the
formulas and fixture SHA-256. The original uploaded report did not include its
fixture generator, so this is an explicitly reconstructed fixture. JOIN
cardinality, sum and matched counts reproduce its stated reference values.

Go loads the four projected fixture columns before timing. Each query reuses
the 1M seed 100 times, with at most 2,048 rows per chunk. Timing includes
operator initialization, build, probe, result emission and operator release;
fixture creation/loading and forced pre-query GC are excluded.

Paths:

- `-path materialized`: in-memory HashJoin with the same scalar COUNT/SUM
  consumer on both engine versions. This isolates the probe/output changes.
- `-path stable`: production StableExternalHashJoin, the existing output mask,
  and a global aggregate consumer. The same embedding automatically exposes
  PR #81's match-batch interface, without naming APIs missing in the baseline.
- `-path fused`: the in-memory join with optional output pruning and global
  aggregation. This path is available for further diagnosis.
- Numeric TopN always uses PackedTopN; VARCHAR uses SpillableTopN, with enough
  budget for the no-spill path. Every one of the 100 output rows is checked.

Sample operator invocation:

```sh
GOMAXPROCS=1 GOGC=100 GOMEMLIMIT=off ./after \
  -fixture /workspace/work/join-100m/seed.bin -case inner -path materialized
```

Use `-seed-rows 10000` for a 1M-logical-row smoke run. Formal measurements use
the default 1,000,000 seed rows and 100 repetitions. `run.py` executes two
warmups plus seven measured fresh processes per case/path, serially, and
retains all samples and commands. It expects binaries named `before` and
`after` in the working directory, built with the same Go version and flags.

`topn_controls.py` adds two further 2-warmup/7-sample DuckDB configurations
using a materialized 1M seed to prevent source pruning. `summarize.py` validates
and summarizes the combined 180 runs. `sql_checks.py` runs twelve separate
physical-input diagnostics, one per source/case/engine, and explicitly labels
them as single runs rather than medians.

For a baseline build, copy this directory's `main.go` unchanged into the same
module-relative directory of a detached baseline worktree. Build each with:

```sh
go build -buildvcs=false -o /workspace/work/join-100m/after \
  ./tools/benchmark-100m-vectors
```

The uploaded report used Go 1.23.2. The retest uses its official Linux amd64
toolchain and verifies the downloaded archive against Go's release metadata.

DuckDB comparisons include both the default SQL optimizer and, for JOINs,
`disabled_optimizers='join_order,build_side_probe_side'`. The default optimizer
can join the seed before the 100-fold expansion; the second configuration
keeps 100M rows on the probe side. Retain EXPLAIN ANALYZE output and distinguish
these execution plans when interpreting time ratios.

Additional public SQL checks read all existing physical Parquet rows directly:

```sh
./after -case inner -source local
./after -case left -source s3
```

S3 checks require `FSSQL_MINIO_ENDPOINT`, `FSSQL_MINIO_BUCKET`,
`FSSQL_MINIO_ACCESS_KEY` and `FSSQL_MINIO_SECRET_KEY`. These checks include SQL
planning, scan/decode and, for S3, real HTTP I/O. They are a separate workload
from the seed-repeat operator benchmark. Their unavailable managed-peak
measurements are reported as `-1`, not as zero usage.

RSS is the process high-water mark, including fixture setup; Go allocation and
GC counters cover only the timed query. The fixture and operator have separate
managed scopes. Every sample validates its output and operator/temp cleanup.
