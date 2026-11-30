# Window SQL performance comparison

Linux-only end-to-end comparison of fssql native `QueryChunksWithStats` and
DuckDB 2.0.0 Python `Relation.to_arrow_reader(batch_size=2048)`. Both consume all
output batches. This includes binding/result delivery, not just execution kernels.

Each worker creates the same deterministic typed in-memory table before timing.
The fixture has four BIGINT columns and one DOUBLE column, 101 partitions,
10,007 possible ordering keys, NULL ordering keys every 17th row, NULL integer
values every 13th row, and exactly representable quarter-unit floating values.
The SQL and fixture generator are saved in `config.json`. No file-source scan
or import time is included.

Before each case, separate processes check result types, row counts and a typed
SHA-256 digest. Each unique id owns one result-row digest, then these are hashed
in id order; duplicates or missing ids fail verification. This permits different
physical output ordering without losing duplicates. Digest work is never timed.

The default run uses 100,000 and 1,000,000 rows, a scan control and five window
queries, one thread, 256 MiB configured memory limit, fssql's 128 MiB spill policy
and 2 GiB temporary-space limit. The caps measure different internal allocations;
they are not assertions of equal RSS. Workers are sequential fresh processes,
with engine order shuffled using a fixed seed. Two warmup samples precede seven
measured pairs. Each sample performs one untimed query warmup, then repeats the
complete query for at least one second and reports time per query. Compile,
initialization, fixture setup and correctness checks are excluded.

Medians and MAD are retained. MAD/median >10% invalidates the comparison; samples
are never silently removed. This is not a p95 measurement or cold-cache test.
Process RSS is the OS high-water counter and includes imports, setup and warmup.
Go allocation/GC and query managed/temp peaks are recorded separately. DuckDB
temp/buffer peaks come from an additional identical profiled query *after* the
timer; no profiler runs in a timed sample. Unavailable metrics remain null.

```sh
go build -o /tmp/window-fssql ./tools/benchmark-windows
/path/to/venv/bin/python tools/benchmark-windows/run.py \
  --binary /tmp/window-fssql \
  --python /path/to/venv/bin/python \
  --output /tmp/window-performance
```

Install `duckdb==2.0.0` and `pyarrow==24.0.0` in that Python environment. The
output includes configuration, full result verification, every warmup/measured
sample, errors if any, and a summary. Input setup uses the public SQL API and
the same SQL for both engines; it does not introduce a benchmark execution path
inside the engine.

For an interleaved before/after/DuckDB comparison, build both Go executables
from the same harness and run:

```sh
/path/to/venv/bin/python tools/benchmark-windows/compare.py \
  --before /tmp/window-before --after /tmp/window-after \
  --python /path/to/venv/bin/python --output /tmp/window-comparison
```

This keeps the original SQL/fixture and adds single-window controls. Preserve
the baseline source with a separate checkout or Go's `-overlay` build option;
do not compare an old machine's measurements to a new run. The Go worker also
accepts an optional `cpu_profile` JSON input for separate diagnostic runs.
Leave it empty for latency samples. Profile runs are not performance samples.
