"""DuckDB Python/Arrow end-to-end counterpart; setup/digests are untimed."""
import gc
import hashlib
import json
import resource
import struct
import sys
import tempfile
import time
import warnings
from pathlib import Path

import duckdb
import pyarrow  # Import cost is excluded from every query timer.

warnings.filterwarnings("ignore", category=DeprecationWarning)
job = json.load(sys.stdin)
assert duckdb.__version__ == "2.0.0", duckdb.__version__

def cpu():
    r = resource.getrusage(resource.RUSAGE_SELF)
    return r.ru_utime + r.ru_stime

with tempfile.TemporaryDirectory(prefix="duckdb-", dir=job["temp_root"]) as temp:
    con = duckdb.connect(config={"threads": 1, "memory_limit": str(job["memory_bytes"])+"B", "temp_directory": temp, "max_temp_directory_size": "2GiB"})
    con.execute("SET TimeZone='UTC'")
    con.execute(job["setup"])
    hashes = bytearray(job["rows"] * 32) if job["mode"] == "verify" else None
    seen = bytearray(job["rows"]) if hashes is not None else None

    def execute(verify=False):
        start = time.perf_counter()
        relation = con.sql(job["sql"])
        types = [str(typ) for typ in relation.types]
        reader = relation.to_arrow_reader(batch_size=2048)
        count = 0
        first = 0.0
        for batch in reader:
            if count == 0:
                first = time.perf_counter() - start
            count += batch.num_rows
            if not verify:
                continue
            columns = [column.to_pylist() for column in batch.columns]
            for row in zip(*columns):
                ident = row[0]
                assert 0 <= ident < job["rows"] and not seen[ident], ident
                seen[ident] = 1
                data = bytearray(struct.pack("<q", ident))
                for value, typ in zip(row[1:], types[1:]):
                    if value is None:
                        data.append(0)
                        continue
                    data.append(1)
                    if typ == "BIGINT":
                        data += struct.pack("<q", value)
                    elif typ == "HUGEINT":
                        data += int(value).to_bytes(16, "little", signed=True)
                    elif typ == "DOUBLE":
                        data += struct.pack("<d", value)
                    else:
                        raise AssertionError(typ)
                hashes[ident*32:(ident+1)*32] = hashlib.sha256(data).digest()
        assert count == job["rows"], (count, job["rows"])
        return first, types

    if hashes is not None:
        _, types = execute(True)
        print(json.dumps({"rows": job["rows"], "types": types, "digest": hashlib.sha256(hashes).hexdigest()}))
    else:
        execute()  # Same one-query untimed warmup as fssql.
        gc.collect()
        first_total = 0.0
        iterations = 0
        cpu_before = cpu()
        start = time.perf_counter()
        while True:
            first, _ = execute()
            first_total += first
            iterations += 1
            if time.perf_counter() - start >= job["minimum_seconds"]:
                break
        elapsed = time.perf_counter() - start
        cpu_seconds = cpu() - cpu_before
        usage = resource.getrusage(resource.RUSAGE_SELF)
        # Resource counters come from a separate, identical profiled query.
        # Profiling never runs in a latency/CPU sample.
        profile_path = Path(temp)/"profile.json"
        con.execute("PRAGMA enable_profiling='json'")
        con.execute("SET profiling_output=?", [str(profile_path)])
        execute()
        con.execute("PRAGMA disable_profiling")
        profile = json.loads(profile_path.read_text())
        print(json.dumps({"rows":job["rows"], "iterations":iterations, "batch_seconds":elapsed, "seconds":elapsed/iterations, "cpu_seconds":cpu_seconds/iterations, "first_batch_seconds":first_total/iterations, "process_max_rss_bytes":usage.ru_maxrss*1024, "managed_peak_bytes":None, "temp_peak_bytes":profile["system"]["peak_temp_dir_size"], "buffer_peak_bytes":profile["system"]["peak_buffer_memory"], "allocated_bytes":None, "version":duckdb.__version__}))
    con.close()
