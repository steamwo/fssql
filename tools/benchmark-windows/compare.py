"""Paired before/after/DuckDB samples using the original window SQL fixture."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import statistics
import subprocess
import time

root = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser()
parser.add_argument("--before", required=True)
parser.add_argument("--after", required=True)
parser.add_argument("--python", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()
out = Path(args.output).resolve()
out.mkdir(parents=True, exist_ok=True)
temp = out / "temp"
temp.mkdir(exist_ok=True)
source = root/"docs/benchmarks/windows-2026-11-29/config.json"
config = json.loads(source.read_text())
config.update(cases=["rank_global", "rows2_sum", "rows2_sum_count"], engines=["before", "after", "duckdb"], order_seed=20261130)
config.update(head=subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip(), branch=subprocess.check_output(["git","branch","--show-current"],cwd=root,text=True).strip(), platform=platform.platform(), cpu_model=next(line.split(":",1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), cpu_max=Path("/sys/fs/cgroup/cpu.max").read_text().strip(), memory_max=Path("/sys/fs/cgroup/memory.max").read_text().strip())
config["binary_sha256"] = {name: hashlib.sha256(Path(path).read_bytes()).hexdigest() for name, path in [("before", args.before), ("after", args.after)]}
config["fixture_config_sha256"] = hashlib.sha256(source.read_bytes()).hexdigest()
(out/"config.json").write_text(json.dumps(config, indent=2)+"\n")
env = dict(os.environ, GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off", TZ="UTC", OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1")
rng = random.Random(config["order_seed"])

def launch(engine, job):
    command = [args.before if engine=="before" else args.after] if engine!="duckdb" else [args.python, str(root/"tools/benchmark-windows/duckdb_sample.py")]
    started = time.time()
    run = subprocess.run(command, input=json.dumps(job), text=True, capture_output=True, env=env, timeout=600)
    if run.returncode:
        failure = dict(engine=engine, command=command, job=job, returncode=run.returncode, stdout=run.stdout, stderr=run.stderr)
        with (out/"failures.jsonl").open("a") as f: f.write(json.dumps(failure)+"\n")
        raise RuntimeError(failure)
    return dict(json.loads(run.stdout), process_wall_seconds=time.time()-started)

records=[]
with (out/"samples.jsonl").open("w",buffering=1) as samples, (out/"verification.jsonl").open("w",buffering=1) as checks:
    for rows in config["rows"]:
        for case in config["cases"]:
            job=dict(rows=rows,sql=config["queries"][case],setup=config["setup_template"].format(rows=rows),minimum_seconds=config["minimum_seconds"],temp_root=str(temp),memory_bytes=config["memory_bytes"],spill_bytes=config["fssql_spill_bytes"])
            verified={engine:launch(engine,dict(job,mode="verify")) for engine in config["engines"]}
            match=all(result[key]==verified["duckdb"][key] for result in verified.values() for key in ["rows","types","digest"])
            checks.write(json.dumps(dict(rows=rows,case=case,match=match,results=verified))+"\n")
            if not match: raise RuntimeError(verified)
            print("VERIFIED",rows,case,flush=True)
            for iteration in range(config["warmups"]+config["samples"]):
                engines=list(config["engines"]);rng.shuffle(engines)
                for engine in engines:
                    record=launch(engine,dict(job,mode="sample"))
                    record.update(engine=engine,case=case,input_rows=rows,iteration=iteration,phase="warmup" if iteration<config["warmups"] else "measured")
                    samples.write(json.dumps(record)+"\n");records.append(record)
                    print(rows,case,engine,record["phase"],iteration,round(record["seconds"],6),flush=True)
summary=[]
for rows in config["rows"]:
    for case in config["cases"]:
        item=dict(rows=rows,case=case)
        for engine in config["engines"]:
            group=[r for r in records if r["input_rows"]==rows and r["case"]==case and r["engine"]==engine and r["phase"]=="measured"]
            values=[r["seconds"] for r in group];median=statistics.median(values);mad=statistics.median(abs(x-median) for x in values)
            data=dict(samples=len(group),seconds=median,mad_seconds=mad,mad_fraction=mad/median,valid=mad/median<=.10)
            for metric in ["cpu_seconds","first_batch_seconds","process_max_rss_bytes","managed_peak_bytes","temp_peak_bytes","allocated_bytes","gc_cycles_per_query"]:
                available=[r[metric] for r in group if r.get(metric) is not None]
                data[metric]=statistics.median(available) if len(available)==len(group) else None
            item[engine]=data
        item.update(valid=all(item[e]["valid"] for e in config["engines"]),reduction=1-item["after"]["seconds"]/item["before"]["seconds"],before_duckdb_ratio=item["before"]["seconds"]/item["duckdb"]["seconds"],after_duckdb_ratio=item["after"]["seconds"]/item["duckdb"]["seconds"])
        summary.append(item)
(out/"summary.json").write_text(json.dumps(summary,indent=2)+"\n")
print("COMPLETE",len(records),"samples",flush=True)
