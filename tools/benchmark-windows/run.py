"""Sequential, alternating paired window measurements; no race/profile builds."""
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
parser.add_argument("--binary", required=True)
parser.add_argument("--python", required=True)
parser.add_argument("--output", required=True)
parser.add_argument("--rows", nargs="+", type=int, default=[100000, 1000000])
parser.add_argument("--cases", nargs="+", default=["scan", "rank_global", "rank_partition", "rows2_sum", "rows2_sum_count", "rows128_double"])
parser.add_argument("--warmups", type=int, default=2)
parser.add_argument("--samples", type=int, default=7)
parser.add_argument("--minimum-seconds", type=float, default=1.0)
args = parser.parse_args()
output = Path(args.output).resolve()
output.mkdir(parents=True, exist_ok=True)
temp = output / "temp"
temp.mkdir(exist_ok=True)
env = dict(os.environ, GOMAXPROCS="1", GOGC="100", GOMEMLIMIT="off", TZ="UTC", OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1")
queries = {
    "scan": "SELECT id,amount AS value FROM bench_input",
    "rank_global": "SELECT id,RANK() OVER (ORDER BY sort_key DESC NULLS LAST) AS value FROM bench_input",
    "rank_partition": "SELECT id,RANK() OVER (PARTITION BY grp ORDER BY sort_key DESC NULLS LAST) AS value FROM bench_input",
    "rows2_sum": "SELECT id,SUM(amount) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS value FROM bench_input",
    "rows2_sum_count": "SELECT id,SUM(amount) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS value,COUNT(*) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS n FROM bench_input",
    "rows128_double": "SELECT id,SUM(damount) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 128 PRECEDING AND CURRENT ROW) AS value FROM bench_input",
}
setup_template = """CREATE TEMP TABLE bench_input AS SELECT id,id%101 AS grp,
CASE WHEN id%17=0 THEN CAST(NULL AS BIGINT) ELSE (id*37)%10007 END AS sort_key,
CASE WHEN id%13=0 THEN CAST(NULL AS BIGINT) ELSE id%113-56 END AS amount,
CAST(id%127-63 AS DOUBLE)*0.25 AS damount FROM range({rows}) t(id)"""
config = {"rows":args.rows,"cases":args.cases,"warmups":args.warmups,"samples":args.samples,"minimum_seconds":args.minimum_seconds,"memory_bytes":256<<20,"fssql_spill_bytes":128<<20,"threads":1,"batch_rows":2048,"order_seed":20261129,"cache":"in-memory typed table; no cold-cache claim","consumption":"Go native Chunk vs Python Arrow; all batches, row counts only in timed section; keyed typed SHA-256 outside timing","measurement":"fresh process per sample; input creation and one query warmup excluded; short-query iterations run for >=1 second; process RSS peak includes imports/setup/untimed query","head":subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip(),"branch":subprocess.check_output(["git","branch","--show-current"],cwd=root,text=True).strip(),"platform":platform.platform(),"cpu_model":next(line.split(":",1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")),"cpu_max":Path("/sys/fs/cgroup/cpu.max").read_text().strip(),"memory_max":Path("/sys/fs/cgroup/memory.max").read_text().strip(),"binary_sha256":hashlib.sha256(Path(args.binary).read_bytes()).hexdigest(),"queries":queries,"setup_template":setup_template}
(output/"config.json").write_text(json.dumps(config,indent=2)+"\n")
rng = random.Random(config["order_seed"])

def launch(engine, job):
    command = [args.binary] if engine=="fssql" else [args.python,str(root/"tools/benchmark-windows/duckdb_sample.py")]
    run = subprocess.run(command,input=json.dumps(job),text=True,capture_output=True,env=env,timeout=600)
    if run.returncode:
        failure={"engine":engine,"job":job,"returncode":run.returncode,"stdout":run.stdout,"stderr":run.stderr}
        with (output/"failures.jsonl").open("a") as f: f.write(json.dumps(failure)+"\n")
        raise RuntimeError(failure)
    return json.loads(run.stdout)

records=[]
with (output/"samples.jsonl").open("w",buffering=1) as samples, (output/"verification.jsonl").open("w",buffering=1) as checks:
    for rows in args.rows:
        for case in args.cases:
            job={"rows":rows,"sql":queries[case],"setup":setup_template.format(rows=rows),"minimum_seconds":args.minimum_seconds,"temp_root":str(temp),"memory_bytes":config["memory_bytes"],"spill_bytes":config["fssql_spill_bytes"]}
            verified={engine:launch(engine,dict(job,mode="verify")) for engine in ["fssql","duckdb"]}
            match=all(verified["fssql"][key]==verified["duckdb"][key] for key in ["rows","types","digest"])
            checks.write(json.dumps({"rows":rows,"case":case,"results":verified,"match":match})+"\n")
            if not match: raise RuntimeError(verified)
            print("VERIFIED",rows,case,flush=True)
            for iteration in range(args.warmups+args.samples):
                engines=["fssql","duckdb"];rng.shuffle(engines)
                for engine in engines:
                    start=time.time()
                    record=launch(engine,dict(job,mode="sample"))
                    record.update(engine=engine,case=case,input_rows=rows,iteration=iteration,phase="warmup" if iteration<args.warmups else "measured",process_wall_seconds=time.time()-start)
                    samples.write(json.dumps(record)+"\n");records.append(record)
                    print(rows,case,engine,record["phase"],iteration,round(record["seconds"],6),flush=True)
summary=[]
for rows in args.rows:
    for case in args.cases:
        item={"rows":rows,"case":case}
        for engine in ["fssql","duckdb"]:
            group=[r for r in records if r["input_rows"]==rows and r["case"]==case and r["engine"]==engine and r["phase"]=="measured"]
            values=[r["seconds"] for r in group];median=statistics.median(values);mad=statistics.median(abs(v-median) for v in values)
            data={"samples":len(group),"seconds":median,"mad_seconds":mad,"mad_fraction":mad/median,"valid":mad/median<=0.10}
            for metric in ["cpu_seconds","first_batch_seconds","process_max_rss_bytes","managed_peak_bytes","temp_peak_bytes","allocated_bytes","gc_cycles_per_query","fixture_managed_bytes"]:
                available=[r[metric] for r in group if r.get(metric) is not None]
                data[metric]=statistics.median(available) if len(available)==len(group) else None
            data["rows_per_second"]=rows/median
            item[engine]=data
        item["time_ratio"]=item["fssql"]["seconds"]/item["duckdb"]["seconds"]
        item["rss_ratio"]=item["fssql"]["process_max_rss_bytes"]/item["duckdb"]["process_max_rss_bytes"]
        item["valid"]=item["fssql"]["valid"] and item["duckdb"]["valid"]
        summary.append(item)
(output/"summary.json").write_text(json.dumps(summary,indent=2)+"\n")
print("COMPLETE",len(records),"samples",flush=True)
