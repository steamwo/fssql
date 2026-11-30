"""Package the completed paired run and validation evidence, then render tables."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path
import re
import shutil

parser=argparse.ArgumentParser()
parser.add_argument("--work",required=True)
args=parser.parse_args()
src=Path(args.work).resolve()
out=Path(__file__).resolve().parent
root=out.parents[2]

for name in ["config.json","summary.json","samples.jsonl","verification.jsonl"]:
    shutil.copy2(src/"paired"/name,out/name)
for name in ["paired.log","before.cpu.pprof","after.cpu.pprof","before-top.txt","after-top.txt","before-profile.json","after-profile.json","profile-job.json","before-overlay.json"]:
    shutil.copy2(src/name,out/name)
shutil.copy2(src/"query_rewrite.before.go",out/"query_rewrite.before.go.txt")
shutil.copy2(root/"internal/planner/query_rewrite.go",out/"query_rewrite.after.go.txt")
summary=json.loads((out/"summary.json").read_text())
samples=[json.loads(x) for x in (out/"samples.jsonl").read_text().splitlines()]
checks=[json.loads(x) for x in (out/"verification.jsonl").read_text().splitlines()]
assert len(summary)==6 and len(samples)==162 and len(checks)==6
assert all(s["valid"] for s in summary) and all(c["match"] for c in checks)
assert all(r["rows"]==r["input_rows"] and r["batch_seconds"]>=1 for r in samples)
assert sum(s["phase"]=="measured" for s in samples)==126
assert not (src/"paired/failures.jsonl").exists()
for name in ["go-test.log","race.log","duckdb.log"]:
    data=(src/name).read_bytes()
    assert b"FAIL" not in data
    (out/(name+".gz")).write_bytes(gzip.compress(data,compresslevel=9,mtime=0))
log=(src/"duckdb.log").read_text()
suites=[n for n in re.findall(r"^--- PASS: (\S+) \(",log,re.M) if "/" not in n]
assert len(suites)==13 and "--- SKIP:" not in log
records=[json.loads(x) for x in (src/"duckdb-evidence.jsonl").read_text().splitlines()]
corpus=hashlib.sha256((root/"test/compat/typed_window_workload.json").read_bytes()).hexdigest()
windows=[r for r in records if r.get("environment",{}).get("corpus_sha256")==corpus]
assert len(windows)==332 and all(w["match"] for w in windows)
known=[r for r in records if not r["match"]]
assert len(known)==1 and known[0]["suite"]=="window-known-difference"
compact=[]
for w in windows:
    record=dict(case=w["case"],environment=w["environment"],match=w["match"])
    for label in ["fssql_typed","duckdb_typed"]:
        typed=w[label]
        rows=typed.get("rows") or []
        encoded=json.dumps(typed,separators=(",",":"),ensure_ascii=False).encode()
        record[label]=dict(names=typed.get("names"),types=typed.get("types"),rows=len(rows),sha256=hashlib.sha256(encoded).hexdigest(),error=typed.get("error",""),error_category=typed.get("error_category",""),first_rows=rows[:2],last_rows=rows[-2:])
    compact.append(record)
(out/"window-evidence-summary.json").write_text(json.dumps(compact,indent=2,ensure_ascii=False)+"\n")
validation=dict(go_test="PASS",race="PASS",vet="PASS",architecture="PASS",duckdb_suites_passed=suites,duckdb_skipped=0,supported_window_comparisons=332,window_failures=0,expected_overflow_comparisons=8,existing_known_differences=1,new_known_differences=0,paired_scenarios=6,paired_samples=162,measured_samples=126,warmup_samples=36,paired_digest_matches=6,baseline="pre-optimization dirty worktree with RANK/ROWS support; only planner/query_rewrite.go restored through Go -overlay",max_mad_fraction=max(s[e]["mad_fraction"] for s in summary for e in ["before","after","duckdb"]),profile_runs_in_latency_samples=False)
validation["source_sha256"]={name:hashlib.sha256((out/name).read_bytes()).hexdigest() for name in ["query_rewrite.before.go.txt","query_rewrite.after.go.txt"]}
validation["new_tests"]=["TestWindowSharesOrderingAcrossFunctionsAndFrames","TestWindowKeepsIncompatibleOrdersSeparate","TestWindowDoesNotReuseOrderAcrossInterveningSort","TestWindowOrderReusePreservesVolatileKeyEvaluation"]
(out/"validation.json").write_text(json.dumps(validation,indent=2)+"\n")

labels=dict(rank_global="全局 RANK（对照）",rows2_sum="单独 SUM（对照）",rows2_sum_count="同窗 SUM+COUNT")
lines=["# 相同窗口排序复用：优化结果（2026-11-30）","", "改动基于当前 `main`（1483932）加已有 RANK/ROWS 实现。本轮只优化相邻 stateful 窗口的排序/投影复用，没有修改数值、排名或 NULL 规则。改动未提交。","", "**同窗 SUM+COUNT 在十万行、百万行的耗时均减少约 38%。** 百万行累计 Go 分配减少约 49%，临时空间峰值减少约 42%。整体耗时仍是本轮 DuckDB 的 4.44 倍，尚未达到 2 倍建设目标。","", "## 改了什么","", "当相邻窗口使用相同的直接列作为分区和排序键，且排序方向、NULL 顺序完全一致时，共用一个 Sort，并在一个 Project 中计算多个独立窗口，避免再次排序和复制全部中间列。不同函数或帧可以复用同一输入顺序，各窗口状态独立。","", "仅比较直接绑定的本地列；计算键、volatile/UDF 键、外层列、不同 partition/order 定义、不同方向/NULL 顺序，以及被另一个排序打断的窗口仍走独立路径。已物化为列的 UDF 键可以复用，不重新求值。当前不重排非相邻窗口。","", "## 同轮配对测量","", "使用上一轮相同 SQL、相同逻辑内存表，Go 1.22.12 / DuckDB 2.0.0 / Linux amd64，单线程，256 MiB 配置内存上限、fssql 128 MiB spill 策略、2 GiB 临时空间。输入为四列 BIGINT、一列 DOUBLE，101 个分区，含并列值和 NULL。每引擎每场景 2 次预热、7 次正式样本；独立进程，三引擎固定 seed 交替串行执行。短样本完整查询循环至少 1 秒。表中为中位数、单位 ms。","", "| 行数 | 查询 | 优化前 | 优化后 | DuckDB | 耗时下降 | 优化后/DuckDB |","| ---: | --- | ---: | ---: | ---: | ---: | ---: |"]
for s in summary:
    lines.append(f"| {s['rows']:,} | {labels[s['case']]} | {s['before']['seconds']*1000:.2f} | {s['after']['seconds']*1000:.2f} | {s['duckdb']['seconds']*1000:.2f} | {s['reduction']*100:.2f}% | {s['after_duckdb_ratio']:.2f}× |")
lines.extend(["",f"6 个场景、162 个样本（126 正式、36 预热）全部有效，最大 MAD/中位数为 {validation['max_mad_fraction']*100:.2f}%。单窗口对照变动在约 ±5% 内，不将这些小幅变化认作优化收益。没有使用旧机器或前一天报告的时间作为提升分母。","", "## 同窗 SUM+COUNT 的资源变化","", "RSS 为各独立进程峰值的中位数，含输入表、运行时和预热；Go 累计分配不是存活内存，managed peak 是查询 scope，不含常驻输入表。每行指标顺序为优化前 → 优化后。","", "| 行数 | 首批 ms | CPU ms | 峰值 RSS MiB | 查询 managed peak MiB | 临时峰值 MiB | Go累计分配 MiB | GC/查询 |","| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"])
for s in summary:
    if s["case"]!="rows2_sum_count":continue
    a,b=s["before"],s["after"]
    row=[f"{s['rows']:,}"]
    for key,m in [("first_batch_seconds",1000),("cpu_seconds",1000),("process_max_rss_bytes",1/1048576),("managed_peak_bytes",1/1048576),("temp_peak_bytes",1/1048576),("allocated_bytes",1/1048576),("gc_cycles_per_query",1)]:
        row.append(f"{a[key]*m:.2f} → {b[key]*m:.2f}")
    lines.append("| "+" | ".join(row)+" |")
lines.extend(["", "## 验证与剩余热点","", "- 全量 Go、窗口相关 race、go vet、架构检查通过。完整 DuckDB 门禁 13/13、0 跳过；支持范围窗口矩阵 332/332 通过（包括 8 次预期溢出类别比较），原有 1 项中间溢出错误行为差异未改变，没有新增差异。", "- 新计划回归断言共享顺序的 SUM/COUNT/RANK、不同帧只产生一个 Sort；不同方向、NULL 顺序、分区定义、列、计算/volatile 键、外层引用及 A/B/A 排序保持分开。公开 API 回归检查 UDF 键每个窗口各求值一次，以及派生表物化键只求值一次；内存和强制 spill、Workers=4 都覆盖。", "- 性能输入在独立校验进程比较 before/after/DuckDB 的输出类型、行数与完整逐行摘要，6/6 一致。计时只完整消费 Chunk/Arrow，不混入哈希计算；没有 COUNT(*) 替换原查询。", "- 单独 CPU profile 中，Buffer.Bytes、排序下标、行布局编解码及内存复制仍是热点。后续值得继续检查批量固定宽度访问、减少行式编码/还原和中间复制，以及扫描路径；本轮未修改这些路径。", "- before/after 都使用同一 Go native API。DuckDB 使用 Python Relation→Arrow，跨引擎比值包含绑定成本；两端内存 cap 不等同于 RSS。CPU profile 使用独立 5 秒诊断轮，没有加入正式耗时样本。","", "## 可复现证据","", "[原始样本](benchmarks/window-order-reuse-2026-11-30/samples.jsonl)、[摘要校验](benchmarks/window-order-reuse-2026-11-30/verification.jsonl)、[汇总](benchmarks/window-order-reuse-2026-11-30/summary.json)、[配置与二进制摘要](benchmarks/window-order-reuse-2026-11-30/config.json)、[运行日志](benchmarks/window-order-reuse-2026-11-30/paired.log)、[验收汇总](benchmarks/window-order-reuse-2026-11-30/validation.json)、[窗口逐用例类型/摘要证据](benchmarks/window-order-reuse-2026-11-30/window-evidence-summary.json)。窗口差分摘要用于追溯；浮点沿用项目容差，错误用例比较错误类别，不要求这些用例的 JSON 摘要逐字相同。","", "[优化前 CPU](benchmarks/window-order-reuse-2026-11-30/before-top.txt)、[优化后 CPU](benchmarks/window-order-reuse-2026-11-30/after-top.txt)、[优化前 profile](benchmarks/window-order-reuse-2026-11-30/before.cpu.pprof)、[优化后 profile](benchmarks/window-order-reuse-2026-11-30/after.cpu.pprof)。诊断轮的计时 JSON 单独保留，不能用于本表性能结论。","", "[全量 Go 日志](benchmarks/window-order-reuse-2026-11-30/go-test.log.gz)、[race 日志](benchmarks/window-order-reuse-2026-11-30/race.log.gz)、[完整 DuckDB 日志](benchmarks/window-order-reuse-2026-11-30/duckdb.log.gz)。","", "baseline 是本轮优化前已经支持 RANK/ROWS 的工作区，用 Go -overlay 将唯一修改的 planner 文件映射到保存的 [旧源码](benchmarks/window-order-reuse-2026-11-30/query_rewrite.before.go.txt) 构建；candidate 正常构建。两端使用同一份带可选 profile 字段的 benchmark harness，正式 JSON job 不传该字段。实际 overlay 配置和源码摘要均保留，未回滚工作区或混用旧二进制。复跑方法见 [benchmark 工具说明](../tools/benchmark-windows/README.md)。[环境与源文件摘要](benchmarks/window-order-reuse-2026-11-30/environment.json)。没有并发查询、4 线程性能、p95、冷缓存或生产文件/网络性能结论。",""])
(root/"docs/window-order-reuse-2026-11-30.md").write_text("\n".join(lines))
print("Saved report: docs/window-order-reuse-2026-11-30.md; 6 valid paired scenarios, 332 supported comparisons")
