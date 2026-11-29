"""Render final tables from the validated summary; never enter timing by hand."""
import json
from pathlib import Path

root = Path('/workspace/work/all-format-perf')
summary = json.loads((root / 'summary.json').read_text())
lookup = {(r['phase'], r['format'], r['source'], r['case'], r['engine']): r for r in summary}
lines = []


def emit(line=''):
    lines.append(line)


def entry(phase, fmt, source, case, engine):
    return lookup[(phase, fmt, source, case, engine)]


def duration(item):
    return f"{item['seconds']:.3f}" if item['status'] == 'PASS' else '配额失败'


emit('## 最终 2M 控制组：三样本中位数')
emit()
emit('在最终代码和参考 reader 配置固定后，整组重新采集 96 次独立进程运行（每配置 1 次预热 + 3 次正式样本）。早先的探索控制组完整另存，没有按快慢选择样本。下表单位为秒；min / max / MAD 见摘要。')
emit()
emit('| 格式 | 查询 | 基线 | 候选 | 提速 | DuckDB | 候选 / DuckDB |')
emit('|---|---|---:|---:|---:|---:|---:|')
for fmt in ['parquet', 'csv', 'json', 'ndjson']:
    for case in ['inner', 'left']:
        b, a, d = [entry('2m', fmt, 'local', case, eng) for eng in ['before', 'after', 'duckdb']]
        emit(f"| {fmt} | {case.upper()} | {duration(b)} | {duration(a)} | {b['seconds']/a['seconds']:.2f}× | {duration(d)} | {a['seconds']/d['seconds']:.2f}× |")
emit()
emit('2M INNER 在基线可能将整个事实分片作为 build，而候选选择小 range，因此小规模的提速还包含计划修复；不能将该比值直接推广到 100M 或归因于单个 decode kernel。')
emit()
emit('## 完整 100M 物理输入：单次诊断')
emit()
emit('每种格式读取全部 50 个分片；以下各配置仅一次，不是中位数，也不作显著性或冷缓存结论。原样保留全部结果，单位为秒。')
emit()
emit('| 格式 | 来源 | 查询 | 基线 | 候选 | 提速 | DuckDB | 候选 / DuckDB |')
emit('|---|---|---|---:|---:|---:|---:|---:|')
for fmt in ['parquet', 'csv', 'json', 'ndjson']:
    for source in ['local', 's3']:
        for case in ['inner', 'left']:
            b, a, d = [entry('100m', fmt, source, case, eng) for eng in ['before', 'after', 'duckdb']]
            speed = f"{b['seconds']/a['seconds']:.2f}×" if b['status'] == 'PASS' else '—'
            emit(f"| {fmt} | {source} | {case.upper()} | {duration(b)} | {duration(a)} | {speed} | {duration(d)} | {a['seconds']/d['seconds']:.2f}× |")
emit()
emit('CSV INNER 的基线在本地和 S3 都耗尽 1 GiB temporary quota；候选在相同预算下完成，失败配置不计算时间提速比。')
emit()
emit('## 100M 累计 Go 分配与 GC')
emit()
emit('以下来自查询计时区间的 TotalAlloc / NumGC 差分；累计分配不是峰值内存。公开 SQL driver 未提供 managed peak observation hook，原始记录的 `-1` 表示不可观测，不表示零使用。')
emit()
emit('| 格式 | 来源 | 查询 | 分配：基线 → 候选 (GiB) | 分配减少 | GC：基线 → 候选 |')
emit('|---|---|---|---:|---:|---:|')
for fmt in ['parquet', 'csv', 'json', 'ndjson']:
    for source in ['local', 's3']:
        for case in ['inner', 'left']:
            b, a = [entry('100m', fmt, source, case, eng) for eng in ['before', 'after']]
            if b['status'] == 'PASS':
                allocation = f"{b['allocated_bytes']/2**30:.3f} → {a['allocated_bytes']/2**30:.3f}"
                reduction = f"{(1-a['allocated_bytes']/b['allocated_bytes'])*100:.1f}%"
                gc = f"{b['gc_cycles']:.0f} → {a['gc_cycles']:.0f}"
            else:
                allocation = f"失败 → {a['allocated_bytes']/2**30:.3f}"
                reduction, gc = '—', f"失败 → {a['gc_cycles']:.0f}"
            emit(f'| {fmt} | {source} | {case.upper()} | {allocation} | {reduction} | {gc} |')
emit()
emit('## 原始记录与复现')
emit()
base = 'benchmarks/all-format-followup-2026-11-29/'
emit('最终矩阵共 144 条记录：142 次成功、2 次预期基线 quota failure；候选 48/48 成功，包含 16 个完整 100M 本地 / S3 配置。所有成功样本均核对行数和聚合值。')
emit()
emit(f'[逐次命令与结果]({base}samples.jsonl)、[完整摘要]({base}summary.json)、[矩阵校验]({base}validation.json)、[版本 / 预算 / SHA-256]({base}config.json)、[原始数据清单]({base}source-manifest.json)、[200 个 S3 对象 HEAD 校验]({base}s3-verification.json)。')
emit()
emit(f'[串行采样脚本]({base}run.py)、[最终控制组重采脚本]({base}rerun_controls.py)、[矩阵核对脚本]({base}summarize_all_formats.py)。本机路径、环境和公开 SQL / DuckDB reader 参数见 [benchmark README](../tools/benchmark-100m-vectors/README.md)。')
emit()
emit(f'[被替换的 scan-only 候选]({base}superseded-scan-only-after.jsonl)、[被替换的参考 reader 配置及 CSV OOM]({base}superseded-reference-options.jsonl)、[JSON 推断 OOM]({base}calibration-errors.jsonl)、[探索阶段 2M 控制组]({base}superseded-2m-controls.jsonl)、[环境中断组旧样本]({base}superseded-interrupted-group.jsonl)、[基线 range 回归复现]({base}baseline-range-regression.log)单独保留，不混入最终统计。')
(root / 'results.md').write_text('\n'.join(lines) + '\n')
print('wrote', root / 'results.md')
