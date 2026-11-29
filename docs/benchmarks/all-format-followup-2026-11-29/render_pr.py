"""Build the PR description from the final validated all-format measurements."""
import json
from pathlib import Path

root = Path('/workspace/work/all-format-perf')
rows = json.loads((root / 'summary.json').read_text())
lookup = {(r['phase'], r['format'], r['source'], r['case'], r['engine']): r for r in rows}


def item(fmt, source, case, engine):
    return lookup[('100m', fmt, source, case, engine)]


lines = [
    'Fixed-width JOIN probe、输出、表达式与扫描端反复 encode/materialize/allocate。本 PR 将 direct-vector probe、required-output mask、query-local buffer 复用和 match-batch 聚合用于公共执行路径，并补齐 CSV、JSON、NDJSON、Parquet 的扫描热点优化。',
    '',
    '公共执行层适用于全部四种格式：BIGINT/UBIGINT direct hash/probe；JOIN/CROSS 输出裁剪；resident/spill emitter buffer 复用；global COUNT/COUNT(expr)/SUM 批消费；FLOAT/DOUBLE build SUM kernel；borrowed identity reference、constant widening 和 BIGINT modulo kernel；字面量 range/generate_series 基数估计。唯一、稠密、全驻留整数 build 的 direct probe 另扩展到 LEFT。复杂 key、重复/稀疏 key、spill 等保留 fallback，ownership 与 NULL 语义不变。',
    '',
    '| 扫描改动 | 适用格式 |',
    '|---|---|',
    '| Pruned columns 使用无 payload/string heap 的只读 typed NULL constant | CSV、JSON、NDJSON、Parquet |',
    '| 无 quote 窗口快速计数，quoted/CRLF 继续原状态机及完整 decode 校验 | CSV |',
    '| 批量初始化 validity，核对字段名后的 schema-order hint 及 fallback | JSON、NDJSON |',
    '| 普通 JSON 接入 projection，carry 有效窗口、owned range 移动与受管容量复用 | JSON |',
    '| 优化 Snappy decoder 直接写入 managed 目标，复用等长 decoded page | Parquet |',
    '',
    '保留容量继续计入 managed memory，并在 memory admission 失败时回收；真实 I/O/snapshot 错误不重试。PackedTopN 与 VARCHAR TopN 算法保留。',
    '',
    '参考固定为实测 DuckDB 2.0.0 / d54cbbe3df，核对 Reference、ScalarExecutor、VectorCache、Parquet decoder、JSON projection 与 RangeCardinality。该版本 perfect hash 也仅支持 INNER；dense LEFT 是本 PR 的扩展。参考实际计划保留 JOIN/Ungrouped Aggregate 边界，不能把全部差距归因于融合。',
    '',
    '本轮引擎 7cf60d3 → ed46e88，四种格式各 50 个分片、100M 物理行，本地及真实 localhost MinIO；全部 200 个 S3 对象核对大小和 SHA metadata。Go 1.23.2 / DuckDB 2.0.0，单线程，查询内存 256 MiB；fssql resident 256 MiB / temporary 1 GiB，DuckDB temporary limit 默认。',
    '',
    '最终矩阵 144 条：96 次 2M 控制运行（每配置 1 次预热 + 3 次正式样本），48 次完整 100M 单次诊断。142 次成功、2 次基线 CSV INNER quota failure；候选 48/48 成功，每次核对 COUNT/SUM/matched。采样串行、独立进程，不控制冷缓存。',
    '',
    '以下完整本地 100M 配置各只有一次诊断，单位秒，不是中位数或显著性结论：',
    '',
    '| 格式 | 查询 | 基线 | 候选 | DuckDB |',
    '|---|---|---:|---:|---:|',
]
for fmt in ['parquet', 'csv', 'json', 'ndjson']:
    for case in ['inner', 'left']:
        b, a, d = [item(fmt, 'local', case, eng) for eng in ['before', 'after', 'duckdb']]
        before = f"{b['seconds']:.3f}" if b['status'] == 'PASS' else 'quota failure'
        lines.append(f"| {fmt} | {case.upper()} | {before} | {a['seconds']:.3f} | {d['seconds']:.3f} |")
b, a = [item('json', 'local', 'inner', eng) for eng in ['before', 'after']]
lines += [
    '',
    f"JSON local INNER 累计 Go 分配 {b['allocated_bytes']/2**30:.3f} → {a['allocated_bytes']/2**30:.3f} GiB，GC {b['gc_cycles']:.0f} → {a['gc_cycles']:.0f}。NDJSON 分配降幅较小，主要改善 CPU；各格式收益分开记录，不把累计分配当成峰值内存。公开 SQL managed peak 不可观测，原始 -1 不表示零使用。",
    '',
    'CSV INNER 基线将大事实表优先于未知 range 选作 build，耗尽 1 GiB temporary quota；range 基数修复后在相同预算完成，不为失败基线计算时间提速比。4,096 行公开 SQL 回归在 4 KiB resident / 1 KiB temporary 下复现旧版失败、新版通过。',
    '',
    'DuckDB text reader 使用清单已知 schema；JSON 指定 array，CSV 指定方言和 1 MiB buffer，unordered aggregate 关闭 insertion-order preservation，以在相同内存预算内完成。fssql CSV 使用已知 schema，JSON/NDJSON 自动推断。数据以宽表、未使用列多数 NULL、小型稠密 build 为主；格式覆盖不等于所有分布均有同样收益。',
    '',
    '执行环境曾中断；恢复后核对二进制/harness/数据指纹、CPU 型号/配额/内存及全部 S3 对象。中断组整体重采，最终 2M 控制组整组重采；已完成全量组保留，旧记录另存，完整边界见报告。',
    '',
    '- [全格式完整本地/S3 结果、源码依据、144 条原始记录及 profiles](https://github.com/steamwo/fssql/blob/codex/join-vector-probe-reuse/docs/all-format-scan-join-followup.md)',
    '- [原 JOIN/TopN 算子复测及完整输入控制组（0c6f45d）](https://github.com/steamwo/fssql/blob/codex/join-vector-probe-reuse/docs/join-100m-retest.md)',
    '- [表达式源码对照与 48 次 Parquet SQL 复测（3c62574）](https://github.com/steamwo/fssql/blob/codex/join-vector-probe-reuse/docs/duckdb-vector-execution-followup.md)',
    '',
    '验证：本地全量 Go、scan/JOIN 核心的全量 race、range 修复后相关 race、架构检查及 DuckDB PR 差分通过。最终参考配置提交 d7c8978 的 [Linux Go/race/架构检查](https://github.com/steamwo/fssql/actions/runs/46222839614/job/141221196881)与 [DuckDB 差分](https://github.com/steamwo/fssql/actions/runs/46222839614/job/141221197225)通过；[Windows](https://github.com/steamwo/fssql/actions/runs/46222839614/job/141221197141)仍有既存 local path/root 失败，不能将 CI 写成全绿。',
]
(root / 'pr-body.md').write_text('\n'.join(lines) + '\n')
