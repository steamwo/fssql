# RANK / 有界 ROWS 窗口的 DuckDB 严格对比

验证日期：2026-11-29。工作区已由 `work` 切换至最新 `main`，基线为 `148393248a2a4b7d0883b525f45bab263a45511c`，与获取时的 `origin/main` 一致。改动未提交。

支持范围内的 **83 个用例 × 4 种配置 = 332 次严格比较全部通过**；另确认 9 种未支持形式会明确拒绝，并保留 **1 项已知错误行为差异**。不能据此宣称与 DuckDB 完全一致，也不代表生产数据或跨平台验收。

## 比较方式与覆盖

参考引擎固定 DuckDB 2.0.0，Go 1.22.12，Linux/amd64，UTC。两侧均从公开 SQL 入口执行，核对列名、逻辑类型、行数、NULL、重复行、完整输出顺序和每个单元格。整数、HUGEINT 和 DECIMAL 精确比较，DECIMAL 保留 scale；浮点有限值使用项目规定的 `atol=rtol=1e-12`（DOUBLE）或 `1e-6`（FLOAT），没有放宽聚合容差。NaN、正负 Infinity 单独比较类别。

配置为 Workers=1/4 × SpillMemoryBudgetBytes=2 MiB/1 byte，查询内存 64 MiB、临时空间 128 MiB。每次查询后检查临时目录为空。覆盖：

- RANK 的并列跳号、无 ORDER BY、NULL 分区、多列混合方向、表达式键，以及 VARCHAR/Unicode/空串/文本 NULL、BOOLEAN、DECIMAL、HUGEINT、DATE、TIMESTAMP_NS 和 NaN/Infinity 排序键。
- 输入行数 0、1、2047、2048、2049、4097；ROWS 偏移 0、1、2、63、64、128、129、2048，以及大帧、小输入；分区重置、逆序、多窗口排序隔离、旧前缀帧组合。
- 全部现有数值类型、全 NULL、宽整数、精确 DECIMAL、溢出错误类别、浮点特殊值进入/退出、严重消去；固定随机种子 3/17/42/101/991。
- range、注册表函数、显式 schema 的 CSV 文件来源。最终输出顺序使用唯一 id；RANK 的 peer 键独立保留并列。

用例见 [typed_window_workload.json](../../../test/compat/typed_window_workload.json)，比较与边界入口见 [window_differential_test.go](../../../test/compat/window_differential_test.go)。新套件已加入完整门禁和 PR 门禁。

## 本轮修复

1. DECIMAL 窗口求和补上结果精度上限检查；此前 Int128 可容纳但超出 DECIMAL(38) 的值会被错误返回。溢出用例现与参考引擎同属 overflow；原生 API 回归还验证失败清理及后续查询可恢复。
2. 短浮点帧改按输入顺序累加，修复 ring/tree 次序导致的严重消去差异：`[1e16, -1e16, 1]` 的三行帧从错误的 0 修正为 DuckDB 的 1。顺序变体保留在门禁。

修复前日志见 [首次检查](window-differential-first.log.gz) 和 [消去用例](window-differential-adversarial.log.gz)。首次日志还包含后来修正的测试输入问题：未要求输出顺序、引擎不支持的指数数值字面量；最终用例使用显式 ORDER BY 和文本 CAST，不将这些问题算作实现修复。

## 已知差异：内部预聚合溢出

复现见边界证据中的 `DECIMAL-INTERMEDIATE-OVERFLOW`：19 行中 id 为 3 的倍数时取最大 DECIMAL(38,0)，其他取 0；按 id%2 分区、id 排序，帧为当前行和前两行。每个帧至多包含一个最大值，所有帧结果都可以表示。

- fssql 检查每个帧的结果，成功返回 19 行。
- DuckDB 2.0.0 在构建窗口 segment tree 的中间加法时发生 HUGEINT overflow，整条查询失败。

原始证据保留 `match:false`、`KNOWN_DIFFERENCE` 和两侧输出/错误。边界回归通过表示已复现并锁定差异，不表示两个引擎兼容。API 文档已注明限制；本轮没有模拟 DuckDB 的额外中间溢出失败。

显式排名帧、RANGE/GROUPS、FOLLOWING、UNBOUNDED PRECEDING 到 CURRENT ROW、DISTINCT 窗口、COUNT(expr)、AVG 窗口及隐式聚合帧这 9 种形式在 DuckDB 成功、在 fssql 被明确拒绝，状态为 UNSUPPORTED。

## 验证结果与证据

| 检查 | 结果 |
| --- | --- |
| 新窗口严格矩阵 | 332/332，0 失败、0 跳过；包含 8 次预期溢出类别比较 |
| 已声明的拒绝形式 | 9/9 已验证，独立于兼容通过计数 |
| 已知行为差异 | 1，原始证据 match:false |
| 完整 DuckDB 门禁 | 13/13 顶层套件通过、0 跳过；边界套件包含上述已知差异 |
| 全量 Go 测试 | 通过；默认外部集成测试策略不等于真实服务发布验收 |
| 窗口相关 race（包括 4 配置 DuckDB 矩阵） | 通过 |
| go vet / 架构检查 | 通过 |

[汇总](summary.json)、[环境与输入摘要](environment.json)、[332 次逐行原始结果](window-differential-matrix.jsonl.gz)、[边界原始结果](window-boundaries.jsonl.gz)、[完整 DuckDB 日志](window-full-gate.log.gz)、[全量 Go 日志](window-main-go-test.log.gz)、[race 日志](window-main-race.log.gz)。

复跑时固定依赖 `duckdb==2.0.0`、`pyarrow==24.0.0`，设置实际 Python 解释器：

```sh
export FSSQL_PYTHON=/path/to/venv/bin/python
export FSSQL_REQUIRE_DUCKDB=1
export FSSQL_DIFF_EVIDENCE=/tmp/window-evidence.jsonl
go test -count=1 ./test/compat -run '^TestDuckDB(TypedWindows|WindowBoundaries)$'
"$FSSQL_PYTHON" tools/check-duckdb.py
```

完整门禁会拒绝依赖缺失、参考版本不匹配或所选套件跳过；命令和退出码见汇总。语义测试没有测量性能，未声称生产性能或 Windows/macOS 结果。

后续独立性能测量见[窗口性能对比](../../window-performance-2026-11-29.md)，包含十万/百万行的耗时、CPU、RSS、临时空间和完整原始样本；未用本报告的测试套件总耗时计算性能比。
