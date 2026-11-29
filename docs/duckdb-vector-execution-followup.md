# DuckDB vector execution：源码对照与后续优化

本页保留 `3c62574` 的表达式优化与 Parquet 复测。继续覆盖 CSV、JSON、NDJSON、Parquet 的 scan / JOIN 改动及完整本地 / S3 结果，见 [全格式后续报告](all-format-scan-join-followup.md)。

参考版本固定为本轮 benchmark 的 DuckDB 2.0.0，commit [`d54cbbe3df17e8e5ce68312f483b4155836112aa`](https://github.com/duckdb/duckdb/commit/d54cbbe3df17e8e5ce68312f483b4155836112aa)。以下是源码核对后的结论，不把候选设计写成已实现或已测出的收益。

## 应借鉴的具体实现

| 路径 | DuckDB 的实现 | fssql 的对应动作 |
|---|---|---|
| probe key | [`JoinHashTable::Probe`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/execution/join_hashtable.cpp#L1138) 将输入 key 转为 unified vector 视图，再 hash / 查表；`TupleDataCollection::ToUnifiedFormat` 是静态视图转换调用，不等于新建 probe collection 并编码每一行 | 保留 PR #81 的 direct-vector probe，复杂 key / spill 保留通用路径 |
| 列引用 | [`execute_reference.cpp`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/execution/expression_executor/execute_reference.cpp#L13) 无 selection 时直接 `Reference`，只有实际筛选才 `Slice` | 本次增加借用 prefix reference，identity mapping 隐式表达；不再每批分配和填写 uint32 索引数组 |
| 常量与批 kernel | [`ScalarExecutor`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/include/duckdb/common/vector_operations/scalar_executor.hpp#L133) 在循环外区分 flat / constant 和 validity；[`ConstantFoldingRule`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/optimizer/rule/constant_folding.cpp#L28) 提前求值可折叠表达式 | 本次 INTEGER → BIGINT / DOUBLE widening 保留 constant 编码，BIGINT `%` 每批借用 buffer，一次选择 dense / nullable 执行路径；未声称增加通用 constant folding |
| chunk 复用 | [`DataChunk::Reset`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/common/types/data_chunk.cpp#L118) 从 vector cache 恢复 buffer；[`VectorCacheEntry`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/common/types/vector_cache.cpp#L13) 持有可复用存储 | 保留已实现的 JOIN output pool；下一步将这种生命周期约束扩展到 scan / expression scratch，避免跨 ownership-transfer 边界错误复用 |
| dense JOIN output | [`PerfectHashJoinExecutor`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/execution/operator/join/perfect_hash_join_executor.cpp#L279) 借用或 slice probe 列，build payload 则引用长期存活的列式 dictionary | fssql 仍先记录 build row 引用，再读 RowLayout payload；可以借鉴列式 payload 和 dictionary output，减少逐匹配行的 row decode |

本次实现借鉴执行方式，没有直接移植 C++ 模板或替换 fssql 的内存所有权模型。借用 reference 的子 vector 必须在使用期间保持存活且只读；返回值释放不释放输入。现有需要独立所有权的 transform / sink 契约保持有效。

## 选择这一步的实测依据

在上一版 PR 的本地 100M Parquet INNER SQL 上补采 query-only CPU profile，并以查询前后的 heap profile 相减定位累计分配：

| 调用链 | CPU 累计占比 | 累计分配占比 |
|---|---:|---:|
| Project.Transform | 53.85% | 47.05% |
| Parquet RuntimeSource.Next | 25.14% | 52.76% |
| Stable JOIN probe sink，含聚合消费 | 16.60% | 很小 |

表达式下的 `Buffer.Bytes` 含锁访问在整个查询 CPU profile 中累计占 24.39%；这是上表调用链内部的重叠成本，不能与上表相加。allocation profile 将约 381 MiB 归到 identity selection，约 776 MiB 归到 INTEGER widening cast。本地 LEFT 和 S3 INNER 同样显示表达式是主要 CPU 成本。profile 是单次定位样本，不作为新旧性能中位数。

## 对前面建议的两项修正

1. **dense LEFT 是 fssql 的候选扩展，不是照搬 DuckDB 的现成路径。** 该版本 [`CanDoPerfectHashJoin`](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/execution/operator/join/perfect_hash_join_executor.cpp#L73) 同样限制为单整数等值 INNER JOIN。LEFT 慢仍需要核对通用 hash probe 的批处理、碰撞匹配、输出表示，不能仅凭 INNER-only guard 解释两个引擎的差距。
2. **本轮 DuckDB 的快查询并未消除 JOIN / Aggregate 的算子边界。** [已保存的实际计划](benchmarks/join-100m-retest/duck-inner-forced-plan.txt) 仍是 Hash Join → Projection → Ungrouped Aggregate，处理 100M JOIN 输出行。[Ungrouped aggregate sink](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/execution/operator/aggregate/physical_ungrouped_aggregate.cpp#L361) 消费 DataChunk 并重用局部执行状态。应先做好廉价的 vector 传递和 kernel，再用实测决定更深的融合是否值得。

## 本次改动的验证范围

新增测试覆盖 identity reference 的 prefix、NULL、真实 selection、constant 编码与借用生命周期，以及 signed BIGINT modulo 在 flat、constant、nullable、dictionary 输入下的结果、零除数、MinInt64 / -1、NULL 对错误的抑制、variable divisor 和失败后的资源回收。

前一轮完整基准及边界见 [100M 复测报告](join-100m-retest.md)。

## 本轮完整 SQL 复测

对比上一版 PR 引擎 `0c6f45d` 与本次 `3c625741d2d5a13978aa54b54d20286303f833b2`。两边 harness SHA-256 相同；完整源码构建，Go 1.23.2、`GOMAXPROCS=1`、`GOGC=100`、`GOMEMLIMIT=off`；DuckDB 2.0.0、threads=1；查询预算均为 256 MiB。

复用已有 50 个 Parquet 分片，总计 100M 物理行、431,926,054 bytes，并使用同一份本地数据及 localhost MinIO 对象。12 个配置组，每组 1 次预热 + 3 个独立进程正式样本，共 48 次运行；顺序以固定随机种子交错，所有查询串行，测试和编译先完成再测量。没有控制冷缓存。

| 来源 | 查询 | 上一版 PR | 本次 | 提速 | 同轮 DuckDB | 本次 / DuckDB |
|---|---|---:|---:|---:|---:|---:|
| local | INNER | 11.259 s | 5.997 s | 1.88× | 2.041 s | 2.94× |
| local | LEFT | 13.762 s | 8.710 s | 1.58× | 1.867 s | 4.67× |
| s3 | INNER | 14.232 s | 9.322 s | 1.53× | 3.000 s | 3.11× |
| s3 | LEFT | 17.085 s | 11.936 s | 1.43× | 2.962 s | 4.03× |

以上均为三次正式样本的中位数；min/max/MAD 见原始摘要。没有把本轮三样本与上一份报告的单次 SQL 诊断拼成前后对照。

| 来源 | 查询 | Go 累计分配：前 → 后 | GC 次数：前 → 后 |
|---|---|---:|---:|
| local | INNER | 4.168 → 3.043 GiB | 594 → 440 |
| local | LEFT | 4.168 → 3.043 GiB | 632 → 464 |
| s3 | INNER | 4.200 → 3.075 GiB | 691 → 537 |
| s3 | LEFT | 4.200 → 3.074 GiB | 704 → 556 |

全部 48 次结果校验通过：INNER COUNT=100,000,000、SUM=25,075,000,000；LEFT COUNT=100,000,000、matched=50,000,000。本次不修改 TopN 算法，也不声称消除了扫描 / 解码分配。

复测结束后另采一次本地 INNER CPU / allocation profile，用于确认热点移动：Project.Transform 的累计 CPU 从优化前 5.74 s / 53.85% 变为 1.02 s / 18.15%；Parquet RuntimeSource.Next 现在占 49.11%，其中 Snappy 解码占查询 CPU 的 19.93%；JOIN probe sink（含聚合）占 27.94%。这些是单次 profile 的重叠调用链，不与上述三样本性能表混用，也不能把父子百分比相加。下一步应对照 DuckDB 的 scan / decode buffer 生命周期及列式 JOIN payload。

[优化前 CPU 栈](benchmarks/duckdb-vector-followup/before-cpu.txt)、[优化前 allocation 栈](benchmarks/duckdb-vector-followup/before-alloc.txt)、[优化后 CPU 栈](benchmarks/duckdb-vector-followup/after-cpu.txt)、[优化后 allocation 栈](benchmarks/duckdb-vector-followup/after-alloc.txt)。profile 使用查询前后 heap 差分排除 fixture / setup；查询结束后停止 CPU profile，再 GC 和写 heap。它们独立于正式计时样本。

[全部样本及逐次命令](benchmarks/duckdb-vector-followup/samples.jsonl)、[中位数与范围](benchmarks/duckdb-vector-followup/summary.json)、[预算、版本与 binary/harness 指纹](benchmarks/duckdb-vector-followup/config.json)、[本机采样脚本](benchmarks/duckdb-vector-followup/run-followup.py)。脚本中的 `/workspace` 路径对应本次机器；通用 harness 与原数据 / S3 准备说明见 [benchmark README](../tools/benchmark-100m-vectors/README.md)。

本地全量 Go、race、架构检查、DuckDB PR 差分以及新增测试通过。Windows CI 的四个失败包与上一版 `fb85fb0` 相同，均涉及已有 local path/root 解析错误；vector / expression 包在 Windows 上通过。[上一版 Windows 日志](https://github.com/steamwo/fssql/actions/runs/46161298909/job/141028986452)与[本次代码 Windows 日志](https://github.com/steamwo/fssql/actions/runs/46169455761/job/141054327062)。
