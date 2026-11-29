# PR #81：本地 100M JOIN / TopN 复测

本页保留引擎 commit `0c6f45d` 的复测结果。之后参照 DuckDB vector executor 增加的表达式优化，以及新一轮完整 SQL 对照，见 [源码对照与后续复测](duckdb-vector-execution-followup.md)。

后续覆盖 CSV、JSON、NDJSON、Parquet 的完整本地 / S3 scan / JOIN 优化，见 [全格式后续报告](all-format-scan-join-followup.md)。

**优化有效，但收益要按路径区分。** 在完整 1 亿逻辑行上，保持相同输出和 scalar consumer 的内存 JOIN 提速 4.56× / 4.87×；生产 Stable JOIN + global aggregate 提速 1.44× / 1.33×。JOIN 累计分配降到不足 0.3 MiB，计时期间不再触发 GC。完整 Parquet SQL 的收益较小，扫描/表达式路径仍产生约 4.2 GiB 累计分配。

本报告来自本地容器实跑，不使用 GitHub Actions 性能数字。算子测试共 180 次独立进程运行：20 个配置组，每组 2 次预热和 7 次正式样本。另有 12 项本地/S3 物理输入 SQL 单次诊断，全部通过结果校验。

## 版本、数据与可比范围

- 修改前：`00f4f56295a5d89619ed64eea4030cae3daa8c8b`。
- 修改后引擎：`0c6f45dfb2d9c102ef6fb3b0854fbf9719df4a70`。两边加入完全相同的 benchmark 源文件，以完整仓库源码构建，没有删减类型分支或引擎层。
- Go 1.23.2 linux/amd64；官方工具链 archive SHA-256 校验通过。DuckDB v2.0.0 / `d54cbbe3df` / Cyanoptera。
- AMD EPYC 9V74；Go `GOMAXPROCS=1`、`GOGC=100`、`GOMEMLIMIT=off`，DuckDB `threads=1`；算子/查询预算 256 MiB。
- 当前容器 CPU quota 为 2 核、内存限额 8 GiB，与附件的 4 核/4 GiB 不同。所有新旧比较均在本机串行完成，不把新测量直接除以附件中的旧 DuckDB 时间。
- 现有 `wide-100m-v1` 数据确实可用：四种格式各 1 亿行；本轮使用其中 50 个 Parquet 分片、每片 200 万行、16 列，总计 431,926,054 bytes。已恢复本地 MinIO，并核对全部 50 个 S3 Parquet 对象的大小和 SHA-256 metadata 与清单一致；认证 Range 读取通过。

附件没有包含原始 harness 或完整 seed 公式，无法声称逐字节复现原 fixture。本轮从现有 Parquet 的前 100 万个 ID 构建**同规模、同 JOIN 校验值**的共享 seed；新旧 fssql 和 DuckDB 使用相同值：

```text
id      = 0 .. 999,999
grp     = id % 1000
value   = ((id * 48271) % 1000003) / 16.0
payload = printf('p%010d', (id * 7919) % 1000000)  # 11-byte ASCII
weight  = 1.0 + grp * 0.5
```

seed 重复 100 次，形成 100,000,000 逻辑行；DuckDB seed table 有 64 列，额外 60 列不进入算子。Go 在计时前加载四个投影列，再按场景借用需要的列。共享 binary seed 的 SHA-256 为 `f0716e3854aaf05880e632b67df68ab283f6ec46ddeb1e9ab4b071d5fa2b55e7`。

这足以验证本 PR 在相同输入上的前后变化；字符串分布与附件是否一致无法确认，因此本轮 TopN 绝对排名不能替代附件原 case 的排名。

## 1 亿逻辑行：相同 materialized 路径

两边均使用内存 `HashJoin`、完整 JOIN output 和相同 scalar COUNT/SUM consumer，不启用 output mask 或 aggregate fusion。因此这里直接检验 probe 编码、materialization kernel 和 buffer 复用的收益。build 端 INNER 1,000 行，LEFT 500 行。

表中时间为七个正式样本中位数，括号中为 MAD，单位秒。

| 场景 | 修改前 | 修改后 | 前/后时间比 |
|---|---:|---:|---:|
| INNER JOIN + COUNT/SUM | 25.408 (0.218) | 5.576 (0.160) | 4.56× |
| LEFT JOIN + COUNT | 18.200 (0.159) | 3.736 (0.158) | 4.87× |
| Numeric PackedTopN K=100 | 1.931 (0.010) | 1.896 (0.012) | 1.02× |
| VARCHAR SpillableTopN K=100，no spill | 1.947 (0.043) | 1.943 (0.032) | 1.00× |

本 PR 没有修改两项 TopN 的生产实现，不把这些小幅时间差归因为新的排序优化。

| JOIN 场景 | 累计 Go 分配：前 → 后 | GC 次数：前 → 后 | 进程 peak RSS：前 → 后 |
|---|---:|---:|---:|
| INNER | 3.611 GiB → 0.284 MiB | 78 → 0 | 110.9 → 64.3 MiB |
| LEFT | 2.837 GiB → 0.171 MiB | 62 → 0 | 110.8 → 64.3 MiB |

新旧校验值一致：INNER COUNT=100,000,000、SUM=25,075,000,000；LEFT COUNT=100,000,000、matched=50,000,000。TopN 的全部 100 行均验证，两个引擎的最佳 tuple 一致：numeric `(id=188706, value=62500.125)`，VARCHAR `(id=0, payload='p0000000000')`；每个最佳 tuple 因 seed-repeat 出现 100 次。

## 生产 Stable JOIN 路径

这里两边都使用 `StableExternalHashJoin`、已有 output mask 和 global aggregate。修改前 materialize aggregate 输入；修改后同一个 consumer embedding 自动暴露新增的 match-batch 接口。基线本来就有部分 vectorized/dense-index 路径，所以不能套用上表内存 JOIN 的提速比。

| 场景 | 修改前中位数 | 修改后中位数 | 前/后时间比 | 累计 Go 分配：前 → 后 | GC：前 → 后 |
|---|---:|---:|---:|---:|---:|
| INNER + COUNT/SUM | 1.880 s | 1.308 s | 1.44× | 829.152 → 0.241 MiB | 18 → 0 |
| LEFT + COUNT | 4.412 s | 3.312 s | 1.33× | 822.352 → 0.156 MiB | 18 → 0 |

修改后四项 JOIN 都保留少量一次性初始化分配，不能把整场查询的累计分配写成绝对零。先前小批次微基准中的 `0 B/op` 指缓存建立后的稳态 probe。

内存 INNER 的 managed operator peak 从约 0.178 MiB 增至 0.215 MiB：新增复用选择数组现在先预留 managed memory。与此同时，实际累计分配和 RSS 显著下降。fixture 在独立 scope，managed operator peak 不包含输入 seed。

## DuckDB：必须核对实际处理行数

本轮发现默认 SQL 计划可改变实际算子工作量：

- JOIN 默认先对 1M seed 做 JOIN，再 CROSS JOIN `range(100)`；hash probe 只有 1M 行。
- Numeric TopN 默认动态过滤/row-group pruning 后，TOP_N 实际接收 24,576,000 行。
- VARCHAR TopN 默认 TOP_N 实际接收 12,288,000 行。

因此另测完整算子输入控制组：JOIN 禁用 `join_order,build_side_probe_side`，EXPLAIN ANALYZE 确认 100M 行进入 hash probe；TopN 仅将 1M seed 写成 MATERIALIZED CTE，阻止源端动态 pruning，确认 100M 行进入 TOP_N，保留 TOP_N 算法。后者包含约 1M 行 seed materialization 的额外成本。

| 场景 | DuckDB 默认计划中位数 | DuckDB 完整算子输入控制组中位数 |
|---|---:|---:|
| INNER | 0.117 s | 0.240 s |
| LEFT | 0.075 s | 0.801 s |
| Numeric TopN | 0.102 s | 0.392 s |
| VARCHAR TopN | 0.133 s | 1.012 s |

以相同 100M probe 数量的控制组为参照，修改后生产 Stable INNER/LEFT 仍分别耗时约 DuckDB 的 5.45× / 4.13×。这是本轮重建 fixture 上的比值，不是对附件原始 53×/18× 的直接更新。

本轮 11-byte ASCII 字符串分布下，没有复现附件中的 VARCHAR 优势；fssql 修改前后基本相同，说明它不是本 PR 引入的排序回归。原 fixture 的字符串公式缺失，不能据此否定或泛化原 case 的结果。

## 真实物理输入：本地 / S3 Parquet SQL

通过公共 SQL API 读取现有全部 50 个分片，直接处理 100M 物理行，JOIN key 为 `id % 1000`，dim 与上文相同。**以下每项只有一次诊断运行，不是七样本中位数，也没有控制冷缓存，不作显著性判断。** 它们用于确认优化在完整 SQL 和真实 S3 输入上可执行，而非只在 harness 生效。

| 来源 | 场景 | 修改前 | 修改后 | DuckDB | 校验 |
|---|---|---:|---:|---:|---|
| 本地 Parquet | INNER | 12.569 s | 10.376 s | 1.986 s | PASS |
| 本地 Parquet | LEFT | 14.865 s | 14.210 s | 1.884 s | PASS |
| S3 Parquet | INNER | 16.259 s | 14.271 s | 2.770 s | PASS |
| S3 Parquet | LEFT | 18.015 s | 17.775 s | 3.096 s | PASS |

十二项运行的 COUNT、SUM 或 matched count 均符合上文 100M 校验值。INNER 单次端到端时间下降较明显；LEFT 尤其 S3 的变化很小，不能把算子层 1.33× 外推为整条查询的收益。

完整 SQL 的累计 Go 分配仍约为：本地 4.98 → 4.17 GiB，S3 5.01 → 4.20 GiB；修改后仍有 597–704 次 GC。JOIN 的临时分配已经大幅减少，但扫描/解码、投影/表达式和其他 pipeline 分配尚未解决，后续需要单独 profile。公开 SQL driver 未提供本 harness 可读取的精确 managed peak，原始记录以 `-1` 标记，不伪报为零。

## 证据与复现

- [180 次运行及命令](benchmarks/join-100m-retest/samples.jsonl)、[中位数/MAD/范围与资源摘要](benchmarks/join-100m-retest/summary.json)。
- [版本、预算、环境和 binary/harness 指纹](benchmarks/join-100m-retest/run-config.json)、[fixture 公式及 SHA-256](benchmarks/join-100m-retest/fixture.json)。
- [十二项完整 SQL 结果](benchmarks/join-100m-retest/sql-checks.jsonl)、[现有 S3 数据核对](benchmarks/join-100m-retest/s3-verification.json)。
- JOIN 计划：[INNER 默认](benchmarks/join-100m-retest/duck-inner-plan.txt)、[INNER 100M probe](benchmarks/join-100m-retest/duck-inner-forced-plan.txt)、[LEFT 默认](benchmarks/join-100m-retest/duck-left-plan.txt)、[LEFT 100M probe](benchmarks/join-100m-retest/duck-left-forced-plan.txt)。
- TopN 计划：[numeric 默认](benchmarks/join-100m-retest/duck-numeric-plan.txt)、[numeric 完整输入](benchmarks/join-100m-retest/duck-numeric-full-input-plan.txt)、[VARCHAR 默认](benchmarks/join-100m-retest/duck-varchar-plan.txt)、[VARCHAR 完整输入](benchmarks/join-100m-retest/duck-varchar-full-input-plan.txt)。
- [完整 harness 和操作说明](../tools/benchmark-100m-vectors/README.md)。计时样本串行执行，每个预热/测量样本使用独立进程；fixture 创建和其他测试不与正式计时并发。

RSS 为进程 high-water mark，包含 fixture setup。Go TotalAlloc/NumGC/pause 和 CPU delta 只覆盖计时区间；operator init/build/probe/emit/release 计时，fixture 加载和 pre-query GC 不计时。内核测试还检查查询/临时资源归零。
