# 全格式 scan / JOIN 后续优化

本轮针对 CSV、JSON、NDJSON、Parquet 的公共执行开销和各自的扫描热点。基线为 `7cf60d3`；扫描与 JOIN 改动为 `4405bd6`，最终候选同时包含 `ed46e88` 的字面量 range 基数修复。未修改 PackedTopN 或 VARCHAR TopN 算法。

## 改动与适用格式

| 改动 | CSV | JSON | NDJSON | Parquet |
|---|---|---|---|---|
| 未使用列以无 payload / string heap 的只读 typed NULL constant 表示 | ✓ | ✓ | ✓ | ✓ |
| 唯一、稠密、全驻留整数 build 的 LEFT direct probe，保留 NULL 扩展和 fallback | ✓ | ✓ | ✓ | ✓ |
| Build FLOAT / DOUBLE SUM 批 kernel，保持累加顺序与 NULL / NaN 语义 | ✓ | ✓ | ✓ | ✓ |
| 字面量 range / generate_series 的基数估计，避免将大事实表选作 build side | ✓ | ✓ | ✓ | ✓ |
| 无 quote 的窗口用 record separator 计数；完整 decode 继续检查列结构，quoted 数据走原词法状态机 | ✓ | | | |
| 每批一次初始化 validity；核对字段名后的 schema-order 快路径，重排、转义及重复字段仍走原检查 | | ✓ | ✓ | |
| 接入已有投影候选，未读取列保留原 schema 下标 | | ✓ | 已有 | 已有 |
| Carry 使用有效窗口并保留受管容量，减少逐批 shrink / grow 和整段复制 | | ✓ | | |
| 调用已有依赖 golang/snappy 的优化 decoder，直接写入受管目标；复用已消费的等长 decoded page | | | | ✓ |

只读 NULL constant 不支持随后写入非 NULL 值；需要写入的向量继续使用 NewFlat / NewConstant。它实际不分配 payload，也不分配 VARCHAR heap，并非只改变 accounting。JSON carry 与 Parquet decode cache 保留的物理容量继续计入 managed memory；缓存可在 range admission 的 memory-limit 错误时释放或缩减，真实 I/O / snapshot 错误不重试。

## DuckDB 源码依据

参考版本固定为实际使用的 DuckDB 2.0.0 / `d54cbbe3df17e8e5ce68312f483b4155836112aa`：

- [Parquet ColumnReader::AllocateBlock / DecompressInternal](https://github.com/duckdb/duckdb/blob/d54cbbe3df/extension/parquet/column_reader.cpp#L509)：复用 column-reader 解压存储，Snappy 先核对 decoded length，再直接解压到目标。
- [CSV StringValueScanner](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/execution/operator/csv_scanner/scanner/string_value_scanner.cpp)：专门化扫描和字符串/vector 处理。fssql 保留自己的 quote / CRLF 验证状态机，仅优化无 quote 的 sizing pass。
- [JSON table scan](https://github.com/duckdb/duckdb/blob/d54cbbe3df/extension/json/json_scan.cpp#L134)：reader 接受 projection pushdown；fssql 将普通 JSON 接上已存在的 optimizer candidate，继续保留 residual operators。
- [RangeCardinality](https://github.com/duckdb/duckdb/blob/d54cbbe3df/src/function/table/range.cpp#L230)：bind data 提供已知生成行数。fssql 此前将 LogicalApply 视为未知，现对已知整数字面量 / widening cast / unary 参数计算范围行数；动态或相关参数保持 unknown。

## 全量测试发现的 build-side 问题

基线的 CSV 有粗略 byte-to-row estimate，但 `range(1000)` 没有基数。既有 build-side 规则偏向已知一侧，因此 100M CSV INNER 把事实表作为 build，最终耗尽 1 GiB 临时空间。不能通过提高临时预算掩盖这个问题。

新增 4,096 行公开 SQL 回归用例，以 4 KiB JOIN resident budget、1 KiB temporary quota 验证小 range 作为 build：同一测试在基线复现 `temporary storage quota exceeded`，候选通过。字面量范围的测试另覆盖空范围、正 / 负 step、inclusive endpoint、整数边界与未知参数。range 基数修复后重新采集候选样本；较早 scan-only 候选记录单独保留。

## 测量方法与边界

使用已有 wide-100m-v1 数据，各格式均为 50 个分片、100M 物理行；两种来源为本地文件及 localhost MinIO。重新 HEAD 核对全部 200 个 S3 对象大小和 SHA-256 metadata 与清单一致；这不是本轮再次 GET 全量对象计算 SHA-256。源端 JSON / NDJSON 各约 10.91 GB，CSV 约 3.98 GB，Parquet 约 0.432 GB。

Go 1.23.2 / DuckDB 2.0.0，单线程，查询 memory 256 MiB；fssql JOIN resident budget 256 MiB、temporary quota 1 GiB。每次使用独立进程，采样串行，不与编译或测试并行；不声称控制冷缓存。

采样曾因执行环境连接中断而暂停。恢复后重新核对二进制 / harness / 数据清单指纹、CPU 型号 / 配额 / 内存限制及全部 200 个 S3 对象；这些检查一致，不据此断言底层物理主机相同。已完成的完整对照组保留；中断时尚未完成的 JSON S3 LEFT 组整体重采，旧的两条记录另存。最终 2M 控制组在恢复后按最终配置整组重采，避免混入探索阶段的 reader 配置。

- 每种格式第一个 2M 分片：每配置 1 次 warmup + 3 个正式样本，记录中位数与范围。
- 每种格式全部 100M 行、本地 / S3、INNER / LEFT：每配置单次全量诊断；不将其写成统计显著的中位数。
- INNER 校验 COUNT=N、SUM=N×250.75；LEFT 校验 COUNT=N、matched=N/2；每次均校验。
- Native A/B 的 SQL 与 harness 完全一致。DuckDB 对 CSV / JSON / NDJSON 使用清单已知 schema；JSON 指定 array 格式，CSV 指定方言并使用 1 MiB buffer，aggregate 查询关闭 insertion-order preservation。fssql CSV 使用显式 schema，JSON / NDJSON 使用已有公开 API 的自动推断。这一 reader 配置差异需要保留在比较中。

DuckDB 的 JSON 自动 schema inference 和全量 CSV 默认 buffer 在相同 256 MiB 预算下曾出现 OOM。参考配置调整到已知 schema / 方言后重新测量，不提高预算；原失败和被替换的参考样本单独保存。基线 fssql 的 quota failure 则作为真实基线结果保留，不为失败场景计算时间提速比。

这份性能输入是宽表、未使用列多数为 NULL，JOIN 使用派生 BIGINT key 和小型、唯一、稠密 build。它覆盖四种文件格式及本地 / S3 来源，不代表所有数据分布的性能排名。quoted CSV、嵌套 / 重排 / 转义 JSON、重复 / 稀疏 key 及 spill 等路径有正确性回归，不能将本表提速比推广给这些 fallback。DuckDB 的 temporary limit 使用其默认值；fssql 的 1 GiB quota 单独列出，不声称两者 temporary 限额相同。

## 最终 2M 控制组：三样本中位数

在最终代码和参考 reader 配置固定后，整组重新采集 96 次独立进程运行（每配置 1 次预热 + 3 次正式样本）。早先的探索控制组完整另存，没有按快慢选择样本。下表单位为秒；min / max / MAD 见摘要。

| 格式 | 查询 | 基线 | 候选 | 提速 | DuckDB | 候选 / DuckDB |
|---|---|---:|---:|---:|---:|---:|
| parquet | INNER | 0.424 | 0.073 | 5.78× | 0.045 | 1.63× |
| parquet | LEFT | 0.135 | 0.069 | 1.95× | 0.043 | 1.60× |
| csv | INNER | 1.455 | 0.740 | 1.97× | 0.522 | 1.42× |
| csv | LEFT | 1.125 | 0.748 | 1.50× | 0.507 | 1.47× |
| json | INNER | 3.374 | 2.941 | 1.15× | 1.001 | 2.94× |
| json | LEFT | 3.356 | 2.899 | 1.16× | 1.023 | 2.83× |
| ndjson | INNER | 3.048 | 2.712 | 1.12× | 0.895 | 3.03× |
| ndjson | LEFT | 3.093 | 2.758 | 1.12× | 0.939 | 2.94× |

2M INNER 在基线可能将整个事实分片作为 build，而候选选择小 range，因此小规模的提速还包含计划修复；不能将该比值直接推广到 100M 或归因于单个 decode kernel。

## 完整 100M 物理输入：单次诊断

每种格式读取全部 50 个分片；以下各配置仅一次，不是中位数，也不作显著性或冷缓存结论。原样保留全部结果，单位为秒。

| 格式 | 来源 | 查询 | 基线 | 候选 | 提速 | DuckDB | 候选 / DuckDB |
|---|---|---|---:|---:|---:|---:|---:|
| parquet | local | INNER | 6.751 | 4.584 | 1.47× | 1.942 | 2.36× |
| parquet | local | LEFT | 8.222 | 4.670 | 1.76× | 1.843 | 2.53× |
| parquet | s3 | INNER | 10.131 | 8.049 | 1.26× | 3.236 | 2.49× |
| parquet | s3 | LEFT | 11.579 | 7.284 | 1.59× | 2.374 | 3.07× |
| csv | local | INNER | 配额失败 | 39.530 | — | 23.251 | 1.70× |
| csv | local | LEFT | 57.734 | 39.305 | 1.47× | 22.959 | 1.71× |
| csv | s3 | INNER | 配额失败 | 46.933 | — | 34.734 | 1.35× |
| csv | s3 | LEFT | 66.149 | 48.511 | 1.36× | 30.308 | 1.60× |
| json | local | INNER | 171.810 | 149.613 | 1.15× | 58.269 | 2.57× |
| json | local | LEFT | 171.091 | 145.427 | 1.18× | 44.538 | 3.27× |
| json | s3 | INNER | 197.067 | 168.840 | 1.17× | 50.011 | 3.38× |
| json | s3 | LEFT | 201.233 | 170.259 | 1.18× | 50.273 | 3.39× |
| ndjson | local | INNER | 162.094 | 135.791 | 1.19× | 38.888 | 3.49× |
| ndjson | local | LEFT | 154.448 | 136.903 | 1.13× | 37.670 | 3.63× |
| ndjson | s3 | INNER | 206.687 | 177.885 | 1.16× | 45.108 | 3.94× |
| ndjson | s3 | LEFT | 204.227 | 179.295 | 1.14× | 43.484 | 4.12× |

CSV INNER 的基线在本地和 S3 都耗尽 1 GiB temporary quota；候选在相同预算下完成，失败配置不计算时间提速比。

## 100M 累计 Go 分配与 GC

以下来自查询计时区间的 TotalAlloc / NumGC 差分；累计分配不是峰值内存。公开 SQL driver 未提供 managed peak observation hook，原始记录的 `-1` 表示不可观测，不表示零使用。

| 格式 | 来源 | 查询 | 分配：基线 → 候选 (GiB) | 分配减少 | GC：基线 → 候选 |
|---|---|---|---:|---:|---:|
| parquet | local | INNER | 3.043 → 2.957 | 2.8% | 438 → 431 |
| parquet | local | LEFT | 3.043 → 2.957 | 2.8% | 460 → 437 |
| parquet | s3 | INNER | 3.075 → 2.989 | 2.8% | 545 → 530 |
| parquet | s3 | LEFT | 3.074 → 2.988 | 2.8% | 553 → 532 |
| csv | local | INNER | 失败 → 5.985 | — | 失败 → 2773 |
| csv | local | LEFT | 6.072 → 5.985 | 1.4% | 2884 → 2863 |
| csv | s3 | INNER | 失败 → 6.019 | — | 失败 → 3198 |
| csv | s3 | LEFT | 6.106 → 6.019 | 1.4% | 3290 → 3306 |
| json | local | INNER | 61.738 → 19.372 | 68.6% | 30819 → 5226 |
| json | local | LEFT | 61.738 → 19.372 | 68.6% | 29655 → 5260 |
| json | s3 | INNER | 61.828 → 19.462 | 68.5% | 27041 → 5343 |
| json | s3 | LEFT | 61.827 → 19.461 | 68.5% | 22513 → 5386 |
| ndjson | local | INNER | 20.365 → 20.279 | 0.4% | 9787 → 9801 |
| ndjson | local | LEFT | 20.365 → 20.279 | 0.4% | 9765 → 9722 |
| ndjson | s3 | INNER | 20.777 → 20.692 | 0.4% | 8658 → 8974 |
| ndjson | s3 | LEFT | 20.777 → 20.691 | 0.4% | 8495 → 8368 |

## 原始记录与复现

最终矩阵共 144 条记录：142 次成功、2 次预期基线 quota failure；候选 48/48 成功，包含 16 个完整 100M 本地 / S3 配置。所有成功样本均核对行数和聚合值。

[逐次命令与结果](benchmarks/all-format-followup-2026-11-29/samples.jsonl)、[完整摘要](benchmarks/all-format-followup-2026-11-29/summary.json)、[矩阵校验](benchmarks/all-format-followup-2026-11-29/validation.json)、[版本 / 预算 / SHA-256](benchmarks/all-format-followup-2026-11-29/config.json)、[原始数据清单](benchmarks/all-format-followup-2026-11-29/source-manifest.json)、[200 个 S3 对象 HEAD 校验](benchmarks/all-format-followup-2026-11-29/s3-verification.json)。

[串行采样脚本](benchmarks/all-format-followup-2026-11-29/run.py)、[最终控制组重采脚本](benchmarks/all-format-followup-2026-11-29/rerun_controls.py)、[矩阵核对脚本](benchmarks/all-format-followup-2026-11-29/summarize_all_formats.py)。本机路径、环境和公开 SQL / DuckDB reader 参数见 [benchmark README](../tools/benchmark-100m-vectors/README.md)。

[被替换的 scan-only 候选](benchmarks/all-format-followup-2026-11-29/superseded-scan-only-after.jsonl)、[被替换的参考 reader 配置及 CSV OOM](benchmarks/all-format-followup-2026-11-29/superseded-reference-options.jsonl)、[JSON 推断 OOM](benchmarks/all-format-followup-2026-11-29/calibration-errors.jsonl)、[探索阶段 2M 控制组](benchmarks/all-format-followup-2026-11-29/superseded-2m-controls.jsonl)、[环境中断组旧样本](benchmarks/all-format-followup-2026-11-29/superseded-interrupted-group.jsonl)、[基线 range 回归复现](benchmarks/all-format-followup-2026-11-29/baseline-range-regression.log)单独保留，不混入最终统计。

## 定位样本与剩余热点

正式矩阵结束后单独采集候选 local LEFT 的 CPU / heap profile。Parquet 使用 100M 行，避免 2M 查询过短；CSV / JSON / NDJSON 使用 2M 行。它们是单次定位样本，CSV 仅有约 0.78 秒 CPU samples，百分比只用于确定大方向。heap 使用 before / after 的 alloc_space 差分；采样误差及 profiler 自身的少量分配仍存在，不用它代替正式 TotalAlloc。父子调用链百分比重叠，不相加。

| 格式 | 定位样本中的主要 CPU 调用链 | 下一步依据 |
|---|---|---|
| CSV | decodeRows 累计约 77%，其中原状态机、字段结束处理仍占较多时间 | 继续优化批 decode / 字段分派，并保持 quote、CRLF 和错误检查 |
| JSON | decodeRecord 累计约 80%；framing 约 13% | 减少逐字段 token / skip / 分派开销；继续复用 framing 的 record slice |
| NDJSON | decodeRecord 累计约 92% | 优先公共 typed decoder 的批处理；现有 projection 使新增分配降幅较小 |
| Parquet | dense probe 约 18%，Project 约 24%，Snappy decode 约 15%；mallocgc 累计约 32% | 扩大 scan / expression buffer 生命周期复用，继续 fixed-width kernel；这些父子比例不能相加 |

分配采样同样支持继续做实际 allocator 复用：CSV 的 readWindow 累计约 68%；JSON 的 frameRuntimeJSON flat 约 35%，NDJSON 的 FrameNDJSON flat 约 31%；Parquet 的 RuntimeSource 累计约 71%、Project 约 29%。DefaultAllocator 是这些父调用链内的存储分配来源，不能再与父链相加。当前等长 page cache 的独立收益未做消融，不将 Parquet 的全部约 0.086 GiB 分配降幅单独归因于它。

四种格式在本轮数据上均得到收益，但仍有明显差距：完整 100M 单次诊断中，候选耗时约为 DuckDB 的 CSV 1.35–1.71×、Parquet 2.36–3.07×、JSON 2.57–3.39×、NDJSON 3.49–4.12×。JSON 的累计分配降约 68.5–68.6%；NDJSON 约 0.4%，其改进主要体现在 CPU。保持各格式原有正确性与 fallback，再按这些热点推进，不能将格式覆盖写成所有场景有相同收益。

[Parquet CPU](benchmarks/all-format-followup-2026-11-29/final-parquet-cpu.txt) / [allocation](benchmarks/all-format-followup-2026-11-29/final-parquet-alloc.txt)、[CSV CPU](benchmarks/all-format-followup-2026-11-29/final-csv-cpu.txt) / [allocation](benchmarks/all-format-followup-2026-11-29/final-csv-alloc.txt)、[JSON CPU](benchmarks/all-format-followup-2026-11-29/final-json-cpu.txt) / [allocation](benchmarks/all-format-followup-2026-11-29/final-json-alloc.txt)、[NDJSON CPU](benchmarks/all-format-followup-2026-11-29/final-ndjson-cpu.txt) / [allocation](benchmarks/all-format-followup-2026-11-29/final-ndjson-alloc.txt)。[定位配置及命令](benchmarks/all-format-followup-2026-11-29/profile-config.json)与 [CI 状态记录](benchmarks/all-format-followup-2026-11-29/ci-status.json)另存。

## 验证

候选通过本地全量 Go、全量 race、架构检查及 DuckDB PR 差分；range 修复后重跑全量 Go、相关 optimizer / session / SQL race 及差分。新增测试覆盖 quote-free sizing 对照原字节状态机、typed NULL 的读取 / 复制 / 释放、JSON 投影和保留输出的独立性、decoded page 复用及错误回收、LEFT 表示形式 / NULL / 整数边界、FLOAT / DOUBLE SUM 的顺序和特殊值。

最终核心 commit `ed46e88` 的线上 [Linux Go / race / 架构检查](https://github.com/steamwo/fssql/actions/runs/46206359959/job/141169852673)与 [DuckDB 差分](https://github.com/steamwo/fssql/actions/runs/46206359959/job/141169852423)通过。Windows 仍有既存 local path/root 错误，涉及 examples/quickstart、internal/export、internal/storage/local、pkg/gosql 四个包；本轮新 SQL 回归也经过同一失败路径。[本轮 Windows 日志](https://github.com/steamwo/fssql/actions/runs/46206359959/job/141169852657)与 [较早 PR 版本日志](https://github.com/steamwo/fssql/actions/runs/46161298909/job/141028986452)均保留，不能将 CI 写成全部通过。

最终参考 reader 配置 commit `d7c8978` 的 [Linux](https://github.com/steamwo/fssql/actions/runs/46222839614/job/141221196881)与 [DuckDB 差分](https://github.com/steamwo/fssql/actions/runs/46222839614/job/141221197225)同样通过；[Windows](https://github.com/steamwo/fssql/actions/runs/46222839614/job/141221197141)仍失败。该提交只更新 benchmark 参考配置，没有额外引擎改动。
