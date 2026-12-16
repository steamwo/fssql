# S3 原生 Parquet 加密页复制

环境：Windows amd64，Intel Core i7-10510U，`Workers=1`，共享内存限额 512 MiB。来源为同一 `s3://test-bucket/gsmj.parquet`：5,379,924,061 B、160,545,170 行、214 个行组、11 列、Snappy，含字典页和多页列块。输出为本地 AES-128-GCM、KeyID `diag`，保持默认布局选项。

## 实现和保证

1. 本地发布仍在写入时流式计算 SHA-256，Seal 仍同步文件，Publish 前仍完整重读并校验 SHA-256。Windows 在完整校验前打开只读句柄，允许共享读和删除/重命名，禁止共享写；已存在的可写句柄也会使打开失败。该句柄一直保留到提交确认/释放。发布后的 Verify 仅在同一被保护文件、持久化 ownership、路径身份、大小和摘要均匹配时复用完整校验结果。原子 no-replace 发布和持久化状态机保持原样。证明不写入 manifest，恢复时重新完整校验。Unix 的 advisory lock 不能提供同等强制写保护，因此保留完整校验，不启用此项复用。
2. 仅对无筛选的明文 Parquet 页复制开启 S3 预取，不改变普通扫描和谓词裁剪路径。默认窗口上限 1 MiB，两次 GET 在途，独立于执行 Workers。每列开始时按当前可用预算的 1/16 缩小窗口，小于 256 KiB 则回退原同步读取；内存分配失败同样取消并收回预取后回退。最多保留两个读取窗口和两个在途窗口，均由现有 BufferManager 计费。请求不越过列块边界，保留冻结对象身份校验；关闭、回调失败、取消、短读和对象变更都收回在途请求及缓冲。
3. 仅在同步回调期间借用窗口内的不可变压缩页体；跨窗口页体仍用受管缓冲组装。加密 header/body 保留两个原始模块和独立随机 nonce、AAD、长度帧，只合并为一次底层 Write。内存不足时保留分别加密和写入两帧的路径。
4. 复制工作区按几何容量复用不超过 1 MiB 的 frame，受限预算回退精确容量；可用内存不足 8 MiB 或大帧在页结束即释放。AES/GCM 算法和每模块初始化逻辑未改动。没有新增公开配置项。

## 复现

设置 `FSSQL_DIAG_FULL=1`、`FSSQL_MINIO_ENDPOINT`、`FSSQL_MINIO_ACCESS_KEY`、`FSSQL_MINIO_SECRET_KEY`、`FSSQL_DIAG_URI` 后运行：

```powershell
go test ./pkg/gosql -run '^TestRealParquetFullDiagnostic$' -v -count=1 -timeout 30m -cpuprofile .cache/s3-encrypted-export/final.cpu -memprofile .cache/s3-encrypted-export/final.mem -o .cache/s3-encrypted-export/final.test.exe
```

本机 Go 默认构建缓存不可写，验证时将 `GOCACHE` 指向仓库 `.cache/go-build`。CPU/profile 和日志保留在 `.cache/s3-encrypted-export/`，不提交二进制和大样本。

基线通过 `go test -overlay` 使用 HEAD 的原始实现，保留相同诊断采样器，不切换分支、不回退工作区。原记录 `gsmj_clean.log` 和 `gsmj.cpu` 保留，另顺序运行新的基线和最终实现。headers/body 是各 HTTP 请求的累计等待；存在并发时不能相加当作总墙钟时间。Verify、写盘、GC 的 profile 时间是累计采样值，包含 Windows syscall 的采样，不等于独立测量的墙钟阶段时间。

## 实测结果

每版各一次完整导出；环境和缓存状态有波动，没有计算重复样本置信区间。原记录来自既有 clean 日志和 probe profile，**并非同一次运行**，仅保留作背景；主要对比本轮相邻执行的基线和最终实现。

RSS/Go heap 每 20 ms 采样，受管内存每 100 ms 采样；表中峰值为观测峰值。旧任务的约 23.8 GB 分配来自原 profile，未用同一 MemStats 采样器测量，故未混入本轮分配百分比计算。

| 指标 | 既有记录 | 本轮原实现 | 最终实现 |
|---|---:|---:|---:|
| CopyTo 总耗时 | 337.31 s | 682.16 s | 204.92 s |
| 来源 HTTP 请求数（同一统计口径，含元数据/HEAD） | 31,563 | 31,563 | 6,822 |
| 累计 headers 等待 | 95.53 s | 411.52 s | 105.36 s |
| 累计 body Read 等待 | 59.30 s | 99.93 s | 144.98 s |
| 正常提交完整落盘 SHA-256 重读遍数 | 2 | 2 | 1 |
| 总 SHA-256 遍数（含写入摘要） | 3 | 3 | 2 |
| Verify 累计 profile 采样 | 121.49 s | 79.29 s | 29.75 s |
| 本地 Write 累计 profile 采样 | 38.46 s | 11.71 s | 10.40 s |
| gcDrain 累计 profile 采样 | 22.77 s | 28.74 s | 5.94 s |
| 累计分配（十进制 GB，MemStats） | 未用同一采样器测量 | 26.19 | 6.68 |
| GC 次数 | 未测 | 5,470 | 955 |
| GC pause 总和 | 未测 | 1.584 s | 0.516 s |
| 受管内存峰值 | 未测 | 1.64 MiB | 5.48 MiB |
| Go heap 峰值 | 未测 | 13.75 MiB | 19.14 MiB |
| 进程 RSS 峰值 | 未测 | 37.71 MiB | 45.03 MiB |
| 导出结束受管内存 | 0 | 0 | 0 |

本轮耗时减少 70.0%（3.33×），请求减少 78.4%，累计分配减少 74.5%。相对既有 clean 耗时减少约 39.2%，但 headers 等待环境已明显变化，该百分比不作为同环境因果对照。并发 body Read 累计等待增加，同时读取与加密/写盘重叠，因此不能据此判断墙钟读取阶段退化。预取增加约 3.83 MiB 受管峰值和 7.32 MiB RSS，仍在 512 MiB 预算内。

两次本轮导出均为 **160,545,170 行、5,385,655,138 B**；回读 count 分别耗时 72.0 ms、45.7 ms，行数一致。该大样本的回读仅验证 footer/count，不代表全列值逐行校验；数据页/值正确性由下面的小样本测试独立覆盖。Verify 的调用次数仍包含不存在目标检查和发布后确认；减少的是正常提交中的完整重读次数。恢复句柄不复用进程内证明。

证据：`baseline.log/.cpu/.mem`、`final.log/.cpu/.mem`、`baseline-profile.txt`、`final-profile.txt`。中间版 `optimized.*` 为调试记录，不作为最终实现的验收数据。CPU 采样包含父子路径重叠，不能把表中的 profile 时间相加。

小基准（每例 3 次，仅作机制验证）：32 MiB 文件 physical Verify 为 298.46 ms/op，guarded 确认为 16.86 ms/op；复制 frame 测试验证 30 个不同大小/页 AAD 的 frame 只申请一次受管缓冲。合并写测试分别验证一写路径和 200 B 预算下的两写回退，解密后的两个模块与原始 header/body 一致。

## 验证

覆盖加密压缩页复用（API 使用模拟 S3，SQL 使用本地来源）、AES-128/256、Snappy/identity、NULL、字典页和多页多行组、精确容量回退、双请求并发、跨窗口页、对象身份变化、短读、取消、回调/写入失败、受管内存释放、发布后目标替换和恢复时重新校验。并发预取测试通过 race 检查。

```powershell
go test ./internal/export ./internal/format/parquet ./internal/storage/local ./internal/storage/vfs ./internal/storage/remote/s3 ./internal/session ./pkg/gosql -skip '^TestS3Perf(Probe|Correctness)$' -count=1 -timeout 10m
go test -race ./internal/format/parquet -run '^TestCompressedCopyPrefetch$' -count=1 -timeout 3m
go test ./internal/export ./internal/storage/local ./internal/format/parquet ./pkg/gosql -run 'Test(Copied|PublishReuses|DeferredVerification|Compressed|EncryptedParquetReusesCompressedPages)' -bench 'Benchmark(CopiedParquetFrame|PublishedVerification|CompressedCopyRead)$' -benchtime=3x -count=1 -timeout 4m
```

两个既有 `TestS3Perf*` 是依赖外部 manifest/环境的临时诊断脚手架，普通全量回归显式排除它们，保留原文件。另配置相同 MinIO 来源和独立报告目录，以 `FSSQL_PERF_CASES=count_all`、`FSSQL_PERF_PROBE=count_all` 单独运行两项，均通过。最初未配置时它们报 `invalid FSSQL_MINIO_ENDPOINT`；没有把这次失败当作通过。相应日志为 `tests.log`、`configured-tests.log`、`tests-final.log`、`focused-final.log`、`race-final.log`。

最终代码的上述七包普通全量回归全部通过，`pkg/gosql` 耗时 205.886 s；focused 测试/微基准、race 检查和完整 gsmj 导出也全部通过。`git diff --check` 通过。没有提交二进制、凭据或修改既有诊断脚手架。

独立 DuckDB 2.0.0 小样本对照发现：优化前后均能解密 footer/count，但读取实际列值均报 AES tag 错误。对照使用同一 ASCII 128-bit key、10,001 行、字典/NULL/多页/多行组。此为原实现可复现的兼容问题，本次保持既有帧/AAD，不将此项标为验收通过。证据为 `duckdb-ascii-baseline.log`、`duckdb-ascii.log`、`duckdb-probe.log`；不能用仅 count 成功代替跨实现数据页验证。
