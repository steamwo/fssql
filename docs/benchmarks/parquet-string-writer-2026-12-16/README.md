# Parquet 脱敏字符串计算与独立写出 profile

环境：Windows amd64，Intel Core i7-10510U。以下为本机合成数据；远程扫描使用本地 HTTP 服务模拟 S3 Range，不代表真实网络或真实文件吞吐。

## 字符串批量计算

`substr` 复用现有字符串批量入口，借用 VARCHAR 和 BIGINT 视图，按 UTF-8 字符边界切片，再直接复制进结果向量。常规有效 UTF-8 不再逐行分配标量参数、`[]rune` 和临时结果字符串。无效 UTF-8 保留原来的替换字符行为；注册覆盖仍走标量调用。

同一百万行输入，脱敏表达式为 `substr(phone,1,3) || '****' || substr(phone,8,4)`。改前为已完成 Range 合并后的结果，改后为本轮 `substr` 批量化后的结果，各运行一次：

| 指标 | 改前 | 改后 |
|---|---:|---:|
| mask_scan 累计分配 | 1,275,939,312 B | 315,966,776 B |
| mask_scan 分配次数 | 11,230,311 | 1,242,339 |
| mask_scan 耗时 | 3.799 s | 1.390 s |
| mask_scan HTTP 请求 | 85 | 85 |

累计分配减少约 75.2%，分配次数减少约 88.9%。单次耗时仅供参考。改后脱敏加密写出为 489,872,424 B/op、1,315,657 allocs/op、3.043 s/op，HTTP 请求同为 85 次。

2048 行 `ExecuteSQL` 微基准：

| 输入 | 改前 B/op / allocs/op | 改后 B/op / allocs/op |
|---|---:|---:|
| 手机号 ASCII | 1,066,851 / 10,256 | 51,120 / 17 |
| 中文、emoji、长字符串 | 1,853,160 / 14,362 | 182,064 / 27 |

测试对照原标量实现，覆盖正、零、负起点、省略长度、非正长度、极值索引、中文、emoji、无效 UTF-8、各参数 NULL、常量和嵌套字典，以及释放输入后的结果所有权、低预算失败清理。分配回归测试比较 64 与 2048 行，限制分配次数随行数增长。

## 独立 Parquet 写出

使用 `BenchmarkParquetLayout/4/r0_p0`，输入为已构造的 10 万行向量，列为 BIGINT、DOUBLE、VARCHAR、BOOLEAN，包含 NULL。默认行组和页面配置、Snappy、本地原子 VFS sink。CPU 和分配 profile 按 `ParquetWriter` 调用栈过滤，排除输入构造；另排除 sink 调用以查看编码自身。

改前 CPU profile 共采样 2.23 s，其中 writer 调用栈约 1.77 s。主要累计采样如下，父子调用有重叠，不可相加：

| 路径 | 累计 CPU 采样 |
|---|---:|
| sink Close（含提交与文件同步） | 670 ms |
| writeBytes（含 sink Write、校验） | 420 ms |
| collectParquetStatistics | 210 ms |
| encodeParquetPlain | 150 ms |
| CopySelectionInto | 140 ms |
| Snappy Encode | 70 ms |

分配热点集中在行组扩容和字符串堆增长；页面压缩缓冲也有分配，但 Snappy 编码自身不是这个样本的主要 CPU 开销。后续行组缓冲优化应同时检查受管内存峰值、宽表和低预算回退。

本轮按此 profile 优化 BOOLEAN PLAIN 编码：借用一页输入，直接打包平面行组中的有效值，按非 NULL 数精确预留输出，消除逐值获取受管缓冲。512 行页面微基准各测两次：

| 页面 | 改前 | 改后 |
|---|---:|---:|
| 全有效 | 27.98–28.65 μs | 2.74–2.76 μs |
| 10% NULL | 25.48–25.81 μs | 6.26–6.35 μs |

完整写出基准的单轮结果为改前 215.9 ms/op、改后 246.2 ms/op；该结果包含本地提交与同步，未证明端到端耗时改善。两者输出均为 1,811,098 B，writer 受管内存峰值均为 7,409,760 B。布尔编码的收益仅按独立页面基准报告。

## 复现

在仓库根目录执行，先将 `GOCACHE`、`GOTMPDIR`、`TEMP` 和 `TMP` 指向可写缓存目录。

```powershell
go test ./internal/execution/expression -run '^$' -bench '^BenchmarkSubstrBatch2048$' -benchtime=1s -count=2

$env:DIAG_REMOTE = '1'
go test ./pkg/gosql -run '^$' -bench '^BenchmarkParquetDiagnostic/(mask_scan|mask_encrypted)$' -benchtime=1x -count=1 -timeout=4m

go test -o "$PWD/.cache/writer.test.exe" -cpuprofile "$PWD/.cache/writer.cpu" -memprofile "$PWD/.cache/writer.mem" ./internal/export -run '^$' -bench '^BenchmarkParquetLayout/^4$/^r0_p0$' -benchtime=8x -count=1
go tool pprof -top -cum -focus='ParquetWriter' .cache/writer.test.exe .cache/writer.cpu
go tool pprof -top -cum -focus='ParquetWriter' -ignore='writeBytes|VFSByteSink|publishWriteAdapter|localPublishHandle' .cache/writer.test.exe .cache/writer.cpu
go tool pprof -top -alloc_space -focus='ParquetWriter' .cache/writer.test.exe .cache/writer.mem
```
