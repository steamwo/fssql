# Parquet 查询本机复测（2026-12-17）

本次针对 12 月 16 日 S3 测试报告中的 13 类查询，使用**本机合成 Parquet** 重新做同条件对照。旧报告的 160,545,170 行真实对象没有重读，不能把本表当作生产网络耗时，也不能和旧表跨机器、跨数据规模相减。

## 结论

12 月 16 日报告中，分组、去重、速度统计和等值点查相对 DuckDB 的差距较大。旧 CPU / 分配剖析和本机基线都指向字典索引解码、重复拷贝、按行聚合及中间向量分配。

主测 13 项中 9 项中位数降低、4 项升高。点查、低基数分组、低基数去重、速度统计、速度过滤、脱敏分别降低 39.1%、31.0%、32.7%、60.8%、37.5%、75.5%。其中点查累计分配量从约 238 MB 降至 102 MB，脱敏从 596 MB 降至 278 MB。速度过滤、低基数去重、分组仍分别耗时约为 DuckDB 的 4.78、3.82、2.59 倍。

首次测量的 LIMIT（+15.0%）、窄表扫描（+62.6%）、Top N（+14.6%）超过项目自身 10% 回退门槛，时间范围计数 +0.7%。各引擎的轮间波动均较大，不能仅凭单次主测下结论；详见下方不替换原数据的交叉复测。

## 改动与约束

- 对 PLAIN 字符串等值过滤，先检查长度与定义层。仅整批不命中时推进游标，不建向量和选择集；可能命中、跨页、字典编码仍走原路径。
- 批量解包字典索引。固定 64 位和字符串列减少逐值缓冲区操作，长字符串按实际外部堆字节数预留；保留 NULL、短尾、坏索引与低预算路径。
- 低基数字典 COUNT(*) / DISTINCT 对已引用键局部计数，再按完整键归并。临时分区回读时，哈希槽位置混入高位，避免与分区所用低位重合；不更改分区键或相等判断。
- 同列 DOUBLE 最小值、最大值和可选计数、平均值或求和共用一遍扫描，按原输入顺序累加。向量与常量比较减少重复解引用。
- 有界的同列 SUBSTR 拼接可直接写最终向量，保留 UTF-8、无效字节、NULL、动态表达式、UDF 覆盖和精确预留回退。
- 原复测脚手架的并发回调共用计数、摘要、列类型与暂存区，可能少计。现按块同步并用引擎的原子计数核验；不改产品的并发回调策略。原单 worker 报告不因此判错。

## 计时

Windows amd64，Intel Core i7-10510U，Go 1.27.3，DuckDB 2.0.0。相同原工作区改前与改后编译的本机程序，单 worker，GOMAXPROCS=1，fssql 64 MiB 受管内存、32 MiB spill 预算，DuckDB 1 线程、64 MiB、禁用外部文件缓存，均读取相同文件。两种引擎内存上限的统计口径不同，不等于 RSS 上限。

每个查询各热身 2 轮、正式 7 轮，按轮次与查询编号交替正反顺序，单样本连续执行至少 1.05 秒，以样本内平均每次耗时计算 7 轮中位数及相对 MAD。统计数据库调用到读完全部结果块，不在计时内逐行转换、哈希或写文件。fssql 使用 `QueryChunksWithStats`；DuckDB 调用该版本本机 C 接口，重新准备 SQL 后流式取完数据块。未清理系统文件缓存；未人为提高优先级。MAD 超过 10% 视为噪声偏高，保留原始结果并单独说明，不据此宣称稳定领先。负变化代表耗时下降。

| 场景 | 改前 ms | 改后 ms | 耗时变化 | DuckDB ms | 改后 / DuckDB | MAD %（前 / 后 / DuckDB）| 改后较快轮数 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 元数据 COUNT(*) | 6.714 | 6.195 | -7.7% | 6.951 | 0.89× | 23.0 / 13.5 / 15.1 | 2/7 |
| LIMIT 1000 | 130.76 | 150.35 | +15.0% | 109.20 | 1.38× | 12.1 / 20.2 / 24.0 | 2/7 |
| 车牌等值点查（5 行） | 920.86 | 560.61 | -39.1% | 789.19 | 0.71× | 26.3 / 40.4 / 34.8 | 6/7 |
| 低基数字符串分组计数 | 387.44 | 267.38 | -31.0% | 103.24 | 2.59× | 23.8 / 33.1 / 32.5 | 6/7 |
| 低基数 COUNT DISTINCT | 407.71 | 274.28 | -32.7% | 71.73 | 3.82× | 35.1 / 43.5 / 41.4 | 5/7 |
| 速度 MIN/MAX/AVG/COUNT | 1318.85 | 517.00 | -60.8% | 287.59 | 1.80× | 7.6 / 24.9 / 24.1 | 7/7 |
| 速度阈值过滤计数 | 924.46 | 577.64 | -37.5% | 120.73 | 4.78× | 37.9 / 32.8 / 20.2 | 7/7 |
| 时间字符串范围计数 | 3104.30 | 3127.21 | +0.7% | 1241.53 | 2.52× | 16.9 / 13.7 / 11.1 | 3/7 |
| 窄表扫描（2 列） | 1858.87 | 3023.21 | +62.6% | 1988.61 | 1.52× | 26.1 / 49.4 / 19.2 | 2/7 |
| 字符串分段脱敏 | 5332.76 | 1305.08 | -75.5% | 1855.43 | 0.70× | 33.7 / 56.9 / 27.8 | 7/7 |
| 双列排序 Top 100 | 2018.47 | 2313.51 | +14.6% | 2348.73 | 0.99× | 57.7 / 33.2 / 32.0 | 4/7 |
| 宽表扫描（11 列） | 3780.04 | 3115.53 | -17.6% | 3317.62 | 0.94× | 52.7 / 27.2 / 20.4 | 5/7 |
| 高基数 COUNT DISTINCT（落盘） | 6344.85 | 6291.09 | -0.8% | 3468.06 | 1.81× | 14.3 / 29.0 / 8.1 | 4/7 |

主测中部分轮次出现较长的非 CPU 等待，例如窄表扫描某次耗时 10.08 s 而进程 CPU 时间为 1.64 s，无法从这些采样确定外部等待的原因。除主测外，把 13 项分为两批只含 fssql 前后版本的交叉复测，先检验元数据、LIMIT、时间范围、窄表、Top N、宽表和高基数去重七项，再复核其余六项，避免将某次卡顿当成稳定回退。文件、SQL、并发与预算不变。每轮先交替执行短时间块，每块至少 0.27 s，交换先后次序，直到两版本分别累计至少 1.05 s，以各自累计耗时除以执行次数；同样热身 2 轮、正式 7 轮。长查询每块至少执行完整的一次。“耗时变化”是两组中位数之比减一；“配对变化”先逐轮计算改后 / 改前，再求 7 个比值的中位数减一，括号是这一组比值的相对 MAD。后者减少不同轮次机器速度变化的影响。复测不能替换或抹去上表原始测量。

### 交叉复测：首测波动项与对照项

| 复测场景 | 改前 ms | 改后 ms | 耗时变化 | 前 / 后 MAD % | CPU 时间变化 | 配对变化中位数（相对 MAD） | 改后较快轮数 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 元数据 COUNT(*) | 3.396 | 3.481 | +2.5% | 11.0 / 15.9 | -0.4% | -2.0% (3.6%) | 4/7 |
| LIMIT 1000 | 75.35 | 77.84 | +3.3% | 12.9 / 20.2 | +6.5% | +2.1% (1.2%) | 2/7 |
| 时间字符串范围计数 | 1205.25 | 1120.07 | -7.1% | 13.8 / 20.3 | -9.7% | -10.6% (4.0%) | 7/7 |
| 窄表扫描（2 列） | 729.34 | 682.74 | -6.4% | 11.6 / 17.3 | -12.0% | -12.0% (4.7%) | 7/7 |
| 双列排序 Top 100 | 1153.94 | 896.35 | -22.3% | 21.5 / 14.0 | -20.4% | -15.4% (7.6%) | 6/7 |
| 宽表扫描（11 列） | 2195.88 | 1717.33 | -21.8% | 18.2 / 20.0 | -20.6% | -13.8% (10.9%) | 6/7 |
| 高基数 COUNT DISTINCT（落盘） | 5224.66 | 4688.16 | -10.3% | 11.3 / 15.2 | -19.9% | -9.8% (5.7%) | 5/7 |

### 交叉复测：其余六项

| 复测场景 | 改前 ms | 改后 ms | 耗时变化 | 前 / 后 MAD % | CPU 时间变化 | 配对变化中位数（相对 MAD） | 改后较快轮数 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 车牌等值点查（5 行） | 548.45 | 332.72 | -39.3% | 8.3 / 8.6 | -37.8% | -40.0% (12.4%) | 7/7 |
| 低基数字符串分组计数 | 220.54 | 163.62 | -25.8% | 18.4 / 17.0 | -26.8% | -33.0% (9.4%) | 7/7 |
| 低基数 COUNT DISTINCT | 252.30 | 170.65 | -32.4% | 31.6 / 29.8 | -24.2% | -30.6% (2.6%) | 7/7 |
| 速度 MIN/MAX/AVG/COUNT | 598.43 | 250.47 | -58.1% | 28.9 / 15.5 | -57.3% | -58.1% (8.4%) | 7/7 |
| 速度阈值过滤计数 | 499.27 | 307.10 | -38.5% | 13.4 / 17.4 | -42.4% | -36.3% (8.4%) | 7/7 |
| 字符串分段脱敏 | 1861.65 | 631.02 | -66.1% | 7.7 / 4.6 | -65.3% | -67.2% (8.0%) | 7/7 |

交叉复测 13 项中 11 项耗时中位数下降，六个主要热点均 7/7 轮更快。时间范围与窄表扫描分别降低 7.1% 和 6.4%，均 7/7 轮更快；Top N 降低 22.3%，6/7 轮更快。COUNT(*) 与 LIMIT 中位数分别增加 0.085 ms（+2.5%）与 2.485 ms（+3.3%），低于 10% 门槛，未证明这两项有提升。没有一项在两种测法下均超过 10% 回退门槛，但多项轮间 MAD 仍超过 10%，不能保证所有查询零退步。两批测量时主机状态不同，不能拿交叉复测的绝对耗时去除主测的 DuckDB 耗时。

## 资源

以下表格使用三方主测。分配量是 Go 运行时单次累计分配，不是常驻内存。峰值及读取请求数取正式轮次最大值。部分轮次请求统计相差 2 次 / 12,017 字节，未将缓存波动算作读取优化。前后相同的数值只列一次。CPU 时间以进程累计值差除以单样本运行次数，包含测量边界的少量固定开销。

| 场景 | 分配总量 MB（前 → 后） | 单次分配次数（前 → 后） | 峰值受管内存 MiB（前 → 后） | 临时数据峰值 MiB（前 → 后） | 读取请求数（前 → 后） | CPU 时间变化 |
|---|---:|---:|---:|---:|---:|---:|
| 元数据 COUNT(*) | 0.17 → 0.17 | 468 → 467 | 0.01 | 0.00 | 0 | -6.2% |
| LIMIT 1000 | 38.35 → 38.29 | 1554 → 1602 | 29.43 → 29.42 | 0.00 | 8 → 10 | -4.1% |
| 车牌等值点查（5 行） | 238.29 → 102.21 | 30379 → 5751 | 31.94 | 0.00 | 42 | -38.3% |
| 低基数字符串分组计数 | 32.49 → 32.49 | 136506 → 136345 | 0.57 → 0.57 | 0.00 | 20 | -30.5% |
| 低基数 COUNT DISTINCT | 32.48 → 32.47 | 136327 → 136174 | 0.57 | 0.00 | 18 → 20 | -31.5% |
| 速度 MIN/MAX/AVG/COUNT | 55.18 → 55.13 | 72302 → 71007 | 1.15 | 0.00 | 28 → 26 | -62.4% |
| 速度阈值过滤计数 | 97.82 → 97.82 | 118422 → 118421 | 1.15 | 0.00 | 28 → 26 | -39.8% |
| 时间字符串范围计数 | 782.04 → 597.75 | 236046 → 217554 | 15.63 | 0.00 | 20 | -7.7% |
| 窄表扫描（2 列） | 676.68 → 492.39 | 122677 → 104180 | 19.56 → 19.54 | 0.00 | 38 | -7.0% |
| 字符串分段脱敏 | 595.56 → 277.87 | 338368 → 106643 | 7.96 | 0.00 | 20 | -75.2% |
| 双列排序 Top 100 | 844.35 → 593.22 | 139501 → 104625 | 25.22 → 25.22 | 0.00 | 38 | +5.9% |
| 宽表扫描（11 列） | 1274.30 → 1023.16 | 331736 → 296852 | 30.93 → 30.91 | 0.00 | 216 | -8.8% |
| 高基数 COUNT DISTINCT（落盘） | 1081.00 → 1081.00 | 136223 → 136188 | 40.14 | 132.08 | 20 | +1.4% |

## 结果对照及边界

91 组对照，两侧各完整消费 17,318,487 行结果（含重复场景，非输入文件行数）。小样本 65,609 行、可空样本 1,050,823 行各跑 26 条 SQL；主样本 4,194,339 行跑 13 条。另用 4 worker 通过本机 HTTP 模拟 S3 Range 对小样本复跑 26 条，参考端还是同文件本机直读。对照结果来自相同版本 DuckDB，复测同一文件前校核 SHA-256。

逐项校验列类型、行数和带类型/NULL 标记的全量结果摘要；ORDER BY 和 LIMIT 场景按序 SHA-256，其余按行 SHA-256 后按 256 位模加，重复行计次。沿用原脚手架对浮点数取 12 位有效数字，不是任意浮点数的逐位相等证明。每次检查查询后受管内存归零。额外用 Go 测试按状态字节检查有符号零、NaN、无穷、跨批次舍入和溢出。未覆盖真实内网 MinIO、冷缓存网络、生产并发长稳、加密导出及全量 SQL；本表不是完整替换验收。

离线回归：设置 `FSSQL_REQUIRE_DUCKDB=1` 和本机 `FSSQL_PYTHON`，运行 `go test -p 3 -count=1 -timeout 15m -skip '^Test(MinIO|RealRemote|RealS3|S3Perf|DuckDBMinIO)' ./...`。59 个包通过，`test/compat` 在 `TestDuckDBTypedWindows/workers_4/spill_2097152` 触及整包 15 分钟超时；未见先前断言失败。将窗口组拆出，以 `go test -count=1 -timeout 20m -v -run '^Test(DuckDBTypedWindows|WindowComparisonRejectsMismatches|DuckDBWindowBoundaries)$' ./test/compat` 重跑，三个顶层测试及子项合计 349 项通过。不把首次整包超时记为一次性全绿。五个受影响包的新增专项 `-race`、架构检查和 `git diff --check` 通过。

[正式计时样本与结果摘要](samples.jsonl) 中 `timing` 记录毫秒序列、相对 MAD、CPU 时间及两版本资源；`correctness` 中同一条记录是双方一致的结果。原始样本不含真实对象、凭据或用户数据。

## 本机复现

本次使用的合成文件为 Snappy、Parquet V1、11 列，主样本行组配置 524,288、字典限制 8,192。输入仅为本机构造的字符串、数字和 NULL。

- small.parquet，1,348,731 B，SHA-256：`49edbec68f660b361b3e210449ac9a8649bdc01f0d3ad20230ee9d425d5e85a4`
- mixed.parquet，21,060,662 B，SHA-256：`071feb58d1a9b54b898b989df2baf1795d0d612ffcf507a26b1fc6de20080b68`
- main.parquet，85,420,774 B，SHA-256：`4d2f992ce1d6da55fcd515802f6238ef4925d47429536964bdd47015f917bb8e`

项目原机忽略目录 `.cache/perf-20261217` 留有本次驱动和改前基线，非仓库依赖。请从仓库根目录用 PowerShell 执行；新日志名须未被占用。若已清理本机缓存，可用下列 SQL 对同结构文件做对照，不能由本报告还原改前二进制。

```powershell
$p = Join-Path $PWD '.cache/perf-20261217'
$py = Join-Path $PWD '.cache/agent-verification/venv/Scripts/python.exe'
$env:GOMAXPROCS = '1'
go build -o "$p/after-run.exe" "$p/runner.go"
& $py "$p/timing.py" bench before,after,duckdb main basic replay
& $py "$p/paired.py" count_all,limit_probe,filter_time_range_count,scan_narrow,topn_gantry_time,scan_all,count_distinct_veh_plate replay-paired
& $py "$p/paired.py" point_lookup_plate,group_by_gantry_id,count_distinct_gantry_id,aggregate_minmax_speed,filter_speed_count,mask_scan replay-hot
go build -o "$p/finalcheck-run.exe" "$p/checked-runner.go"
& $py "$p/bench.py" check finalcheck,duckdb small all
& $py "$p/bench.py" check finalcheck,duckdb mixed all
& $py "$p/bench.py" check finalcheck,duckdb main basic
$loop = $env:BENCH_LOOPBACK
try {
    $env:BENCH_LOOPBACK = '1'
    & $py "$p/bench.py" check finalcheck,duckdb small all 4
} finally {
    $env:BENCH_LOOPBACK = $loop
}
```

<details>
<summary>主样本 SQL（两个引擎仅本地文件路径表示不同）</summary>

```sql
-- count_all
select count(*) from read_parquet('main.parquet');
-- limit_probe
select passid,gantry_id,gantry_time,veh_plate from read_parquet('main.parquet') limit 1000;
-- point_lookup_plate
select * from read_parquet('main.parquet') where veh_plate='T0012345';
-- group_by_gantry_id
select gantry_id, count(*) as cnt from read_parquet('main.parquet') group by gantry_id order by cnt desc, gantry_id asc limit 20;
-- count_distinct_gantry_id
select count(distinct gantry_id) from read_parquet('main.parquet');
-- aggregate_minmax_speed
select min(speed),max(speed),avg(speed),count(speed) from read_parquet('main.parquet');
-- filter_speed_count
select count(*) from read_parquet('main.parquet') where speed>=100;
-- filter_time_range_count
select count(*) from read_parquet('main.parquet') where gantry_time>='2026-11-01 00:00:00' and gantry_time<'2026-11-08 00:00:00';
-- scan_narrow
select veh_plate,gantry_time from read_parquet('main.parquet');
-- mask_scan
select substr(veh_plate,1,3)||'****'||substr(veh_plate,8,4) as masked from read_parquet('main.parquet');
-- topn_gantry_time
select passid,gantry_time from read_parquet('main.parquet') order by gantry_time desc,passid asc limit 100;
-- scan_all
select passid,gantry_id,gantry_name,gantry_time,lng,lat,veh_plate,plate_color,lane_no,speed,data_source from read_parquet('main.parquet');
-- count_distinct_veh_plate
select count(distinct veh_plate) from read_parquet('main.parquet');
```

</details>
