# 项目开发历史

按日期、任务号登记实现者（含助手）、复核者、代码版本、复跑命令、输入范围、结果与限制。多轮实验注明参数变化和取舍。[验收清单](plan.md)

## 2026-11-20 · P00-T01 · 课件与分组核对

开发助手据腾讯文档截图核对六人、五台机器（实机巡检见 P02），据项目课件第 4–6 页核对选题、集群、汇报和提交。教师明确按个人分工与完成情况评分。[成员与分配](README.md#系统设计与开发顺序) · [课程交付](README.md#课程交付)

## 2026-11-20 · P00-T02 · 运行表、论文和日志核数

开发助手解两份 RAR，用 PyArrow 核主键、路径、日期、事件、结论，枚举 TAR 内 ZIP，再按 run ID 回查仓库。以下为立项数，P02-T04 于 11 月 27 日独立复核。

| 检查 | 结果与口径 |
|---|---|
| 运行表 | 165 个 Parquet、19 列，4,112,526 行，run ID 全唯一 |
| 工作流 | 2,969 仓库、11,396 个仓库与精确路径组合，其中 1,186 个仅运行一次 |
| 时间与结论 | 创建时间 2025-08-14 10:53:05 至 2026-09-21 20:38:02 UTC。skipped 2,410,478（58.6%）、success 797,274、failure 526,740，另有其他结论 |
| 日志结构 | 92 个按仓库 ID 命名的 TAR，内含 `<run_id>/attempt-<n>.zip`。30,427 个 ZIP 均非空，run/attempt 键全唯一 |
| 跨表关联 | 30,393 个 run、475 个工作流，全部匹配运行表及所属仓库 |
| 尝试编号 | 编号 1/2/3/4 各有 30,290/128/7/2 个 ZIP。逐次计，留存归档可缺早期尝试 |
| 文本抽查 | run `28217390395` 的 attempt 1 含 `3_agent.txt`（3,603 行，有时间戳和步骤分组）。归档、成员、行号可定位，此例仅核格式 |

论文全库 562,877 个非空归档对应 561,367 个 run，受采集时点与留存限制；课程子集见上表。教师脚本默认读 17 列，可加 `head_sha`、`github_metadata_json`，本地导入后覆盖 Windows 路径。[课程材料与命令](README.md)

## 2026-11-20 · P00-T03 · 文档与六人开发分工

建立六文档与个人交付约定，按接口、并行产表建模、集成推进。单列[Git 权限](AGENTS.md)，依指定示例登记依赖版本、用途、许可。开发助手以 CPython 3.12.14、PyArrow 25.0.1、pandas 2.2.3 跑教师 `iter_shards`，前两片 50,000 行。全项目集群复现归 P08。

## 2026-11-20 · P05 / P07 · 异常检测分工与验收口径

刘陈昱负责运行级 Spark 检测与同批日志评分，龙启波负责生命周期区间及时间回测。约定按 run 核分、按区间核警、在共同样本比较排名并回查证据，当时待 P05/P07 实现。

## 2026-11-21 · P00-T04 · 协作规则与课程资料索引

建立 A00 永久编号与影响项关联，固定每个 P 阶段和 A00 小项的分支。按原名和页码核对 HDFS、MapReduce、Spark、K-means、聚类和 TF-IDF。P02 增加 Stage/Shuffle 观测指标，TF-IDF 用作日志备选实验。[课程索引](technology_stack.md#课程资料与查阅路径)

初始化独立仓库，`main` 首次提交 `3b961e2` 包含六份文档和 `.gitignore`。课件与教师原件按 README 获取。

<a name="p01-acceptance"></a>

## 2026-11-21 · P01 · 数据接口、共用样本与批次入口验收

刘陈昱主责，开发助手实现并本地验收。CPython 3.12.14、PyArrow 25.0.1 读取 165 片、92 个 TAR，样本在 `.local/p01/`。[复跑](README.md#开发者第一次运行) · [入口](ghawtrace/pipeline.py) · [测试](tests/test_p01.py)

| 项目 | 核验步骤与实测结果 |
|---|---|
| P01-T01 · 连接 | 747 个 run 对应 17 个工作流、202 个工作流周，各连回 747 行。直接左连 attempt 为 750 行，先汇总则保留 747 个唯一键。合成例含一 run 两 attempt、三行证据及无归档 run。[接口](technology_stack.md#表的粒度与分析口径) |
| P01-T02 · 样本 | 六类锚点（单次、跳过、失败、有/无归档、多 attempt），跳过与无归档重叠。747 个 run、294 个唯一 attempt，12 个完整工作流与全量逐一对账。换目录重建清单与两表逐字节一致。 |
| P01-T03 · 恢复 | 全量 4,112,526 个 run、30,427 个 attempt。manifest 记相对路径、SHA-256、模式、参数、分步行数。两模式重跑均 `reused: true`。两表写完、清单写前强退只留隐藏目录，重试成功；双进程仅发布一批。 |

`python -m unittest discover -s tests -v` 共 5 项通过。全量实测范围为本地输入准备，Spark 多节点作业和数据质量审计由 P02 验收。

## 2026-11-21 · P01 · 文档复核

六文档对照代码、依赖、测试及 Git 范围，保留 34 条验收原文，按路径列课程原件。重建样本和全量，核表结构、行数、复用；样本清单及两表逐字节一致。教师脚本两片 50,000 行，5 项测试通过。

## 2026-11-22｜P02-T01 五节点环境与共享存储摸底

万明浩在 `codex/p02` 巡检 node1–5（10.176.62.226–230）的软硬件、挂载及进程，在 node5 查跨节点 SSH、`hdfs dfsadmin -report` 与配置。node3 有 8 核/15G（可用约 14G），node3/4 的 home 各余 6.1G。node5 内存可用约 5.7G，已有 localhost HDFS。五机操作系统、JDK/Python、缺少的工具、守护进程及 Spark 版本见[逐机快照](technology_stack.md#环境定版与复现)；当时 `/opt/spark` 在 node5 指 2.4.8。

## 2026-11-22｜P02-T01 存储路径验证与部署定版

万明浩在 `codex/p02` 检查 node5 的 `nfs-server/rpcbind/exportfs/showmount/mount.nfs`，五机均无 NFS 服务或客户端。在 node5 用 `/opt/hadoop/bin/hdfs dfs` 建 `/tmp/p02_test`，写入并用 `-cat` 读回 `hello_p02_1795359151`，再用 `-rm -r -f` 清理。

## 2026-11-22 · P03 · 工作流画像、连续周面板与按历史截点特征

黄志成主责，开发助手实现并本地验收。以 `python -m ghawtrace.feature_pipeline --runs-input <P01 批次> --output-root .local/p03` 跑 P01 全量（源自 165 片，4,112,526 个 run）和 747-run 样本，另用原片复跑。`.local/p03/` 中全量 `p03-885865…`、样本 `p03-607d48…`，原片对照 `.local/p03-py25/p03-87c047…`，均由 `.gitignore` 排除。

| 项目 | 实现与实测结果 |
|---|---|
| 入口 | [features.py](ghawtrace/features.py) 生成画像、事件、周、截点四表并对账，[feature_pipeline.py](ghawtrace/feature_pipeline.py) 按 manifest 原子发布、复用。[命令](README.md#p03-工作流画像与周特征) |
| 初版口径 | 事件/小时/跳过占全部 run，失败率用 success+failure，重试率为已知次数中 >1 的比例。耗时为更新减创建，缺失、倒序或零分母记 null。相邻创建时间差为间隔，分位数精确线性插值。UTC 周一对齐，出现前 before、首末周 partial、其余 complete。截点可见性见 T04 与[现行接口](technology_stack.md#表的粒度与分析口径)。 |
| P03-T01 · 手算 | [测试](tests/test_p03.py) 覆盖单 run、零分母、缺更新时间、负耗时、跨年周界、事件/小时熵。4-run 例的事件比例 0.75/0.25、小时占比 0.5/0.25/0.25、活跃日率 3/8、失败率 1/3、重试率 0.25、耗时中位 150.5 s、P90 510 s、间隔中位 147,600 s，均与手算一致。 |
| P03-T02 · 画像 | `workflow_profile.parquet` 11,396 行，run 数合计 4,112,526。`workflow_event_mix.parquet` 15,332 行、18 种原始事件。1,186 个工作流仅一次运行，最大 335,985 次，中位 26 次。1,007 个失败率无 success/failure 分母，1,186 个间隔不可估计，均有标记；同键 workflow ID 无冲突。 |
| P03-T03 · 周面板 | `workflow_week.parquet` 672,364 行（11,396 × 59，UTC 周一 2025-08-11 至 2026-09-21）。before_first_observation 454,827 行计数 null，首末周 partial 11,398，complete 206,139（含零运行 103,433）。逐工作流周计数与画像一致。稳定例 51 个活跃周合计 56,172 次；稀疏例 11 个沉寂周、合计 2 次；间歇例 18 个活跃周、13 段间隔、合计 65 次。 |
| P03-T04 · 截点 | `workflow_asof.parquet` 672,364 行、59 个周一截点，`--cutoffs` 可指定截点与工作流。追加未来 run 后旧截点逐字段不变。初版计入此前创建、更新时间早于截点且耗时非负的记录，更新缺失者排除。11 月 23 日结果分母另加 completed、结论非 null 条件。 |
| 全量性能 | P01 输入 83.6 MB。读取/规范化、画像、周、截点、对账各 12.3/3.8/7.6/20.1/2.3 s，CLI 共 44.8 s；四表各 2.1/0.2/1.2/6.4 MB。样本 747 个 run、17 个工作流，约 3 s。 |
| 测试与环境 | Windows 11、CPython 3.12.7、PyArrow 16.1.0 与 25.0.1、NumPy 1.26.3，目标集群 Linux，代码无平台专用路径或 shell 调用。`python -m unittest discover -s tests -v` 全过（P01 5、P03 25）。P01 与 165 原片各跑全量，四表相同。 |
| 方案与限制 | 当时 P02 未就绪，P01 全量 4.1M 行单机约 45 s，改由 PyArrow + NumPy 生成下游 Parquet。正式清洗批次、多机按键复算及 Spark 2 时间适配见 11 月 27 日。小时限 UTC，耗时代理量为创建到最后更新。 |
| 修正 | 有可见结果但无 success/failure 时，失败率由 NaN 改为 null，增加 `no_unmasked_nan` 对账。 |

## 2026-11-23｜P02-T02 多节点 `spark-submit` 验证闭环与节点角色安排

原拟 node5 兼 Master/存储、node3 作 Driver、node1/2/4 作 Worker。node3 的 Spark 2.0.0 连 2.4.8 Master 报 `java.io.EOFException`；改在 node3 起 Master 又因 `/opt/spark/conf/spark-env.sh` 固定 `SPARK_MASTER_HOST='10.176.62.226'` 报 `java.net.BindException: Cannot assign requested address`。定版 node1 兼 2.0.0 Master/Driver，node5 供 HDFS。

烟雾作业 `app-20261122202423-0003`：node1 用 `spark-submit --master spark://10.176.62.226:7077 --deploy-mode client` 提交 `/tmp/p02_t02_smoke.py`，node3/4 执行。以 `NN=hdfs://10.176.62.230:9000` 读 `$NN/tmp/p02_t02_in/sample.tsv`，按 grp_key 得行数/和 alpha 2/3、beta 2/8、gamma 1/4，`$NN/tmp/p02_t02_out` 有 _SUCCESS 和两个 Snappy Parquet。此前 `hdfs:///` 默认连 node1:9000 报 `Connection refused`，Worker 报 `UnknownHostException: node1`。完整 URI 加 `--conf spark.hadoop.fs.defaultFS=$NN` 解决。随后同版 node2 注册，三台 Worker 就绪。

## 2026-11-23 · P02-T03/T05 首轮实验（旧清洗口径）

原始 ZSTD 分片在 Spark 2.0 报 `Required field 'codec' was not present`。转码器将 13 个项目字段写成 Parquet 1.0 + Snappy，165 片共 83.7 MB，单片 25,000 行试跑成功。[当前转码器](ghawtrace/p02/convert_for_spark2.py)

三台 Worker、每执行器 2 核/1536m，清洗配 36 分区、JVM UTC。应用 `app-20261123191035-0006`、`app-20261123192550-0007` 分别写 `p02_t03_run1`、`p02_t03_run2`。两轮各读 4,112,526 个唯一 run，留 4,112,269（99.994%），隔离 257 个空结论（0.006%，queued/pending/in_progress 各 176/73/8）。非法键、重复键、非法创建时间、倒序、空 status 均为 0。规范化报告一致，保留 ID 范围 16963156550–35652296872，耗时合计 71,829,545,485 秒。11 月 25 日起保留这 257 行。

用同一旧表按仓库、事件、结论聚合，8 个执行器、18 个输入分区、3 个 stage，均零溢写。两档输出 10,246 行、561,366 个源表标记的非空日志 run，逐行摘要 `b9f0191f90f927ed87145432569e258c60678f62939069c74e5b55c9161ead3f`。

| 分区 / 应用 | 墙钟秒 / 执行器累计毫秒 | 任务 | Shuffle 每向字节 / 记录 |
|---|---:|---:|---:|
| 200 · `app-20261123195405-0008` | 33.029 / 107,660 | 219 | 3,894,637 / 89,631 |
| 24 · `app-20261123195451-0009` | 23.906 / 68,385 | 43 | 3,132,793 / 89,631 |

旧口径墙钟/执行器时间、任务数、Shuffle 字节分别降约 27.6%/36.5%/80.4%/19.6%，输出文件少 88%。全量保留后的结果见下文。[首轮实验版本](https://github.com/lcy0121/Big_Data_Analytics_PJ_Group06/tree/619c407bf50c85c70b661af11f837d7a74861fec/reports/p02)

## 2026-11-23 · P03 · 审核意见修复与回归

黄志成主责，开发助手据组内意见修复并回归，交主责及组内复核。T01 手算、T02 的 P01 全量已验，正式清洗批次与多机待验。以下六项涉及 T03 观测范围、T04 可见性等。

| 审核问题 | 修复与实测结果 |
|---|---|
| 样本假沉寂 | 自动发现或指定 `sample_manifest.json` 区分完整 cohort。5 个非 cohort 的假零 complete 周 63→0，有采样记 partial，无观测计数 null。12 个 cohort 与全量逐周一致。此版 before/complete/unknown/partial 为 529/264/193/17，锚点前状态见复审。 |
| 未来工作流 | 全局 cutoff 仅出已创建工作流，显式指定可出冷启动（has_prior_runs=false）。全量 672,364→206,141 行，59 个周一中 58 个有行，覆盖 11,377 个工作流。2025-08-11 无行，全局零先验行数 0。增添工作流不改旧截点键值。 |
| 可见结果 | 结果须 completed、结论非 null、更新早于截点。耗时与尝试仅用可见 completed。进行中/排队计活动、开放、耗时缺失。全量 attempts_known_count/total_attempts/retried_run_count 为 4,112,269/4,207,325/93,891，elapsed_known_count/missing 为 4,112,269/257。末截点 n_prior_outcomes 4,069,017，与独立复算一致。completed/skipped、in_progress、queued 三行例得活动 3、结果 1、跳过率 1.0，仅 completed 贡献耗时。 |
| 截点范围 | `load_cutoffs/build_asof` 要求仓库与路径逐行同空或同非空。两种部分为空均测试为 ValueError。 |
| 嵌套输入 | `resolve_input` 递归发现 Parquet，Hive 读取保留分区列。实测 `runs_clean/year=2026/month=01/part-00000.parquet`，P01 仍优先读 runs_input.parquet。 |
| 批次冻结 | 实读冻结清单，发布前复核目录成员、输入快照、样本清单与截点哈希。运行中新增分片或改写截点文件均拒绝发布，不留 p03-* 目录。 |

| 项目 | 修复后实测 |
|---|---|
| 回归 | 38 项通过（P01 5、P03 33），涵盖六项与手算例。 |
| 全量 | P01 全量 4,112,526 行，四表依次 11,396/15,332/672,364/206,141，11 项对账通过，CLI 56.6 秒。全量周状态与初版一致（含零运行 103,433，无 unknown）。 |
| 样本 | 747 个 run、17 个工作流，前三表 17/25/1,003 行，截点按可见工作流缩行。虚假零周已消除，锚点之前仍有周误记 before。 |
| 兼容与范围 | 接口版本升 2，隔开 v1 批次，依赖仍为 PyArrow 25.0.1、NumPy 1.26.3。样本用于冒烟；当时仍待正式清洗表与集群全量。 |

## 2026-11-23 · P03 · 复审三项边界修复

黄志成主责，开发助手按复审修复。复核确认未来工作流、两种半空截点键、主键仅在 Hive 路径三类问题关闭。

| 复审问题 | 修复与实测结果 |
|---|---|
| 锚点前状态 | `build_week_panel` 将非 cohort 有采样周记 partial，其余含锚点前均 unknown/null。对照全量，活跃周误标 before 由 11→0（含 108/123 次运行的周），假零周仍为 0。before/complete/unknown/partial 为 432/264/290/17，12 个 cohort 逐周一致。回归覆盖中段单锚点而全量此前有活动。 |
| 缺 status 列 | `read_runs/normalize_runs` 缺列即 ValueError，单元格空按 unknown。有结论、次数和更新时间的测试行在空 status 下得到已知结果 0、n_prior_known_attempts=0、耗时 null（旧值 300 秒）。 |
| 清单竞争 | 入口仅发现一次清单，读取层置 `auto_detect_manifest=False`。v3 参数 coverage 无清单为 null，有则记路径、字节、SHA-256，生成不同 ID。运行中清单出现、消失或改写均拒发。新增运行中创建清单测试，无 p03-* 残留。 |

| 项目 | 复审后实测 |
|---|---|
| 回归 | 41 项通过（P01 5、P03 36），含三类边界及手算。 |
| 全量 | 四表逐表与 `291aa19` 相同（画像 11,396、周面板 672,364、截点 206,141），11 项对账通过。CLI 113.7 秒，前轮 56.6 秒，磁盘/负载不同。 |
| 样本 | 四表 17/25/1,003/457 行，清单覆盖已入批次。非 cohort 未观测周均 unknown，锚点前误标消除。样本约 1.4 秒。 |
| 范围 | 当轮仅用 P01 输入，UTC 小时结论与冒烟范围同上。[正式清洗表与多机验收](#p03-cluster) |

## 2026-11-25 · P02 中间版复跑（应用 0016–0019）

- 本地 `tests/test_p02_regression.py` 覆盖转码路径隔离/同径拒绝、limit=1 和源 SHA-256 保持、跨秒亚秒精度/时间反转、遥测失败标空。桩环境通过可运行项，4 个真实 PySpark 用例当时跳过，节点补测见下节。
- Spark 2.0.0 用 8 个执行器（各 2 核 / 1536m）读 `hdfs://10.176.62.230:9000/data/ghawtrace/runs_snappy`。清洗 0016/0017 均对回输入，保留 4,112,526、隔离 0。未完成 257（queued 176、pending 73、in_progress 8），sum_duration_sec/sum_elapsed_seconds 分别为 71835442134、71835442134.0。
- 同读 `p02_t03_run1/runs_clean`。cfgA_p200（0018）26.678 秒、219 任务、106,392 执行器毫秒、Shuffle 每向 3,751,208 字节；cfgB_p24（0019）21.387 秒、43 任务、66,126 毫秒、2,948,664 字节。均 10,302 行，哈希 `c9dfdb710b81664a2c3176aa118eb5d4db4035c3de6763df75813f3754acf2d8`。24 分区墙钟/执行器时间约降 19.8%/37.8%。[转码、集群提交和烟雾入口](README.md)

<a name="p02-revisions"></a>

## 2026-11-26 至 27 · P02 清洗、发布与遥测复审

- **字段和时间。** 清洗仅按 run 主键、重复键、仓库、工作流路径和创建时间隔离；移除未定义变量。空 workflow_id/status 可保留。UTC 时间由字符串改为整数微秒构造 TimestampType；run3 的 18 个实际清洗分片通过 P03 的 11 项检查。Spark INT96 在 Arrow 中显示无时区的 timestamp[ns]，按 UTC 解读。真实记录无亚秒的抽查另用合成样例补验。
- **节点回归。** `verify_nullable_fields.py` 以 4 行验证保留 3、隔离 1（INVALID_WORKFLOW_PATH）、unfinished 中空 status 1，空 status/结论各 1，10 项通过。`verify_time_precision.py` 读回真正落盘的两列，跨秒 900001→100002 微秒得到 0.200001 秒，同秒倒序 500000→200000 得到 null，6 项通过。两脚本默认读取同目录 clean_runs，可由 CLEAN_RUNS_PATH 指定。
- **不可变发布。** 回读 `batches/<token>` 的清洗与隔离表核数，写成功标记，再重写两表至 staging、写标记、重命名提升至 current；切换失败时由 backup 恢复。`inject_failure.py` 在 after_batch_clean_write、after_batch_success、after_stage_success、after_rename_current_to_backup 注入故障，核对 InjectedFault/阶段名、旧表可读及成功 token。input_corrupted、quarantine_missing、clean_shrunk 均被识别，quarantine_zero_ok 实读隔离表为 0，检查报告路径与两表行数。四故障与四对照均通过。[节点命令](README.md#p02-集群清洗与分区实验)
- **测试修复。** 使用报告中的两张表路径，暂缓被测 main 内的 spark.stop 以便读回，对整列空 workflow_id 指定 StructType。清洗标记直接写 bytes，兼容 Python 2/3。测试从 ghawtrace/p02 加载代码，补齐类型桩，以真实 import 探测 PySpark。该轮本地发现 58 项，54 通过、4 项依赖真实 PySpark 而跳过。
- **遥测。** `evaluate_t05_evidence` 要求 Stage 与 Executor 接口均返回、至少一个完成 Stage、完成任务数 > 0，且有非 driver 执行器完成任务。5 条测试覆盖空列表、HTTP 错误、无任务、无执行器和正例；报告 evidence_breakdown 与内容摘要可分别复核。
- **最终入库报告。** 清洗应用 `0027`、`0028` 均保留 4,112,526 个唯一 run、隔离 0，257 个未完成 run 分布在 149 个工作流。耗时和 71,835,442,134 秒。压测 `0031`（200 分区）与 `0029`（24 分区）均产出 10,302 行、源表非空日志 run 数 561,367，结果摘要 `c9dfdb710b81664a2c3176aa118eb5d4db4035c3de6763df75813f3754acf2d8`。耗时 30.410/21.607 秒、累计执行器 95,252/68,074 毫秒、Shuffle 每向 3,752,768/2,948,985 字节，均无溢写。[清洗一](reports/p02/p02_t03_run1_report.json) · [清洗二](reports/p02/p02_t03_run2_report.json) · [200 分区](reports/p02/p02_t05_p200_report.json) · [24 分区](reports/p02/p02_t05_p24_report.json)

## 2026-11-27 · P02-T04 全量日志覆盖验收

万明浩交付 P02-T01/T02/T03/T05。P02-T04 改由刘陈昱交付 `ghawtrace/p02/coverage.py`、故障样例及[全量报告](reports/p02/p02_t04_coverage.json)。P03-T02 黄志成主责，刘陈昱协作集群实现与清洗表对账。P06 日志解析、指纹由张锦稷承接。

从成功 P01 批次流读 run，核 TAR 的 SHA-256，按成员头将 ZIP 键、仓库、大小、重数与索引对账。SQLite 左连去重后的覆盖 run，按 UTC 创建月 × 原始 event 汇总，含零覆盖组。解析 ZIP 正文归 P06。[复跑](README.md#p02-日志覆盖审计)

| 模式 | TAR | ZIP | 带日志 run / 全部 run | 覆盖仓库 / 总仓库 | 覆盖工作流 / 总工作流 | 月 × 事件组 |
|---|---:|---:|---:|---:|---:|---:|
| full | 92 | 30,427 | 30,393 / 4,112,526（0.7390%） | 92 / 2,969 | 475 / 11,396 | 188 |
| sample | 92 | 294 | 291 / 747（38.9558%） | 11 / 14 | 14 / 17 | 27 |

两种模式的重复键、孤立 ZIP、仓库不符、空成员、非法成员、索引多出与缺失均为 0。样本有意包含归档锚点，其覆盖率仅描述该样本。合成测试另验同一 run 多 attempt、无日志组、重复键、孤立和错仓时的计数及失败状态。

<a name="p03-cluster"></a>

## 2026-11-27 · P03-T02 正式清洗批次与集群画像验收

黄志成主责画像定义、四表、样本边界与截点可见性。刘陈昱协作 Spark 2 画像、逐列对账、集群复跑和时间列读取入口。读取万明浩 P02-T03 固定批次 `app-20261125190005-0027_8644c332` 的 `_SUCCESS` 与 36 个清洗分片。节点与独立 Python 3 参考输入的分片 SHA-256 全相同，纳入 4,112,526 个唯一 run。

| Spark 应用 | node2 / node3 / node4 实际聚合工作流数 | 全量对账 |
|---|---|---|
| `app-20261126233940-0035` | 3,293 / 5,627 / 2,476 | 24 分区，11,396 × 106 = 1,207,976 个单元格，差异 0。[首跑](reports/p03/p03_t02_acceptance.json) |
| `app-20261126234418-0036` | 2,422 / 5,203 / 3,771 | 相同固定输入；以整秒和小数部分拼出整数微秒再聚合，逐列差异 0。[复跑](reports/p03/p03_t02_repeat.json) |

按仓库、路径核键集与空值；整数、布尔、字符串、UTC 日期及时间精确比，浮点绝对/相对容差均 1e-12。按 Worker 分区及工作流数验多机，合成例覆盖单节点、重复键、null 换零、摘要不符和微秒边界。

PyArrow 四表依次 11,396/15,332/672,364（59 周）/206,141 行，11 项对账通过，重跑复用。四表、manifest 与审计报告发布 HDFS，四表及 manifest 下载比对逐字节一致。[地址与复跑](README.md#组员取用已验收的全量表)

Spark 2.0.0 把 Arrow 五列 TIMESTAMP_MICROS 读为 bigint，入口复用 P02 整数微秒转换，在 UTC 下恢复 timestamp。实机四表行数和五列极值均与 PyArrow 一致，精度与空值边界脚本通过。[HDFS 读回](reports/p03/p03_t02_hdfs_readback.json)

以 P01 全量重建四表，对比 P02 固定输入。周面板、截点表逐字节一致，事件明细按仓库、路径、事件排序后逐列一致。画像 105 列逐值相同，101 个工作流的事件熵受求和顺序影响，最大绝对差 ≤ 4.45 × 10⁻¹⁶，容差 10⁻¹²。跨物理分片按业务键比对。

本地回归共 65 项，61 项通过，4 项依赖 PySpark 的用例在本地 Python 3 环境跳过。另在课程 Spark 2.0.0 运行 `verify_nullable_fields.py` 的 10 条断言与 `verify_time_precision.py` 的 6 条断言，全数通过。

## 2026-11-27 · P03 交付后的全仓文档复核

原稿 `git show 71e2173:文件名`。在 P03 分支保留验收、实验、归属及课程索引，区分三轮 P02 压测，修正周状态优先级、Spark 2 读表及 P04 轮廓系数版本。

当轮查 37 个跟踪文件（8 份 JSON），34 项编号、状态、验收原文相同。重建样本（747 run、294 attempt）的清单与两表、全量覆盖及集群第二轮本地对账报告均与旧产物逐字节相同。65 项测试 61 过、4 项需 PySpark 跳过，多机证据取已保存产物。

## 2026-11-27 · P05-T01 运行级异常评分与全量复算

刘陈昱主责，Codex 协助实现和验收。分支 `codex/p05` 从 P03 已验收的 `bcbc6e9` 建立。交付 [PySpark 评分作业](ghawtrace/p05/score_runs.py)、[独立 Python 复算](ghawtrace/p05/verify_scores.py)、[边界测试](tests/test_p05.py)与[验收 JSON](reports/p05/p05_t01_acceptance.json)。复跑命令见 [README](README.md#p05-run-scores)。

P02 不可变批次 `app-20261125190005-0027_8644c332` 的 36 片清单 SHA-256 为 `9336296a13f20f345c351f2b27d2d0499c8a98d8529be20ca17f2bc5b1620a91`，与 P03 一致。按工作流重分区、分区内按最终更新时间和 run ID 排序，缓存最近 64 个历史值及并列时刻候选。每项需 5 个有效值，耗时精确中位数/MAD 配一秒下限，重试用平滑尾频。[公式](technology_stack.md#p05-scoring)

| 作业 | 模式与实测结果 |
|---|---|
| `local-1795764252267` | 747 个共用目标使用完整工作流历史，683 个可评分、63 个历史不足、1 个跳过。 |
| `local-1795764260209` | 24 分区，全量输出 4,112,526 个唯一 run。1,655,639 个可评分，2,410,478 个跳过，46,152 个历史不足，257 个未完成。输入与落盘输出双向键差均为 0。 |
| `local-1795764284001` | 17 分区，全量键、计数及原因分布一致。按 run ID 排序读回两次输出，比较 4,112,526 行 × 20 个业务字段（含键与时间列），差异 0。 |

本机正式表在 `.local/p05-work/accepted/full/p05-local-1795764260209-ea5ef212ce78/run_scores/`，manifest 在该表的上一级批次目录。

独立程序从同工作流清洗记录筛截点前已完成的 run，用标准库中位数复算 747 个样本及下列 4 例。751 个目标的分项、分母、时间边界、原因和总分一致（浮点绝对/相对容差 1e-12）。案例名称描述无真值数据上的评分分布。

| 案例 | run ID | 可复算结果 |
|---|---:|---|
| 正常对照 | 17163501121 | 已知耗时 10 条，目标和历史中位数均 104 秒，MAD 40 秒，两项得分均为 0。 |
| 耗时突增 | 17217234886 | 12 条历史中位数 48 秒，MAD 17.5 秒，本次 467 秒、1 次 attempt，耗时及综合分 0.941688。 |
| 零 MAD | 17250060936 | 5 条历史中位数及 MAD 均为 0，本次 384 秒，使用一秒下限得 384/385 = 0.997403。 |
| 平台重试 | 17597895427 | 16 条历史均少于本次 2 个 attempt，重试分 16/17 = 0.941176，高于耗时分 0.699144。 |

Spark 4.0.1 `local[4]`、CPython 3.12.14、JDK 21 的 69 项回归全过，覆盖同微秒、追加未来数据、工作流隔离、超窗、跳过、缺分项。4 个旧 P02 用例初报执行器无法导入 clean_runs，`PYSPARK_SUBMIT_ARGS` 加 `--py-files ghawtrace/p02/clean_runs.py` 后通过。当时 node1 可达、公钥登录未通过，后用密码完成实机验收。P08 整体复跑待做。

## 2026-11-27 · P05-T01 课程集群复核与交付

刘陈昱按教师群通知确认腾讯文档分组 IP 和密码登录方式，Codex 协助 SSH 实登第 6 组 `root@node1`，实测 Spark 2.0.0、Python 2.7.5。[登录入口](README.md#登录课程集群)

评分脚本沿用 `1a2e3cd`，SHA-256 为 `b9431a1d00ea5ac6aea7e14eeaffb17749e3794ea8c761298fe5c6f538315d41`。36 片 HDFS 固定输入摘要同上，样本读完整相关历史。样本成功后旧 Bash 在 nounset 下展开空数组退出；修正提交命令后，同脚本、同输入完成全量及复跑。

| 集群作业 | 分区 | node2 行数 | node3 行数 | node4 行数 | 最终行数 |
|---|---:|---:|---:|---:|---:|
| 样本 `app-20261127010935-0037` | 24 | 262 | 432 | 53 | 747 |
| 全量 `app-20261127011053-0038` | 24 | 1,077,823 | 1,943,744 | 1,090,959 | 4,112,526 |
| 复跑 `app-20261127011249-0039` | 17 | 907,805 | 2,209,018 | 995,703 | 4,112,526 |

Parquet 的 worker 行数与各 manifest 相符，两次全量输入/输出双向 run ID 差均为空。集群双跑、集群与本机均对齐 4,112,526 行 × 20 个业务字段，差异 0；另从清洗表复算 747 + 4 个目标，差异 0。本机报告重建逐字节一致，69 项回归通过。虚报节点、单机冒充多机、跨环境改分的三个合成反例均被识别。[命令与 HDFS 取表](README.md#p05-run-scores) · [集群报告](reports/p05/p05_t01_cluster_acceptance.json)

node1 的独立 Spark 2.0.0 `local[1]` 实读正式 HDFS 表，4,112,526 行且 run 均唯一，四列 UTC timestamp 极值与 PyArrow 一致。最后创建于 9 月 21 日，有 3,729 个 run 的 `score_at_utc` 晚于此创建时刻（3,710 个 scored、19 个 unscored），最晚 10 月 17 日 04:33:42 UTC。时间回放以该列判断时点，再按评分状态取可用分数。[HDFS 读回](reports/p05/p05_t01_hdfs_readback.json)

## 2026-11-27 · P05-T01 交付后的全仓文档复核

沿用 `codex/p05` 核 43 个跟踪文件、11 份报告，压缩六文档。原稿 `git show bd7aeea:文件名`。34 项验收原文、状态均保留。修正 T01 固定输入、创建/评分时点、Spark 时间类型、本机环境与清洗报告路径。两轮入库清洗 JSON 的表路径指 current；现行 clean_path/quarantine_path 指不可变批次，另列 current_*。

本机 69 项全过。重建 P01 样本（747 run、294 attempt），清单及两表逐字节一致。重建 P03 样本与全量，11 项对账均过，全量四表逐字节一致。全量重算 P02 覆盖，以保存的多机输出复算 P03 第二轮、P05 集群双跑与跨版本验收，三份报告逐字节一致。另实跑固定批次 P05 样本，747 行 × 20 个业务字段与本机验收样本逐键一致。

## 2026-11-27 · P05-T01 节点分组复核与课程索引

Codex 核 20 份周课件（17 PPTX、3 PPT、727 页）及项目课件第 4–6 页，按原页码将列投影、计数窗口、交互查询对照代码，标明 P04 聚类、P08 查询待做。165 原片页脚均为 19 列、Parquet 2.6、ZSTD，共 4,112,526 行。[课程索引](technology_stack.md#课程资料与查阅路径)

P05-T01 原验收只核 Worker 总数，两节点互换状态、原因仍可通过。改为分批按 Worker、状态、原因计数并与清单对账，新增等总数错配回归。70 项测试通过。以保存的三节点样本、全量、复跑分别核 12/21/21 组；两次全量各 4,112,526 行，跨版本 20 个业务字段、751 个独立目标均一致，重建报告逐字节相同。[验收命令](README.md#p05-run-scores) · [集群报告](reports/p05/p05_t01_cluster_acceptance.json)

## 2026-11-27 · P05-T01 分组验收后的全仓复核

Codex 在 `codex/p05` 核对 43 个跟踪文件，六文档原稿见 `git show d5c508a:文件名`。逐行保留 34 项验收与状态（17 项已完成）。补明 P03 必需列、截点时间别名及初版可见性，区分四表生成与集群画像复算。固定输入上 P02 的空结论、P05 的非 completed 各命中 257 行，逐行比较差异 0。

本机 70 项测试通过。由课程原件重建 P01 样本，清单及两表逐字节一致；从固定清洗批次重建 P03 全量，11 项对账通过，四表逐字节一致。P02 全量覆盖、P03 集群两轮、P05 本机及跨版本验收共五份报告重建后与入库文件逐字节一致。另核对 P03/P05 两份 HDFS 读回报告的行数与时间极值。多机对照取已保存的课程集群产物。

## 2026-11-30 · P05-T02/T03 生命周期区间、回放与审查修复

龙启波主责，开发助手实现。输入为 P03 批次 `p03-76f186f2…` 的 `workflow_week` 与 `workflow_asof`，以及 P05-T01 全量分数表（4,112,526 行，P02 token `app-20261125190005-0027_8644c332`）。T02 批次 `p05-lifecycle-c8d5f68d…` 输出 11,044 个区间；T03 在评估窗回放得到 1,095 个沉寂、339 个突发、127 个恢复报警。[命令与输入](README.md#p05-t02t03-生命周期区间与回放)

按刘陈昱两轮审查修复：

| 项 | 修复与复核 |
|---|---|
| P1-A P03 输入 | 同时读取批次 manifest 和验收报告：分别校验 manifest `status=success`、`batch_id`，报告 `status=success`、SHA-256、`p03_batch`，并比较两者周表的 rows/bytes；缺摘要或批次号不一致均拒绝。补批次号不符、manifest 失败、无摘要回归。 |
| P1-B 区间对照 | 盲审键去掉 `group`，分组和 `pair_id` 只留在独立 key JSON。对照按类型与长度逐槽配对：burst 20/20，dormancy 11 匹配 + 9 缺失，合计 31 matched + 9 unavailable = 40。旧 18 个暴露分组的判读废弃，18 个新对照重新盲审；旧 v1 的 40 标记和 13 对照沿用。71/71 完成。 |
| P2-A 判读绑定 | 复核表加 `sample_key`，拒绝重复 review_id 和重复样本；run 判读按 `run_id` 迁移，100/100 沿用。 |
| P2-B 分数表 | 实读行数与唯一 `run_id`，与 T01 清单和 P02 token 核对。 |
| 完整性 | 评估期完整覆盖到最后一个完整周；`workflow_asof` 缺失即失败，校验唯一键、期望键集和计数；T03 每个输出记 SHA-256，复用时逐文件校验。旧 flagged 须在当前评估窗报警集合中才沿用，移动窗口有回归。 |
| 换行/复跑 | `.gitattributes` 固定 `*.py`、`reports/p05/*.csv` 和 `reports/p05/*.json` 为 LF；旧区间表存 v1，新表/新键 v2。README 初次运行写本地，正式命令补 `--previous-interval-review`、`--previous-interval-key`、`--interval-verdicts`、`--run-verdicts` 和参数证据命令。 |

| 最终结果 | 数值 |
|---|---|
| T03 报告 | 批次 `p05-backtest-5c1ae266…`；7 项检查通过（含评估期完整、asof 唯一/键集、对照全在评估期）；区间复核 flagged 35/40（87.5%）对 control 6/31（19.35%，差 0.6815），主对比取可判断子集 6/16（37.5%）对 35/40，差 0.5；run 高分 50/50 对随机 11/50（差 0.78）。 |
| 测试 | P05 57 项通过；全仓 127 项中 18 项为既有 Windows 时区环境错误、4 项无 PySpark 跳过。 |

限制：9 个 dormancy 对照无同长度/同评估期匹配；15 个对照被判证据不足；长度频数已逐槽对齐，重叠对为 0；报告 `limitations` 已披露。新对照仍为单人小样本；run 级只比较 Top-50 与随机，未扫 P05-T01 分数阈值；参数证据 36 候选无严格占优。文档只补运行命令、区间字段和本节记录，未改“当前可用内容”“系统设计与开发顺序”或他人段落。

## 2026-12-01 · P05-T02/T03 判读身份与上游证据复核

接上一节，按刘陈昱/GPT 对 `d585cf3` 和 `9446c28` 的连续审查补齐验收边界。未改变检测公式、冻结阈值或参数证据，也未重做人工判读。

| 项 | 修复与复核 |
|---|---|
| 判读身份 | `read_verdicts` 从 CSV 可见字段重算 `sample_key`：区间须由 repo/workflow/type/窗口复现，run 须等于 `run:<run_id>`，不符即拒绝；旧样本迁移同时核对 CSV 与 key 的类型、窗口、工作流身份和 `review_id` 集合。 |
| 上游证据 | T03 强制 T02 `upstream.verified=true` 且 P03 批次号一致；新增 `--expect-p03`，按 P03 验收报告核对 `workflow_week` 与 `workflow_asof` 的 SHA-256/bytes，`asof_check` 的摘要须与验收报告一致；manifest 与报告同时存在时，manifest 的 as-of SHA 也必须与报告一致。 |
| 评估覆盖 | 逐 workflow 检查评估期每周都有记录；允许 `complete`、`before_first_observation`，以及带正运行数的 `partial`（新 workflow 中途首次出现）；拒绝缺失、`unknown`、零运行或空计数的 `partial`。边界检查改为面板首末周与评估窗的真实比较，不再恒真。 |
| 旧对照 | 旧对照之间加入动态互斥；`pair_id` 随旧 key 迁移，原配对仍有效则保留，原 flagged 失效则明确计入 `pinned_pair_replaced` 并重抽，不静默改配；旧工作流缺失时标为失效而非中断。 |
| 验收状态 | 报告区分 `awaiting_review`、`partial`、`success`；只有区间和 run 抽样全部判读且分数表齐备才为 `success`，正式报告路径拒绝非 success 写入。 |
| 限制统计 | 对照重叠改为同工作流两两比较，包含大窗套小窗；报告补对照样本/工作流数、重复工作流、未匹配槽、配对长度不符等字段，并按是否有重叠生成准确说明。 |

| 最终结果 | 数值 |
|---|---|
| T03 报告 | 批次 `p05-backtest-7cb83885…`；8 项检查通过（新增 P03 上游链）。`--expect-p03` 报告 SHA-256 `9126e121…`，周表 `d4310669…`，as-of `a63224e0…`，as-of 期望 7,161 个 workflow、缺/多/重复/不符均为 0；评估窗 11,396 个 workflow × 12 周共 136,752 格全部有记录，11,377 个最后一周为 `complete`，19 个尚未首次观测为 `before_first_observation`。 |
| 人工复核 | 区间 71/71、run 100/100；flagged 35/40（87.5%）对 control 6/31（19.35%，差 0.6815），可判断子集 6/16（37.5%）对 35/40，差 0.5；run 50/50 对 11/50，差 0.78。31 个对照来自 29 个 workflow（2 个重复），重叠对 0，配对长度不符 0，未匹配槽 9，证据不足 15。新样本 71 个 `sample_key` 与上一版完全一致，判读未重做。 |
| 测试 | P05 65 项通过；全仓 135 项中 18 项为既有 Windows 时区环境错误、4 项无 PySpark 跳过。 |

文档只补 README 的 `--expect-p03` 与状态说明、本节记录；`plan.md`、`AGENTS.md`、系统设计/开发顺序和他人段落未改，待验收后才勾选。

## 2026-12-01 · P02 来源、对照分层与盲审回填

接上一节，按刘陈昱/GPT 对 `7773708` 的复审补齐 P02 来源和送审表盲点。未改检测公式、冻结阈值或阈值选择。

| 项 | 修复与复核 |
|---|---|
| P02 来源 | T02 `upstream` 记录 P03 回执中的 `p02_batch`，并把 upstream 纳入批次指纹和复用校验；T03 从 P03 回执读取 P02，与 T02 manifest、T01 分数 manifest 三方核对。补 P03=A/T01=B、T02 先无回执后补回执两个回归。 |
| 对照分层 | 旧对照的 `control_source` 不再沿用旧 key，按最终 `pair_id` 双方的 repo/workflow 重算。31 对中同 workflow 3/8、跨 workflow 3/23，总体仍 6/31。 |
| 回执换行 | P03 验收回执规范为 LF，摘要 `5cbbfb19…`；T03 对回执用 LF 规范化哈希，CRLF/LF 检出得到同一摘要。`.gitattributes` 增加 `reports/p03/*` 与 `*.md` 的 LF 约定。 |
| 参数口径 | `silences_low_support_at_evaluation_start` 拆为全期 4,951、评估起点当周新开始 101、覆盖该周 2,200 三个字段。参数证据已重建。 |
| 样本步骤 | README 补 P01 747-run 样本生成 P03 后 T02 冒烟（22 个区间）；样本 T03 因 59 个 workflow-week 为 `unknown` 预期非零退出，正式验收仍用全量 P03 和 `--expect-p03`。 |

| 最终结果 | 数值 |
|---|---|
| T02 | 批次 `p05-lifecycle-616d6ac1…`，11,044 个区间；upstream P03 `p03-76f186f2…`、P02 `app-20261125190005-0027_8644c332`。 |
| T03 | 批次 `p05-backtest-416d6348…`；9 项检查通过（新增 P02 一致）。评估窗 1,095 沉寂、339 突发、127 恢复。 |
| 人工复核 | 区间 71/71、run 100/100；flagged 35/40（87.5%）对 control 6/31（19.35%，差 0.6815），可判断 6/16（37.5%）对 35/40，差 0.5；run 50/50 对 11/50，差 0.78。对照同 workflow 3/8、跨 workflow 3/23。 |
| 再盲审 | 36 行全空混排表（18 个受影响对照 + 18 个 flagged 干扰项）；只取 18 个对照 verdict 回填。再判结果 3 real/6 normal/9 insufficient，与原最终表逐项相同，最终 71 行 CSV 未变。 |
| 测试 | P05 69 项通过；全仓 139 项中 18 项为既有 Windows 时区环境错误、4 项无 PySpark 跳过。 |

送审表 `reports/p05/p05_t03_interval_rereview.csv` 保持全空，回填件 `..._filled.csv` 与 key 另存；正式报告 `reports/p05/p05_t03_acceptance.json` 已更新为 `status=success`。文档只补 README 样本步骤和本节，`plan.md`、`AGENTS.md`、系统设计/开发顺序和他人段落未改，待验收后才勾选。

## 2026-12-01 · 交付前收尾：T02 来源强制校验与再盲审证据

接上一节，按刘陈昱/GPT 对 `9d6a0a1` 的复审完成收尾。检测公式、冻结阈值、71 行区间判读和 100 行 run 判读均未改动。

| 项 | 修复与复核 |
|---|---|
| T02 来源校验 | `upstream_evidence` 在使用验收报告或 manifest 标记 `verified=True` 时，均强制要求非空 `p02_batch`；只有既无 manifest 也无报告的开发模式才保留 `verified=False`。补报告缺 P02、manifest 缺 P02 两条回归。 |
| 再盲审证据 | 送审表 `reports/p05/p05_t03_interval_rereview.csv`（36 行全空）、回填件 `..._filled.csv`、独立 key `..._key.json` 三件套。18 个受影响样本是最终配对中不在 v1 的 18 个新对照；另 18 行是这些对照所配对的 flagged 样本，作为干扰项混入，使空白栏不暴露组别。回填只取 18 个对照的重新判读（3 real / 6 normal / 9 insufficient），干扰项 verdict 不参与统计。三件套 SHA-256：送审 `debb46cb…`、回填 `f205b3c0…`、key `d2c6b9a4…`。 |
| 判读日期 | Excel 将送审表日期显示为 `2026/7/6` 等本地格式；回填前按隐藏 key 与 `sample_key` 恢复 ISO 日期，36 行身份重新校验通过，判读内容未改。 |
| 反例测试 | 补 T02 复用批次被篡改 upstream 时必须拒绝、T03 的 P03 manifest 或验收报告缺 `p02_batch` 时必须拒绝两条反例；对应代码路径此前存在但无测试覆盖。 |
| 工作区清理 | `.gitignore`、`requirements.txt`、5 份 P02 历史报告仅为 CRLF 差异；统一为 LF 并在 `.gitattributes` 增加 `.gitignore`、`requirements.txt`、`reports/p02/*.json` 约定，未改写 P02 报告内容，工作区恢复干净。 |
| 测试记录 | 本机 Windows 11 / CPython 3.12.10 / PyArrow 25.0.1、无 tzdata 与 PySpark：`python -m unittest discover -s tests` 共 142 项，120 项通过、18 项既有 tzdata 错误、4 项 PySpark 跳过；P05 三模块 72 项全过。审查环境报告的 131 项通过、4 项跳过来自其自身依赖条件（缺 PyArrow，只做静态编译），与本地数字差异属环境和发现范围不同，不是新增失败。完整输出存 `.local/full-tests-2026-12-01.txt`（本地，不入库）。 |

| 最终结果 | 数值 |
|---|---|
| T02 | 批次 `p05-lifecycle-43009afc…`，11,044 个区间；upstream P03 `p03-76f186f2…`、P02 `app-20261125190005-0027_8644c332`。 |
| T03 | 批次 `p05-backtest-8fb6ad6e…`；9 项检查通过。评估窗 1,095 沉寂、339 突发、127 恢复。 |
| 人工复核 | 71/71、100/100；flagged 35/40（87.5%）对 control 6/31（19.35%，差 0.6815），可判断 6/16（37.5%）对 35/40，差 0.5；run 50/50 对 11/50，差 0.78；对照同 workflow 3/8、跨 workflow 3/23。 |

本节批次取代上一节的 T02 `616d6ac1…` 与 T03 `416d6348…`，差异仅来自 T02 强制 P02 校验后的代码哈希；区间、报警和人工判读结果不变。文档只补本节，`plan.md`、`AGENTS.md`、系统设计/开发顺序和他人段落未改，待验收后才勾选。
