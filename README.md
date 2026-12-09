# database-tablespace-relocation-runner

在线表空间迁移的可执行 runner。它解决题目中的事故顺序：文件只复制了一部分，catalog 却提前指向新路径，旧文件随后被清理，最终数据库同时遇到缺失文件和不存在的表空间。

本仓库不依赖第三方 Python 包，使用真实文件、CRC 保护的 WAL、`fsync`、多线程事务压力和独立进程 `SIGKILL` 崩溃来验证迁移协议。核心不是“先复制再改路径”的脚本，而是一个带持久 journal、WAL 追平、访问屏障、原子 catalog 提交和崩溃恢复的状态机。

## 一键验证

```bash
./run_checks.sh
```

该脚本依次执行：

1. `python3 -m compileall` 语法检查；
2. `python3 -m unittest discover -s tests -v`，当前 13 个用例；
3. `python3 -m tablespace_relocation.acceptance --quick --output artifacts/acceptance-report.json`；
4. 读取 JSON 报告并断言 `all_pass=true`。

只跑验收场景：

```bash
python3 -m tablespace_relocation.acceptance --quick
python3 -m tablespace_relocation.acceptance --json
python3 -m tablespace_relocation.acceptance   # 更大的真实文件和更长压力
```

## 需求与实现映射

| 验收要求 | 实现位置 | 验证方式 |
| --- | --- | --- |
| 数据丢失为零 | WAL 帧 CRC、连续 sequence、源/目标重放 checksum、receipt 逐条核对 | `tests/test_migration.py`、`acceptance.py::scenario_safe_stress` |
| 切换期间错误查询为零 | catalog 原子 rename；所有读写先过 gate 和共享访问锁；cutover 只短暂等待在途事务 | 并发 8 worker 压力报告 `query_errors=0`、`write_errors=0` |
| 迁移后 WAL 延迟 ≤ 5s | 尾追 WAL 时记录每条记录 commit monotonic 到 target apply 的延迟 | 验收断言 `wal_lag.p95_seconds <= 5`、`max_seconds <= 5` |
| 吞吐下降 ≤ 15% | 同参数 baseline 与迁移窗口 TPS 对比；复制限速只用于拉长可测窗口，默认不限速 | 验收断言 `throughput_ratio >= 0.85` |
| 中途失败回到单一有效路径 | catalog 只有一个 active path；journal 区分 commit 前后；恢复按 catalog 是否可见目标决定回滚或前滚 | 注入故障测试 + 7 个 `SIGKILL` 点矩阵 |
| 真实复制吞吐 | `copy_file` 做真实分块读写、SHA-256、fsync，可报告 MB/s | `scenario_copy_throughput` 和迁移 `copy.bytes_per_second` |
| 事务压力 | 多线程转账、点查、总额不变量、延迟分位、per-worker receipts | `tablespace_relocation/workload.py` |
| 进程崩溃 | 独立 CLI 进程在复制一半、WAL 追平、屏障、catalog 提交等点被 `SIGKILL`，随后执行 `recover` 和压力 | `tests/test_crash_cli.py`、`run_crash_matrix` |

## 安全迁移阶段

```text
planned
  -> copying                 # 旧 catalog 仍指向 source；真实复制 staging target
  -> catching_up             # 持续复制并回放新增 WAL
  -> cutover/gate_drain      # gate=draining，新操作等待；flock 共享锁排空在途操作
  -> cutover/final_sync      # 持排他锁复制最后 WAL 尾，比较 source/target checksum
  -> committing              # journal 先记录 catalog_after
  -> catalog commit          # atomic rename catalog.json + fsync 目录
  -> completed               # journal 完成；gate=open；等待者重读 catalog 使用 target
  -> cleanup_old（独立步骤） # 目标验证通过后才删除旧路径
```

关键顺序是：

- 目标文件未完整复制、WAL 未追平、逻辑状态 checksum 未一致之前，不写 catalog。
- catalog 使用临时文件、`fsync`、`os.replace` 和目录 fsync；读者只会看到旧路径或新路径之一。
- 所有数据库操作在同一把 `locks/<ts>.access.lock` 上持有共享锁；迁移切换持有排他锁。
- 应用层 gate 先进入 `draining`，避免高并发共享锁持续到达导致排他锁饥饿。
- 迁移本身不删除旧路径。`cleanup-old` 必须同时满足 journal completed、catalog 指向 target、target 校验通过、新旧路径不同。
- 崩溃后：catalog 仍在 source 就回滚 staging；catalog 已在 target 就前滚完成并复位 gate。OS 会释放进程持有的 flock。

## CLI 工作流

```bash
ROOT=/tmp/tsr-demo

python3 -m tablespace_relocation.cli init-root \
  --root "$ROOT" --accounts 128 --heap-mb 32

# 另一个终端持续查询和写入
python3 -m tablespace_relocation.cli workload \
  --root "$ROOT" --duration 30 --workers 8 --accounts 128 \
  --report "$ROOT/workload.json"

# 执行迁移；--rate-mbps 仅用于压测时控制复制窗口，生产可省略
python3 -m tablespace_relocation.cli migrate \
  --root "$ROOT" --rate-mbps 48 --report "$ROOT/migration.json"

python3 -m tablespace_relocation.cli verify --root "$ROOT"

# 确认新路径和业务后再清理旧路径
python3 -m tablespace_relocation.cli cleanup-old --root "$ROOT"

# 任意中断后
python3 -m tablespace_relocation.cli recover --root "$ROOT"
python3 -m tablespace_relocation.cli verify --root "$ROOT"
```

崩溃注入示例：

```bash
python3 -m tablespace_relocation.cli migrate \
  --root "$ROOT" --crash-at catalog_commit
# 进程会被 SIGKILL，返回码为 -9
python3 -m tablespace_relocation.cli recover --root "$ROOT"
```

可注入的崩溃点：`copy_start`、`copy_half`、`copy_done`、`wal_catchup`、`barrier_lock`、`catalog_commit`、`journal_complete`。

## 目录结构

```text
tablespace_relocation/
  framing.py       CRC 帧、增量 WAL 解析和追加
  fsutil.py        原子 JSON、真实复制、限速、checksum、flock
  gate.py          跨进程 draining/open 门闸
  catalog.py       catalog 与 migration journal 状态
  engine.py        文件 WAL 事务引擎、重放、账户表、并发 Database
  migrator.py      迁移状态机、恢复、旧路径清理、校验
  workload.py      多线程读写压力、receipt、延迟和吞吐指标
  acceptance.py    压力 SLO、回滚、反面控制、SIGKILL 矩阵
  cli.py           命令行入口
tests/             13 个 unittest 用例
docs/              PostgreSQL 生产操作映射
scripts/           验收包装脚本
run_checks.sh      编译 + 单测 + 快速验收
```

## 建模边界

内置引擎是一个真实运行的文件事务数据库，但它不是 PostgreSQL 源码分支。它用 WAL 提交记录和原子 catalog 精确实现本题需要验证的顺序与恢复语义；验收中的复制、压力、锁和崩溃都发生在本机真实文件和进程上。

接入真实 PostgreSQL 时，不应直接复制正在写入的数据目录后手工改 catalog 或符号链接。推荐使用 PostgreSQL 原生的 `CREATE TABLESPACE` 与 `ALTER TABLE ... SET TABLESPACE` / `ALTER INDEX ... SET TABLESPACE` 逐对象迁移，或使用物理备份、WAL 复制和存储复制建立可验证副本后切换。具体步骤、锁影响和检查命令见 `docs/POSTGRESQL_RUNBOOK.md`。

## 最近一次快速验收

运行 `./run_checks.sh` 后，机器可读结果写入 `artifacts/acceptance-report.json`。最终快速运行使用 32 MiB 堆文件、8 MB/s 的受控复制窗口和约 8 并发压力：迁移窗口 TPS 为 828.47，迁移前配对控制窗口为 906.95，`throughput_ratio=0.9135`；查询和写入错误均为 0，6,997 条回执全部匹配；WAL P95 延迟约 `0.070s`、最大值约 `0.072s`，切换屏障等待约 `0.002s`；崩溃矩阵 `7/7` 通过。

非 quick 全量报告写入 `artifacts/acceptance-full-report.json`：128 MiB 堆文件、32 MB/s 受控复制和约 12 秒压力下，迁移窗口 TPS 为 1035.98；与同参数独立 baseline 的 1123.17 TPS 相比为 `0.9224`，即下降约 7.8%。该轮 15,825 条回执零缺失，WAL P95 约 `0.106s`、最大值约 `0.108s`，7 个 SIGKILL 恢复点全部通过。配对窗口比值在长窗口下可能因调度噪声略高于 1，因此报告同时保留独立 baseline 和分阶段计数。

这些数字会随共享机器负载变化；阈值断言始终是 `throughput_ratio >= 0.85`、WAL 延迟 `<= 5s`、错误和回执缺失为 0、崩溃矩阵全部恢复。验收时以重新生成的 JSON 报告和实际运行输出为准。

也可以运行 `./scripts/run_acceptance.sh` 查看 quick JSON，或运行 `./scripts/run_acceptance.sh --full` 执行全量场景。
