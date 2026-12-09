# PostgreSQL 表空间在线迁移手册

本仓库的 Python runner 用一个真实的文件 WAL 数据库验证“复制、追平、屏障、原子切换、崩溃恢复”的通用协议。接入真实 PostgreSQL 时，不要把正在写入的 tablespace 目录直接 `cp -a` 到新盘，然后手工修改 `pg_tablespace` 或 `pg_tblspc/<oid>` 符号链接。PostgreSQL 的数据文件可能包含撕裂页，catalog 中每个对象的 `reltablespace`、表文件、索引文件、TOAST 文件和 WAL 恢复状态也不是一个可以手工提前切换的单一路径指针。

PostgreSQL 官方文档对相关命令的定义是：

- `CREATE TABLESPACE name LOCATION 'directory'` 注册一个集群级表空间，目录必须事先存在、为空且属于 PostgreSQL 操作系统用户。
- `ALTER TABLE ... SET TABLESPACE new_tablespace` 修改表的表空间并移动该表关联的数据文件；表上的索引不会随表自动移动，需要单独执行 `ALTER INDEX ... SET TABLESPACE`。
- `ALTER TABLE ALL IN TABLESPACE old SET TABLESPACE new` 会先锁住该表空间中的所有表，再逐个移动；锁范围和重写影响更大。

参考：[CREATE TABLESPACE](https://www.postgresql.org/docs/current/sql-createtablespace.html)、[ALTER TABLE](https://www.postgresql.org/docs/current/sql-altertable.html)、[Tablespaces](https://www.postgresql.org/docs/current/manage-ag-tablespaces.html)。

## 推荐方案：逐对象原生迁移

适合单机 PostgreSQL、要求业务持续可用、可以接受大表重写期间的锁和 I/O 开销。它把“全局 catalog 一次性改路径”拆成多个 PostgreSQL 事务内的对象级原子切换；每个对象成功后才指向新表空间，失败则仍在旧表空间。

### 1. 迁移前检查

```sql
SELECT version();
SELECT oid, spcname, pg_tablespace_location(oid) AS location
FROM pg_tablespace
ORDER BY spcname;

SELECT
    c.relkind,
    n.nspname AS schema_name,
    c.relname,
    c.oid,
    pg_relation_filepath(c.oid) AS filepath
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.reltablespace = (
    SELECT oid FROM pg_tablespace WHERE spcname = 'old_ts'
)
ORDER BY c.relkind, n.nspname, c.relname;
```

在操作系统层确认新目录：

```bash
install -d -o postgres -g postgres -m 700 /data/new-tablespace
df -h /data/new-tablespace /data/old-tablespace
du -sh /data/old-tablespace
```

创建新表空间：

```sql
CREATE TABLESPACE new_ts LOCATION '/data/new-tablespace';

CREATE TABLE ts_move_smoke (id int primary key, note text)
TABLESPACE new_ts;
INSERT INTO ts_move_smoke VALUES (1, 'ok');
SELECT * FROM ts_move_smoke;
DROP TABLE ts_move_smoke;
```

同时记录迁移前的业务 TPS、P95/P99 延迟、锁等待和复制延迟。使用 `pgbench` 或应用自带压测保持持续查询与写入。

### 2. 生成可分批执行的迁移脚本

不要直接对生产库一次性运行 `ALTER TABLE ALL IN TABLESPACE`。先生成按对象排序的脚本，小表和索引优先，大表安排在低峰并单独执行。

```sql
\pset format unaligned
\tuples_only on
\set old_ts 'old_ts'
\set new_ts 'new_ts'
\o /tmp/move-tables-tables.sql
SELECT format(
    'ALTER TABLE %I.%I SET TABLESPACE %I;',
    n.nspname, c.relname, :'new_ts'
)
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'm')
  AND c.reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = :'old_ts')
ORDER BY pg_total_relation_size(c.oid) ASC;

SELECT format(
    'ALTER INDEX %I.%I SET TABLESPACE %I;',
    n.nspname, c.relname, :'new_ts'
)
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'i'
  AND c.reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = :'old_ts')
ORDER BY pg_relation_size(c.oid) ASC;
\o
```

分区表需要特别处理：对父分区表执行 `ALTER TABLE ... SET TABLESPACE` 不会移动已有分区，只会影响之后创建的分区。应显式列出并迁移每个分区：

```sql
SELECT format(
    'ALTER TABLE %I.%I SET TABLESPACE %I;',
    n.nspname, c.relname, :'new_ts'
)
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE i.inhparent = 'public.measurement'::regclass
ORDER BY pg_total_relation_size(c.oid) ASC;
```

大表迁移会重写数据并持有较强锁。若环境安装了 `pg_repack`、`pg_squeeze` 或类似在线重建工具，应优先用它们处理最大的表，以缩短锁等待；否则把大表放在业务低峰，并限制并发迁移数量。

### 3. 执行和观察

每个对象迁移前后检查：

```sql
SELECT
    n.nspname,
    c.relname,
    c.relkind,
    t.spcname,
    pg_relation_filepath(c.oid)
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_tablespace t ON t.oid = c.reltablespace
WHERE c.oid = 'public.example_table'::regclass;

SELECT
    pid,
    state,
    wait_event_type,
    wait_event,
    now() - query_start AS query_age,
    left(query, 120) AS query
FROM pg_stat_activity
WHERE datname = current_database()
ORDER BY query_start;
```

如果有只读副本，持续检查 WAL 延迟：

```sql
SELECT
    application_name,
    state,
    pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS replay_bytes_behind,
    EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()) AS replay_lag_seconds
FROM pg_stat_replication;
```

本仓库验收中的 5 秒 WAL 延迟阈值对应这里的 `replay_lag_seconds` 和 `replay_bytes_behind`；生产环境还应结合磁盘复制带宽和 `synchronous_commit` 配置判断。

### 4. 校验和收尾

所有对象迁移完成后，确认旧表空间中没有仍属于业务对象的关系：

```sql
SELECT count(*) AS remaining_objects
FROM pg_class c
WHERE c.reltablespace = (
    SELECT oid FROM pg_tablespace WHERE spcname = 'old_ts'
);
```

还要检查：

- 应用关键查询和写入成功，错误日志中没有 `could not open file`、`No such file or directory`、`tablespace` 相关错误；
- 关键表行数、校验和或业务对账一致；
- 副本回放延迟和业务吞吐回到基线范围内；
- 新表空间目录容量、备份策略和监控已经切换到新路径。

确认稳定后再删除旧表空间：

```sql
DROP TABLESPACE old_ts;
```

`DROP TABLESPACE` 会处理 PostgreSQL 集群中的表空间注册和符号链接；不要在还有对象引用或数据库仍依赖时手工 `rm -rf` 旧目录。若 `DROP TABLESPACE` 提示目录非空，先检查残留文件和挂载点，不要绕过数据库直接清理。

## 回滚策略

对象级迁移的回滚粒度就是单个对象：

- 某个 `ALTER TABLE` 或 `ALTER INDEX` 失败时，PostgreSQL 事务回滚，该对象仍在旧表空间；修正锁、空间或权限问题后重试即可。
- 已迁移到 `new_ts` 的对象若需要退回，对该对象执行反向命令：

```sql
ALTER TABLE public.example_table SET TABLESPACE old_ts;
ALTER INDEX public.example_table_pkey SET TABLESPACE old_ts;
```

- 在所有对象完成并通过对账前，保留旧表空间和旧目录。这与本仓库 runner “catalog 提交后仍保留 old path，cleanup 是独立闸门”的原则一致。
- 如果迁移期间进程崩溃，PostgreSQL 会在重启时执行 WAL 恢复；已提交的 DDL 和数据移动不会丢失。迁移脚本应按对象幂等检查当前 `reltablespace`，再决定是否继续。

## 物理复制/存储复制方案

如果目标是整块表空间目录迁移且不能接受大表重写，应使用数据库认可的复制链路，而不是热拷贝活文件：

1. 使用 `pg_basebackup`、流复制、存储层快照复制或块复制建立目标副本；
2. 让 WAL 持续追平，监控 replay LSN 和延迟；
3. 在受控窗口切换连接或提升副本；
4. 切换前确认目标目录、表空间映射、权限和 `tablespace_map` 正确；
5. 切换后做完整性校验，旧路径保留到新链路稳定；
6. 失败时把应用连接切回仍完整的旧主/旧路径。

这对应本仓库状态机中的 `copying -> catching_up -> final_sync -> catalog commit -> completed`，只是把文件复制和 WAL 回放替换为 PostgreSQL 原生物理复制与恢复。

## 与本仓库验收的对应关系

运行下面的命令可以重复验证上述顺序所依赖的机制：

```bash
./run_checks.sh
```

报告位于 `artifacts/acceptance-report.json`。其中的崩溃矩阵会在迁移进程被 `SIGKILL` 后执行 `recover`，验证提交前回到旧路径、提交后前滚到新路径；生产 PostgreSQL 中对应的崩溃恢复由 PostgreSQL WAL 和 DDL 事务保证，运维脚本仍应记录每个对象的迁移状态并支持断点续跑。
