# 系统架构设计 (`DESIGN.md`)

## 1. 模块边界与严格有向无环依赖（DAG）

系统拆分为七个物理独立的业务子包，跨模块仅允许通过各自公开契约（`contracts.py`）、服务门面（`service.py`）与包入口（`__init__.py`）交互，禁止任何循环依赖或跨模块穿透内部实现：

```text
auction_wal_db  <──────────────────────────────────────┐
      ▲                                                │
      │ (DepreciationRule / 锁修订 / 账本状态)          │
fleet_lot_ingest ──> odometer_pad_mask ──> salvage_shard_fold ──> depreciation_accum ──> mileage_skew_gate
      ▲                    ▲                     ▲                      ▲                     ▲
      └────────────────────┴─────────────────────┴──────────────────────┴─────────────────────┴── lot_parity_bench
```

### 各子包职责说明

- **`auction_wal_db`**：SQLite WAL 模式持久化账本，管理折旧参数版本表、全局乐观锁修订号（`wal_lock_state`）、幂等键账本（`lot_ledger`）及梯度累计检查点（`accum_checkpoints`）。所有写事务均通过 `BEGIN IMMEDIATE` 与 `expected_lock_rev` 执行并发保护。
- **`fleet_lot_ingest`**：区域拍品接入与微批切片器。校验拍位状态、缺失里程与未来开拍时间戳，对无效或超时空位生成零掩码与隔离清单，并为有效拍品附带标准排序主键。
- **`odometer_pad_mask`**：车龄与里程特征缩放器。采用锚点移位两遍法计算稳健均值与方差，结合零贡献掩码屏蔽空位与缺失值，对单样本或常量队列返回安全零偏置特征，并绑定 `DepreciationRule` 折旧参数输出基础残值对数分值。
- **`salvage_shard_fold`**：跨片区确定性残值归约器。先按 `(region_code, shard_id, lot_id)` 升序整理，再利用高精度定点十进制（`Decimal` 量化至 `10^-9`）与精确浮点累加执行多片区树形归约，同时应用最大值偏移稳定的概率归一化输出残值排序权重。
- **`depreciation_accum`**：残值排序梯度累积器。绑定 `(rule_version, lock_rev)` 标记，支持逐条/微批累积后按标准键序执行 L2 范数裁剪与步长衰减更新，若检测到版本或锁修订不一致则立即阻断并触发重置。
- **`mileage_skew_gate`**：调表里程离群衰减门控与版本栅栏。基于队列稳健中位数绝对偏差与月均里程下限检测异常调表记录，平滑压缩异常权重，并核验分片汇总与数据库激活规则的一致性。
- **`lot_parity_bench`**：多模式一致性验证与内存性能探针。比较单条、微批、全量、随机乱序与分片归约输出是否零偏差，利用 `tracemalloc` 校验大批量流式处理时的线性内存特征。

## 2. 事务状态机与跨模块版本回滚联动

1. **规则发布与回滚**：当 `auction_wal_db` 执行规则回滚（例如从 `dep-v2` 回退至 `dep-v1`）时，事务在 `BEGIN IMMEDIATE` 内将 `active_version` 更新为 `dep-v1`，递增 `lock_rev`，并将所有非目标版本的 `accum_checkpoints` 置为 `STALE`。
2. **下游状态隔离**：`odometer_pad_mask`、`salvage_shard_fold`、`depreciation_accum` 与 `mileage_skew_gate` 均强制携带 `rule_version` 与 `lock_rev` 令牌。回滚后任何残留在内存中的旧版本累计梯度或分片中间态都会被 `mileage_skew_gate` 与 `depreciation_accum` 拒绝合并，强制基于回滚后的规则重建。
3. **迟到分片撤回重算**：当某片区发现延迟到达的瑕疵记录或重传分片时，`auction_wal_db.retract_shard` 将原分片记录标为 `RETRACTED` 并返回撤回摘要，使聚合层仅对现存 `APPLIED` 记录重算，确保总和与幂等重放精确无误。

## 3. 影响范围增量快照与历史回放 (`snapshot_replay`)

针对“撤单/补录只动一个片区，却翻新所有片区发布版本；而跨区名次变化后该更新的片区停在旧结果”的问题，新增第八个子包 `snapshot_replay`（对外亦可经 `boxvan_salvage_eval.snapshot_engine` / `boxvan_salvage_eval.impact_scope` 导入），它在既有七个模块的确定性内核之上实现**作用域增量维护 + 全局累计快照 + 事件溯源复现**。

```text
snapshot_replay/
  contracts.py   操作/范围/快照/复现/基准契约与异常
  scope.py        规范指纹 + ImpactDependencyGraph + ScopePlanner
  store.py       SQLite 事件日志/版本表/范围审计/片区发布版本链
  service.py      CumulativeSnapshotEngine：目录、缓存、增量内核、提交、回放
  synthetic.py    万条分片生成器、叙事 demo、2x 预算 tracemalloc 基准
```

### 3.1 计算分层与一致性边界

1. **接入与掩码**：补录/初始化仍走 `FleetLotIngestor.ingest`（未来窗口隔离、空位/缺里程零掩码），规范化后的 `MaskedLotSlot` 按 `shard_id` 存入目录 `_catalog`。
2. **队列统计层（唯一的分片间耦合）**：`OdometerPadScaler.compute_cohort_stats` 按 `cohort_scope` 分组，每个 cohort 键只计算一次：`shard`（分片自身）、`region`（片区共享，默认）、`global`（全局，与 coordinator 管线一致）。
3. **分片归约层（增量单元）**：每个分片经 `OdometerPadScaler.scale_lots(stats_override=...)` 与 `SalvageShardFolder.fold_partial` 得到 `ShardFoldPartial`，以 `(shard 内容指纹, 规则版本, cohort 统计)` 为缓存有效性边界；未命中闭包的分片才重算。
4. **跨区归并层（每次必跑）**：`SalvageShardFolder.merge_partials` 对全部现存分片部分按标准主键排序并做最大值偏移稳定 softmax 与 `10^-9` 定点量化，产出累计快照的全局摘要与逐行权重——跨区名次变化在此被无遗漏地捕获。
5. **片区产物层（发布版本边界）**：各片区用自己的分片部分独立归并得到 `RegionArtifact.local_artifact_fp`（片区内发布物）与全局快照中的 `cross_slice_fp`（跨区切片）。仅当局部指纹变化时该片区发布版本号 +1；跨区切片变化只入审计的 `cross_rank_changed_regions`。

增量路径与 `full_recompute()` 共用同一套内核函数（`_compute_all_partials` / `_merge_global` / `_merge_region_folds`），区别仅在于未受影响分片直接复用缓存部分；因此任意操作后 `verify_current_against_full()` 必须零定点差异。`cohort_scope="global"` 下还与既有 `coordinator.evaluate_lots` 的整批结果摘要一致（见 `tests/test_snapshot_replay.py::test_global_mode_matches_legacy_batch_kernel_after_withdraw`）。

### 3.2 范围判定状态机与留痕

```text
operation ──> ScopePlanner.plan(依赖图闭包)
          ──> 变更目录（WITHDRAW/BACKFILL/ROLLBACK/RULE_CHANGE）
          ──> 失效闭包缓存 ──> _run_scoped_kernel（只重算闭包分片 + 全局归并）
          ──> 前后片区指纹 diff ──> ScopeDecision（planned + observed + scope_hash）
          ──> 单事务 persist_apply：event + version + audit + region_publish(_current)
```

`ScopeDecision` 同时保留**规划闭包**（`recompute_shard_ids`/`reused_shard_ids`/`recompute_region_codes`）与**实测影响**（`local_publish_changed_regions`/`cross_rank_changed_regions`/前后摘要），`scope_hash` 对规范化核心取 SHA-256，写入 `scope_audits` 表，满足“范围由系统判断实际影响后给出并留痕”。进程内 `RLock` + SQLite `BEGIN IMMEDIATE` 保证多线程 HTTP 下“判定→变更→物化→留痕”原子；`expected_current_seq` 提供乐观并发栅栏。

### 3.3 版本链与可复现性

- `snapshot_versions` 为不可变版本元数据 + 紧凑定点行载荷 + 片区产物 JSON；`snapshot_events` 为仅追加事件日志（基线含全量槽位，数据事件含删除规格/摄入槽位，规则事件含规则参数，回退事件含目标序号）。
- `reproduce_snapshot` 从空目录重放事件（回退事件递归还原目标状态），重建内核并比对 `digest_sha256` 与 `content_fp`；文件库重启时 `_recover_from_store` 重放最新序号以预热缓存。
- `rollback_snapshot` 不删除/改写历史，而是还原目标状态后追加新版本，新摘要与目标摘要相同；规则回滚通过 `Coordinator.rollback_rule` 转发到已创建的引擎，旧快照按事件内嵌规则参数永久可复现。
- 相同 `operation_id` 幂等重放同一回执。

### 3.4 万条分片的资源预算

基准 `run_snapshot_perf_bench(10000, ...)` 在 `tracemalloc` 下分别测量 `full_recompute()` 与一次作用域 `WITHDRAW` 的耗时/峰值内存，门限为两者比值 ≤ 2.0 且摘要一致。关键措施：cohort 统计每键一次（避免按分片 O(N²) 重复统计）、未受影响分片只复用 partial 不重新接入/缩放、持久化行用紧凑位置数组、快照历史按需从 SQLite 装载而非常驻全部版本行。默认 `region` 模式 10k 分片下复用 8750/10000 分片，时间比约 0.5、峰值内存比约 0.9；最保守的 `global` 模式（全量重算 + 持久化）时间比约 1.1–1.4、内存比约 1.3–1.9，仍在两倍线内。
