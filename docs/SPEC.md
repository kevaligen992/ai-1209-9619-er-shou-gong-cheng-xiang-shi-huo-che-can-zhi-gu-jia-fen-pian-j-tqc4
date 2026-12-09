# 数据契约与数值规范 (`SPEC.md`)

## 1. 拍卖拍品输入契约 (`AuctionLotRecord`)

| 字段名 | 类型 | 说明 | 边界与异常处理 |
| --- | --- | --- | --- |
| `lot_id` | `str` | 拍品唯一编号（如 `HZ-BV-202604-001`） | 空字符串视为无效空位，掩码置 `0` |
| `region_code` | `str` | 区域拍卖片区代码（如 `华东-宁波`、`华北-沧州`） | 参与标准归约主键 `(region_code, shard_id, lot_id)` |
| `shard_id` | `str` | 分片标识 | 参与分片归约与迟到分片撤回索引 |
| `axle_count` | `int` | 车轴数量（常见 `2/3/4` 轴商用厢车） | `<= 0` 时限制为有效最小轴数 `2` |
| `box_volume_m3` | `float` | 货厢容积（立方米） | 非有限数或 `<= 0` 时置掩码 `0` |
| `odometer_km` | `float \| None` | 表显行驶里程（公里） | `None`、负值、`NaN`/`Inf` 视为缺失里程，掩码置 `0` |
| `age_months` | `int` | 车辆上牌车龄（月） | `< 0` 视为无效字段 |
| `reserve_price_cny` | `float` | 评估底价（人民币元） | `<= 0` 或非有限数视为流拍空位，掩码置 `0` |
| `auction_ts` | `int` | 拍卖开拍/成交时间戳（秒） | 大于 `valuation_cutoff_ts` 的记录被时间窗口护栏隔离 |
| `slot_status` | `str` | 拍位状态（`ACTIVE` / `UNSOLD_PAD` / `MISSING_MILEAGE`） | 非 `ACTIVE` 一律掩码置 `0` |

## 2. 折旧规则版本契约 (`DepreciationRule`)

- `version_id`: 规则版本标识（如 `dep-v1`、`dep-v2`）。
- `base_salvage_ratio`: 基准残值率（`0 < r <= 1`）。
- `mileage_decay_rate`: 里程折旧系数（按万公里衰减）。
- `axle_age_penalty`: 月度车龄与多轴工况折减系数。
- `skew_threshold`: 异常里程偏差门控阈值（用于识别调表车辆）。
- `clip_norm`: 排序梯度 L2 范数裁剪上限。
- `lr_step` / `lr_decay`: 残值排序迭代步长与衰减因子。

## 3. 数值不变量与一致性要求

1. **流拍空位与缺失里程零贡献**：掩码 `mask=0` 的记录不得改变有效样本数 `active_count`、里程均值、方差、残值评分累计和以及梯度向量。
2. **未来拍卖窗口隔离**：任何 `auction_ts > valuation_cutoff_ts` 的记录必须在接入层拦截隔离，禁止进入特征统计与排序权重计算。
3. **跨模式与次序无关一致**：同一有效拍品集合在逐条流式、微批切片、全量合批、随机乱序及多分片归约模式下，残值总分（`Decimal` 定点精度 `10^-9`）、排序概率权重及 SHA-256 摘要必须严格一致。
4. **大偏移与零方差稳定**：当里程存在 `1e9` 量级基础偏移或全片区里程完全相同时，均值/方差计算不得出现相消负方差或除零异常；排序权重归一化必须承受 `+1000` 与 `-1000` 极端对数分值而不产生 `NaN`/`Inf`。
5. **异常里程平滑衰减**：明显低于同车龄合理月均行驶里程下限的疑似调表记录，应触发衰减因子压缩其对队列权重的影响，同时保持总和有限且无数值震荡。
6. **版本回滚与锁并发一致性**：通过 `BEGIN IMMEDIATE` 核验 `expected_lock_rev`；回滚规则版本后，所有基于旧版本累计的梯度检查点与分片结果均被标记为过期，跨模块拒绝混用。

## 4. HTTP 诊断与业务端点

- `GET /healthz`：服务存活与 SQLite WAL 状态检查。
- `GET /routes`：列出当前暴露的全部 HTTP 路由清单。
- `GET /api/rules`：查询当前生效折旧规则版本、锁修订号与历史版本列表。
- `POST /api/lots/evaluate`：提交多片区厢式货车拍品批次，返回分片聚合残值评分、排序权重与落账回执。
- `POST /api/rules/rollback`：在指定 `expected_lock_rev` 下回滚折旧规则版本并清理过期累计状态。
- `POST /api/parity/verify`：对指定拍品集合执行逐条/微批/合批/乱序一致性核验与明细输出。
- `GET /api/snapshots` / `GET /api/snapshots/current` / `GET /api/snapshots/version?seq=&version_id=`：累计快照版本清单、当前快照与任意历史版本读取。
- `POST /api/snapshots/bootstrap`：以全量拍品初始化快照目录与 `SNAP-000001` 基线。
- `POST /api/snapshots/withdraw`：撤单/撤回单个分片（可带 `lot_ids` 做单车撤单），返回范围决策与新累计快照。
- `POST /api/snapshots/backfill`：对单个片区分片补录/重传（`mode=REPLACE|APPEND`），返回范围决策与新累计快照。
- `POST /api/snapshots/rollback`：回退到指定历史快照（`target_seq` 或 `target_version_id`），回退本身追加为新版本。
- `POST /api/snapshots/reproduce`：仅依赖事件日志重放复现指定历史快照并比对摘要。
- `POST /api/snapshots/verify`：将当前交付快照与一次全新整批重核逐行比对。
- `GET /api/impact/audits`：全部影响范围判定留痕（含 `scope_hash`）。
- `GET /api/impact/regions?history=1`：各片区发布版本链当前头与历史。
- `POST /api/impact/scope`：对假设的单分片撤单/补录做只规划不落库的范围干跑。

冲突（`expected_current_seq` 过期）返回 `409 snapshot_conflict`；未知快照返回 `404 snapshot_not_found`；范围参数非法返回 `400 snapshot_scope_error`。

## 5. 累计快照与影响范围契约 (`snapshot_replay`)

### 5.1 操作与版本

- 每次 `WITHDRAW`（撤单/迟到分片撤回）或 `BACKFILL`（补录/重传）都在追加式事件日志 `snapshot_events` 中落一条事件，并生成一个不可变累计快照 `SNAP-%06d`（`seq` 单调递增、`parent_seq` 指向上一版本）。
- 累计快照是**全量目录**上的全局跨区结果：包含全部现存有效/掩码拍品的 `(lot_id, region_code, shard_id, mask, salvage_logit, ranking_weight, weight_fp, estimated_salvage_cny, score_fp)`、`digest_sha256`（沿用 `SalvageShardFolder` 的同一摘要算法）、`content_fp`、计数与各片区产物指纹。
- **与整批重核一致**：同一目录、同一折旧规则、同一 `cohort_scope` 下，增量路径交付的快照 `digest_sha256` 与逐行定点权重/分值必须等于 `CumulativeSnapshotEngine.full_recompute()` 的从零重核结果（`max_weight_fp_diff=0`）。`cohort_scope="global"` 时该结果与 `coordinator`/`LotParityBenchRunner` 的既有全局队列管线逐字节同摘要。
- 快照绑定 `rule_version` + `lock_rev`，事件载荷内嵌规则参数；规则发布/回滚生成 `RULE_ROLLBACK` 快照，旧快照在旧规则下仍可独立复现。

### 5.2 影响范围判定与留痕

- 范围由显式依赖 DAG 闭包计算：`shard:<id> → cohort:<scope-key> → shard:<id> → partial → ranking:global → region-view → publish`。
  - `cohort_scope="shard"`：里程队列统计以分片为单位，单分片变更仅重算该分片。
  - `cohort_scope="region"`（默认）：同一片区的分片共享片区队列统计，一个片区内任一分片变更会使该片区全部分片的局部特征失效重算；其他片区分片部分复用缓存。
  - `cohort_scope="global"`：全局队列统计（与旧管线兼容），任意变更使全部分片重算。
- 全局跨区排序归并（最大值偏移稳定 softmax + `10^-9` 定点量化）每次操作都在累计缓存分片上重跑，因此跨区名次变化必然进入新累计快照；`cross_rank_changed_regions` 由各片区在全局快照中的行指纹/名次序差异实测给出。
- 片区**发布版本**只在其**片区局部产物指纹**（片区内独立归并结果）变化时递增（`REG-<region>-P%06d`）；未变化片区保持原发布版本号——消除“撤一个片区却翻新所有片区发布版本”。局部未变但全局跨区切片变化的片区记入 `cross_rank_changed_regions` 与审计，不产生新的片区发布版本。
- 每次判定产出 `ScopeDecision`：目标分片/片区、数据变更集、重算集、复用集、重算片区闭包、实际换版片区、跨区名次变化片区、前后全局摘要、原因码与 `scope_hash`（对规范化判定核心的 SHA-256），持久化于 `scope_audits`，并可经 `GET /api/impact/audits` 与 `list_scope_decisions()` 读取。

### 5.3 历史可复现与回退

- `snapshot_events` 为仅追加日志：`BASELINE` 携带全量规范化分片槽位；`WITHDRAW` 携带分片/车级删除规格；`BACKFILL` 携带摄入后的分片槽位与 `REPLACE/APPEND` 模式；`RULE_ROLLBACK` 携带规则参数；`SNAPSHOT_ROLLBACK` 携带目标 `seq`。
- `reproduce_snapshot(seq|version_id)` 从空目录重放事件到目标序号（回退事件递归还原目标状态），用同一确定性内核重建并比对 `digest_sha256` 与 `content_fp`；全部历史版本必须复现一致。
- `rollback_snapshot(target)` 不修改历史，而是还原目标版本的目录与规则并追加一个 `SNAPSHOT_ROLLBACK` 新快照，其摘要等于目标快照摘要；文件型数据库重开后通过事件重放恢复目录与缓存。
- 相同 `operation_id` 的重试返回 `idempotent_replay=True` 的同一回执，不新增版本/审计。
- `expected_current_seq` 乐观校验失败抛 `SnapshotConflictError`（HTTP 409）。

## 6. 规模性能不变量

- 在 **10,000 个分片**（默认每分片 1 条拍品、8 个片区、确定性种子）下，作用域增量交付路径（范围判定 + 失效重算 + 全局归并 + 快照持久化 + 留痕）的耗时与 `tracemalloc` 峰值内存均不得超过同引擎 `full_recompute()` 整批重核的 **2 倍**（`SnapshotPerfReport.passed_two_x`）；默认 `region` 模式下实测时间比约 0.4–0.7、峰值内存比约 0.9–1.3，且 `digest_matched=true`、约 8750/10000 分片被复用。
- 队列统计按 cohort 键每键只计算一次，禁止按分片重复计算；持久化行载荷使用紧凑定长数组，避免万条规模下序列化峰值翻倍。
- 基准探针：`PYTHONPATH=src python3 -m boxvan_salvage_eval.cli snapshot-bench --shards 10000`；对抗叙事：`... snapshot-demo`。
