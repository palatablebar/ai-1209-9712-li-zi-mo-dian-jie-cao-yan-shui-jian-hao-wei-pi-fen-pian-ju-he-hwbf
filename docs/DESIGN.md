# 系统架构设计（DESIGN）

## 1. 模块边界与依赖有向图

项目采用 `src/brine_cell_align/` 分层子包布局，各业务域保持物理独立，仅通过子包公开门面（`__init__.py`、`contracts.py`、`service.py`）交互，依赖关系严格无环：

- **基础层**：
  - `electrolyzer_feed`：负责原始槽位读数校验、时间窗准入截断与确定性微批切分。
  - `chlor_policy_wal`：基于 SQLite WAL 持久化策略版本、电耗权重检查点、幂等提交台账与冻结撤回记录。
- **特征与归约层**：
  - `brine_feature_norm`：读取策略快照中的盐水目标浓度与杂质上限，执行哨兵隔离、非活跃掩码零权重对齐及锚点平移尺度缩放。
  - `membrane_shard_red`：以规范键 `(bank_id, cell_slot, event_ms, reading_id)` 排序，使用高精度 `Decimal` 维护一阶与二阶中心矩及分组分片增量，确保分片切分与排列不变。
- **参数更新与预警层**：
  - `caustic_grad_step`：累积活跃槽位的电耗线性/岭回归未归一化梯度，先完成全批确定性归约，再执行全局 L2 范数裁剪与衰减学习率更新。
  - `pinhole_leak_gate`：比对分片归约一致性、校验策略版本新鲜度、区分严重针孔压降漂移离群分片与合理高电流密度长尾样本，输出换膜分级预警。
- **验证与协调层**：
  - `brine_replay_bench`：执行五态（逐条/微批/整批/乱序/分片）等价对拍与 `tracemalloc` 线性复杂度验证，并提供整窗直传与断线补传的耗时/峰值内存基准对拍。
  - `resumable_batch`：管理断线分次补传的可恢复会话、分片幂等去重、旁路/越界隔离台账与系统裁定的换膜提醒。
  - `coordinator.py`：串联完整处理流水线并向 `cli.py` 与 `http_api.py` 提供统一门面。

## 2. 跨槽微批等价性设计

微批数值等价由三层机制共同保障：
1. **窗口与掩码前置**：时间窗筛选和槽位掩码在切片前完成，不依赖微批边界。
2. **高精度十进制矩归约**：`membrane_shard_red` 将每个活跃特征向量与目标值转为高精度 `Decimal`，先基于批次最小有效样本锚点平移，再按键序累加一阶和与二阶平方和，避免长整数或大基线偏移导致的舍入漂移。
3. **未归一化梯度累积后统一裁剪**：`caustic_grad_step` 在微批间仅累积原始梯度总和与有效权重总和，待全部微批归约完成后再按总有效权重归一化并执行范数裁剪与权重更新，从而消除微批大小差异引起的步长与裁剪阈值偏差。

## 3. 策略回滚与陈旧批次冻结

当工艺人员通过 `/api/v1/chlor/policies/rollback` 触发策略回滚或撤回迟到问题批次时：
- `chlor_policy_wal` 在单一 `BEGIN IMMEDIATE` 事务内递增系统修订号、恢复目标版本的参数检查点，并将所有中间修订号与受影响版本写入冻结表。
- 任何携带已冻结版本号或过期修订号的批处理结果，在进入 `pinhole_leak_gate` 时直接标记为冻结并拒绝写入检查点。

## 4. 断线补传会话与换膜提醒裁定

### 4.1 可恢复会话与幂等重试

`resumable_batch` 与 `chlor_policy_wal` 共用同一 SQLite 连接与 `BEGIN IMMEDIATE` 事务，新增 `resumable_sessions`、`resumable_parts`、`resumable_readings`、`resumable_rejected` 与 `membrane_reminders` 表：

- 会话打开时固化策略版本/修订号、时间窗、微批大小与期望分片数；后续分片在同一时间窗与槽位掩码下准入。
- 每条读数按规范键去重后落库，重试分片以 `(session_id, part_seq)` 摘要判重：同摘要重放返回既有计数而不写入，异摘要返回 `PART_DIGEST_CONFLICT`。
- 非 `ACTIVE` 槽位与越窗读数在接入边界即拒绝并登记原因，不进入后续任何数值阶段。
- 密封后 `coordinator.commit_resumable_session` 重新读取全部有效读数，经与 `submit_batch` 相同的 feed→norm→reduce→grad→gate 路径处理，因此补传与整窗直传产出逐位一致的归约摘要、权重与偏置。

### 4.2 回滚联动作废

`chlor_policy_wal` 在回滚/撤回事务内通过回滚钩子（`add_rollback_hook`）通知 `resumable_batch`：所有 `OPEN`/`SEALED` 会话在同一事务内原子置为 `VOIDED`，其待发提醒同步挂起。已提交会话终态不变。作废会话的任何写入或提交都会被 `SessionVoidedError` 拦截（HTTP 423），保证规程回滚后陈旧批次不会污染检查点。

### 4.3 换膜提醒的系统裁定

`MembraneReminderAdjudicator` 在每个分片落库后对累计证据重算，系统而非调用方决定派发时机：

- 硬逃逸（漂移 ≥ `3.5 × voltage_drift_mv_limit`）当片立即 `DISPATCHED`，避免错过检修班次；
- 普通针孔级（≥ `2.4 ×` 限值）需在两个独立分片出现才派发，单片噪声保持 `PENDING`，抑制误报；
- `WATCH` 级证据保持 `PENDING` 至密封，由最终闸门对账后派发；
- 高电流密度（≥ 6.5 kA/m²）且小漂移（≤ 25mV）的合理长尾仅累加 `tail_count`，永不升级；
- 密封提交时按闸门告警对账：命中严重/观察告警的单元格派发，其余待处理证据置 `CLEARED`。
