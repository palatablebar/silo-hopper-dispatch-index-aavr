# silo_hopper_index 接口与数据契约规范

## 1. 数据摄入与空值哨兵契约
- **增量操作码**：`INSERT`、`UPSERT`、`REVOKE`。
- **空值哨兵集合**：`""`、`"-"`、`"--"`、`"N/A"`、`"NA"`、`"NULL"`、`"NONE"`、`"NAN"`、`"未知"`、`"待定"`、`"缺测"`、`"暂无"`。命中哨兵的 `moisture_pct` 与 `dew_margin_c` 保留为 `None` 并记录 `missing_fields`，不作为 `0.0` 参与干燥度评估。
- **标号别名规范化**：通过并查集将 `"P.O 42.5"`、`"普硅42.5"`、`"42.5普通硅酸盐"` 等等价表达归一为标准代码 `"PO42.5"`，确保输入合并顺序变化不改变规范结果。

## 2. 防潮分级与半开窗口约定
- **防潮等级**：
  - `DRY_SEAL`：`moisture_pct <= dry_seal_max_pct` 且 `dew_margin_c >= min_dew_margin_c + 2.0`
  - `GUARD_A`：`moisture_pct <= guard_a_max_pct` 且 `dew_margin_c >= min_dew_margin_c`
  - `HUMID_WARN`：`moisture_pct <= humid_warn_max_pct` 且 `dew_margin_c >= min_dew_margin_c`
  - `REJECT_WET`：`dew_margin_c < min_dew_margin_c` 或 `moisture_pct > humid_warn_max_pct`
  - `SENSOR_UNKNOWN`：含水率或露点差值为 `None`
- **半开装车窗 `[start, end)`**：`start` 与 `end` 为整型分钟偏移，必须满足 `end > start`。两区间 `[a_start, a_end)` 与 `[b_start, b_end)` 重叠当且仅当 `max(a_start, b_start) < min(a_end, b_end)`。

## 3. 多路 RRF 融合与评分数值容限
- **RRF 公式**：$\text{score}(d) = \sum_{p \in \{\text{lex}, \text{vec}, \text{ips}\}} \frac{w_p}{k + \text{rank}_p(d)}$，默认 $k = 60$。
- **IPS 位置纠偏**：$\text{ips\_weight}(r) = \frac{1}{\max(p_{\min}, 1 / (1 + 0.35 (r - 1)))}$。
- **Welford 标准化与误差容限**：单趟计算 `mean` 与 `M2`，方差 `var = max(0.0, M2 / max(n - 1, 1))`，标准差 `std = sqrt(var + eps)`（默认 `eps = 1e-8`）。单条推理与动态填充批推理输出误差严格满足 $|y_{\text{single}} - y_{\text{batch}}| < 10^{-9}$。
- **OOD 拒识门限**：若 $\frac{1}{d}\sum_{i=1}^d z_i^2 > \text{ood\_energy\_threshold}$ 或出现负物理量/负露点差值，输出 `is_ood_rejected = true` 且 `calibrated_prob = 0.0`。

## 4. 退化状态码与错误码
- `ERR_MISSING_KEY` / `ERR_INVALID_OP` / `ERR_INVALID_WINDOW` / `ERR_CONFLICTING_DELTA` / `ERR_MALFORMED_METRIC`
- `EXCLUDED_CLOG_ARCH` / `EXCLUDED_CAKING_BLOCK` / `EXCLUDED_BAGHOUSE_FAULT` / `EXCLUDED_WINDOW_CONFLICT` / `EXCLUDED_WET_MOISTURE`
- `ERR_OOD_VEHICLE_TELEMETRY` / `ERR_OOD_DEW_CONDENSATION_RISK` / `ERR_STALE_EPOCH_VERSION`
- `STALE_CONFIG_HASH` / `EMPTY_CANDIDATE_POOL` / `EVAL_EMPTY_POOL` / `EVAL_NO_POSITIVES` / `EVAL_EMPTY_BOTH`

## 5. 装车检索回执与试排治理契约（`dispatch_receipt`）

### 5.1 回执分轨与世代署名
- 每张检索回执 `SearchReceipt` 必须包含：`receipt_id`、`stage`（`TRIAL`=试排 / `PUBLISHED`=已发布档期）、`stage_label`（`试排` / `已发布档期`）、`epoch_id` 与 `generation`（`EPOCH#<id>`）、`policy_version` 与 `config_hash`（所用防潮规则代次）、`query` 回显、`ranked_hopper_ids`（有序名单）、`rank_signature`、`hits`、`created_at`、`receipt_status`（`ACTIVE`/`SUPERSEDED`/`VOIDED`）。
- `rank_signature = sha256(canonical_json({stage, epoch_id, config_hash, rank:[[hopper_id, round(rrf_score,8)]]}))[:24]`，用于跨进程/中断恢复的逐单一致性比对。
- 线上 `POST /api/search` 只允许绑定指针当前且 `epochs.status='COMMITTED'` 的世代，回执固定为 `PUBLISHED`、`committed=true`；试排通道 `POST /api/trials` 的回执固定为 `TRIAL` 并携带 `trial_id`，可绑定 `STAGED` 世代（`committed=false`）。

### 5.2 试排生命周期
- 状态机：`READY`（已用当前规则算出回执）→ `REVIEWED`（调度员交班前核过，记录 `checked_receipt_id`/`reviewer`/`reviewed_at`）→ 作废后 `VOID_PENDING_RESCHEDULE`（核过回执置 `VOIDED`）→ `reschedule_trials` 重算并产出新回执后回到 `READY`，`reschedule_count` 单调增加。
- 规则更新影响判定后，受影响试排可被置为 `NEEDS_RECOMPUTE`；`update_policy(recompute_trials=True)` 时立即重算（新规则尽快用于试排），否则保留旧回执并等待 `reschedule_trials()` / `POST /api/trials/reschedule`。
- `POST /api/shift/handover` 枚举全部已核过试排与到期队列；`auto_reschedule=true` 时自动重排 `NEEDS_RECOMPUTE` 与 `VOID_PENDING_RESCHEDULE` 的全部试排，返回 `remaining_due_trial_ids`。

### 5.3 规则更新的系统判定
- 对每个在途试排，取其绑定世代**自身最新段快照**中与试排规范标号一致的候选文档，分别用旧/新 `MoistureIndexPolicy` 重算防潮等级：
  - 存在等级翻转 → `RECOMPUTE_MOISTURE_TIER_CHANGE`，`recompute_required=true`，并给出 `tier_changes:[{hopper_id,old_tier,new_tier,...}]`；
  - 防潮等级无变化但 RRF 融合配置变化 → `RECOMPUTE_RANKING_CONFIG_CHANGE`；
  - 均无影响 → `NO_MOISTURE_IMPACT`，原回执继续有效；
  - 绑定世代为 `ROLLED_BACK` → `BLOCKED_ROLLED_BACK`，不重算、不重建、不允许新绑定（`TrialEpochRolledBackError`，HTTP 409）。
- 规则更新后的索引重建按世代隔离（`rebuild_epoch_from_snapshot`），禁止从进程级 `_latest_records` 全局 carry-forward 重建其他世代，确保回滚档期的增量不会借规则重建重新进入活跃榜。

### 5.4 提交闸门与回滚隔离
- `ingest_and_stage(auto_commit=false)` 只写入 `STAGED` 世代段与 `intake_event_journal`；线上检索与 PUBLISHED 回执永远读取指针指向的 `COMMITTED` 世代。
- 回滚将旧活跃世代置 `ROLLED_BACK`、指针切回目标健康世代；此后任何防潮规则更新只重建 `COMMITTED/STAGED` 世代，`ROLLED_BACK` 世代被跳过；其文档不得出现在任何新的 PUBLISHED/TRIAL 回执名单中。

### 5.5 中断恢复一致性
- 持久化表：`search_receipts`（回执）、`trial_schedules`（试排）、`intake_event_journal`（已接受增量规范化记录）、`abort_tombstone_journal`（堵仓墓碑及 cleared 标记）、`policy_state`（最近生效的完整策略文档与代次哈希）。
- 新进程构造 `SiloDispatchPipeline` 时：优先恢复 `policy_state` 的规则代次 → 播种基线世代 → 按 `rowid` 顺序重放 intake 日志重建各世代段 → 重放墓碑日志。
- `recover_after_outage()` 取当前活跃世代每查询最新 `ACTIVE` 的 PUBLISHED 回执，用重放后的确定性检索重算并比对 `ranked_hopper_ids` 与 `rank_signature`，输出 `RecoveryReport{consistent, checks[], canonical_receipts[]}`；任一不符记 `MISMATCH` 且 `snapshot_fallback=true`，持久化回执仍作为权威恢复名单返回。
