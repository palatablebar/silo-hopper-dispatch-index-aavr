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
