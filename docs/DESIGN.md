# 散装水泥港口筒仓料斗装车档期增量索引与堵仓撤单回滚 设计文档

## 1. 项目定位与核心目标
- **应用领域**：AI/ML - 搜索与推荐（港口散装水泥调度索引与多路召回排序）
- **工程定位**：构建纯 Python 3.11 标准库驱动的增量倒排索引、多路融合检索与 SQLite WAL 世代切换系统，实现料斗档期变更与堵仓撤单下的低延迟一致性调度。
- **目标场景**：港口散货调度员接收散装水泥筒仓料斗装车档期增量流与含水露点遥测，在发生下料口结块堵仓或脉冲除尘器差压告警时即时生成撤单墓碑并回滚到健康世代视图。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `hopper_delta_intake` | 档期增量流解析、并查集标号归一、空值哨兵隔离与幂等去重 | `CLI intake` / `POST /api/intake` | `src/silo_hopper_index/hopper_delta_intake/service.py` | `tests/test_hopper_delta_intake.py` |
| `moisture_slot_idx` | 水泥标号、露点防潮等级、放灰流速倒排分段构建与重建 | `SiloDispatchPipeline.ingest_and_stage` | `src/silo_hopper_index/moisture_slot_idx/service.py` | `tests/test_moisture_slot_idx.py` |
| `clog_abort_revoker` | 堵仓/结块/除尘故障撤单墓碑与半开装车窗口 `[start, end)` 冲突判定 | `CLI clog` / `POST /api/clogs` | `src/silo_hopper_index/clog_abort_revoker/service.py` | `tests/test_clog_abort_revoker.py` |
| `spout_berth_search` | 词项倒排、效率向量与 IPS 纠偏三路 RRF 检索与档期过滤 | `CLI search` / `POST /api/search` | `src/silo_hopper_index/spout_berth_search/service.py` | `tests/test_spout_berth_search.py` |
| `silo_load_scorer` | Welford 在线标准化、批不变性评分与异常车辆 OOD 拒识 | `SiloDispatchPipeline.search_and_score` | `src/silo_hopper_index/silo_load_scorer/service.py` | `tests/test_silo_load_scorer.py` |
| `hopper_epoch_vault` | 世代指针切换/回滚、WAL `BEGIN IMMEDIATE` 乐观锁与 `config_hash` 传播 | `POST /api/epochs/commit` / `rollback` | `src/silo_hopper_index/hopper_epoch_vault/service.py` | `tests/test_hopper_epoch_vault.py` |
| `silo_index_ledger` | 发布/撤单/回滚凭证台账与 `os.replace` 原子 JSON 导出 | `POST /api/ledger/export` | `src/silo_hopper_index/silo_index_ledger/service.py` | `tests/test_silo_index_ledger.py` |
| `hopper_quality_eval` | Recall@K / MRR / NDCG@K 离线评测与空池/零正例状态归因 | `CLI eval` / `POST /api/eval` | `src/silo_hopper_index/hopper_quality_eval/service.py` | `tests/test_hopper_quality_eval.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 同一水泥标号多方言别名乱序到达 | 合并顺序不同导致规范代表元漂移 | 并查集按 `(标准标号优先级, 词典序)` 确定性挂接，保证输入乱序结果一致 | `src/silo_hopper_index/hopper_delta_intake/service.py` | `tests/test_hopper_delta_intake.py::TestHopperDeltaIntake::test_union_find_alias_order_invariance` |
| 相邻装车班次与堵仓窗边界重合 | 闭区间端点重合造成误拦截或时长重复计 | 全链路强制半开区间 `[start, end)` 校验与合并求交 | `src/silo_hopper_index/clog_abort_revoker/service.py` | `tests/test_clog_abort_revoker.py::TestClogAbortRevoker::test_half_open_adjacent_windows_non_overlapping` |
| 多路异构召回分数量纲悬殊与首屏偏置 | BM25 量纲放大淹没余弦分并打压尾部泊位 | 采用 RRF 秩次融合并引入 IPS 逆倾向加权纠偏 | `src/silo_hopper_index/spout_berth_search/service.py` | `tests/test_spout_berth_search.py::TestSpoutBerthSearch::test_rrf_ranking_invariant_to_lexical_score_scaling` |
| 高偏移遥测与零方差特征标准化 | 平方差公式抵消产生负数或常数列除零 | 单趟 Welford 递推并将 `eps` 置于 `sqrt(var + eps)` 内部 | `src/silo_hopper_index/silo_load_scorer/service.py` | `tests/test_silo_load_scorer.py::TestSiloLoadScorer::test_welford_large_offset_avoids_catastrophic_cancellation` |
| 混长短拼批推理与单条推理不一致 | 批内统计量污染单个罐车适配分 | 推理期锁定 Welford 冻结基线并逐条独立屏蔽填充槽位 | `src/silo_hopper_index/silo_load_scorer/service.py` | `tests/test_silo_load_scorer.py::TestSiloLoadScorer::test_batch_invariance_single_vs_mixed_padded_batch` |
| 并发提交或陈旧回滚覆盖当前世代 | 较早版本请求覆盖已切换的在线世代 | 在 SQLite WAL `BEGIN IMMEDIATE` 事务内校验单调 `version_seq` 并拒绝过期版本 | `src/silo_hopper_index/hopper_epoch_vault/service.py` | `tests/test_hopper_epoch_vault.py::TestHopperEpochVault::test_optimistic_lock_rejects_stale_commit_and_stale_rollback` |
| 策略参数更新后下游缓存陈旧复用 | 旧分段/查询缓存与新防潮阈值错位 | 变更 `config_hash` 后同步失效倒排分段、检索缓存与台账草案 | `src/silo_hopper_index/hopper_epoch_vault/service.py` | `tests/test_hopper_epoch_vault.py::TestHopperEpochVault::test_config_hash_propagation_invalidates_three_downstream_modules` |
| 全堵仓零正例或空召回池评测 | 计算 Recall/NDCG 发生 `0/0` 除零或指标虚高 | 显式区分 `EVAL_EMPTY_POOL` 与 `EVAL_NO_POSITIVES` 并剔除零正例宏平均分母 | `src/silo_hopper_index/hopper_quality_eval/service.py` | `tests/test_hopper_quality_eval.py::TestHopperQualityEval::test_zero_positive_ground_truth_excluded_from_macro_denominator` |

## 4. 核心一致性与工程不变式
- **世代单调与传播一致性**：`epoch_pointer.version_seq` 在 `BEGIN IMMEDIATE` 写事务内严格单调递增；任意策略配置变更生成新的 `config_hash` 并立即失效 `moisture_slot_idx`、`spout_berth_search` 与 `silo_index_ledger` 中的旧状态。
- **幂等重放与确定性输出**：相同 `event_id` 与负载摘要的增量消息重复到达时幂等跳过；相同 `event_id` 携带冲突负载时进入隔离区并给出错误码。所有排序与评估结果在单条与拼批模式下保持数值一致。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线自足运行，不依赖第三方机器学习框架、外网服务或外部数据库。
- 当前版本聚焦单港口作业区筒仓料斗档期调度索引，不包含 PLC 现场传感器硬件驱动通信协议。
