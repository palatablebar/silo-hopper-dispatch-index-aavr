> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# silo_hopper_index · 散装水泥港口筒仓料斗装车档期增量索引与堵仓撤单回滚

面向港口散货调度员的散装水泥筒仓料斗装车档期增量索引引擎。基于 Python 3.11 纯标准库构建，提供增量摄入、含水防潮倒排分段、堵仓撤单墓碑校验、多路 RRF + IPS 纠偏检索、Welford 批不变性装车评分、SQLite WAL 世代切换与回滚，以及原子 JSON 凭证导出能力。

> 装车检索回执治理（`dispatch_receipt`）：每张检索回执都明确标注 **试排 `TRIAL`（试排）** 或 **已发布档期 `PUBLISHED`**，并写明所用 **世代 `epoch_id/generation`** 与 **防潮规则代次 `policy_version/config_hash`**。防潮规则更新后由系统对在途试排逐单做等级变化影响判定（哪些必须重算、哪些不受影响），受影响试排立即用新规则重算；交班前已核过的回执一旦作废，即进入 `VOID_PENDING_RESCHEDULE` 队列强制重排。未提交（`STAGED`）装车增量只存在于试排世代，绝不进入线上 `PUBLISHED` 召回；回滚为 `ROLLED_BACK` 的世代在规则重建/试排重算中被显式跳过，不会因防潮规则更新重新入榜。所有已发布回执落 SQLite，配合摄入事件/堵仓墓碑日志重放与 `rank_signature` 校验，服务中断恢复后已发布档期的召回名单与排序与中断前严格一致。

## 目录结构

- `src/silo_hopper_index/hopper_delta_intake/`：料斗装车档期增量流解析、并查集标号别名归一、空值哨兵与幂等去重
- `src/silo_hopper_index/moisture_slot_idx/`：水泥标号 / 露点防潮等级 / 放灰流速倒排增量索引段构建（含按世代隔离的快照重建）
- `src/silo_hopper_index/clog_abort_revoker/`：堵仓结块与除尘器故障撤单墓碑及半开装车窗口 `[start, end)` 校验
- `src/silo_hopper_index/spout_berth_search/`：倒排词项、装车效率向量与 IPS 位置纠偏三路 RRF 融合检索
- `src/silo_hopper_index/silo_load_scorer/`：Welford 在线稳健标准化、批不变性评分与异常车辆 OOD 拒识
- `src/silo_hopper_index/hopper_epoch_vault/`：料斗世代指针切换与回滚、SQLite WAL `BEGIN IMMEDIATE` 乐观锁与 `config_hash` 传播失效
- `src/silo_hopper_index/silo_index_ledger/`：发布 / 撤单 / 回滚凭证台账与 `os.replace` 原子 JSON 导出
- `src/silo_hopper_index/dispatch_receipt/`：装车检索回执（试排/已发布分轨、世代与规则代次署名）、试排生命周期（核过/作废/重排/交班）、规则更新系统影响判定、回执与事件日志持久化及中断恢复校验
- `src/silo_hopper_index/hopper_quality_eval/`：Recall@K / MRR / NDCG@K 离线评测探针
- `src/silo_hopper_index/wal_engine.py`、`pipeline.py`、`rest_server.py`、`cli.py`：WAL 存储引擎、流程编排、HTTP API 与 CLI 入口

## 快速运行

```bash
# 运行全部单元测试（零第三方依赖）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行正常业务流程演示
PYTHONPATH=src python3 -m silo_hopper_index.cli demo

# 运行脏数据、堵仓自动回滚与配置失效演示
PYTHONPATH=src python3 -m silo_hopper_index.cli degraded

# 运行试排/已发布回执、规则更新影响判定、作废重排、交班与中断恢复治理演示
PYTHONPATH=src python3 -m silo_hopper_index.cli trial-demo

# 启动 HTTP 服务（默认 0.0.0.0:8000，Docker Compose 映射 19408:8000）
PYTHONPATH=src python3 -m silo_hopper_index.cli serve --host 0.0.0.0 --port 8000
```

## HTTP 接口清单

- `GET /healthz`：服务健康检查与 WAL 世代状态
- `GET /routes`：查询已注册路由清单
- `GET /api/epochs`：查看当前世代指针与历史世代记录
- `POST /api/intake`：摄入装车档期增量事件并提交新世代（`auto_commit:false` 仅落 STAGED 试排世代）
- `POST /api/clogs`：登记堵仓结块 / 除尘故障撤单事件
- `POST /api/epochs/commit`：携带 `expected_version` 乐观锁提交世代
- `POST /api/epochs/rollback`：回滚至上一健康世代视图
- `POST /api/search`：执行多路 RRF 召回与装车适配评分，返回带 `stage=PUBLISHED`、`epoch_id/generation`、`policy_version/config_hash` 与 `rank_signature` 的已发布回执
- `GET /api/receipts`：查询回执（`stage=trial|published`、`trial_id`、`query_id`、`status`、`receipt_id` 过滤）
- `GET /api/trials`：列出试排档期及其生命周期状态
- `POST /api/trials`：创建试排并生成 `stage=TRIAL` 回执（可指定 `trial_id`、`epoch_id` 绑定 STAGED 世代）
- `POST /api/trials/review`：登记交班前核过（`trial_id`、`reviewer`）
- `POST /api/trials/void`：作废已核过的试排回执并进入待重排队列
- `POST /api/trials/reschedule`：重排指定试排或全部待重算/待重排试排
- `POST /api/shift/handover`：交班清扫，自动重排所有到期试排（`auto_reschedule:false` 仅出报告）
- `POST /api/policy/update`：应用防潮规则补丁（或完整 `policy` 文档），返回系统逐单影响判定与已重算回执
- `POST /api/recover`：中断恢复，重放日志并逐单校验已发布回执的名单与排序签名
- `POST /api/eval`：执行 Recall@K / MRR / NDCG@K 离线评测
- `POST /api/ledger/export`：原子导出台账凭证 JSON 文件

## 试排治理不变式（与 `docs/SPEC.md` 第 5 节对应）

1. 每张回执都带 `stage`（`TRIAL`/`PUBLISHED`）、中文 `stage_label`、`epoch_id`/`generation` 与防潮规则代次 `policy_version`/`config_hash`。
2. 防潮规则更新立即切换在线策略并按世代隔离重建索引段；试排新查询一律使用最新规则。
3. 规则更新时系统对比每个试排候选在新旧规则下的防潮等级（及 RRF 配置），仅对受影响试排给出 `RECOMPUTE_MOISTURE_TIER_CHANGE` / `RECOMPUTE_RANKING_CONFIG_CHANGE` 判定并重算；无影响试排保留原回执。
4. 只有指针指向且数据库状态为 `COMMITTED` 的世代可服务 `/api/search`；`STAGED` 增量仅能通过显式试排通道访问。
5. `ROLLED_BACK` 世代不参与规则重建、试排影响重算或新试排绑定（HTTP 返回 409）。
6. 已发布回执与摄入/墓碑日志持久化在同一 SQLite WAL；新进程构造时自动重放，`/api/recover` 用 `rank_signature` 逐单比对，保证恢复后名单与排序与中断前一致。
