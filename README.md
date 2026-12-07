> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# silo_hopper_index · 散装水泥港口筒仓料斗装车档期增量索引与堵仓撤单回滚

面向港口散货调度员的散装水泥筒仓料斗装车档期增量索引引擎。基于 Python 3.11 纯标准库构建，提供增量摄入、含水防潮倒排分段、堵仓撤单墓碑校验、多路 RRF + IPS 纠偏检索、Welford 批不变性装车评分、SQLite WAL 世代切换与回滚，以及原子 JSON 凭证导出能力。

## 目录结构

- `src/silo_hopper_index/hopper_delta_intake/`：料斗装车档期增量流解析、并查集标号别名归一、空值哨兵与幂等去重
- `src/silo_hopper_index/moisture_slot_idx/`：水泥标号 / 露点防潮等级 / 放灰流速倒排增量索引段构建
- `src/silo_hopper_index/clog_abort_revoker/`：堵仓结块与除尘器故障撤单墓碑及半开装车窗口 `[start, end)` 校验
- `src/silo_hopper_index/spout_berth_search/`：倒排词项、装车效率向量与 IPS 位置纠偏三路 RRF 融合检索
- `src/silo_hopper_index/silo_load_scorer/`：Welford 在线稳健标准化、批不变性评分与异常车辆 OOD 拒识
- `src/silo_hopper_index/hopper_epoch_vault/`：料斗世代指针切换与回滚、SQLite WAL `BEGIN IMMEDIATE` 乐观锁与 `config_hash` 传播失效
- `src/silo_hopper_index/silo_index_ledger/`：发布 / 撤单 / 回滚凭证台账与 `os.replace` 原子 JSON 导出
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

# 启动 HTTP 服务（默认 0.0.0.0:8000，Docker Compose 映射 19408:8000）
PYTHONPATH=src python3 -m silo_hopper_index.cli serve --host 0.0.0.0 --port 8000
```

## HTTP 接口清单

- `GET /healthz`：服务健康检查与 WAL 世代状态
- `GET /routes`：查询已注册路由清单
- `GET /api/epochs`：查看当前世代指针与历史世代记录
- `POST /api/intake`：摄入装车档期增量事件并提交新世代
- `POST /api/clogs`：登记堵仓结块 / 除尘故障撤单事件
- `POST /api/epochs/commit`：携带 `expected_version` 乐观锁提交世代
- `POST /api/epochs/rollback`：回滚至上一健康世代视图
- `POST /api/search`：执行多路 RRF 召回与装车适配评分
- `POST /api/eval`：执行 Recall@K / MRR / NDCG@K 离线评测
- `POST /api/ledger/export`：原子导出台账凭证 JSON 文件
