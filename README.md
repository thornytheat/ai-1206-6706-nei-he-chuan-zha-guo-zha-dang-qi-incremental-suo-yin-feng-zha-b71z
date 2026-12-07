> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 内河船闸过闸档期增量索引与封闸撤单回滚 (`barge_lock_index`)

面向航运调度中心的纯 Python 3.11 标准库后端检索与索引控制服务，用于接入内河船闸闸室吃水档期增量流、构建不可变吃水/水位网格倒排段、执行枯水封闸不可逆撤单墓碑过滤、提供多路倒排与水文向量 RRF 融合排闸检索、Welford 流式稳健打分与批不变性排序，以及基于 SQLite WAL 乐观锁和配置哈希传播的世代切换与撤单回滚凭证归档。

## 核心子系统

- `chamber_stream_in`: 闸室档期增量事件接入、并查集闸室别名规范化（如 `三号闸北室` 与 `LOCK-03-N` 等价归并）及序列号去重。
- `draft_grid_seg`: 水位与船舶吃水二维离散网格倒排段索引、不可变已提交历元段及 `config_hash` 感知查询缓存。
- `lowwater_revoke`: 枯水封闸撤单墓碑仓库，维护单调撤单历元，确保已封闸撤单的档期在索引合并与世代回滚中永不复活。
- `lock_berth_find`: 吃水网格倒排召回与水文特征余弦相似度的多路 RRF 秩融合检索，空池或全撤单时返回显式安全状态码而不发生零除。
- `stop_measure_ci`: 停测闸室带置信区间候选清单。维护观测时段版本账本（晚到补测按 `(闸室, 时段)` 修订当前版本，重查时排序与 CI 同步重算）；全零停测填充记录不计有效观测；按航段拓扑、距离半径、闸槛高差与水文相似度判定邻闸观测可借范围，借用证据经亲和度加权、方差膨胀与保守下移防止把浅水风险算低；查询时实时叠加枯水墓碑过滤，世代回滚后封闸撤单作废的观测永不重新参与打分。
- `transit_score_cal`: Welford 单趟在线均值/方差归一化（防大常数偏移抵消与零方差除零）、截断 IPS 曝光位置纠偏与严格 `batch=1` 批不变优先级打分。
- `lock_gen_switch`: 基于 SQLite WAL `BEGIN IMMEDIATE` 乐观版本锁与非递归 Tarjan 环检测的世代切换/回滚协调器，驱动 `config_hash` 联动失效下游缓存。
- `lock_audit_book`: 绑定 `config_hash` 的世代快照与枯水封闸撤单回滚凭证账本，提供 Decimal 最大余额配额守恒与原子化 JSON 导出。

## 快速运行

### 1. 运行全套单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 离线运行

```bash
PYTHONPATH=src python3 -m barge_lock_index.cli demo
PYTHONPATH=src python3 -m barge_lock_index.cli degraded
PYTHONPATH=src python3 -m barge_lock_index.cli stop-measure-demo
```

### 3. 启动 HTTP 服务与 Docker 部署

```bash
PYTHONPATH=src python3 -m barge_lock_index.server
```

或通过容器编排启动（映射宿主机端口 `19206` 至容器 `8000`）：

```bash
docker compose up --build
```

## HTTP 接口清单

- `GET /healthz` — 服务与 SQLite WAL 健康探针
- `GET /routes` — 已注册接口路由清单
- `POST /api/lock/delta` — 接入增量档期流并提交水位吃水网格段
- `POST /api/lock/revoke` — 发布枯水封闸撤单窗口并写入不可逆墓碑
- `POST /api/lock/gen/switch` — 乐观锁校验并切换至下一可排闸世代快照
- `POST /api/lock/gen/rollback` — 回滚世代快照、保留封闸撤单墓碑并生成回滚凭证
- `POST /api/lock/search` — 执行多路 RRF + IPS + Welford 批不变排闸档期检索（响应额外内嵌 `stop_measure_candidates` 置信区间清单）
- `POST /api/lock/observations` — 接入水位观测记录、停测窗口与航段拓扑；同踏实时段的晚到补测修订当前版本
- `POST /api/lock/stop-measure/search` — 返回带置信区间、借用范围裁决与浅水风险分级的停测闸室候选清单（别名 `/api/lock/stop-measure-candidates`）
- `GET /api/lock/book` — 查询世代状态、撤单回滚凭证并支持原子 JSON 导出
