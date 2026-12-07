# 内河船闸过闸档期增量索引与封闸撤单回滚 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐（内河航运船闸排闸档期检索与索引控制）
- 工程定位：纯 Python 3.11 标准库实现的内河船闸吃水档期增量索引、枯水封闸撤单墓碑过滤、多路 RRF 融合排闸检索与 SQLite WAL 世代回滚服务，保障可排闸世代快照与撤单回滚凭证在并发写入、脏数据与配置变更下的强一致性。
- 目标场景：航运调度中心运行工程师与搜推索引值班系统在正常过闸调度与枯水突发封闸场景下的档期增量接入、多路召回排序、世代发布切换与回滚审计。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `chamber_stream_in` | 闸室档期增量流接入、并查集别名归并及 seq 去重 | `CLI ingest` / `POST /api/lock/delta` | `src/barge_lock_index/chamber_stream_in/...` | `tests/test_chamber_stream_in.py` |
| `draft_grid_seg` | 水位/吃水网格倒排段、不可变历元提交与配置哈希缓存 | `POST /api/lock/delta` / `POST /api/lock/search` | `src/barge_lock_index/draft_grid_seg/...` | `tests/test_draft_grid_seg.py` |
| `lowwater_revoke` | 枯水封闸撤单墓碑存储与单调防复活过滤 | `CLI revoke` / `POST /api/lock/revoke` | `src/barge_lock_index/lowwater_revoke/...` | `tests/test_lowwater_revoke.py` |
| `lock_berth_find` | 吃水网格倒排 + 水文向量余弦多路 RRF 检索与空池保护 | `CLI search` / `POST /api/lock/search` | `src/barge_lock_index/lock_berth_find/...` | `tests/test_lock_berth_find.py` |
| `stop_measure_ci` | 停测闸室带置信区间候选、全零填充无效化、时段修订重算、邻闸借用范围裁决与保守浅水风险排档、墓碑实时过滤 | `CLI stop-measure-demo` / `POST /api/lock/observations` / `POST /api/lock/stop-measure/search` | `src/barge_lock_index/stop_measure_ci/...` | `tests/test_stop_measure_ci.py` |
| `transit_score_cal` | Welford 在线特征标准化、IPS 纠偏与批不变优先级打分 | `CLI search` / `POST /api/lock/search` | `src/barge_lock_index/transit_score_cal/...` | `tests/test_transit_score_cal.py` |
| `lock_gen_switch` | WAL 乐观锁世代切换、Tarjan 环检测与 `config_hash` 传播 | `CLI switch` / `CLI rollback` / `POST /api/lock/gen/*` | `src/barge_lock_index/lock_gen_switch/...` | `tests/test_lock_gen_switch.py` |
| `lock_audit_book` | 世代快照与撤单回滚凭证账本、Decimal 守恒及原子 JSON 导出 | `GET /api/lock/book` | `src/barge_lock_index/lock_audit_book/...` | `tests/test_lock_audit_book.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 闸室别名多序混合输入 | 合并顺序不同导致规范闸室 ID 漂移、seq 去重漏判 | 路径压缩并查集按标准编码模式优先与字典序确定代表元 | `src/barge_lock_index/chamber_stream_in/alias_union_find.py` | `tests/test_chamber_stream_in.py::TestChamberStreamIn::test_alias_union_find_order_invariance` |
| 跨时区相邻档期与封闸窗口 | 闭区间端点重算或漏封相邻正常档期 | 统一归一 UTC 秒并强制 `[start, end)` 半开区间重叠判定 | `src/barge_lock_index/core/lock_wal_store.py` | `tests/test_draft_grid_seg.py::TestDraftGridSeg::test_half_open_utc_slot_boundaries` |
| 多调度台并发切换或回滚世代 | 陈旧版本覆盖当前生效世代快照 | SQLite `BEGIN IMMEDIATE` 事务内校验 `active_gen_version` 乐观锁 | `src/barge_lock_index/lock_gen_switch/generation_coordinator.py` | `tests/test_lock_gen_switch.py::TestLockGenSwitch::test_stale_generation_switch_rejected_by_optimistic_lock` |
| 极端大偏移特征与零方差特征 | 方差计算灾难性抵消出负开方或常数特征除零 | 单趟 Welford 在线累加均值与 `M2`，分母使用 `sqrt(var + eps)` | `src/barge_lock_index/transit_score_cal/welford_scorer.py` | `tests/test_transit_score_cal.py::TestTransitScoreCal::test_welford_large_offset_no_catastrophic_cancellation` |
| 全封闸或超深吃水导致空候选池 | 检索打分或评估指标出现 `0/0` 异常或假高准确率 | 返回 `EMPTY_CANDIDATE_POOL` / `ALL_CANDIDATES_REVOKED` 状态码与 `None` 指标 | `src/barge_lock_index/lock_berth_find/rrf_berth_finder.py` | `tests/test_lock_berth_find.py::TestLockBerthFind::test_empty_pool_and_zero_positives_return_safe_status` |
| 多路异构召回尺度差异与曝光偏置 | 倒排原始分放大千倍垄断排序，尾部高质闸室被淹没 | 使用对单调倍率不变的 RRF 秩融合与带裁剪下限的 IPS 纠偏 | `src/barge_lock_index/lock_berth_find/rrf_berth_finder.py` | `tests/test_lock_berth_find.py::TestLockBerthFind::test_rrf_invariant_to_raw_score_scaling` |
| 混长短拼批打分与配置变更陈旧缓存 | 填充行污染有效样本统计，旧 `config_hash` 缓存被误复用 | 锁定参考统计量与严格有效掩码，并经中心注册表跨模块失效缓存 | `src/barge_lock_index/core/lock_wal_store.py` | `tests/test_transit_score_cal.py::TestTransitScoreCal::test_batch_invariance_single_vs_padded_batch` |
| 停测全零填充、邻闸借测低估浅水、补测修订与回滚复活 | 全零记录被当成观测；深邻闸水位拉低风险；修订后排序/CI 陈旧；回滚后撤单观测重新打分 | 全零记录显式判无效；按航段/半径/闸槛/水文相似度裁决借用范围并对借用证据膨胀方差、下移保守界；时段键版本修订后每次重查重算排序与 CI；观测查询实时叠加单调墓碑过滤 | `src/barge_lock_index/stop_measure_ci/` | `tests/test_stop_measure_ci.py` |

## 4. 核心一致性与工程不变式
- **版本单调与撤单不可复活不变式**：`active_gen_version` 与 `revoke_epoch` 均在 SQLite WAL 事务内严格单调递增；任何世代切换或回滚均需先经过 `lowwater_revoke` 墓碑核验，已撤单档期在目标回滚世代中也禁止恢复可排闸状态。
- **配置指纹传播一致性**：策略与排序参数经规范 JSON 序列化计算 SHA-256 `config_hash`，在世代切换或回滚时同步写入 `draft_grid_seg`、`lock_berth_find` 与 `lock_audit_book` 缓存失效屏障，禁止跨配置复用陈旧中间结果。
- **批不变性与配额守恒**：使用固定参考 `WelfordStats` 与掩码隔离时，`batch=1` 与 `batch=N`（含无效填充位）的逐样本优先级打分误差 `< 1e-9`；账本配额分配经 `Decimal` 最大余额法量化，分配总和严格等于可用总档期数。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线自足运行，不依赖第三方 Web 框架、向量数据库或外部模型权重。
- 已知非目标范围：不包含船闸 PLC 硬件闸门控制指令下发、分布式多节点 Raft 共识及前端图形化调度界面。
