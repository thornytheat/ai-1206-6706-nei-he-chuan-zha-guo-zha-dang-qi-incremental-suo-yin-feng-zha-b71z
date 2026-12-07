# 内河船闸过闸档期增量索引与封闸撤单回滚 技术规格说明书

## 1. 数据契约与持久化结构

### 1.1 时间区间与单位约定
- 所有时间字段统一使用 ISO-8601 字符串（支持 `Z`、`+08:00` 或显式时区偏移），入库与索引阶段解析为 UTC 整数秒 `[start_epoch, end_epoch)`。
- **半开区间规则**：有效档期必须满足 `start_epoch < end_epoch`；点查询时刻 `t` 命中条件为 `start_epoch <= t < end_epoch`；两区间 `[a0, a1)` 与 `[b0, b1)` 冲突判定为 `a0 < b1 and b0 < a1`，端点相等不冲突。
- 吃水深度与水位单位统一为米（`m`），网格离散步长在 `configs/draft_grid_policy.json` 中通过 `Decimal` 字符串定义（默认 `water_level_step_m = 0.50`、`draft_step_m = 0.25`）。

### 1.2 SQLite WAL 核心表结构
- `lock_gen_state`：`id=1` 单行状态表，包含 `active_gen_id`、`active_gen_version`（单调递增整数）、`config_hash`、`updated_at_utc`。写操作均在 `BEGIN IMMEDIATE` 事务内执行 `WHERE id = 1 AND active_gen_version = ?` 乐观锁更新。
- `chamber_alias_map`：记录 `(alias_raw -> canonical_id)` 并查集映射，标准编码优先匹配 `^LOCK-\d{2}-[NSWE]$`，无标准编码时按规范化字符串字典序最小者作为代表元。
- `chamber_deltas`：以 `(canonical_id, seq_no)` 为联合主键去重存储增量档期与水文特征向量。
- `revoked_tombstones`：存储不可逆枯水封闸撤单墓碑 `(tombstone_id, canonical_id, start_epoch, end_epoch, revoke_epoch, slot_id, reason)`。
- `generation_snapshots`：保存不可变世代快照及父世代指针与 `config_hash`。
- `rollback_vouchers`：保存每次世代切换或回滚的凭证 JSON、撤单数量及 `config_hash` 绑定签名。

## 2. 核心算法与数值容限

### 2.1 水位吃水网格倒排段与多路 RRF 检索
- 水位网格单元 `w_cell = floor((water_level_m - min_water_level_m) / water_level_step_m)`；吃水余量 `margin_m = chamber_max_draft_m - vessel_draft_m`。
- 召回路径 A（吃水网格倒排）：基于档期有效余量与水位贴合度产出候选有序列表 `R_grid`。
- 召回路径 B（水文向量余弦）：计算查询船舶 8 维水文特征向量 `q` 与档期向量 `v` 的余弦相似度：
  `cos(q, v) = dot(q, v) / (||q||_2 * ||v||_2)`（任一向量范数 `<= 1e-12` 时安全返回 `0.0`）。
- RRF 秩融合得分：
  `RRF(d) = w_grid / (k + rank_grid(d)) + w_hydro / (k + rank_hydro(d))`，默认 `k = 60`。
- **空池与零正例处理**：当候选池为空或所有命中均被墓碑拦截时，返回 `status_code = "EMPTY_CANDIDATE_POOL"` 或 `"ALL_CANDIDATES_REVOKED"`，评估指标 `precision_at_k`、`recall_at_k`、`ndcg_at_k` 置为 `None`，`zero_division_guarded = True`。

### 2.2 Welford 在线归一化、IPS 纠偏与批不变性
- Welford 单趟在线统计更新：
  `delta = x - mean_k`, `mean_{k+1} = mean_k + delta / (k + 1)`, `delta2 = x - mean_{k+1}`, `M2_{k+1} = M2_k + delta * delta2`。
- 样本方差 `var = M2 / max(count - 1, 1)`，标准化变换 `z = (x - mean) / sqrt(var + eps)`，默认 `eps = 1e-12`，防止常数特征除零或大常数偏移下发生灾难性抵消。
- IPS 曝光位置纠偏权重：`w_ips(pos) = 1.0 / max(propensity(pos), ips_propensity_floor)`，默认 `ips_propensity_floor = 0.15`。
- **批不变性容限**：给定冻结的 `WelfordStats` 与有效掩码 `valid_mask`，`batch = 1` 单条推理与 `batch = N`（含任意无效填充行）逐有效样本的优先级得分最大绝对误差 `< 1e-9`。

### 2.3 配置指纹与 DAG 环检测
- 配置哈希：`config_hash = sha256(json.dumps(normalized_config, sort_keys=True, separators=(",", ":")))`。
- 阶段依赖图环检测：采用迭代式非递归 Tarjan 强连通分量（SCC）算法，检测任意 `|SCC| > 1` 或自环边并抛出 `ERR_CYCLE_DETECTED`。

## 3. 结构化错误码表
| 错误码 | 触发条件 | HTTP 状态码 |
|---|---|---|
| `ERR_BAD_PAYLOAD` | 请求体非合法 JSON、缺少必填字段或类型越界 | `400` |
| `ERR_INVALID_INTERVAL` | 档期或封闸时间窗格式非法或 `start_epoch >= end_epoch` | `400` |
| `ERR_STALE_GEN_VERSION` | `expected_gen_version` 与当前 `active_gen_version` 不一致 | `400` |
| `ERR_CYCLE_DETECTED` | 世代阶段依赖图存在环路或自依赖 | `400` |
| `ERR_REVOKED_SLOT` | 尝试恢复或激活已被枯水墓碑封禁的档期 | `400` |
| `ERR_CONFIG_CONFLICT` | 回滚目标世代不存在或配置指纹绑定校验失败 | `400` |
| `ERR_STORAGE_READONLY` | SQLite 数据库路径或原子 JSON 导出目标不可写/父路径非目录 | `400` |
