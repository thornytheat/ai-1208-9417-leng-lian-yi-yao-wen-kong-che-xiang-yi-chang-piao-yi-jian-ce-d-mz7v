# 接口与运行规约

## 1. 数据契约规范

### 1.1 探头读数输入字段

每条车厢探头读数包含以下字段：

| 字段名 | 类型 | 说明 |
| --- | --- | --- |
| `reading_id` | string | 读数全局唯一标识，用于幂等去重与撤回定位 |
| `shipment_id` | string | 冷链运输车次编号 |
| `lane_id` | string | 运输干线编号（如 `LANE-SH-BJ-VAX`） |
| `probe_id` | string | 车厢探头编号 |
| `event_ts` | string / number | 采样时间，支持带时区 ISO-8601 或 UTC Unix 毫秒/秒 |
| `value` | number / string / null | 温度读数；`null` 或空串归为缺失，显式 `0.0` 归为有效零度 |
| `unit` | string | 温标标识：`C`、`F` 或 `K`（大小写不敏感） |
| `zone_profile` | string | 温区配置：`VACCINE_2_8C`、`FROZEN_M20C`、`ULTRA_COLD_M70C`、`AMBIENT_15_25C` |
| `fault_code` | string / null | 可选硬件故障码；非空时标记为探头故障 |

### 1.2 裁决等级说明

| 裁决结果 | 业务含义 | 后续动作 |
| --- | --- | --- |
| `RELEASE` | 温控在合规区间内且漂移与风险均低于告警线 | 允许签收放行 |
| `QUARANTINE_HOLD` | 检测到中等漂移、基线版本不一致或可疑温控波动 | 暂扣冷库隔离留观，等待复核 |
| `RECALL_INSPECT` | 确认硬超温、严重域外异常或高风险热失控漂移 | 触发质量召回与批次复检 |

### 1.3 常见错误码

- `INVALID_TIMESTAMP`: 时间戳无法解析为有效 UTC 时间
- `DUPLICATE_READING`: 重复上报的 `reading_id`（已幂等忽略）
- `UNIT_CONTAMINATION`: 声明温标与物理量级或历史探头温标严重冲突
- `UNKNOWN_ZONE_PROFILE`: 未登记的冷藏车厢温区配置
- `STALE_BASELINE_VERSION`: 上游模块携带的基线版本号与当前激活基线不一致
- `OPTIMISTIC_LOCK_CONFLICT`: 更新干线基线时修订号与存储层当前值不匹配
- `BASELINE_NOT_FOUND`: 请求的干线基线或目标回滚版本不存在
- `READING_NOT_FOUND`: 请求撤回的读数记录不存在

## 2. HTTP API 规范

服务默认监听 `0.0.0.0:8000`（容器映射宿主机端口 `18316`），所有请求与响应均采用 UTF-8 JSON 格式：

1. `GET /healthz`: 返回 `200 OK`，包含服务状态、数据库模式（WAL）与数据目录路径。
2. `GET /routes`: 返回 `200 OK`，列出全部已注册路由与支持方法。
3. `POST /api/v1/lane-baselines`:
   - `action="publish"`（默认）：创建或升级干线基线，需校验 `expected_revision`。
   - `action="rollback"`：将干线回滚至指定 `target_version`，同时失效旧裁决。
4. `POST /api/v1/shipments/<shipment_id>/readings`: 批量上报探头读数并同步返回最新放行裁决（响应额外包含 `receiving` 收货签收裁决）。
5. `POST /api/v1/shipments/<shipment_id>/retract`: 撤回指定 `reading_id` 并返回重算后的最新裁决与撤回审计信息（同时重算收货裁决）。
6. `GET /api/v1/shipments/<shipment_id>/verdict`: 查询车次最新有效裁决及历史失效裁决摘要、撤回审计、收货裁决台账与粘性越界证据。
7. `POST /api/v1/shipments/<shipment_id>/receiving`: 收货签收裁决，沿用既有车次温控评估并叠加覆盖/粘性证据/有界等待状态机；可选时间参数 `as_of_ms`、`opened_at_ms`、`deadline_ms`、`wait_max_ms`、`trip_start_ms`、`trip_end_ms`、`cadence_ms`。裁决取值 `SIGN_OFF` / `WAITING_SUPPLEMENT` / `HOLD_OBSERVATION` / `RECALL_INSPECT`。
8. `GET /api/v1/ledger/reconcile`: 核对 SQLite 台账各表计数、裁决链、收货序号连续性、证据源与撤回审计，返回 `ledger_checksum` 与 `mismatches`。
9. `POST /api/v1/replay`: 回放收货场景清单；`mode` 为 `sequential`、`concurrent` 或 `compare`（后者输出顺序/并发耗时与峰值内存比值及 2× 预算结论），请求体可内联 `manifest`、给 `manifest_path` 或 `synthetic_cases`。

## 3. CLI 子命令规约

- `demo`: 加载内置冷链样例场景，执行多温标混流接入、低样本干线评估、基线回滚与迟到撤回重算，输出 JSON 报告。
- `bench --items <N>`: 运行可配置规模的冷链监测压测，采集总耗时、吞吐率、P95 延迟与峰值内存，输出 JSON 报告。
- `fuzz --seed <S> --rounds <R>`: 运行多温标一致性、乱序分块不变性、迟到撤回重算与极端温度边界的综合校验，输出 JSON 报告。
- `receive --shipment <ID>`: 对已入库车次执行收货签收裁决，输出 `SIGN_OFF` / `WAITING_SUPPLEMENT` / `HOLD_OBSERVATION` / `RECALL_INSPECT` 及覆盖、断档、振荡、粘性证据明细；支持 `--as-of-ms`、`--opened-at-ms`、`--deadline-ms`、`--wait-max-ms`、`--trip-start-ms`、`--trip-end-ms`、`--cadence-ms`。
- `replay`（别名 `fault-replay`）`[--manifest <P>] [--mode compare|sequential|concurrent] [--workers <W>] [--synthetic-cases <N>]`: 回放 `fixtures/receiving_scenarios.json`（或自定义清单/合成负载），执行注入、撤回与检查点断言，落台账并自动核对；`compare` 输出并发相对顺序原版的耗时/峰值内存比值，二者均须 ≤ 配置倍数（默认 2.0）。
- `reconcile [--manifest <P>]`: 核对台账与清单，输出计数、校验和与不一致项；全部一致时退出码 0。
- `serve --host <H> --port <P>`: 启动多线程 HTTP 服务。

### 3.1 收货裁决业务不变量

- 冷机反复启停、箱温贴上下限来回摆动时，`thermal_drift` 报告必须包含 `oscillation_detected=true` 且严重度至少 `WARNING`，收货门给出 `COMPRESSOR_CYCLING_OSCILLATION_WARNING` 留观依据。
- 晚到记录坐实的长时越界（默认持续 ≥ 30 分钟）写入 `excursion_evidence` 且为 `ACTIVE`；其后密集合规补报不得使收货裁决回到 `SIGN_OFF`，除非证据源全部被撤回并对账吊销。
- 撤回断报旁的错读后，时间轴上的无证据区间仍为 `CoverageGap(material=true)`；覆盖不足或存在实质断档且等待窗口已耗尽时裁决为 `HOLD_OBSERVATION`，不得按正常放行。
- 卸货等待为有界窗口（默认 10 分钟）：窗口内缺证返回 `WAITING_SUPPLEMENT` 与 `wait_remaining_ms`；超时转 `HOLD_OBSERVATION`；补报使覆盖与安全门恢复后，新裁决为 `SIGN_OFF` 且过渡标记含 `RESUME_SIGN_OFF`。
- 并发回放的墙钟耗时与 tracemalloc 峰值内存相对顺序原版的比值均不得超过 2.0；每次回放后台账 `reconcile` 必须 `ok=true`。
