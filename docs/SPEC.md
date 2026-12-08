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
4. `POST /api/v1/shipments/<shipment_id>/readings`: 批量上报探头读数并同步返回最新放行裁决。
5. `POST /api/v1/shipments/<shipment_id>/retract`: 撤回指定 `reading_id` 并返回重算后的最新裁决与撤回审计信息。
6. `GET /api/v1/shipments/<shipment_id>/verdict`: 查询车次最新有效裁决及历史失效裁决摘要。

## 3. CLI 子命令规约

- `demo`: 加载内置冷链样例场景，执行多温标混流接入、低样本干线评估、基线回滚与迟到撤回重算，输出 JSON 报告。
- `bench --items <N>`: 运行可配置规模的冷链监测压测，采集总耗时、吞吐率、P95 延迟与峰值内存，输出 JSON 报告。
- `fuzz --seed <S> --rounds <R>`: 运行多温标一致性、乱序分块不变性、迟到撤回重算与极端温度边界的综合校验，输出 JSON 报告。
- `serve --host <H> --port <P>`: 启动多线程 HTTP 服务。
