> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# ColdChain Drift Guard

冷链医药温控车厢异常漂移监测与低样本线路平滑裁决服务（Python 3.11 标准库实现）。

## 项目背景

生物医药冷链运输车厢通常部署多组不同厂商的温度探头，上报记录跨越摄氏、华氏与开尔文温标，且常伴随跨时区传输、隧道信号中断导致的迟到回传、探头校准后的数据撤回，以及高流量成熟干线与刚开通的低样本干线混合运行。本服务负责在单机标准库环境下对冷藏车厢温度流进行统一接入、量纲对齐、在线统计、低样本线路平滑、漂移检测与合规放行裁决，并将基线版本与裁决审计落盘至 SQLite WAL。

## 目录结构

- `src/coldchain_drift_guard/probe_intake/`: 探头时序接入、UTC 对齐、迟到/乱序水位线管理与缺失/零度/故障三态判定
- `src/coldchain_drift_guard/stream_stats/`: 单遍在线矩估计与分块合并统计
- `src/coldchain_drift_guard/unit_harmonizer/`: C/F/K 温标换算、温区归一化与混标污染隔离
- `src/coldchain_drift_guard/lane_empbayes/`: 干线先验融合与低样本线路平滑估计
- `src/coldchain_drift_guard/excursion_prob/`: 超温概率校准与异常车厢域外标记
- `src/coldchain_drift_guard/thermal_drift/`: 滑动窗口热漂移检测与因果时序校验
- `src/coldchain_drift_guard/release_policy/`: 放行 / 隔离留观 / 召回复核裁决引擎
- `src/coldchain_drift_guard/receiving_gate/`: 收货签收裁决门（时间轴覆盖/断报缺证、冷机启停振荡预警、长时越界粘性证据、有界等待→留观/恢复签收状态机、顺序/并发回放与 2× 性能预算）
- `src/coldchain_drift_guard/fleet_ledger/`: SQLite WAL 基线版本库、乐观锁、撤回审计、幂等裁决、收货裁决/越界证据台账、台账核对与压测/变异校验工具
- `src/coldchain_drift_guard/runtime.py`: 端到端业务编排器与跨模块基线版本传播
- `src/coldchain_drift_guard/cli.py`: 命令行入口（`demo` / `bench` / `fuzz` / `receive` / `replay`（别名 `fault-replay`）/ `reconcile` / `serve`）
- `src/coldchain_drift_guard/server.py`: 内置多线程 HTTP API 服务
- `fixtures/receiving_scenarios.json`: 收货签收四大叙事场景（振荡贴边、晚到长时越界+密集合规补报、断报旁错读撤回、有界等待后恢复签收）与清洁对照

## 快速运行

### 本地命令行

```bash
PYTHONPATH=src python3 -m coldchain_drift_guard.cli demo
PYTHONPATH=src python3 -m coldchain_drift_guard.cli bench --items 1500
PYTHONPATH=src python3 -m coldchain_drift_guard.cli fuzz --seed 42
PYTHONPATH=src python3 -m coldchain_drift_guard.cli serve --host 127.0.0.1 --port 8000

# 收货签收：回放四大叙事场景，顺序 vs 并发并校验耗时/峰值内存 ≤ 原版 2 倍，输出台账核对
PYTHONPATH=src python3 -m coldchain_drift_guard.cli replay --mode compare --workers 4
# 仅顺序回放内置场景并把台账落到指定目录，随后核对台账
PYTHONPATH=src python3 -m coldchain_drift_guard.cli --data-dir ./tmp/rcv replay --mode sequential
PYTHONPATH=src python3 -m coldchain_drift_guard.cli --data-dir ./tmp/rcv reconcile \
  --manifest fixtures/receiving_scenarios.json
# 对已入库车次直接给出收货签收裁决（可传裁决时钟/卸货窗口/补报等待上限/采样节奏）
PYTHONPATH=src python3 -m coldchain_drift_guard.cli receive --shipment SHP-RCV-GAP-03 \
  --as-of-ms 1773136200000 --opened-at-ms 1773135600000 --deadline-ms 1773136200000 \
  --trip-start-ms 1773129600000 --trip-end-ms 1773135600000 --cadence-ms 300000
```

### 收货签收裁决语义（receiving_gate）

收货环节**沿用既有车次温控评估**（接入→量纲对齐→在线统计→低样本平滑→超温校准→热漂移→`release_policy`），在其上增加收货门裁决：

| 裁决 | 含义 | 触发要点 |
| --- | --- | --- |
| `SIGN_OFF` | 证据完整且全部安全门通过，允许签收 | 覆盖达标、无粘性越界、基裁决 `RELEASE`、无振荡预警 |
| `WAITING_SUPPLEMENT` | 卸货有界等待窗口内存在缺证时段，等待补报 | `as_of < opened_at + wait_max_ms` 且覆盖不足/断档 |
| `HOLD_OBSERVATION` | 暂扣留观 | 冷机启停贴边振荡预警；晚到记录坐实的长时越界**粘性证据**；基裁决 `QUARANTINE_HOLD`；等待超时后仍有缺证时段；撤回旁侧错读后断档仍无证据 |
| `RECALL_INSPECT` | 召回复检 | 基裁决确认硬超温/严重 OOD（最高优先级，不等补报） |

关键保证：

1. **振荡预警**：`thermal_drift` 新增压缩机启停签名（方向反转次数、贴边点数、归一化摆幅），即使每个采样点都在区间内、PSI/CUSUM 被全正常保护抑制，贴上下限来回摆动仍至少判 `WARNING`。
2. **粘性越界台账**：时长 ≥ `long_excursion_min_duration_ms`（默认 30 分钟）的越界区间写入 `excursion_evidence` 表；之后密集合规补报只重算聚合统计，不能删除/冲淡留观依据；仅当全部源读数被撤回时才随撤回对账吊销。
3. **缺证不等于正常**：按合同采样节奏把每个可用测量展开为覆盖半宽，合并覆盖区间后的补集即`CoverageGap`；撤回断报旁的错读只会让该时段重新成为无证据区间，覆盖门仍判留观。
4. **有界等待与恢复**：等待上限默认 10 分钟（`configs/profile.json: receiving.receiving_wait_max_ms`）；窗口内返回 `WAITING_SUPPLEMENT` 与剩余等待毫秒，超时缺证转 `HOLD_OBSERVATION`；补报补齐后新裁决可转 `SIGN_OFF` 并记录 `RESUME_SIGN_OFF` 过渡，全部裁决按车次单调序号落 `receiving_decisions` 表。
5. **并发回放与台账核对**：`ReplayEngine` 以有界线程池并发回放互不相同的车次案例，共享同一 WAL 台账（接入与台账均加锁）；`replay --mode compare` 分别跑顺序原版与并发版，报告 `elapsed_time`/`peak_memory` 比值与 2× 预算结论。`reconcile`（或 `GET /api/v1/ledger/reconcile`）核对六张表计数、裁决链、序号连续性、证据源、撤回审计、清单读数集合与检查点裁决，并给出确定性 `ledger_checksum`。

### 单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### Docker Compose 启动

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18316/healthz
curl -fsS http://127.0.0.1:18316/routes
```

## HTTP 接口一览

- `GET /healthz`: 健康检查与数据目录状态
- `GET /routes`: 可用路由与版本清单
- `POST /api/v1/lane-baselines`: 发布、更新（带乐观锁）或回滚干线热基线版本
- `POST /api/v1/shipments/<id>/readings`: 上报车厢多探头温度批次并触发裁决（响应同时含车次 `persisted_verdict` 与 `receiving` 收货裁决）
- `POST /api/v1/shipments/<id>/retract`: 撤回错误探头记录并使过期裁决失效重算（含收货裁决重算）
- `GET /api/v1/shipments/<id>/verdict`: 查询当前有效裁决、基线版本、撤回审计、收货裁决台账与越界证据
- `POST /api/v1/shipments/<id>/receiving`: 收货签收裁决（可传 `as_of_ms`/`opened_at_ms`/`deadline_ms`/`wait_max_ms`/`trip_start_ms`/`trip_end_ms`/`cadence_ms`）
- `GET /api/v1/ledger/reconcile`: 台账计数、裁决链/序号/证据一致性与确定性校验和核对
- `POST /api/v1/replay`: 运行回放清单（`mode=sequential|concurrent|compare`，可内联 `manifest`、`manifest_path` 或 `synthetic_cases`）
