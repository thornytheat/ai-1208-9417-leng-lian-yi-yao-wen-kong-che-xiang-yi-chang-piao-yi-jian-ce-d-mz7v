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
- `src/coldchain_drift_guard/fleet_ledger/`: SQLite WAL 基线版本库、乐观锁、撤回审计、幂等裁决与压测/变异校验工具
- `src/coldchain_drift_guard/runtime.py`: 端到端业务编排器与跨模块基线版本传播
- `src/coldchain_drift_guard/cli.py`: 命令行入口（`demo` / `bench` / `fuzz` / `serve`）
- `src/coldchain_drift_guard/server.py`: 内置多线程 HTTP API 服务

## 快速运行

### 本地命令行

```bash
PYTHONPATH=src python3 -m coldchain_drift_guard.cli demo
PYTHONPATH=src python3 -m coldchain_drift_guard.cli bench --items 1500
PYTHONPATH=src python3 -m coldchain_drift_guard.cli fuzz --seed 42
PYTHONPATH=src python3 -m coldchain_drift_guard.cli serve --host 127.0.0.1 --port 8000
```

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
- `POST /api/v1/shipments/<id>/readings`: 上报车厢多探头温度批次并触发裁决
- `POST /api/v1/shipments/<id>/retract`: 撤回错误探头记录并使过期裁决失效重算
- `GET /api/v1/shipments/<id>/verdict`: 查询当前有效裁决、基线版本与撤回审计记录
