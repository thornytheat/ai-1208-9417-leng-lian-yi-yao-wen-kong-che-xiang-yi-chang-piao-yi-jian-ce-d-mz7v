# 本地运行

当前项目为 Python 3.11 纯标准库工程（零第三方依赖），当前执行环境不提供 Docker，无需创建 `.venv`，也不要运行 `pip` / `uv install` 或 `docker compose`。

直接运行测试（0 秒启动）：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

若当前环境已预装 `pytest`，也可直接运行：

```sh
PYTHONPATH=src python3 -m pytest -q
```

请优先使用仓库自带的 CLI 子命令（如 `demo`/`run`、`bench`、`fuzz`/`fault-replay`）进行终端探测、压测与对抗验证；启动服务时直接沿用 README 里的本地命令，去掉 `docker compose exec -T app`。

收货签收与并发回放验证（纯标准库，零安装）：

```sh
# 四大叙事场景顺序回放 + 顺序/并发 2× 耗时内存预算对比 + 台账核对
PYTHONPATH=src python3 -m coldchain_drift_guard.cli replay --mode compare --workers 4
# 自定义规模并发预算
PYTHONPATH=src python3 -m coldchain_drift_guard.cli replay --mode compare --synthetic-cases 24 --readings-per-case 60 --workers 4
# 持久化台账回放后核对（--data-dir 放在子命令前后均可）
PYTHONPATH=src python3 -m coldchain_drift_guard.cli --data-dir /tmp/rcv replay --mode sequential
PYTHONPATH=src python3 -m coldchain_drift_guard.cli --data-dir /tmp/rcv reconcile --manifest fixtures/receiving_scenarios.json
# 对已入库车次给出签收裁决
PYTHONPATH=src python3 -m coldchain_drift_guard.cli receive --shipment SHP-RCV-GAP-03
```

新增/变更测试：

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```
