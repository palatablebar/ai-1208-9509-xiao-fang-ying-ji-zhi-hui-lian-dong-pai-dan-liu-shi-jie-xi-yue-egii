> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 消防应急指挥联动派单流式解析与越级调拨熔断 (`fire_dispatch_fsm`)

面向消防接处警联动助手的增量式括号协议解析器、指挥权限分级校验器与特种车辆越级调拨熔断服务，采用 Python 3.11 纯标准库实现，内置 SQLite WAL 应急预案版本与辖区车力台账。

## 核心能力

- **混合思考-动作括号协议增量解析**：支持 `[THINK]` / `[BRIEF]` / `[ASSESS]` 安全研判段落与 `[DISPATCH]` / `[REINFORCE]` / `[EVACUATE]` 高风险出动指令混合流式输入，单字节切分、随机分块切分与整包输入的解析输出完全等价。
- **跨分块编码与偏移对齐**：处理跨分块 UTF-8 多字节汉字、四字节 Emoji、ZWJ 组合序列、前置 UTF-8 BOM 及混杂 GB18030 旧终端地址字节，保留精确字节/字符偏移与 NFKC 原文映射。
- **四态协议状态机与限额保护**：严格约束 `ASSESS` / `INITIAL` / `REINFORCE` / `EVACUATE` 状态转移、嵌套深度上限与重复指令循环阻断。
- **指挥权限分级与特种车越级调拨熔断**：针对重型化工车（`heavy_hazmat`）、重型泡沫车（`foam_heavy`）、跨区增援与超额车辆调拨实施分级熔断；连续越级触发会话熔断锁，须支队级及以上权限复位。
- **早吐与完整鉴权缓冲裁决**：安全火情摘要在句边界增量早吐，高风险出动指令必须完整缓冲并通过权限、预案版本及 SQLite WAL 车力原子校验后方能提交，畸形或截断尾帧自动隔离并安全续流。

## 快速运行

本项目仅依赖 Python 3.11 标准库，无需安装任何第三方包：

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 端到端业务演示（含 BOM、跨区增援越级熔断、预案升版隔离与撤离归队）
PYTHONPATH=src python3 -m fire_dispatch_fsm.cli demo

# 吞吐、P95 延迟与峰值内存基准测试
PYTHONPATH=src python3 -m fire_dispatch_fsm.cli bench --items 600

# 随机切分等价性与畸形/截断流对抗回放
PYTHONPATH=src python3 -m fire_dispatch_fsm.cli fuzz --seed 42 --iterations 40

# 启动纯标准库 HTTP JSON 服务（默认监听 8000，Compose 映射宿主机 18338）
PYTHONPATH=src python3 -m fire_dispatch_fsm.cli serve --host 0.0.0.0 --port 8000
```

## 容器部署

```bash
docker compose up -d --build
curl http://127.0.0.1:18338/healthz
curl http://127.0.0.1:18338/routes
```

## 文档导航

- 架构设计与模块分层：[docs/DESIGN.md](docs/DESIGN.md)
- 协议格式与接口规范：[docs/SPEC.md](docs/SPEC.md)
- 默认配额参数：[config/defaults.json](config/defaults.json)
