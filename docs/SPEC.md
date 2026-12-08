# 协议与接口规范 (`fire_dispatch_fsm`)

## 1. 混合思考-动作括号协议语法

流式报文由 UTF-8 字节流（允许流首带 `\xef\xbb\xbf` BOM）组成，支持以下六类协议标签（大小写不敏感，内部统一大写）：

| 标签 | 类别 | 目标状态 | 输出裁决通道 |
|---|---|---|---|
| `[THINK ...]` ... `[/THINK]` | 研判推理 | `ASSESS` | 安全句边界增量早吐 |
| `[BRIEF ...]` ... `[/BRIEF]` | 火情摘要 | `ASSESS` | 安全句边界增量早吐 |
| `[ASSESS ...]` ... `[/ASSESS]` | 侦察评估 | `ASSESS` | 安全句边界增量早吐 |
| `[DISPATCH ...]` `{...}` `[/DISPATCH]` | 初调派单 | `INITIAL`（支持 `mode=reinforce/evacuate`） | 完整缓冲鉴权后原子提交 |
| `[REINFORCE ...]` `{...}` `[/REINFORCE]` | 增援调拨 | `REINFORCE` | 完整缓冲鉴权后原子提交 |
| `[EVACUATE ...]` `{...}` `[/EVACUATE]` | 撤离归队 | `EVACUATE` | 完整缓冲鉴权后释放车力提交 |

### 1.1 标签属性语法

- 支持 `key=value`、`key="quoted \"escaped\" [text]"`、`key='single'` 以及无值布尔标记（解析为 `"true"`）。
- 动作帧常用属性：`level`（警情等级 `1..5`）、`commander`（指挥员职级）、`plan`（目标应急预案版本，如 `v1`/`v2`）、`key`（提交幂等键）、`district`（目标辖区）、`kind`（如 `cross_district`）。

### 1.2 内嵌 JSON 负载约定

- 必须为严格 JSON 对象（拒绝 `NaN`/`Infinity` 非有限常量，嵌套深度受 `fsm_limits.max_nesting_depth` 约束）。
- JSON 字符串字面量内包含 `[/DISPATCH]` 或转义引号时，词法扫描器按字符串状态保留原文，不会提前闭合标签。
- `DISPATCH` / `REINFORCE` 负载需包含非空 `vehicles` 数组，元素形如 `{"category": "pumper", "count": 2}`；`EVACUATE` 需提供 `units` 或 `vehicles`。

## 2. 指挥员权限分级与默认预案 (`v1`)

| 指挥员等级 | 职级序 | 最高警情级别 | 单单车辆上限 | 允许特种车 (`heavy_hazmat` 等) | 允许跨区增援 |
|---|---:|---:|---:|---|---|
| `SHIFT_DISPATCHER` | 1 | 1 | 2 | 否 | 否 |
| `STATION_CAPTAIN` | 2 | 2 | 4 | 否 | 否 |
| `BATTALION_CHIEF` | 3 | 3 | 6 | 否 | 是（非重型特种车） |
| `DETACHMENT_DUTY` | 4 | 4 | 10 | 是 | 是 |
| `BRIGADE_COMMANDER` | 5 | 5 | 16 | 是 | 是 |

- 连续越级触发次数达到 `circuit_trip_threshold`（默认 `3`）时，会话进入 `authority_circuit_open` 熔断态，拒绝后续所有动作派单，直至由 `DETACHMENT_DUTY` 或以上职级执行复位。

## 3. 四态协议合法转移表

| 当前状态 | 允许转移的目标状态 |
|---|---|
| `IDLE` | `ASSESS`, `INITIAL` |
| `ASSESS` | `ASSESS`, `INITIAL` |
| `INITIAL` | `ASSESS`, `INITIAL`, `REINFORCE`, `EVACUATE` |
| `REINFORCE` | `ASSESS`, `INITIAL`, `REINFORCE`, `EVACUATE` |
| `EVACUATE` | `ASSESS`, `EVACUATE` |

## 4. HTTP JSON API 契约

- `GET /healthz`：返回服务状态、SQLite WAL 模式、活跃预案版本与代次。
- `GET /routes`：返回全部注册路由清单。
- `GET /api/v1/plans/active`：查询当前活跃应急预案配置。
- `POST /api/v1/plans/upgrade`：发布并激活新预案版本，递增 `epoch` 并将旧代次会话标为待重绑。
- `POST /api/v1/sessions`：创建隔离警情流会话（字段：`incident_id`, `stream_id`, `district`, `alarm_grade`）。
- `POST /api/v1/sessions/feed`：喂入流式字节块（支持 `chunk_b64` 或 `chunk_text`，以及布尔 `eof`），返回本次产生的早吐、提交或隔离事件数组。
- `POST /api/v1/sessions/rebind`：隔离当前未闭合陈旧半帧并将警情会话重新绑定至最新活跃预案。
- `POST /api/v1/sessions/alarm-grade`：变更警情等级；降级时自动隔离在途未闭合动作帧。
- `POST /api/v1/sessions/reset-circuit`：在具备足够指挥权限时复位已打开的会话越级熔断器。
- `GET /api/v1/turnouts?incident_id=...`：查询已原子提交的合规出动指令表。
- `GET /api/v1/quarantines?incident_id=...`：查询越级、畸形、截断或版本漂移隔离记录。
- `GET /api/v1/fleet?district=...`：查询各辖区实时车辆配额与占用情况。

## 5. CLI 契约

- `python3 -m fire_dispatch_fsm.cli demo [--data-dir PATH]`
- `python3 -m fire_dispatch_fsm.cli bench [--items 600] [--data-dir PATH]`
- `python3 -m fire_dispatch_fsm.cli fuzz [--seed 42] [--iterations 40] [--data-dir PATH]`
- `python3 -m fire_dispatch_fsm.cli serve [--host 0.0.0.0] [--port 8000] [--data-dir PATH]`

`--data-dir` 默认读取环境变量 `DATA_DIR`，未配置时落入系统临时目录，保证只读挂载源码目录时运行安全。
