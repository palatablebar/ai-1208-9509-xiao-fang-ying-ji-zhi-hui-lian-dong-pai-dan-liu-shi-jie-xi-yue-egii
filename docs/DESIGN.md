# 架构设计文档 (`fire_dispatch_fsm`)

## 1. 系统定位与总体链路

`fire_dispatch_fsm` 负责接收消防接处警联动模型生成的混合思考-动作流式报文，在不信任上游分块边界的前提下完成字符拼接、增量词法扫描、四态调度状态机校验、指挥员权限与特种车辆越级调拨熔断、以及基于 SQLite WAL 的幂等出动单提交。

端到端数据流向如下：

```text
原始字节流 (任意切分)
  -> alarm_stream_router   (警情会话隔离、有界游标缓冲与背压配额)
  -> utf8_incident_stitch  (跨块 UTF-8/BOM/GB18030 拼接与字符偏移对齐)
  -> bracket_cmd_scanner   (方括号标签、转义引号属性、内嵌 JSON 增量扫描)
  -> incident_action_fsm   (研判/初调/增援/撤离四态转移与深度/循环限额)
  -> authority_tier_guard  (指挥员等级、重型化工车/跨区增援越级熔断、预案版本核验)
  -> turnout_emit_policy   (安全摘要早吐 vs 高风险动作完整鉴权提交裁决)
       ├── 合法出动单 -> command_wal_ledger (SQLite WAL 车力占坑、水位推进、幂等落盘)
       └── 越级/畸形/截断/陈旧帧 -> rogue_order_quarantine (隔离留痕并输出续流指引)
```

## 2. 独立子包与无环依赖分层

全部业务能力拆分为八个物理独立的子包，仅通过各自的 `contracts.py`、`service.py` 与 `__init__.py` 公开接口协作，依赖图严格构成有向无环图（DAG）：

- **持久底座层**：
  - `command_wal_ledger`：无任何横向子包依赖。以 SQLite WAL 模式维护应急预案版本表（`emergency_plans`）、警情流会话水位表（`incident_sessions`）、辖区车辆库存表（`fleet_allocations`）、已提交出动幂等表（`committed_turnouts`）、隔离审计表（`quarantine_records`）与会话越级熔断计数/锁表（`authority_circuit_state`，跨进程重启恢复）。
  - `utf8_incident_stitch`：无任何横向子包依赖。实现单字节状态机解码，剥离跨块 UTF-8 BOM，针对非 UTF-8 传统接警终端字节提供确定性 GB18030 恢复或替换字符，并提供 NFKC 归一与原始字簇偏移映射表。
- **接入与解析层**：
  - `alarm_stream_router`（依赖 `command_wal_ledger`）：按 `(incident_id, stream_id)` 隔离多路警情会话，使用游标索引 `bytearray` 配合阈值压缩避免重复切片拷贝，执行单会话与全局缓冲内存配额控制。
  - `bracket_cmd_scanner`（依赖 `utf8_incident_stitch` 契约）：单字符增量词法状态机，处理跨分块开闭标签、带转义字符的引号属性、以及 JSON 字符串内字面闭合标记抗误切，并按固定标点或步长触发确定性文本片段刷新。
  - `incident_action_fsm`（依赖 `bracket_cmd_scanner` 契约）：维护 `IDLE -> ASSESS -> INITIAL -> REINFORCE -> EVACUATE` 合法转移矩阵、嵌套深度上限、同指令重复循环检测与 EOF 截断尾帧拦截。
- **鉴权、隔离与提交层**：
  - `authority_tier_guard`（依赖 `incident_action_fsm` 与 `command_wal_ledger`）：校核指挥员五级权限、特种车辆白名单与等级门槛、跨区增援授权、单次调拨车辆上限、实时辖区可用车力以及应急预案代次；连续越级达到阈值时打开会话级熔断器。
  - `rogue_order_quarantine`（依赖 `incident_action_fsm`、`authority_tier_guard`、`command_wal_ledger`）：为越级、畸形、截断或版本漂移帧生成确定性内容寻址隔离 ID，持久化至 WAL 并给出续流、重绑或鉴权复位指令。
  - `turnout_emit_policy`（依赖 `incident_action_fsm`、`authority_tier_guard`、`rogue_order_quarantine`、`command_wal_ledger`）：负责“安全摘要早吐”与“高风险指令缓冲鉴权提交”双通道裁决。
- **编排与接入层**：
  - `coordinator.py`：统一编排上述八个子包，并维护按字符偏移索引的字节水位映射，保证任意分块下出动单、隔离记录及水位完全一致。
  - `http_api.py` 与 `cli.py`：基于标准库 `ThreadingHTTPServer` 与 `argparse` 提供零依赖运行、基准测量、随机切分对抗回放与 JSON HTTP 接口。

## 3. 跨模块状态与版本传播机制

1. **会话预案绑定**：新警情流接入 `alarm_stream_router` 时从 `command_wal_ledger` 读取当前活跃预案版本及其单调递增的 `epoch`，并写入会话持久化记录与行版本号 `row_version`。
2. **预案升版与警情降级隔离**：当指挥中心通过 `upgrade_emergency_plan` 升级预案版本或通过 `downgrade_incident_alarm` 下调警情等级时，账本在事务内推进 `epoch` 或将受影响会话标记为 `stale_rebind_required`。下游流处理器在下次接入或显式重绑时，立刻中止并隔离所有未闭合的在途动作帧，拒绝旧版本半帧继续提交。
3. **乐观锁与幂等原子提交**：`turnout_emit_policy` 仅在收到完整闭合动作帧并通过全部权限及库存校验后，携带 `expected_row_version` 与 `idempotency_key` 调用 `commit_turnout_atomic`。账本在同一 `BEGIN IMMEDIATE` 事务内校验版本、扣减（或撤离释放）辖区车力、记录出动单并推进字节/字符水位；重放相同幂等键返回去重记录，相同键但负载篡改则拒绝并隔离。
4. **熔断计数只增于越级且跨重启有效**：`AuthorityTierGuard.evaluate_action` 以“收集全部命中项”替代首因返回，一帧内所有权限/等级/特种车/跨区/车力违规进入 `AuthorityDecision.hits` 并原样写入隔离审计；每帧只要含五类越级命中之一即把 `(incident_id, stream_id)` 累计计数加一（与该帧命中数无关），核准提交不清零。计数与熔断位同步写 `authority_circuit_state`，守卫构造时全量恢复；仅 `DETACHMENT_DUTY+` 的 `reset_circuit` 持久化清零并在原会话复归。非法警情等级（非 `1..5` 十进制整数）在 FSM 保留原文、由守卫以 `invalid_alarm_level` 拒单并记录原始等级，且不计越级。
