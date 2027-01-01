# power-loop-spec（`v18.43.0`）

[English](README.md) · [**旗舰 TypeScript SDK (`power-loop-ts`)**](https://github.com/PL-play/power-loop-ts) · [Python SDK (`power-loop`)](https://github.com/PL-play/power-loop)

## 一、`power-loop` 的本质定位是什么？

**一句话定义：** Agent 领域的“**嵌入式 Temporal + SQLite**”——一个基于关系型数据库的嵌入式持久化 Agent 执行内核（**Embeddable, SQL-Backed Durable Agent Kernel**）。

当前市面上的主流方案，其实断成了两截：

1. **Prompt / 工具胶水框架（LangChain / CrewAI / AutoGen / Vercel AI SDK）**：重在“把大模型和工具串起来”，默认是内存态或弱状态；一旦遇到进程重启恢复、并发抢占围栏（Ownership Fencing）、异步子 Agent 树级联取消、长周期定时/事件唤醒、上下文自动折叠、严格 Token/成本/SQL 预算控制，全得业务自己手搓。
2. **重型分布式工作流引擎（Temporal / Restate / Inngest）**：状态持久化和恢复很强，但一上来就要部署一套沉重的外部 Server/集群，而且不懂 Agent 原语（不懂消息流折叠、不懂多模态上下文窗口、不懂工具循环与流式输出）。

而 **`power-loop` 最核心的护城河，恰恰是填在中间**：

- **零外部编排集群**：只靠宿主自己的进程 + 一张现成的 SQLite / PostgreSQL 16 / MySQL 8.4（连 Redis 都不强依赖）。
- **大一统执行模型**：主对话 Agent、异步子 Agent、后台长任务、YAML 1.2 工作流共用同一套 6 张表结构（`pl_*` Schema 18）和同一个按 ID 投递的 Client/Worker 协议（Protocol 43）。
- **工程边界诚实且克制**：严格的每轮冻结 SQL 预算（融合 `<= 7/7/8`、标准 `<= 10/10/11`、每额外工具轮 `+0` 控制 SQL）、明确的 `SessionOwnership`（`owner_epoch`）租约生命周期、外部副作用中断不盲目重放。

---

## 二、`power-loop-spec` 的职责

本仓库是 **Power-Loop Session-Core（Schema 18 + Protocol 43）** 的**语言无关内核规范、三方言 DDL 唯一事实源、JSON 一致性测试向量集与黑盒跨语言互操作测试框架**。

任何语言实现的 SDK（Python、TypeScript、Go、Rust 等）只要通过本仓库的全部一致性测试向量，即可在共享的 SQLite、PostgreSQL 16 与 MySQL 8.4 数据库上与其他语言 SDK 实现**表级实时互操作**。

> 参考基线：`PL-play/power-loop` `v14.14.0`（`801b202`）。
> 版本号约定：`v<schema_version>.<protocol_version>.<patch>`（`v18.43.0`）。

### 多语言生态仓库

| 仓库 | 版本 | 定位 |
|---|---|---|
| **[`PL-play/power-loop-ts`](https://github.com/PL-play/power-loop-ts)**（`@power-loop/sdk`） | **`v2.0.5`** | **旗舰主推 SDK** —— 活跃迭代的 TypeScript 原生内核（Node.js >= 22，零原生编译，1:1 全量对齐） |
| [`PL-play/power-loop`](https://github.com/PL-play/power-loop)（`power-loop`） | `v14.15.0` | Python 参考实现 SDK（与 TS 100% 同库实时互操作） |
| [`PL-play/power-loop-spec`](https://github.com/PL-play/power-loop-spec) | `v18.43.0` | 语言无关内核规范、三方言 DDL 模板、JSON 一致性向量与跨语言互操作框架 |

---

## 三、冻结的每轮三库 SQL 预算

| 操作 | SQLite | PostgreSQL 16 | MySQL 8.4 |
|---|---:|---:|---:|
| 融合单轮 `send` | `<= 7` | `<= 7` | `<= 8` |
| 标准单轮 `send` | `<= 10` | `<= 10` | `<= 11` |
| 每额外工具轮 `session_control` 增量 | `+0` | `+0` | `+0` |
| `RuntimeWorker.periodicTick()` 稳态巡检 | `<= 3` | `<= 3` | `<= 4` |

---

## 四、仓库结构

```text
power-loop-spec/
├── VERSION                        # 18.43.0
├── spec/
│   ├── 01-schema-18.md            # 6 张核心表、4 唯一索引 + 15 二级索引、CHECK 约束与建表锁
│   ├── 02-protocol-43.md          # Unicode 码点排序规范 JSON、哈希域、Descriptor、Packet 与错误码
│   ├── 03-ownership-and-inbox.md  # owner_epoch 租约围栏、follow_up_queue 状态机、取消与关闭语义
│   ├── 04-projection-and-sql.md   # v2 原生工具骨架投影、Line 2/3 自愈、Send 内保险丝、内联 fold_stats 与冻结 SQL 预算
│   ├── 05-runtime-state-keys.md   # session_runtime_state 完整键空间清单 + 子树事件订阅
│   ├── 06-workflow-yaml.md        # YAML 1.2 DAG 语法、workflow_driver 与完成后 resume_run 局部重算
│   ├── 07-file-backend-and-attachments.md # FileBackend 多根抽象、异步附件加载与 onBeforeFinal 生命周期契约
│   ├── 08-subagent-manager.md     # 统一 SubagentManager、sync_wait 协议、cli_kit 底座与双官方外壳
│   └── 09-workflow-manager.md     # 统一 WorkflowManager、driver sync_wait、onWorkflowDriverSettled 与双官方外壳
├── ddl/
│   ├── sqlite.sql                 # 参数化（{{prefix}}, {{store_id}}）SQLite 标准建表脚本
│   ├── postgres.sql               # PostgreSQL 16 标准建表脚本（含 text_pattern_ops）
│   └── mysql.sql                  # MySQL 8.4 标准建表脚本（InnoDB + utf8mb4_bin）
├── vectors/
│   ├── canonical_hash.json        # 规范 JSON、表前缀校验、咨询锁键与域哈希向量
│   ├── descriptor_validation.json # 标识符、Ref、RuntimeDescriptor、TransportPacket 与保留前缀
│   ├── inbox_transitions.json     # 收件箱状态迁移用例 + 12 条原生 DDL CHECK 约束向量
│   ├── lease_fencing.json         # 多 Worker 抢占、续租、过期接管与 owner_epoch 围栏向量
│   ├── projection_fold.json       # 内联 fold_stats_json、折叠压缩与冻结 SQL 预算向量
│   ├── native_projection_and_sanitize.json # v2 原生工具骨架投影、slimToolArgs、Line 2/3 消毒与自愈向量
│   └── workflow_dag.json          # YAML 编译、continuation 闭包计划、workflow_driver 与 resume_run
└── harness/
    ├── RUNNER_PROTOCOL.md         # 基于 stdin/stdout JSON Lines 的语言无关黑盒 SUT 协议
    ├── python_ref_sut.py          # 只读 Python 参考实现 SUT 适配层
    ├── verify_python_ref.py       # 跨 SQLite / PostgreSQL 16 / MySQL 8.4 一致性校验器
    ├── validate_native_projection_vectors.py # native_projection_and_sanitize.json 独立规范校验器
    └── interop_runner.py          # 跨进程 / 跨语言双活收发与崩溃接管互操作测试器
```

---

## 五、运行验证

所有服务端测试数据库名称**必须以 `_test` 结尾**。

```bash
# 1. 验证 Python 参考实现（SQLite + PostgreSQL 16 + MySQL 8.4）
PYTHONDONTWRITEBYTECODE=1 ../power-loop/.venv/bin/python -B \
  harness/verify_python_ref.py \
  --dialects sqlite,postgres,mysql \
  --pg-dsn "postgresql://<user>:<pw>@127.0.0.1:5432/power_loop_spec_test" \
  --mysql-dsn "mysql://root:<pw>@127.0.0.1:33306/power_loop_spec_test"

# 2. 验证 TypeScript SDK（或任何实现 RUNNER_PROTOCOL.md 的其他语言 SDK）
python3 harness/verify_python_ref.py \
  --skip-static-python-check \
  --sut-cmd "pnpm --dir ../power-loop-ts exec tsx bin/conformance-runner.ts" \
  --dialects sqlite,postgres,mysql \
  --pg-dsn "postgresql://<user>:<pw>@127.0.0.1:5432/power_loop_spec_test" \
  --mysql-dsn "mysql://root:<pw>@127.0.0.1:33306/power_loop_spec_test"

# 3. 运行 Python <-> TypeScript 同库跨语言互操作测试（PostgreSQL 16 *_test 库）
PYTHONDONTWRITEBYTECODE=1 ../power-loop/.venv/bin/python -B \
  harness/interop_runner.py \
  --sut-a "../power-loop/.venv/bin/python -B harness/python_ref_sut.py" \
  --sut-b "pnpm --dir ../power-loop-ts exec tsx bin/conformance-runner.ts" \
  --dsn "postgresql://<user>:<pw>@127.0.0.1:5432/power_loop_spec_test"
```
