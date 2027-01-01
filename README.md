# power-loop-spec (`v18.43.0`)

[中文文档 (Chinese)](README.zh.md) · [**Flagship TypeScript SDK (`power-loop-ts`)**](https://github.com/PL-play/power-loop-ts) · [Python SDK (`power-loop`)](https://github.com/PL-play/power-loop)

## What is `power-loop`?

**One-line definition:** The **"Embedded Temporal + SQLite"** for AI Agents — an **Embeddable, SQL-Backed Durable Agent Kernel**.

Today's Agent tooling ecosystem is split into two disconnected halves:

1. **Prompt / Tool-Glue Frameworks** (`LangChain` / `CrewAI` / `AutoGen` / `Vercel AI SDK`): focused on wiring LLMs to tools, defaulting to in-memory or weak state. The moment you need crash recovery across process restarts, concurrent ownership fencing (`owner_epoch`), cascading async subagent tree cancellation, long-horizon durable timers & event wakeups, automatic context folding/compaction, or strict token/cost/SQL budget enforcement, your application has to hand-roll everything.
2. **Heavyweight Distributed Workflow Engines** (`Temporal` / `Restate` / `Inngest`): strong durability and replay guarantees, but demand deploying and operating a heavy external server cluster from day one — and know nothing about native Agent primitives (send-level message projection & folding, multimodal vision/non-vision context windows, streaming multi-round tool loops, or agent notes/todos/blackboards).

**`power-loop` fills the exact gap in the middle:**

- **Zero External Orchestration Cluster:** Runs embedded directly inside your host process backed by an existing relational database (`SQLite` / `PostgreSQL 16` / `MySQL 8.4`) — no external server, not even a hard dependency on Redis.
- **Unified Execution Model:** Main conversational Agents, async child subagents, background long-running tasks, and YAML 1.2 DAG workflows share the **exact same 6-table schema (`pl_*` Schema 18)** and the **exact same ID-addressed Client/Worker protocol (Protocol 43)**.
- **Honest, Disciplined Engineering Boundaries:** Frozen per-round SQL budgets (`<= 7/7/8` fused, `<= 10/10/11` standard, `+0` control SQL per tool round), explicit `SessionOwnership` (`owner_epoch`) lease fencing, and honest failure semantics where interrupted external side effects are surfaced explicitly instead of blindly replayed.

---

## Role of `power-loop-spec`

This repository is the **language-neutral kernel specification, 3-dialect DDL source of truth, JSON conformance test suite, and black-box cross-language interoperability harness** for **Power-Loop Session-Core (Schema 18 + Protocol 43)**.

Any language SDK (Python, TypeScript, Go, Rust, etc.) that passes this suite is guaranteed **live, table-level interoperability** on shared SQLite, PostgreSQL 16, and MySQL 8.4 databases.

> Reference baseline: `PL-play/power-loop` `v14.14.0` (`801b202`).
> Versioning convention: `v<schema_version>.<protocol_version>.<patch>` (`v18.43.0`).

### Multi-Language Ecosystem

| Repository | Version | Role |
|---|---|---|
| **[`PL-play/power-loop-ts`](https://github.com/PL-play/power-loop-ts)** (`@power-loop/sdk`) | **`v2.0.5`** | **Flagship SDK** — Active TypeScript native kernel (Node.js >= 22, zero native addons, 1:1 parity) |
| [`PL-play/power-loop`](https://github.com/PL-play/power-loop) (`power-loop`) | `v14.15.0` | Python reference SDK (100% live same-DB interop with TS) |
| [`PL-play/power-loop-spec`](https://github.com/PL-play/power-loop-spec) | `v18.43.0` | Language-neutral specification, 3-dialect DDL, conformance vectors & interop harness |

---

## Frozen Per-Round SQL Budgets

| Operation | SQLite | PostgreSQL 16 | MySQL 8.4 |
|---|---:|---:|---:|
| Fused single-round `send` | `<= 7` | `<= 7` | `<= 8` |
| Standard single-round `send` | `<= 10` | `<= 10` | `<= 11` |
| Extra tool round `session_control` delta | `+0` | `+0` | `+0` |
| `RuntimeWorker.periodicTick()` (steady-state) | `<= 3` | `<= 3` | `<= 4` |

---

## Repository Layout

```text
power-loop-spec/
├── VERSION                        # 18.43.0
├── spec/
│   ├── 01-schema-18.md            # 6 tables, 4 unique + 15 secondary indexes, CHECKs, advisory locks
│   ├── 02-protocol-43.md          # Canonical JSON (code point sort), hashes, descriptors, packets, error codes
│   ├── 03-ownership-and-inbox.md  # Lease fencing (owner_epoch), follow_up_queue state machine, cancel/close
│   ├── 04-projection-and-sql.md   # v2 native projection, Line 2/3 self-heal, in-send fuse, inline fold_stats & SQL budgets
│   ├── 05-runtime-state-keys.md   # Complete session_runtime_state key inventory + subtree event subscriptions
│   ├── 06-workflow-yaml.md        # YAML 1.2 DAG grammar, workflow_driver & resume_run semantics
│   ├── 07-file-backend-and-attachments.md # FileBackend multi-root abstraction, async attachments & onBeforeFinal
│   ├── 08-subagent-manager.md     # Unified SubagentManager, sync_wait protocol, cli_kit & dual shells
│   └── 09-workflow-manager.md     # Unified WorkflowManager, driver sync_wait, onWorkflowDriverSettled & dual shells
├── ddl/
│   ├── sqlite.sql                 # Parameterized ({{prefix}}, {{store_id}}) canonical SQLite DDL
│   ├── postgres.sql               # Canonical PostgreSQL 16 DDL (with text_pattern_ops)
│   └── mysql.sql                  # Canonical MySQL 8.4 DDL (InnoDB, utf8mb4_bin)
├── vectors/
│   ├── canonical_hash.json        # Canonical JSON, prefix checks, advisory lock keys, domain hashes
│   ├── descriptor_validation.json # Identifiers, Refs, RuntimeDescriptor, TransportPacket, reserved prefixes
│   ├── inbox_transitions.json     # Executable inbox scenarios + 12 raw DDL CHECK constraint tests
│   ├── lease_fencing.json         # Multi-worker claim, renew, expiry reclaim, owner_epoch fencing
│   ├── projection_fold.json       # Inline fold_stats_json, compaction fold, frozen SQL budgets
│   ├── native_projection_and_sanitize.json # Projection v2 native tool-skeleton, slimToolArgs, Line 2/3 sanitize & repair vectors
│   └── workflow_dag.json          # YAML compile vectors, continuation plans, workflow_driver + resume_run
└── harness/
    ├── RUNNER_PROTOCOL.md         # Stdin/stdout JSON Lines black-box SUT protocol
    ├── python_ref_sut.py          # Read-only reference SUT wrapper over PL-play/power-loop
    ├── verify_python_ref.py       # Conformance verifier across SQLite / PostgreSQL 16 / MySQL 8.4
    ├── validate_native_projection_vectors.py # Standalone normative validator for native_projection_and_sanitize.json
    └── interop_runner.py          # Dual-process / cross-language ping-pong & crash-takeover runner
```

---

## Running Verification

All server-database DSNs MUST point to an isolated database whose name ends with `_test`.

```bash
# 1. Verify Python reference implementation across SQLite, PostgreSQL 16, and MySQL 8.4
PYTHONDONTWRITEBYTECODE=1 ../power-loop/.venv/bin/python -B \
  harness/verify_python_ref.py \
  --dialects sqlite,postgres,mysql \
  --pg-dsn "postgresql://<user>:<pw>@127.0.0.1:5432/power_loop_spec_test" \
  --mysql-dsn "mysql://root:<pw>@127.0.0.1:33306/power_loop_spec_test"

# 2. Verify TypeScript SDK (or any other language SDK implementing RUNNER_PROTOCOL.md)
python3 harness/verify_python_ref.py \
  --skip-static-python-check \
  --sut-cmd "pnpm --dir ../power-loop-ts exec tsx bin/conformance-runner.ts" \
  --dialects sqlite,postgres,mysql \
  --pg-dsn "postgresql://<user>:<pw>@127.0.0.1:5432/power_loop_spec_test" \
  --mysql-dsn "mysql://root:<pw>@127.0.0.1:33306/power_loop_spec_test"

# 3. Cross-language Python <-> TypeScript interop on shared PostgreSQL 16 *_test database
PYTHONDONTWRITEBYTECODE=1 ../power-loop/.venv/bin/python -B \
  harness/interop_runner.py \
  --sut-a "../power-loop/.venv/bin/python -B harness/python_ref_sut.py" \
  --sut-b "pnpm --dir ../power-loop-ts exec tsx bin/conformance-runner.ts" \
  --dsn "postgresql://<user>:<pw>@127.0.0.1:5432/power_loop_spec_test"
```
