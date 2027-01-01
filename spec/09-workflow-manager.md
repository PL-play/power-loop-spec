# 09. Unified `WorkflowManager`, Driver `sync_wait`, `onWorkflowDriverSettled` & Dual Tool Shells

> Additive kernel & runtime specification for **Power-Loop Session-Core (Schema 18 / Protocol 43)**.
> Extends [`06-workflow-yaml.md`](06-workflow-yaml.md) and composes directly on [`07-file-backend-and-attachments.md`](07-file-backend-and-attachments.md) and [`08-subagent-manager.md`](08-subagent-manager.md).
> Preserves **zero Schema 18 DDL changes**, **zero Protocol 43 wire regressions**, **zero extra SQL** on normal `send` and normal asynchronous `workflow_driver` delivery hot paths (frozen budgets `<= 7/7/8` fused, `<= 10/10/11` standard, `+0` control SQL per tool round, `<= 3/3/4` `periodicTick`), **frozen Python `STABLE_API`**, and **full backward compatibility** for legacy `registerWorkflowTool` / `registerWorkflowTools` / `CREATE_WORKFLOW_DEFINITION` consumers.

---

## 1. Motivation, Positioning & Design Invariants

Whereas `SubagentManager` / `agent_ctl` (`08-subagent-manager.md`) serves **dynamic LLM-driven delegation**, `WorkflowManager` / `workflow_ctl` serves **declarative, deterministic multi-stage orchestration** executed by a 0-LLM-slot `workflow_driver` session:

- Reusable pre-configured YAML 1.2 SOP templates (`--template` + `--arg`);
- Deterministic DAG waves (`needs`), wide `foreach` fan-out (up to 64 branches clamped by host concurrency) under `SharedBudget` hard caps, and `loop` QA retry cycles without consuming parent LLM turns between stages;
- Exact post-completion partial recomputation (`resume_run`) reusing upstream and independent sibling journals while recomputing only the monotone downstream closure.

Implementations MUST uphold five core invariants:

1. **Zero DDL & Zero Async Hot-Path SQL Overhead**: All synchronous waiting reuses `{p}sessions.result_route_json.sync_wait` (`08-subagent-manager.md §2.3`). When `sync_wait` is absent (normal `send` and normal async `workflow_driver` runs), implementations MUST execute **0 extra SQL** and MUST NOT modify Schema 18 DDL or Protocol 43 wire framing.
2. **Symmetric 7-Verb Surface**: Both `power-loop-ts` and `power-loop` (Python) expose a protocol-agnostic `WorkflowManager` with seven verbs (`templates`/`syntax`/`check`, `run`, `send`, `ps`, `logs`, `wait`, `kill`) and two thin official LLM shells:
   - **JSON `2+1` Toolset**: `run_workflow`, `message_workflow`, `manage_workflows`
   - **In-Process Virtual CLI**: `workflow_ctl(command, input?)` built on the shared lexical `cli_kit` (never spawns `/bin/sh`).
3. **YAML-First, Zero Giant JSON Spec on New Shells**: New shells accept `template`, workspace `file`, or inline `yaml` (via `input` / `yaml`). They MUST NOT expose the raw multi-level `WorkflowSpec` JSON IR to LLMs.
4. **Backward Compatibility & Frozen Surface Preservation**:
   - Legacy `registerWorkflowTool` / `registerWorkflowTools` (TS) and `register_workflow_tool` / `register_workflow_tools` / `CREATE_WORKFLOW_DEFINITION` (Python) MUST retain their existing signatures, schemas, and behaviors untouched.
   - Python MUST NOT mutate frozen `STABLE_API` (new symbols export from `power_loop.workflow` and `power_loop.__all__`).
   - Python MUST NOT alter existing internal default parameters or `load_file` support on legacy internal YAML helper functions in `workflow/yaml.py` (preserving existing native YAML tests); `WorkflowManager` achieves `"text"` default and `uses: skill:` Fail-Closed strictly through its own `WorkflowSpec.from_yaml(..., output_mode=self.output_mode)` invocation without passing `load_file`.
5. **Existing Subtree Cancellation Semantics Preserved**: Per `03-ownership-and-inbox.md` and `06-workflow-yaml.md`, a `workflow_driver` session carries `cancel_propagation = "independent"`, yet parent `cancel(scope="subtree")` explicitly traverses and cancels child `workflow_driver` sessions (`include_independent_drivers = true`) and their `linked` leaf agents so user/parent cancellation never strands runaway workflows.

---

## 2. Runtime & Store Primitives (Six Targeted Hardening Contracts)

### 2.1 `workflow_driver` `sync_wait` Protocol & `deliverInputRef` / `persisted_route` Separation

#### 2.1.1 Unlocking `workflow_driver` & `workflow_result` in `final()`
Both TypeScript (`RuntimeInputStore.final`) and Python (`RuntimeInputStore._final_tx`) MUST support synchronous parent-wake suppression for `workflow_driver` sessions identical to `agent` subagents (`08-subagent-manager.md §2.3 Invariant 2`):
- Do **NOT** exclude `session_kind === "workflow_driver"` (`is_driver`) from the `sync_wait` six-part parent liveness check.
- Allow parent-delivery suppression when `deliver_res_kind ∈ {"agent_result", "workflow_result"}`.
- **Mandatory separation of `deliverInputRef` vs `persisted_route`**:
  - When a `workflow_driver` settles a `workflow_resume` input (`resumeRef`), the driver MUST use `resumeRef` **only** as the transient delivery input reference (`deliverInputRef` in TS `port.final()`, `deliver_start_ref` in Python `_final_tx`) for computing the parent inbox `resultMessageId` and `workflow_result` payload.
  - Implementations MUST **NEVER** overwrite the persisted `sessions.result_route_json.input_ref` (which MUST remain the immutable creation-time `start_input_ref` so idempotent `submitWorkflow` / `create_workflow_session` / `_canonical_base_route` checks never raise `creation_conflict`).
  - TypeScript `RuntimeInputStore.final()` exposes optional `deliverInputRef?: InputRef | null` matching Python's transient delivery reference.

#### 2.1.2 `submitWorkflow` / `submit` (`deferWake`, `syncWait`, `newlyCreated`, `depth + 2`)
- Accept optional `syncWait?: { message_id?: string; parent_owner_epoch: number; parent_cancel_seq: number } | null` and `deferWake?: boolean` (default `false` for backward compatibility; `WorkflowManager` passes `deferWake: true` and publishes wake **after** `WORKFLOW_STARTED` hooks complete).
- `WorkflowRunHandle` exposes `readonly newlyCreated: boolean` / `newly_created: bool`.
- **Sync vs Async Parent Route Flag**:
  - When `syncWait != null`: write `route.sync_wait` atomically in the driver creation transaction and MUST **NOT** set `has_async_waits` / `has_child_workflow` on a non-root parent route (0 extra parent-row check SQL; `promoteSyncWaitToAsync` atomically marks `has_async_waits = true` if the sync wait times out to background).
  - When `syncWait == null`: preserve standard async parent route marking (`has_child_workflow` / `has_async_waits`).
  - On idempotent retry (`newlyCreated === false`), if the driver is still `queued`, emit an idempotent `publishWake` (when `!deferWake`, or by `WorkflowManager` after `WORKFLOW_STARTED`).
- **Two-Layer Depth Guard (`depth + 2`)**:
  - Because `workflow_driver` lives at `parent.depth + 1` and its leaf agents live at `parent.depth + 2`, both TS `submitWorkflow` and Python `submit` MUST validate **`parent.depth + 2 <= store.maxSpawnDepth`** at submission time (never failing mid-execution when creating wave-1 leaves).

#### 2.1.3 Single-Transaction Locked `resumeRun` / `resume_run` + `resume_meta`
Both TypeScript (`resumeRun`) and Python (`resume_run`) MUST execute admission and enqueue inside a **single database transaction holding `lockSessionRow(tx, sessions, driverSid)`**:
1. Check idempotency for `message_id` (`existing_item` in `{p}follow_up_queue`) first; if duplicate with matching payload hash, return idempotent receipt without mutating state.
2. Validate `driver.session_kind === "workflow_driver"`, `driver.lifecycle === "open"`, `driver.execution_state === "idle"`, and `workflow:run:<run_id>` journal exists with `aggregate_delivered === true` (if still running, raise `RuntimeRequestError("target_not_resumable", "Use send for a running leaf.")`).
3. Validate `planContinuation(spec, nodeId)` and `SharedBudget` (if exhausted, raise `RuntimeRequestError("budget_exceeded", ...)`).
4. If `syncWait != null`: enforce the Single Active Sync Waiter Constraint (`08-subagent-manager.md §2.3 Invariant 1`) and merge `sync_wait` into `driver.result_route_json` preserving all sibling runtime flags (and NEVER overwriting `route.input_ref`). If `syncWait == null` (async `resume_run`, e.g., after an earlier sync `run` that did not set parent async flags) and the caller parent is non-root, ensure `has_async_waits = true` / `has_child_workflow = true` is marked on the non-root parent route.
5. Enqueue `kind = "user"` input with canonical payload:
   ```json
   {
     "workflow_resume": {
       "node_id": "<node_id>",
       "message": "<message>",
       "resume_meta": { "...optional host attribution metadata..." }
     }
   }
   ```
   (`resume_meta` is omitted when null/empty for wire parity with `06-workflow-yaml.md §4.1`).
6. Support `deferWake?: boolean` (default `false`) and return `{ target, inputRef, newlyAccepted, plan }` (or equivalent Python handle/result).
7. When the driver processes `workflow_resume`, it MUST persist `resume_meta` (if present) into the active `workflow:run:<run_id>` journal under `continuation.resume_meta`, enabling host leaf builders to attribute resumed leaf runs to the resuming actor rather than freezing the initial submitter.

#### 2.1.4 `attachSyncWait` & `promoteSyncWaitToAsync` Driver `kind` Filtering & Dynamic `result_kind`
In both TypeScript (`runtime_input_store.ts`) and Python (`runtime_store.py`):
1. **`kind` filter for `workflow_driver`**:
   - When `childRow.session_kind === "workflow_driver"`, BOTH `activeRow` and `lastRow` queries against `{p}follow_up_queue` MUST append **`AND kind IN ('user', 'workflow_continue')`**.
   - **Rationale**: Leaf completions delivered into the driver carry `kind = 'workflow_node_result'` and are marked `terminal_status = 'completed'` with higher auto-increment `id`s than `start_input_message_id`. Filtering out `workflow_node_result` guarantees a `failed` or `cancelled` workflow is NEVER misreported as `completed`.
2. **Dynamic `result_kind`**:
   - When computing parent-inbox `resultMessageId` for `parentHasUnconsumedResult`, AND when supplying the fallback `replyRoute.result_kind` to `mergeSyncWaitIntoRouteTx`, resolve `resultKind = route?.result_kind ?? (isDriver ? "workflow_result" : "agent_result")` (NEVER hardcode `"agent_result"`).
   - If the driver's latest settled row is a `workflow_resume` input, compute `resultMessageId` using that `lastRow.item_id` input reference (matching `deliverInputRef` in §2.1.1).
3. **Structured Result Hydration**:
   - For `workflow_driver`, synchronous settlement (`wait` / `attachSyncWait` `alreadySettled` / `promoteSyncWaitToAsync` Branch A) hydrates a compact `WorkflowResult` summary from `workflow:run:<run_id>` journal and `structured_output` rather than returning raw assistant text.

### 2.2 Process-Level Driver Terminal Callback (`onWorkflowDriverSettled`)

Because `runWorkflowDriverBatch` executes deterministically without entering `AgentPipeline`, it NEVER emits `AgentEventType.SESSION_ENDED`.

Both TS `RuntimeWorker` and Python `RuntimeWorker` MUST expose a process-level callback `onWorkflowDriverSettled` / `on_workflow_driver_settled` (configurable on `Runtime` options and/or worker registration):
- **Trigger**: Invoked immediately after `runWorkflowDriverBatch` commits a terminal state via `final()` — across **all** terminal paths (synchronous completion, `--bg` completion, timeout-promoted background completion, failure, cancellation, and crash-takeover recovery completion).
- **Payload (`WorkflowDriverSettledEvent`)**:
  ```ts
  {
    sessionId: string;           // Python: driver_session_id
    parentSessionId: string | null; // Python: parent_session_id
    runId: string;               // Python: run_id
    name: string;                // Python: name (str | None)
    status: "completed" | "failed" | "cancelled" | "interrupted";
    errorDetail: string | null;  // Python: error (plus error_code, cancel_by, send_index, duration_ms)
    descriptor: RuntimeDescriptor; // Python: descriptor (RuntimeDescriptor | None)
    isResume: boolean;           // Python: is_resume
  }
  ```
- **Contract**: Errors thrown inside host callbacks MUST be caught/isolated so they never break worker shutdown or `next_queued` wakeups.

### 2.3 Dual `send` Semantics & `kill` Cleanup of Unclaimed `queued` Driver Journals

1. **`send` dispatch by workflow state**:
   - **Running (`aggregate_delivered !== true`)**: Resolve target leaf by `node` (and optional `node_session_id` to disambiguate `foreach`/`loop` instances). Enqueue a **non-blocking** `follow_up` (or `steer` when `steer === true`) onto the leaf session and return `{ status: "sent_to_leaf", run_id, node, node_session_id, message_id, delivery }`. If the caller explicitly requests synchronous waiting on a running leaf, return a clear error/guidance advising `wait <run_id>` instead.
   - **Terminal (`aggregate_delivered === true`)**: Validate `planContinuation(spec, node)` → fire `WORKFLOW_BEFORE_RUN` with `isResume: true` (allowing hooks to populate `resumeMeta`) → execute single-transaction `resumeRun(..., syncWait?, resumeMeta)` → if `!background`, suspend slot and synchronously await completion (with timeout-to-background via `promoteSyncWaitToAsync`); if `background === true`, return `{ status: "resumed", run_id, node, invalidated_nodes }`.
2. **`kill` cleanup of `queued` driver journal**:
   - Execute `cancel(target, { scope: "subtree", onlyLinked: false, reason })`.
   - When killing an entire workflow run whose driver is still `queued` (never claimed by a worker, so `cancel` voided its `start_input_message_id` directly), immediately update `workflow:run:<run_id>` in `{p}session_runtime_state` to `{ status: "cancelled", cancel_by: "user", aggregate_delivered: true }` and fire `WORKFLOW_SIGNALED(action="kill", driverVoided=true, name=...)` (do NOT invoke `RuntimeWorker.onWorkflowDriverSettled` since the driver never entered `runWorkflowDriverBatch`; hosts emit terminal `cancelled` from `WORKFLOW_SIGNALED` when `driverVoided === true`) so `ps` and UIs never display a permanent ghost `running` entry.

### 2.4 Capability-Based Depth Trimming & Python Leaf `awaited` Priority Propagation

1. **Static Capability Tagging**:
   - TypeScript `ToolDefinition` adds `workflowCapability?: "run" | "message" | "manage" | "cli"`.
   - Python `ToolRuntimeContract` uses capabilities `"workflow_run"`, `"workflow_message"`, `"workflow_manage"`, `"workflow_cli"`.
   - When `execRole === "workflow_node"` **or** `agentDepth >= maxAgentDepth`, the worker/runtime MUST strip **all** tools carrying any `workflowCapability` / `workflow_*` capability (unlike `agent_ctl`, workflow leaf nodes do not have a leaf CLI fallback).
   - `WorkflowManager.run()` MUST additionally enforce at runtime: `parentAgentDepth < parentMaxDepth`, not inside a `workflow_node`, `parent.depth + 2 <= store.maxSpawnDepth`, and `!parentCfg.read_only`.
2. **Python `DurableExecutor` Leaf `awaited` Priority Propagation**:
   - When Python `DurableExecutor` creates leaf sessions for a `workflow_driver` whose `driver_sid` is currently registered in `worker._awaited_children`, it MUST propagate each created `leaf_sid` into `worker._awaited_children` and deregister it upon leaf settlement, preventing priority inversion / starvation deadlocks under `capacity = 1` concurrent synchronous workflows.

### 2.5 YAML Compiler Security, Default `outputMode` & `FileBackend` Parity

1. **`outputMode` default (`"text"`)**:
   - `WorkflowManagerOptions` declares `outputMode?: "text" | "file"`, defaulting to **`"text"`** in both TS and Python (matching `06-workflow-yaml.md §1.3`).
   - Python preserves legacy internal defaults on `workflow/yaml.py` helpers for existing tests; `WorkflowManager` explicitly invokes `WorkflowSpec.from_yaml(..., output_mode=self.output_mode)` without passing `load_file`.
2. **`uses: skill:` Fail-Closed**:
   - Whereas `06-workflow-yaml.md §1.2` defines `uses: skill:` syntax for legacy `load_file`-backed callers, `WorkflowManager` does **NOT** support `uses: skill:` in this specification version.
   - TypeScript `workflow/yaml.ts` MUST NOT silently emit `"charter:skill:..."` sentinel strings; instead it MUST directly append an explicit compile diagnostic to `WorkflowYamlError.problems` rejecting `uses: skill:` and advising the author to use inline `prompt:` or workspace `uses: file:*.md`.
   - Python `WorkflowManager` achieves identical Fail-Closed rejection by omitting `load_file` when calling `WorkflowSpec.from_yaml`.
3. **`uses: file:` Strict Guards & Aggregated Diagnostics**:
   - Allowed **only** when `allowWorkspaceFiles === true` (if `allowWorkspaceFiles === false`, any `uses: file:` reference inside inline or template YAML MUST fail compilation).
   - MUST enforce: `.md` extension only, `FileBackend.resolveTarget(..., "read")` yielding `rootKind === "workspace"`, rejection of `.git/` segments, non-regular files, and symlink escapes, and size `<= 256 KiB` (`maxYamlBytes`).
   - TypeScript MUST collect **all** missing/invalid `uses: file:` paths during pre-fetch and pass them into `compileWorkflowYaml` so `WorkflowYamlError.problems` returns **every** diagnostic in one pass (matching Python `check` single-pass aggregation).
   - Python `workflow/facade.py` `_read_workspace` MUST route through `env.effective_file_backend.resolve_target(ref, env, "read")` + `read_bytes` (zero direct host `Path.open` / `os.path` calls in diskless workers).
4. **`WorkflowCeiling` Fail-Closed Policy & `allowed_skills` Enforcement**:
   - When `ceiling.inheritParentTools === false` and `ceiling.tools == null`, implementations MUST Fail-Closed to an **empty tool set** (NEVER falling back to the full parent `toolRegistry`); effective tools MUST always subtract `ceiling.toolExclude`. Symmetrically, when `ceiling.inheritParentSkills === false` and `ceiling.skills == null`, implementations MUST Fail-Closed to an **empty skill set**.
   - Any explicit `tools` or `skills` declared on a YAML job that exceeds the effective ceiling MUST fail compilation with an explicit diagnostic (never silently clipped).
   - Jobs omitting `tools` / `skills` inherit the effective ceiling.
   - Both TS `runner.ts` and Python `runner.py` MUST persist **both** `allowed_tools` and `allowed_skills` on `driverDescriptor.config.workflow` and clamp created leaf descriptors against both lists.

### 2.6 Shared `cli_kit` Extension & Index-Friendly Long-Session Queries

1. **`cli_kit` (`cli_kit.ts` / `cli_kit.py`) Additive Extensions**:
   - `CliFlagSpec` adds `splitComma?: boolean` / `split_comma: bool = True` (default `true` preserves `agent_ctl` compatibility). Flags with `multi: true, splitComma: false` (such as `workflow_ctl`'s `--arg`) collect each repeated flag value intact without splitting on internal commas (preserving `--arg items='["a","b"]'` and `--arg note="hello, world"`).
   - Parameterize the max-length error hint (previously hardcoded `"--task-file"`) and `--help` subcommand column width (previously fixed 8 chars, now accommodating 9-char `templates`).
2. **Index-Friendly Queries (Zero 200-Row Blindness)**:
   - Active `ps`: `WHERE parent_session_id=? AND session_kind='workflow_driver' AND lifecycle='open' AND execution_state IN ('queued','running') ORDER BY created_at DESC LIMIT ?` (default `30`).
   - `ps --all`: `WHERE parent_session_id=? AND session_kind='workflow_driver' ORDER BY created_at DESC LIMIT ?` (default `30`).
   - Lookup by `run_id` (`inp_...`) or `driver_session_id`: direct lookup via `start_input_message_id = ?` or primary key `session_id = ?` verifying `parent_session_id === callerSid` (NEVER scanning an `ASC LIMIT 200` window).

---

## 3. `WorkflowManager` Service Specification

### 3.1 Three Orthogonal Host Extension Ports

1. **`WorkflowTemplateCatalog`**:
   - `resolveRaw(name, ctx)`: returns raw YAML text or `null` / `None`.
   - `list?(ctx)`: returns `WorkflowTemplateSummary[]` (`{ name, description?, inputs?, nodes? }`).
   - `allowedTemplates`: **strict 3-state semantics**: `null`/`undefined` = unrestricted; empty `Set` = forbids all `--template` calls (recommended host default Fail-Closed); non-empty `Set` = explicit allowlist.
2. **`WorkflowCeiling`**:
   - `tools?: readonly string[] | null`, `toolExclude?: readonly string[] | null`, `inheritParentTools?: boolean` (default `true`);
   - `skills?: readonly string[] | null`, `inheritParentSkills?: boolean` (default `true`);
   - `leafSystemPromptPrefix?: string | null`;
   - `maxConcurrency?: number | null`;
   - `defaultBudget?: { max_tokens?: number; stop_at_remaining_pct?: number } | null`;
   - `leafMaxRounds?: number | null`, `leafRoundsCeiling?: number | null`;
   - `leafContinuation?: { enabled?: boolean; extra_rounds?: number; max_continuations?: number } | null`;
   - `leafFinalize?: Record<string, unknown> | null`.
3. **`RuntimeEnv` (`fileBackend`)**:
   - Resolved via `toolCtx.runtimeEnv ?? managerOptions.runtimeEnv` for workspace `.yaml`, `uses: file:*.md`, and `logs --export-file`.

### 3.2 Configuration Defaults

| Option (TS / Python) | Default | Notes |
|---|---|---|
| `outputMode` / `output_mode` | `"text"` | `"text"` or `"file"` |
| `allowInlineYaml` / `allow_inline_yaml` | `true` | Permit inline YAML via `yaml` / `input` |
| `allowWorkspaceFiles` / `allow_workspace_files` | `true` | Permit workspace `.yaml` & `uses: file:*.md` |
| `defaultBackground` / `default_background` | `false` | Sync wait by default (timeout promotes to bg); host may set `true` |
| `defaultSyncTimeoutS` / `default_sync_timeout_s` | `180` | Clamped to `[10, 600]` seconds |
| `maxActiveWorkflows` / `max_active_workflows` | `4` | Active (`queued`/`running`) direct child drivers per parent |
| `maxYamlBytes` / `max_yaml_bytes` | `256 * 1024` (256 KiB) | Hard upper bound on YAML / `uses: file:` payload |

### 3.3 Four Lifecycle `HookPoint`s

Added to `HookPoint` in both TypeScript and Python (dispatched turn-scoped `toolCtx.hooks` first, then distinct manager/runtime `hooks`):

| Constant | Wire Name | Trigger Point | Key Context Fields | Directive |
|---|---|---|---|---|
| `WORKFLOW_BEFORE_RUN` | `workflow.before_run` | Before `submitWorkflow` (initial `run`) **and** before `resumeRun` (terminal `send`) | `parentSessionId`, `name`, `source` (`"template"\|"file"\|"inline"\|"resume"`), `isResume`, `mode` (`"sync"\|"bg"`), `spec`, `resumeMeta?`, `rejectReason?` | `CONTINUE` / `SKIP` |
| `WORKFLOW_STARTED` | `workflow.started` | After `submitWorkflow` commits and **before** `publishWake` (`deferWake: true`) | `parentSessionId`, `driverSessionId`, `runId`, `name`, `mode`, `nodeCount`, `graphSummary` (`{ name, root: { t, id, label, children?, probe?, total?, max? } }`), `newlyCreated` | Observation |
| `WORKFLOW_SETTLED` | `workflow.settled` | When sync `run` / `resume` / `wait` (incl. `wait(any)` early return) settles or promotes to bg | `parentSessionId`, `driverSessionId`, `runId`, `name`, `status`, `degradedToBg`, `durationMs`, `errorCount` | Observation |
| `WORKFLOW_SIGNALED` | `workflow.signaled` | After `send` (leaf follow-up/steer or `resume`) or `kill` | `action` (`"send"\|"steer"\|"resume"\|"kill"`), `parentSessionId`, `driverSessionId`, `runId`, `name?`, `node?`, `targetSessionId?`, `driverVoided?` (`true` only when `action === "kill"` voided an unclaimed `queued` driver and marked its journal `cancelled`) | Observation |

### 3.4 Seven Core Primitives

1. **`templates()` / `syntax()` / `check(req)`**:
   - `templates()`: lists permitted templates (respecting 3-state `allowedTemplates`) plus effective ceiling summary.
   - `syntax()`: returns a concise `<= 45`-line YAML 1.2 authoring reference card.
   - `check(req)`: compiles and validates template/file/inline YAML with full `WorkflowCeiling` & `uses: file:` checks, returning either aggregated `problems[]` or a validated graph/node summary without creating any session.
2. **`run(req)`**:
   - Accepts mutually exclusive `template`, `file`, or `yaml` (inline) plus optional `args`, `input`, `path`, `background`, `timeoutS`, `note`.
   - Enforces depth/read-only/ceiling/budget/concurrency guards, fires `WORKFLOW_BEFORE_RUN`, submits with `deferWake: true`, fires `WORKFLOW_STARTED`, then publishes wake.
   - When `!effectiveBackground`: suspends execution slot, awaits completion up to `timeoutS`, emits `WORKFLOW_SETTLED`, and returns compact `WorkflowResult` (or promotes smoothly to background via `promoteSyncWaitToAsync` on `WaitTimeout`).
3. **`send(req)`**: Dual dispatch per §2.3 (running leaf non-blocking `follow_up`/`steer` vs terminal single-tx `resumeRun` with optional sync wait).
4. **`ps(req)`**:
   - Without `run_id`: lists active (`--all` includes terminal) direct child workflows (`LIMIT 30`, `ORDER BY created_at DESC`).
   - With `run_id`: lists per-node status table including **individual `node_session_id`s for multi-instance `foreach` / `loop` nodes** so callers can disambiguate `send` / `logs`.
5. **`logs(req)`**:
   - Inspects a node's messages (`tail` clamped `1..30`, default `15`) addressed by `run_id` + `node` (or `node_session_id`).
   - Optional `exportFile`: strictly forbidden when parent is `read_only === true`; resolved via `FileBackend` restricted to `rootKind === "workspace"` (rejecting `.git/` and escapes), checked via `lstat` refusing overwrite with `workflow_export_path_exists`, written with mode `0o600`.
6. **`wait(req)`**:
   - Waits on 1, multiple, or `"all"` (default when omitted) active direct child workflows under suspended slot (`mode: "all" | "any"`).
   - `mode === "any"` MUST promote remaining attached drivers via `promoteSyncWaitToAsync`, placing Branch-A results in `also_completed` and firing `WORKFLOW_SETTLED` on all promoted/demoted items (zero result loss).
   - `mode === "all"` uses a local `AbortController` so an error on one target cancels sibling waiters immediately.
7. **`kill(req)`**:
   - Cancels a single `run_id`, a single `node` within a `run_id`, or `"all"` active direct child workflows; updates unclaimed `queued` driver journals to `cancelled` per §2.3.

---

## 4. Dual Official Tool Shells

All shell tools MUST declare `asyncCapable` explicitly so multi-call LLM turns run concurrently.

### 4.1 Official JSON `2+1` Toolset (`createWorkflowTools` / `create_workflow_tools`)

| Tool Name | Primitive | `asyncCapable` | Capability Tag | Parameters |
|---|---|---|---|---|
| `run_workflow` | `run` / `check` | `true` | `run` / `workflow_run` | Mutually exclusive: `template` / `file` / `yaml`; optional: `args` (object), `input` (string), `path` (string[]), `dry_run` (bool), `background` (bool), `timeout_s` (number), `note` (string) |
| `message_workflow` | `send` | `true` | `message` / `workflow_message` | Required: `run_id`, `node`, `message`; optional: `node_session_id`, `steer` (bool), `background` (bool), `timeout_s` (number) |
| `manage_workflows` | `templates` / `syntax` / `ps` / `logs` / `wait` / `kill` | `action !== "kill"` | `manage` / `workflow_manage` | Required: `action` (`"templates"\|"syntax"\|"ps"\|"logs"\|"wait"\|"kill"`); optional: `run_id` (string / string[] / `"all"`, omitted `wait` defaults `"all"`), `node`, `node_session_id`, `tail` (default 15), `timeout_s`, `all` (bool), `mode` (`"all"\|"any"`), `export_file` (string), `reason` (string, for `kill`); unknown `action` throws `RuntimeRequestError("invalid_options", ...)` |

### 4.2 Official In-Process Virtual CLI `workflow_ctl` (`createWorkflowCliTool` / `create_workflow_cli_tool`)

- **Schema**: `{ command: string, input?: string }`, `required: ["command"]`, `asyncCapable: true`, capability tag `cli` / `workflow_cli`.
- **Decoupled executor**: Export `executeWorkflowCli(argv, input, manager, ctx)` / `execute_workflow_cli(argv, input, manager, ctx)` cleanly decoupled from tool binding.
- **Subcommands**: `templates`, `syntax`, `check`, `run`, `send`, `ps`, `logs`, `wait`, `kill`, plus `--help` / `<subcmd> --help`.
- **Flags & Aliases**:
  - `--arg key=value` (`multi: true, splitComma: false`): parses JSON literals (booleans, numbers, arrays, objects) and keeps plain strings verbatim without splitting commas.
  - `--input-text "..."`, `--path <nodes>`, `--node-session <sid>`, `--export-file <path>`, `--bg`, `--timeout <sec>`, `--steer`, `--tail <n>`, `--all`, `--any`, `--reason "..."`, `--note "..."`, `--file <path>`, `--template <name>`.
  - Canonical aliases (succeed with 1-line hint): `validate` → `check`, `create`/`submit` → `run`, `list`/`status`/`leaves` → `ps`, `cancel` → `kill`, `--background` → `--bg`, `--tpl` → `--template`.
  - Unquoted bare shell operators (`&&`, `||`, `;`, `|`, `` ` ``, `$(`) rejected outside quotes; quoted text and inline YAML in `input` pass through verbatim.

---

## 5. Cross-Language Naming Mapping

| Concept | TypeScript (`power-loop-ts`) | Python (`power-loop`) |
|---|---|---|
| Core manager | `WorkflowManager` / `createWorkflowManager` | `WorkflowManager` / `create_workflow_manager` |
| JSON `2+1` factory | `createWorkflowTools(manager, opts)` | `create_workflow_tools(manager, ...)` |
| Virtual CLI factory | `createWorkflowCliTool(manager, opts)` | `create_workflow_cli_tool(manager, ...)` |
| Decoupled CLI executor | `executeWorkflowCli(argv, input, manager, ctx)` | `execute_workflow_cli(argv, input, manager, ctx)` |
| Driver settled callback | `onWorkflowDriverSettled` | `on_workflow_driver_settled` |
| Final transient delivery ref | `final(..., { deliverInputRef })` | `_final_tx(..., deliver_start_ref=...)` |
| Lifecycle hooks | `HookPoint.WORKFLOW_{BEFORE_RUN,STARTED,SETTLED,SIGNALED}` | `HookPoint.WORKFLOW_{BEFORE_RUN,STARTED,SETTLED,SIGNALED}` |
| Capability tag | `ToolDefinition.workflowCapability` | `ToolRuntimeContract(capabilities=("workflow_*",))` |
| Shared CLI comma switch | `CliFlagSpec.splitComma` | `CliFlagSpec.split_comma` |

---

## 6. Required Conformance Verification Matrix (12 High-Risk Scenarios)

Both TypeScript and Python SDKs MUST pass automated tests covering all 12 scenarios:

1. **Synchronous `run` with zero duplicate parent wake**: Sync workflow finishes and returns compact `WorkflowResult` without re-waking parent; normal async run executes 0 extra SQL.
2. **Timeout promotion to background & `wait(mode="any")` `also_completed`**: `run --timeout` promotes via `promoteSyncWaitToAsync`; `wait(any)` returns concurrent sibling completion in `also_completed` and fires `WORKFLOW_SETTLED`.
3. **Failed/cancelled workflow fidelity under `attachSyncWait`**: After leaf nodes complete (`workflow_node_result` rows marked `completed`) and the workflow itself fails or is cancelled, `attachSyncWait` / `wait` MUST report `failed` / `cancelled` (NEVER `completed`), and `parentHasUnconsumedResult` uses dynamic `workflow_result`.
4. **Dual `send` semantics & `persisted_route` immutability**: `send` to a running leaf delivers non-blocking `follow_up`/`steer` (`sent_to_leaf`); `send` to a terminal workflow triggers single-transaction `resume_run` (reusing upstream, recomputing downstream, storing `continuation.resume_meta`, settling via `deliverInputRef` without mutating `sessions.result_route_json.input_ref`).
5. **`onWorkflowDriverSettled` across all terminal paths**: Fires accurately for sync completion, `--bg` completion, timeout-promoted completion, and failure/recovery paths.
6. **Depth (`depth + 2`) & read-only enforcement**: Rejects submission when `parent.depth + 2 > maxSpawnDepth`, when `agentDepth >= maxAgentDepth`, inside a `workflow_node`, or when `parent.read_only === true`; strips all workflow tools on leaf/workflow nodes.
7. **YAML & `WorkflowCeiling` Fail-Closed guards**: Rejects `uses: skill:`, rejects `uses: file:` when `allowWorkspaceFiles === false` or non-`.md` / escape, aggregates multiple missing `uses: file:` diagnostics in one `check` pass, Fail-Closes `inheritParentTools === false && tools == null` to empty tools, rejects over-ceiling `tools`/`skills`, and clamps `allowed_skills` on leaf creation.
8. **`kill` cleanup of unclaimed `queued` driver**: Cancelling an unclaimed `queued` workflow marks its `workflow:run:<run_id>` journal `cancelled` + `aggregate_delivered = true`.
9. **Long-session 200+ closed workflows & multi-instance `ps`**: With >205 closed workflow drivers, active `ps`, `ps --all` (DESC), and direct `run_id` lookup never go blind; `ps <run_id>` surfaces per-instance `node_session_id` for `foreach`/`loop` nodes.
10. **`cli_kit` `splitComma: false` & verbatim `input`**: `--arg items='["a","b"]' --arg note="hello, world"` preserves commas intact; inline YAML in `input` containing Markdown backticks, `&&`, and `|` passes through verbatim; unquoted bare shell operators outside quotes are rejected.
11. **`logs --export-file` safety**: Writes inside workspace at `0o600`, rejects existing path (`workflow_export_path_exists`), rejects workspace escapes / `.git/`, and is blocked when parent is `read_only === true`.
12. **Backward compatibility & Python `capacity = 1` starvation freedom**: Legacy `registerWorkflowTool` / `registerWorkflowTools` / `CREATE_WORKFLOW_DEFINITION` and frozen Python `STABLE_API` / `yaml.py` native tests remain 100% intact; Python `capacity = 1` concurrent sync workflow passes without leaf starvation deadlock; Python 3-DB (SQLite / PostgreSQL 16 / MySQL 8.4) `test_send_sql_profile.py` has 0 SQL budget regression.
