# 08. Unified `SubagentManager`, `sync_wait` Protocol, `cli_kit` & Dual Tool Shells

> Additive kernel & runtime specification for **Power-Loop Session-Core (Schema 18 / Protocol 43)**.
> Preserves **zero Schema 18 DDL changes**, **zero Protocol 43 wire regressions**, **zero extra SQL** on normal `send` and normal async child delivery hot paths (frozen budgets `<= 7/7/8` fused, `<= 10/10/11` standard, `+0` control SQL per tool round, `<= 3/3/4` `periodicTick`), and **full backward compatibility** for legacy async `createSpawnAgentTool` / `createMessageAgentTool` consumers.

---

## 1. Motivation & Design Invariants

Multi-agent orchestration requires both **synchronous call-and-wait** (default for focused subtasks, parallelized by issuing multiple concurrent tool calls in one LLM turn) and **explicit background dispatch** (`background=true` / `--bg`) with follow-up messaging, live inspection, waiting, and subtree cancellation.

To avoid fragmented wrappers across host platforms, the SDK standardizes:

1. **Unified distributed execution channel**: Both synchronous and asynchronous subagents MUST execute through the same durable child session path (`createChild` / `accept(AndClaim)` + `wakeTransport.publishWake`). Implementations MUST NOT create orphan root sessions via `openSession` for synchronous delegation.
2. **Protocol-agnostic core (`SubagentManager`)**: All role resolution, monotonic read-only enforcement, naming/LRU hygiene, `sync_wait` coordination, L2+ subscription defaults, and lifecycle hooks live in one reusable core service (`power-loop-ts` and `power-loop` Python in 1:1 parity).
3. **Decoupled official shells**: Two thin, zero-duplication LLM shells sit over `SubagentManager`:
   - **JSON `2+1` Toolset**: `spawn_agent`, `message_agent`, `manage_agents`
   - **In-Process Virtual CLI**: `agent_ctl(command, input?)` built on a reusable lexical CLI kit (`cli_kit`) that never spawns `/bin/sh`.
4. **Backward compatibility**: Legacy async `createSpawnAgentTool` / `createMessageAgentTool` APIs MUST retain their existing immediate-async signatures and return payloads (`{ session_id, start_message_id }`) so existing consumers are unaffected.

---

## 2. Runtime & Store Primitives

### 2.1 Reference-Counted Concurrent Execution Slot Suspension

When a parent LLM turn executes multiple synchronous subagent tool calls concurrently within a single tool batch (e.g., `toolBatchConcurrency = 4`), each concurrent wait MUST temporarily release the parent's LLM concurrency slot without prematurely clearing sibling suspensions:

- **TypeScript (`RuntimeWorker`)**:
  - Replace boolean/set slot tracking with `suspendedSlotCounts: Map<string, number>`.
  - On entering `withSuspendedSlot(sessionId, fn)` for a non-driver active turn: increment count; invoke `wakeQueuedSessions()` **only on `0 -> 1`**.
  - On exiting in `finally`: decrement count; remove map entry **only on `1 -> 0`**.
  - `occupiedLlmSlots` skips any session present in `suspendedSlotCounts`.
  - *Explicit trade-off*: TS does not enforce FIFO blocking re-acquisition on resume, allowing a brief transient `capacity + 1` overshoot in favor of low complexity.
- **Python (`RuntimeWorker`)**:
  - Reuse the existing reference-counted `worker.suspend_execution_slot(ctx, cancel_token=..., child_sids=...)` primitive (which already maintains `_slot_suspend_depth`, FIFO `_reacquire_slot` backpressure, and `_awaited_children` priority scheduling).

### 2.2 Runtime, ExecutionEnvironment & ToolRuntimeContext Contracts

| Surface | TypeScript (`power-loop-ts`) | Python (`power-loop`) | Purpose |
|---|---|---|---|
| `Runtime` | `readonly hooks: AgentHooks \| null` | `runtime.hooks` | Process-level observability hooks |
| `ExecutionEnvironment` | `runtimeEnv?: RuntimeEnv \| null` | `runtime_env: RuntimeEnv \| None` | Carries active `FileBackend` & workspace roots into tool execution |
| `ToolRuntimeContext` | `readonly cancelSeq?: number \| null`<br>`readonly hooks?: AgentHooks \| null`<br>`readonly runtimeEnv?: RuntimeEnv \| null` | `cancel_seq: int \| None`<br>`hooks: AgentHooks \| None`<br>`runtime_env: RuntimeEnv \| None` | Injects turn-frozen `batch.cancelSeq` (avoiding live DB re-read races), per-turn isolated `hooks`, and active `runtimeEnv` |

### 2.3 Zero-DDL `sync_wait` Protocol (`result_route_json.sync_wait`)

Synchronous waiting stores its coordination state inside the existing child `{p}sessions.result_route_json` JSON object (where `{p}` is the configured table prefix, default `pl_`, per `01-schema-18.md`) under the optional runtime key `"sync_wait"`:

```json
{
  "target": { "store_id": "...", "session_id": "<parentSid>" },
  "result_kind": "agent_result",
  "sync_wait": {
    "message_id": "<exact {p}follow_up_queue.item_id awaited>",
    "parent_owner_epoch": 42,
    "parent_cancel_seq": 0
  }
}
```

Implementations MUST uphold **four atomic invariants**:

#### Invariant 1 — Transactional Merge-Write on `createChild` and `accept` / `acceptAndClaim`
1. **`createChild(..., { syncWait? })`**:
   - When `syncWait` is provided, writes `result_route_json.sync_wait` inside the child creation transaction and MUST NOT set `has_async_waits = true` on the parent route.
   - On idempotent retry (`newlyCreated === false`), if the child session is still `queued`, emit an idempotent `publishWake` for the child.
   - **Canonical base-route parity**: `"sync_wait"` MUST be included in the runtime-flag ignore set (Python `_ROUTE_RUNTIME_FLAGS`, TS canonical base-route normalization) so idempotent `createChild` retries never raise `creation_conflict` after `"sync_wait"` is cleared on completion.
2. **`accept()` / `acceptAndClaim(..., { syncWaitPatch? })` Dual Path**:
   - **Fast path (`syncWaitPatch == null`)**: MUST execute the original zero-pre-`SELECT` path (**0 extra SQL** for normal user `send` and async subagent `send`).
   - **Sync-wait patch path (`syncWaitPatch != null`)**: Lock only the child session row (`lockSessionRow`, single row, no parent lock, zero deadlock risk), read existing `result_route_json`, enforce the **Single Active Sync Waiter Constraint** (if an existing `route.sync_wait` references a different `{p}follow_up_queue` item whose status is still non-terminal, reject with a clear conflict error advising the caller to wait or use `--bg`), then **merge** `sync_wait` into the existing JSON object—NEVER overwriting sibling runtime flags (`has_async_waits`, `has_timers`, `rewake_quota`, etc.).

#### Invariant 2 — `final()` Exact `settledIds` Matching & Six-Part Safety Guard
1. **Short-circuit guards (0 extra SQL on async hot paths)**:
   - If `route?.sync_wait` is absent: skip the entire sync-wait branch (0 extra SQL on normal async child delivery; Python MySQL path MUST preserve 9-bit `LAST_INSERT_ID` packing and `route_changed` flag coupling).
   - If `awaitingContinuation === true`: no input reaches terminal state in this round (`settledIds = ∅`). Implementations MUST skip the entire `sync_wait` matching and cleanup branch and **preserve `route.sync_wait` intact** until a subsequent round actually settles the awaited input.
2. **Exact settled set matching**:
   - Compute `settledIds = { ref.message_id for ref in batch.inputRefs } ∪ settledWaitingContinuationItemIds`.
   - NEVER match against the immutable initial `routeInputRef.message_id`.
3. **Preserve queued next-round `sync_wait`**:
   - If `!settledIds.has(sw.message_id)`, check `{p}follow_up_queue` for `sw.message_id`. If it is still `pending`, `delivered`, or `waiting_continuation`, **DO NOT delete `route.sync_wait`** (it belongs to a queued subsequent synchronous request); process the current round normally as async delivery (or skip).
   - Delete `route.sync_wait` (`routeDirty = true`) only when `settledIds.has(sw.message_id)` or `sw.message_id` is absent/already terminal.
4. **Six-part parent liveness check** (when `settledIds.has(sw.message_id)` and `!awaitingContinuation`):
   Read/lock `parentRow` (respecting deep-first lock order: child row is already held before parent row) and verify all five parent predicates:
   1. `parentRow.lifecycle === "open"`
   2. `parentRow.execution_state === "running"`
   3. `parentRow.owner_epoch === sw.parent_owner_epoch`
   4. `parentRow.owner_lease_until_ms > dbNow`
   5. `parentRow.cancel_seq === sw.parent_cancel_seq`
   - **All 6 satisfied**: suppress writing `agent_result` into parent `{p}follow_up_queue` and suppress parent wake. Child `{p}messages` and `{p}follow_up_queue` terminal state commit normally so the awaiting `client.wait` receives the result immediately without duplicate parent wake.
   - **Any check fails**: fall back to standard async `agent_result` delivery into parent `{p}follow_up_queue` + parent wake.
5. **Honest `SIGKILL` crash boundary**: If the parent worker receives `SIGKILL` while its lease is still valid and the child settles inside that lease window, the parent turn is interrupted via `lease_expired_mid_turn` on takeover; the child's full final output remains durably stored in the child session and can be retrieved via `ps` / `logs` without re-running the child.

#### Invariant 3 — `attachSyncWait` & `promoteSyncWaitToAsync` Atomic Transactions (Deep-First Lock Order)
1. **`attachSyncWait(childTarget, parentTarget, parentOwnerEpoch, parentCancelSeq)`**:
   - Lock the child session row and query its latest non-terminal `{p}follow_up_queue` item (`status IN ('pending','delivered','waiting_continuation') AND terminal_status IS NULL ORDER BY id DESC LIMIT 1`).
   - If found: enforce the Single Active Sync Waiter Constraint, merge `sync_wait` into child `result_route_json`, and return that `input_ref` for `client.wait`.
   - If none exists (child is already `idle`/terminal): return `{ alreadySettled: true, settledResult, ... }` with the latest completed round's output (and annotate if an unconsumed `agent_result` for that round already sits in parent `{p}follow_up_queue`).
2. **`promoteSyncWaitToAsync(childTarget, expectedMessageId, parentTarget, opts)`**:
   - **Deep-first lock ordering**: ALWAYS lock the child session row first, and lock the parent session row second **only when updating a non-root parent route**—matching `final()`'s lock order to make AB-BA deadlock impossible.
   - Inspect `{p}follow_up_queue` for `item_id = expectedMessageId`:
     - **Branch A (microsecond-race already terminal)**: `terminal_status IS NOT NULL` (i.e., `'completed'` / `'failed'` / `'cancelled'` / `'interrupted'`, covering all four Schema 18 terminal states) → read that round's terminal output and return `{ promoted: false, settledResult }`.
     - **Branch B (still active)**: `terminal_status IS NULL` → clear `result_route_json.sync_wait` (only if `sw.message_id === expectedMessageId`); if parent is non-root, merge `has_async_waits = true` into parent's `result_route_json`; return `{ promoted: true, state, rounds }`. When the child eventually finishes, it will deliver asynchronously to the parent.
3. **`wait(mode="any")` zero-loss guarantee**:
   - When `mode === "any"` wakes because target A settled, the manager MUST call `promoteSyncWaitToAsync` on every other target B that had `sync_wait` attached.
   - If target B hits **Branch A** (settled in the race window with parent inbox suppressed), B's terminal result MUST be returned in `also_completed` (never discarded). Only targets hitting **Branch B** are reported in `still_running`.

#### Invariant 4 — Parent Abort / Cancellation Propagation
- If `toolCtx.signal` aborts while awaiting `client.wait`, stop waiting immediately and rethrow/abort **without** calling `promoteSyncWaitToAsync`, allowing the parent's standard `linked` subtree cancellation to clean up the child cleanly.

---

## 3. `SubagentManager` Service Specification

### 3.1 Four Orthogonal Host Extension Ports

1. **`DefinitionCatalog`**:
   - `resolve`: `DefinitionLookup` returning `ResolvedAgentDefinition` (extended with optional `readonly readOnly?: boolean` / `read_only: bool | None`).
   - `list?`: returns `SubagentRoleSummary[]` (`{ name, description?, readOnly?, model?, aliases? }`).
   - `allowedDefinitions`: **strict 3-state semantics**:
     - `null` / `undefined` (`None`): unrestricted; all definitions in catalog are permitted.
     - Empty set (`size === 0` / `set()`): **forbids all `--role` pre-defined roles**.
     - Non-empty set: strict allowlist of permitted role names.
2. **`AdHocCeiling`**:
   - Upper bounds for custom ad-hoc subagents (`tools`, `skills`, `systemPrompt`, `systemPromptPrefix`, `model`, `maxRounds`, `reasoningEffort`, `skillNormalizer`). `tools: null` / `skills: null` inherits parent ceiling.
3. **`ReadOnlyPolicy`**:
   - `deniedTools`: hard-denied tool set whenever `effectiveReadOnly === true`.
   - `defaultTools`: safe default read-only tool subset when `effectiveReadOnly === true` and `tools` is omitted.
   - `promptNotice?`: mandatory system prompt prefix injected for read-only subagents.
4. **`RuntimeEnv` (`fileBackend`)**:
   - Resolved in order: `toolCtx.runtimeEnv ?? managerOptions.runtimeEnv`. Used for `--task-file` reads without host disk access.

### 3.2 Configuration Defaults

| Option (TS / Python) | Default | Notes |
|---|---|---|
| `maxTaskFileBytes` / `max_task_file_bytes` | `65536` (64 KiB) | Hard upper bound on `--task-file`; reject larger files without truncation |
| `maxActiveChildren` / `max_active_children` | `4` | Counts active working children only (`idle` children do not consume quota) |
| `maxOpenChildren` / `max_open_children` | `16` | Post-commit best-effort LRU ceiling on open direct children |
| `defaultSyncTimeoutS` / `default_sync_timeout_s` | `180` | Clamped to `[10, 600]` seconds |
| `defaultSubscriptions` / `default_subscriptions` | `null` / `None` | Host-configured L2+ event subscriptions (hidden from LLM by default) |
| `defaultCoalesceSeconds` / `default_coalesce_seconds` | `10` | Event coalescing window for default subscriptions |
| `allowCustomAdHoc` / `allow_custom_ad_hoc` | `true` | When `false`, `run` requires `role` |
| `exposeSubscriptions` / `expose_subscriptions` | `false` | Advanced SDK opt-in only |

### 3.3 Four Lifecycle `HookPoint`s

Added to `HookPoint` in both TypeScript and Python:

| Constant | Wire Name | Trigger Point | Key Context Fields | Directive |
|---|---|---|---|---|
| `SUBAGENT_BEFORE_SPAWN` | `subagent.before_spawn` | After role/policy resolution, before `createChild` | `parentSessionId`, `role`, `name`, `readOnly`, `mode` (`"sync"\|"bg"`), `descriptor` (mutable `host_context`/`config`), `task`, `rejectReason?` | `CONTINUE` / `SKIP` (reject spawn with `rejectReason`) |
| `SUBAGENT_SPAWNED` | `subagent.spawned` | After `createChild` + wake publish | `parentSessionId`, `childSessionId`, `name`, `role`, `mode`, `depth`, `readOnly`, `newlyCreated` | Observation |
| `SUBAGENT_SETTLED` | `subagent.settled` | When sync `run`/`send`/`wait` settles or promotes to bg | `parentSessionId`, `childSessionId`, `name`, `role`, `status`, `degradedToBg`, `durationMs`, `rounds`, `errorCode?` | Observation |
| `SUBAGENT_SIGNALED` | `subagent.signaled` | After `send` (`send`/`steer`, incl. child→parent) or `kill` | `action` (`"send"\|"steer"\|"kill"`), `fromSessionId`, `toSessionId`, `targetName?`, `mode?` | Observation |

**Dual hook dispatch**: When firing any `SUBAGENT_*` hook, `SubagentManager` MUST invoke the turn-scoped `toolCtx.hooks` first (preserving exact per-turn context isolation), followed by any distinct manager/runtime-level `options.hooks` / `runtime.hooks`. For `SUBAGENT_BEFORE_SPAWN`, if any hook returns `SKIP`, abort immediately without creating the child.

### 3.4 Seven Core Primitives & Safety Invariants

1. **`roles()`**:
   - Lists available pre-defined roles filtered by 3-state `allowedDefinitions`.
   - When `allowCustomAdHoc === true`, appends ad-hoc ceiling summary (allowed tools/skills).
2. **`run(req)`**:
   - **Monotonic Read-Only Inheritance (Security Invariant)**:
     `effectiveReadOnly = Boolean(parentCfg.read_only) || Boolean(resolvedDef?.readOnly) || Boolean(req.readOnly)`.
     When `effectiveReadOnly === true`: regardless of `independentTools` on a definition, strip/reject all `readOnlyPolicy.deniedTools`, prepend `readOnlyPolicy.promptNotice`, and persist `childDescriptor.config.read_only = true`. A read-only parent can NEVER escalate privileges via `--role`.
   - **Strict 3-State Role Resolution**:
     If `role` is specified: reject immediately if `allowedDefinitions` is an empty set or does not contain `role`; if `definitionCatalog.resolve` returns `null`/`None`, raise `definition_not_found` listing valid role names—NEVER silently degrade to ad-hoc.
   - **Name Validation, Reserved Words & TOCTOU Mutex**:
     - `name` MUST match `/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/` and MUST NOT match reserved identifiers `parent`, `all`, `self`, `none` (case-insensitive).
     - Wrap the "(duplicate open name check) + `createChild`" critical section in an in-process per-`parentSessionId` async mutex (NEVER wrapping `client.wait`), preventing concurrent `run --name dup` calls in the same turn from racing.
     - Cross-process duplicate open names: `resolveTarget(name)` MUST fail explicitly listing candidate `session_id`s if more than one open child matches.
   - **`--task-file` Security Guard**:
     - Resolve via `fileBackend.resolveTarget(taskFile, runtimeEnv, "read")`.
     - Permit ONLY `target.rootKind === "workspace"` or `target.rootKind === "readonly"`.
     - Reject `.git` / `.git/...` path segments, non-regular files / directories, symlink escapes (via `lstat` / backend), files containing NUL (`0x00`) bytes, and files where `stat.size > maxTaskFileBytes` (or reading `maxTaskFileBytes + 1` bytes exceeds limit). Reject explicitly—NEVER silently truncate.
   - **Post-Commit Deadlock-Free LRU Cleanup (`maxOpenChildren`)**:
     - Executed **after** `createChild` commits (never inside the creation transaction) as best-effort cleanup when open direct child count exceeds `maxOpenChildren` (default 16).
     - Order candidates by `updated_at ASC` (oldest idle leaf first), **skipping**: (a) children with active timers, (b) children touched/addressed by the parent in the current turn, (c) children that still have active descendants.
     - If `client.close()` fails with `SessionBusy` (concurrent `send`), skip to the next candidate without failing `run`.
   - **Default L2+ Subscriptions**: Apply `defaultSubscriptions` and `defaultCoalesceSeconds` onto the child descriptor/session config when configured by host.
3. **`send(req)`**:
   - **`to === "parent"` (case-insensitive)**: Read the current child session's live DB row (`result_route_json.sync_wait`) and parent liveness. If the parent is currently synchronously blocked waiting on this child's round, return an explicit instructional message telling the child to return its question/answer in its final response text instead of calling `send parent`. Otherwise (async child or parent timed out to background), deliver non-blocking message + wake parent and return `{ status: "sent_to_parent", message_id }`.
   - **`to` = child (`session_id` or unique open `name`)**: Enqueue via `accept` / `acceptAndClaim` (passing `syncWaitPatch` iff `!background`). Wakes `idle` children or sends `follow_up` / `steer` to `running` children. In sync mode, await under suspended slot + `client.wait`; on timeout, execute `promoteSyncWaitToAsync` and emit `SUBAGENT_SETTLED` (`degradedToBg: true`).
4. **`ps(req)`**: Compact process table (`session_id`, `name`, `role`, `state`, `rounds`, `age_s`, `depth`, 1-line `last_preview`), with optional `tree` and `all` (include closed).
5. **`logs(req)`**: Inspect descendant session state, `todo` summary, active timers, direct children, and last `tail` message previews (default `10`).
6. **`wait(req)`**: Bind `attachSyncWait` on target(s) (`session_id`, `name`, comma/array list, or `"all"`), suspend slot, await `mode = "all" | "any"` up to `timeout_s`, and on wake/timeout call `promoteSyncWaitToAsync` on remaining targets—placing any Branch-A settled results into `also_completed` and Branch-B targets into `still_running`.
7. **`kill(req)`**: For a single child or `"all"` direct children, perform subtree cascading `cancel(scope="subtree", onlyLinked=false)` followed by bottom-up `close`.

### 3.5 Immutable Depth-Based Leaf Trimming

- Implementations MUST **never** unload subagent tools at turn start based on mutable `sync_wait` state (a child whose parent times out at 180s transitions to background and still needs `send parent`).
- Tool capabilities are declared statically:
  - **TypeScript**: `ToolDefinition.subagentCapability?: "spawn" | "message" | "manage" | "cli"`
  - **Python**: `ToolRuntimeContract(capabilities=...)` using `"subagent_spawn"`, `"subagent_manage"`, `"subagent_cli"`, `"subagent_message"`.
- When `agentDepth >= maxAgentDepth` (leaf agent):
  - **JSON shell**: Remove `"spawn"` and `"manage"` tools; keep `"message"` (unless forbidden by host/read-only policy).
  - **`agent_ctl` CLI shell**: NEVER mutate a frozen `ToolDefinition` in place. Swap the tool registration to a distinct immutable constant `LEAF_AGENT_CTL_DEFINITION` whose `--help` advertises only `send parent`, and whose handler hard-rejects `run`/`ps`/`logs`/`wait`/`kill` with a depth-limit error.

---

## 4. Shared Virtual CLI Foundation (`cli_kit`)

Both `power-loop-ts/src/runtime/cli_kit.ts` and `power-loop/power_loop/runtime/cli_kit.py` provide a reusable, dependency-free in-process lexical CLI parser (reusable by Design 298 `workflow_ctl`):

1. **Pure lexical tokenization (no `/bin/sh`)**:
   - Enforces `maxCommandBytes = 8192` (8 KiB) and `maxTokens = 128`.
   - Supports single quotes `'...'`, double quotes `"..."` with `\"` / `\\` escapes, and backslash escapes outside quotes.
   - Unclosed single/double quote returns an explicit syntax error.
2. **Unquoted bare shell-operator rejection**:
   - During tokenization, **only outside single/double quotes**, reject bare shell operators: `&&`, `||`, `;`, `|`, unquoted backtick `` ` ``, and unquoted `$(`.
   - Return an actionable guidance message explaining that this is an in-process single-command tool (not a shell) and parallel commands must be issued as multiple tool calls in the same turn.
   - Text inside single/double quotes (including Markdown backticks, `&&`, `|`, `;`, `$(...)`) and the separate `input` parameter MUST pass through verbatim without false positives.
3. **Multi-value flags**: Flags declared as multi-value (e.g., `--tools`, `--skills`) accept both comma-separated values (`--tools read_file,grep`) and repeated flags (`--tools read_file --tools grep`).
4. **Prefix stripping & alias normalization**: Strip redundant leading tool/alias prefix (e.g. `agent_ctl` / `subagent`). Normalize configured aliases and attach a single-line canonical hint without failing the call.
5. **Typo correction**: For unknown subcommands or flags, compute Levenshtein distance and suggest the closest valid candidate when `distance <= 2` alongside one copy-pasteable example.
6. **`--help` rendering**: Progressive disclosure per subcommand (`<tool> --help`, `<subcmd> --help`).

---

## 5. Dual Official Shells

All shells MUST explicitly declare `asyncCapable` so multi-call LLM turns execute concurrently under `toolBatchConcurrency`:

### 5.1 Official JSON `2+1` Toolset (`createSubagentTools` / `create_subagent_tools`)

| Tool | Primitive | `asyncCapable` | Capability Tag | Flat Parameters |
|---|---|---|---|---|
| `spawn_agent` | `run` | `true` | `spawn` / `subagent_spawn` | `task` (or `task_file`); optional: `role`, `name`, `read_only`, `background` (default `false`), `effort`, `timeout_s`, `task_file`; when `allowCustomAdHoc=true`: `tools`, `skills`, `system_prompt`, `max_rounds`, `model` |
| `message_agent` | `send` | `true` | `message` / `subagent_message` | `to`, `message`; optional: `steer` (default `false`), `background` (default `false`), `timeout_s` |
| `manage_agents` | `roles` / `ps` / `logs` / `wait` / `kill` | `action !== "kill"` | `manage` / `subagent_manage` | `action` (`"roles"\|"ps"\|"logs"\|"wait"\|"kill"`); optional: `target`, `tail` (default `10`), `timeout_s`, `tree` (default `false`), `mode` (`"all"\|"any"`) |

### 5.2 Official In-Process Virtual CLI `agent_ctl` (`createSubagentCliTool` / `create_subagent_cli_tool`)

- **Schema**: `{ command: string, input?: string }`, `required: ["command"]`, `asyncCapable: true`, capability tag `cli` / `subagent_cli`.
- **Decoupled execution entrypoint**: Export `executeSubagentCli(argv, input, manager, ctx)` / `execute_subagent_cli(argv, input, manager, ctx)` cleanly separated from tool wrapping so future sandbox UDS clients can bind 1:1.
- **Subcommands**: `roles`, `run`, `send`, `ps`, `logs`, `wait`, `kill`, plus `--help` / `<subcmd> --help`.
- **Canonical aliases (succeed with 1-line hint)**:
  - Subcommands: `list` → `ps`, `status` → `logs`, `cancel` / `close` → `kill`
  - Flags: `--def` → `--role`, `--ro` → `--read-only`, `--background` → `--bg`

---

## 6. Cross-Language Naming Mapping

| Concept | TypeScript (`power-loop-ts`) | Python (`power-loop`) |
|---|---|---|
| Core manager | `SubagentManager` / `createSubagentManager` | `SubagentManager` / `create_subagent_manager` |
| JSON `2+1` factory | `createSubagentTools(manager, opts)` | `create_subagent_tools(manager, ...)` |
| Virtual CLI factory | `createSubagentCliTool(manager, opts)` | `create_subagent_cli_tool(manager, ...)` |
| Decoupled CLI executor | `executeSubagentCli(argv, input, manager, ctx)` | `execute_subagent_cli(argv, input, manager, ctx)` |
| Shared CLI kit | `src/runtime/cli_kit.ts` | `power_loop/runtime/cli_kit.py` |
| Leaf CLI tool definition | `LEAF_AGENT_CTL_DEFINITION` | `LEAF_AGENT_CTL_DEFINITION` |
| Store sync-wait attach | `attachSyncWait(...)` | `attach_sync_wait(...)` |
| Store sync-wait promote | `promoteSyncWaitToAsync(...)` | `promote_sync_wait_to_async(...)` |
| Lifecycle hooks | `HookPoint.SUBAGENT_{BEFORE_SPAWN,SPAWNED,SETTLED,SIGNALED}` | `HookPoint.SUBAGENT_{BEFORE_SPAWN,SPAWNED,SETTLED,SIGNALED}` |

---

## 7. Required Conformance Verification Matrix

Both TypeScript and Python SDKs MUST pass unit & integration coverage for all 12 critical scenarios:

1. **Concurrent sync `run` without deadlock**: 3 parallel sync `run` calls in one turn verify `asyncCapable` concurrency, ref-counted slot suspension, and `capacity=1` zero deadlock.
2. **Multi-round `send(sync)` & queued `sync_wait` preservation**: Send #2+ suppresses duplicate parent wake without deleting a queued Send #3 `sync_wait`.
3. **Local `acceptAndClaim` merge safety**: Zero `fuseLocalSend` race and zero overwrite of `has_async_waits` / `has_timers` / `rewake_quota`, plus **0 extra SQL** when `syncWaitPatch == null`.
4. **`awaitingContinuation` short-circuit**: An L1 round pausing for L2 continuation preserves `route.sync_wait` until the L1 round truly settles.
5. **`wait(mode="any")` zero result loss**: Concurrent sibling completion in the promote race window is returned in `also_completed`.
6. **`promoteSyncWaitToAsync` dual branches & 6-part fallback**: Branch A returns `settledResult`; Branch B promotes to async; parent `owner_epoch` change, lease expiry, or `cancel_seq` bump falls back to async inbox delivery.
7. **Concurrent duplicate `--name` mutex**: Parallel `run --name dup` in the same turn produces zero TOCTOU duplicates; reserved names (`parent`/`all`/`self`/`none`) are rejected.
8. **Post-commit `maxOpenChildren` LRU**: Skips children with active timers or touched in current turn; tolerates `SessionBusy`; zero AB-BA deadlock.
9. **Monotonic read-only inheritance & 3-state `allowedDefinitions`**: Read-only parent spawning `--role coder` (even with `independentTools=true`) stays strictly read-only with `deniedTools` stripped; empty `allowedDefinitions` rejects all `--role`; unknown role throws `definition_not_found`.
10. **`--task-file` guard**: Rejects path traversal, `.git/`, directories, binary NUL files, and files `> maxTaskFileBytes` without silent truncation.
11. **Immutable leaf depth trimming**: Leaf subagent transitioned to background after parent timeout can still `send parent`; while parent is synchronously waiting, `send parent` returns anti-deadlock guidance.
12. **`cli_kit` & `agent_ctl` parser hygiene**: Rejects unquoted bare shell operators (`&&`, `||`, `;`, `|`, `` ` ``, `$(`), passes quoted Markdown backticks/`&&` and `input` verbatim, supports comma + repeated multi-value flags, alias hints, Levenshtein `<= 2` suggestions, and `--help`.
