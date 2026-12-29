# 03 · Ownership, Lease Fencing & Inbox State Machine

> Normative reference: `power-loop` `v14.14.0` (`801b202`), files `power_loop/agent/{runtime_store,runtime_worker,runtime_client,follow_up,pending_tools}.py`, `power_loop/runtime/store/closing.py`.
> Conformance vectors: [`vectors/inbox_transitions.json`](../vectors/inbox_transitions.json), [`vectors/lease_fencing.json`](../vectors/lease_fencing.json).

---

## 1. Session Lifecycle & Execution States

### 1.1 `lifecycle`

`open` → `suspended` | `closing` → `closed`.

- **`open`**: accepts inputs, can be claimed and executed.
- **`suspended`**: rejects `accept()` with `RuntimeRequestError("session_suspended")`; descriptor may still be configured.
- **`closing` / `closed`**: rejects `accept()` with `RuntimeRequestError("session_closed")`.
- **`close(target, actor)`**:
  - Idempotent if already `closed`.
  - Raises `SessionBusy` if `execution_state != 'idle'`, `wake_pending_count > 0`, any row in `{p}follow_up_queue` has `status = 'waiting_continuation'`, or any child with `cancel_propagation = 'linked'` has `lifecycle IN ('open', 'suspended')`.
  - Sets `lifecycle = 'closed'`, `pending_count = 0`, `pending_bytes = 0`, and voids any remaining `pending` (non-wake) inbox rows with `status = 'void'`, `terminal_status = 'cancelled'`, `cancel_by = 'removed'`, `error_code = 'session_closed'`.

### 1.2 `execution_state` & Owner Triad Invariant

- `idle`: no active owner (`owner_node_id`, `owner_boot_id`, `owner_lease_until_ms` ALL `NULL`), no active run.
- `queued`: no active owner (all 3 `NULL`), at least one wake-eligible work item or recovery trigger awaiting a worker.
- `running`: actively owned by one worker (`owner_node_id`, `owner_boot_id`, `owner_lease_until_ms` ALL `NOT NULL`).

### 1.3 Descriptor Hot-Update (`configure_session`)

- When `execution_state != 'running'`: updates `descriptor_json` and `descriptor_hash` immediately and clears `next_descriptor_json/hash`.
- When `execution_state == 'running'`: stages update in `next_descriptor_json` / `next_descriptor_hash`.
- Staged descriptors are promoted atomically (`descriptor_json = COALESCE(next_descriptor_json, descriptor_json)`, clearing `next_descriptor_*`) inside `claim` and `accept_and_claim`.

---

## 2. Lease Ownership, Renewal, Expiry & `owner_epoch` Fencing

### 2.1 Claim & `owner_epoch` Monotonicity

When a worker (`node_id`, `boot_id`, `ttl_s > 0`) claims a session:
- **Normal claim**: transitions `execution_state` from `'queued'` (or `'idle'` on fused `accept_and_claim`) to `'running'`, sets `owner_node_id`, `owner_boot_id`, `owner_lease_until_ms = db_now_ms + ttl_ms`, increments `owner_epoch = owner_epoch + 1`, and increments `send_index = send_index + 1` (and `next_seq` unless `workflow_driver` or pre-staged ready item).
- **Concurrent claim exclusion**: a second worker attempting `claim()` while `execution_state = 'running'` and `owner_lease_until_ms > db_now_ms` MUST receive `None` (0 rows updated).
- **Database clock authority**: lease timestamps and expirations MUST use the database server clock (`_now_sql()`), not worker wall clocks:
  - SQLite: `CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)`
  - PostgreSQL: `CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)`
  - MySQL: `FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000)`

### 2.2 Batch Lease Renewal (`batch_renew`)

- Uses `{p}idx_sessions_node_active (owner_node_id, execution_state, owner_boot_id)`.
- Renews all active leases owned by `(node_id, boot_id)` where `execution_state = 'running'` and `owner_lease_until_ms > db_now_ms`.
- Advances `owner_lease_until_ms = db_now_ms + ttl_ms` while keeping `owner_epoch` **unchanged**.
- Returns current `(session_id, owner_epoch, cancel_seq, cancel_by, cancel_reason, lifecycle)` so the worker can detect mid-run cancellations without extra SQL.
- **MySQL deadlock avoidance**: reads active `(session_id, owner_epoch)` ordered by `session_id ASC`, then updates `FORCE INDEX (PRIMARY)` filtered by `(session_id, owner_epoch)` to match `final()` lock ordering (`PRIMARY -> secondary`).

### 2.3 Expiry Discovery & Crash Reclaim

- `discover_expired_leases(limit = 32)` scans `{p}idx_session_recovery` for `execution_state = 'running' AND owner_lease_until_ms <= db_now_ms`.
- `reclaim_running(target, expected_epoch, node_id, boot_id, ttl_s)` atomically takes over ownership of an expired `'running'` session (`claim()` only claims `'queued'` sessions):
  - Increments `owner_epoch = owner_epoch + 1`.
  - Replaces `owner_node_id`, `owner_boot_id`, `owner_lease_until_ms`.
  - Sets `ClaimedBatch.is_reclaimed = True`, preserves the in-flight `send_index`, and inspects existing `{p}messages` for `reclaimed_has_assistant`, `reclaimed_next_round_index`, and `reclaimed_pending_tool_seq`.
- `graceful_release(node_id, boot_id)` immediately sets `owner_lease_until_ms = 0` for all running sessions of that worker boot so peer workers can reclaim without waiting for TTL expiry.

### 2.4 `owner_epoch` Fencing (Split-Brain Prevention)

Every lease-scoped mutation (message append, runtime-state owned write, `claim_follow_up`, `final`, `cancel_active`) MUST predicate on `session_id = ? AND execution_state = 'running' AND owner_epoch = ?` (and where applicable `send_index = ?`).
- If `0` rows match, the stale worker MUST abort with `SessionLeaseLost` and MUST NOT modify `{p}follow_up_queue`, `{p}messages`, or parent result queues.

### 2.5 Worker Factory Build Failure Backoff (`14.11.2`)

- `RuntimeWorker` tracks per-session build failures keyed by `(kind, definition_ref, model_profile_ref, tool_profile_ref, hook_profile_ref, resource_profile_ref, config.configuration_version)` (bounded map `_MAX_BUILD_BACKOFF = 512`).
- Exponential delay: `min(build_failure_max_backoff_s, build_failure_backoff_s * 2 ** min(attempts - 1, 16))`.
- Descriptor changes reset the attempt counter; optional terminalization cap fails the input after configured retries.

---

## 3. `follow_up_queue` Inbox State Machine

### 3.1 Capacity & Limits

| Constant | Default | Meaning |
|---|---:|---|
| `SOFT_PENDING_LIMIT` | `100` | Pending item cap for public `accept()` |
| `HARD_PENDING_LIMIT` | `1024` | Pending item cap for internal/system inputs (`public=False`) |
| `DEFAULT_MAX_PENDING_BYTES` | `1_048_576` | Max total `content_bytes` (`len(utf8(content_json)) + len(utf8(meta_json))`) per session |

### 3.2 `accept()` Semantics (2-SQL Fast Path + Slow Diagnostic Path)

1. **Zero-SQL Pre-validation**:
   - `priority in {"normal", "urgent"}`
   - Public calls reject `message_id` starting with `("res_", "wfc_", "sys_")`, reject `kind not in {"user", "system_notice"}`, reject `result_kind is not None`, reject `meta is not None`, reject `max_rounds is not None`.
   - Compute `request_hash` (see `02-protocol-43.md §4`) and `content_bytes`.
2. **Idempotency on `(session_id, item_id)`**:
   - Same `(session_id, item_id)` with identical `request_hash` → return existing `Receipt(newly_accepted=False)` without duplicating counters or rows.
   - Same `(session_id, item_id)` with different `request_hash` → raise `RuntimeRequestError("request_conflict")`.
3. **Counter & State Updates**:
   - **`wake = True` (`wake = 1`)**: increments `inbox_version += 1`, `wake_inbox_seq += 1`, `wake_pending_count += 1`, `pending_count += 1`, `pending_bytes += content_bytes`. If `execution_state == 'idle'`, flips `execution_state = 'queued'` and clears `cancel_by = NULL` (`need_wake = True`).
   - **`wake = False` (`wake = 0`)**: increments ONLY `inbox_version += 1`, `pending_count += 1`, `pending_bytes += content_bytes`. Does NOT increment `wake_inbox_seq` or `wake_pending_count`, and does NOT flip `'idle'` to `'queued'` (`need_wake = False`).
4. **Deadline Expiry**:
   - If `deadline_ms <= db_now_ms`, reject with `RuntimeRequestError("deadline_expired")`.

### 3.3 Priority Ordering & Delivery (`claim` / `claim_follow_up`)

- Pending rows are drained in `ORDER BY CASE WHEN priority = 'urgent' THEN 0 ELSE 1 END ASC, id ASC` (note: ASCII `'normal' < 'urgent'`, so explicit priority ranking ensures `'urgent'` precedes `'normal'`).
- On claim:
  - Drained rows transition `status`: `'pending' -> 'delivered'`, recording `delivered_at`, `delivered_seq`, `delivered_send_index`.
  - Session counters decrement `pending_count`, `wake_pending_count`, `pending_bytes`.
  - Multiple pending inputs for the same send batch are merged (`merge_batch`) into the send's user message row.
  - Inline fast-claim optimization: single-item / pre-staged creation may populate `sessions.ready_item_json` to save inbox queries.

### 3.4 `waiting_continuation` & `final()` Settlement

- **In-flight (`delivered`, `terminal_status IS NULL`)**: item has been delivered to `delivered_send_index` and is executing.
- **Suspension (`waiting_continuation`)**: when a child session (`deliver_res_kind == "agent_result"`) has unfinished async waits (e.g., an active grandchild child session / workflow / in-task timer flagged on `result_route.has_async_waits` or `has_child_workflow`) and completes its turn (`turn_passed=True` / async wait check passes), `final()` transitions its start input to `status = 'waiting_continuation'` (`delivered_send_index IS NOT NULL`, `terminal_status IS NULL`), suppresses premature parent result delivery, and releases ownership back to `'idle'` (or `'queued'` if wakeable work arrived). When the async wait completes and a subsequent send settles, `final()` settles the deferred `waiting_continuation` row to `status = 'delivered'`, `terminal_status = 'completed'`, and delivers the final `agent_result` to the parent.
- **Terminal settlement (`final()`)**:
  - Atomically inside a single transaction fenced by `(session_id, owner_epoch)`:
    1. Marks consumed/settled inbox rows `status = 'delivered'`, `terminal_status IN ('completed','failed','cancelled','interrupted')`, `result_send_index`, `result_seq`, `result_json`, `error_code`, `error_detail`, `cancel_by`, `completed_at`.
    2. If `result_route` / `reply_to_session_id` is configured and `deliver_to_parent=True`, inserts the deterministic `res_*` result input into the parent session's `{p}follow_up_queue` in the **same transaction** (with `kind = reply_result_kind` or `result_kind`).
    3. Releases session ownership (`owner_node_id = NULL`, `owner_boot_id = NULL`, `owner_lease_until_ms = NULL`) and sets `execution_state = 'queued'` if `wake_pending_count > 0` else `'idle'`.
    4. Optionally commits deferred `PendingProjection` rows (`project_messages` + `sessions.fold_stats_json`) in the same transaction.

### 3.5 Cancellation & Subtree Lock Ordering (`cancel()`)

- `scope = 'self'` (single `TargetRef` or `InputRef`) or `scope = 'subtree'` (`TargetRef` only; `InputRef` + `subtree` raises `RuntimeRequestError("invalid_options", "InputRef subtree")`).
- **Deadlock-free lock order**: `scope = 'subtree'` scans active descendants via `{p}idx_sessions_root` and locks level-by-level in **`depth DESC`**, and within each depth **`ORDER BY session_id ASC FOR UPDATE`** (deep-first, child before parent).
- Pending inbox items on cancelled targets transition `status = 'void'`, `terminal_status = 'cancelled'`, `delivered_send_index = NULL`, `result_send_index = NULL`, `completed_at = db_now_ms`.
- Running targets increment `cancel_seq`, set `cancel_by` (`'user'` / `'agent'` / `'subtree'`), and record `cancel_reason`. Cascaded descendants receive `cancel_by = 'subtree'` so their result receipts use `wake = 0`.
