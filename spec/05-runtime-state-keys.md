# 05 · `session_runtime_state` Keys & Subtree Feature Contracts

> Normative reference: `power-loop` reference implementation (`power_loop/runtime/{runtime_state,blackboard,managed_effects,child_tasks,agent_messaging,event_subscriptions}.py`, `power_loop/runtime/store/{store,retention,closing}.py`, `power_loop/workflow/journal.py`).

---

## 1. Complete `{p}session_runtime_state` Key Inventory

Primary key: `(session_id, state_key)`. Indexed by `{p}idx_runtime_state_key (state_key [text_pattern_ops on PG], session_id)` and `{p}idx_runtime_retention (updated_at, session_id, state_key)`.

| `state_key` Pattern | Owner `session_id` | Producer Module | Payload (`value_json`) & Semantics |
|---|---|---|---|
| `todo` | Agent `session_id` | `runtime/runtime_state.py` | Structured task/todo checklist maintained by the session (`TodoState` / items list); read by `child_tasks.py` for child observability (`14.13.0`). |
| `shared:<doc_key>` | Session ID or synthetic `blackboard:<scope>` | `runtime/blackboard.py` | Versioned shared blackboard document (`_DOC_KEY`); atomic CAS / row-locked updates across cooperating sessions. |
| `note:<note_id>` | Agent `session_id` | `runtime/store/store.py` | Session notes with optional expiration (`note_id`, content, TTL); expired notes are pruned lazily on read. |
| `hook:<message_seq>` | Agent `session_id` | `runtime/store/store.py` | Hook execution audit/state keyed by `message_seq`. |
| `compaction:<compact_seq>` | Agent `session_id` | `runtime/store/store.py` | Compaction record metadata keyed by `compact_seq` (`compact_seq` queried via JSON extract). |
| `timer_seq` | Agent `session_id` | `runtime/store/store.py` | Monotonic per-session timer sequence counter. |
| `timer:<id>` | Agent `session_id` | `runtime/store/store.py` | Timer JSON (`session_id`, `timer_id`, `due_at`, `note`, `status` in `armed/firing/...`, `interval_s`, `fire_count`, `last_fired_at`, `created_at`, `updated_at`, `after_delivery`). **Dialect prefix scan**: PostgreSQL MUST use `state_key LIKE 'timer:%'` (leveraging `text_pattern_ops`); SQLite & MySQL (`utf8mb4_bin`) may use `state_key >= 'timer:' AND state_key < 'timer;'`. |
| `usage:<send_index>:<round_index>` | Agent `session_id` | `runtime/store/store.py` | Per-call / per-send usage observation rows (`state_key LIKE 'usage:%'`). |
| `stats` | Agent `session_id` | `runtime/store/store.py` | Aggregated session statistics JSON. |
| `tool_context.v1` | Agent `session_id` | `runtime/tool_context.py` | Cached tool context policy/state snapshot for the session. |
| `tool_context_usage:<attempt_id>` | Agent `session_id` | `runtime/store/store.py` | Per-attempt tool-context usage telemetry (`state_key LIKE 'tool_context_usage:%'`). |
| `managed_effect:<sha256[:80]>` | Background / owning `session_id` | `runtime/managed_effects.py` | Deterministic key `"managed_effect:" + sha256_canonical([frozen["call_ref"], frozen["call_id"]])[:80]` (64-char sha256). Tracks durable phases (`prepared` → `dispatched` → `completed`/`failed`) under `owner_epoch` fencing. |
| `workflow:run:<run_id>` | `workflow_driver` `session_id` | `workflow/journal.py` | Top-level workflow run journal (`version: 1`, `run_id`, `driver_target`, `start_input_ref`, `caller_target`, `definition_ref`, `created_at_ms`, `attempt_started_at_ms`, `status`, `cancel_by`, `result`, `result_seq`, `aggregate_delivered`, `continuation`, `execution_revision`, optional `note`). |
| `workflow:node:<sha256>` | `workflow_driver` `session_id` | `workflow/journal.py` | Per-node execution journal (`NODE_LIMIT = 10000` per driver; exceeding raises `CapacityError`). Key = `"workflow:node:" + sha256_canonical(["workflow_journal_node", driver.store_id, driver.session_id, run_id, node_path, iteration_path, attempt, continuation])`. |
| `\x00workflow_route` | `workflow_driver` `session_id` | `workflow/journal.py` | Internal workflow routing metadata (`ROUTE_KEY`). |

### Explicitly NOT Stored in `{p}session_runtime_state`

- **`__pl_projection_fold` / `__pl_projection_fold/*`**: Legacy constants retained only for export filtering; MUST NEVER be written (inline `sessions.fold_stats_json` is used instead).
- **Subtree event subscriptions**: Stored in `sessions.descriptor_json` (`descriptor.config["event_subscriptions"]`) so plain `send` and `periodic_tick` incur **+0 SQL**.

---

## 2. Subagent Observability, Non-Blocking `message_agent` & Unified `auto_close` Rewake Quota (`0 / 1 / ∞`)

1. **Purely non-blocking `message_agent` & direction contract**:
   - `message_agent` (`action = "send"`) is strictly non-blocking: it enqueues a message and returns immediately without suspending the child loop or withholding `agent_result`.
   - `follow_up`: enqueues a normal-priority input (`priority = "normal"`) processed in order.
   - `steer`: enqueues an urgent-priority input (`priority = "urgent"`) delivered ahead of queued normal inputs (or absorbed mid-turn on tool boundaries where supported).
   - **Direction envelope invariant**: `child_to_parent` MUST enqueue with `kind = "system_notice"` and `item_id` prefix `"ma_"` or `"msg_"`; `parent_to_child` MUST enqueue with `kind = "user"` and `item_id` prefix `"ma_"` or `"msg_"`. Inbound parent-reply detection MUST require `is_parent_agent_message(kind, item_id) := (kind == "user" and item_id.startswith(("ma_", "msg_")))` so grandchild `L2 -> L1` `system_notice` messages NEVER falsely close an unclosed `L1 -> L0` message.
   - Target argument accepts `target_session_id` (primary) and `target` (backward-compatible alias); missing both or passing two conflicting non-empty values MUST raise `RuntimeRequestError("invalid_options")`.
2. **Unified `auto_close` rewake quota (`0 / 1 / ∞`) — 0 DDL (`sessions.result_route_json`)**:
   - No extra external `max_rewakes` or `wait_for_reply` parameters; `spawn_agent` exposes only `auto_close: boolean` (default `false`).
   - Child sessions (`parent_session_id IS NOT NULL`) track four dynamic keys in `sessions.result_route_json` (stripped from creation idempotency comparisons):
     - `last_outbound_msg_seq` & `last_outbound_msg_id`: stamped before child→parent `message_agent` delivery (compensated on `RuntimeRequestError` iff `last_outbound_msg_id == message_id`), preserved across `waiting_continuation`, and cleared on every non-waiting terminal `final()` and `recover()`.
     - `last_inbound_parent_msg_seq`: recorded across `accept_and_claim`, `claim`, `reclaim_running`, and `claim_follow_up` whenever a child absorbs an `is_parent_agent_message(kind, item_id)` row, merged in `final()`, persisted across `waiting_continuation`, and cleared on every non-waiting terminal `final()` and `recover()`.
     - `rewake_quota`: omitted (`0`) for normal `auto_close = true` completions without unclosed outbound messages; set to `1` when `auto_closed = True && delivery_error is None && unclosed_message_agent = True` (session still transitions to `lifecycle = 'closed'` so default active `list` stays clean); decremented `1 -> 0` atomically on direct-parent `accept(wake=True)`; cleared on explicit `close()`, `set_lifecycle('closed')`, `cancel(scope='self'|'subtree')`, and `closed` descendant sweeps.
   - **Unclosed detection & queued-reply guard**: On `eff_status == 'completed'` and `!awaiting_continuation`, `cand = (last_outbound_msg_seq is not None and last_in <= last_outbound_msg_seq)`. If `cand` and `wake_pending_count > 0`, check `EXISTS` in `{p}follow_up_queue` for a `pending` row matching `kind='user' AND (item_id LIKE 'ma!_%' ESCAPE '!' OR item_id LIKE 'msg!_%' ESCAPE '!')`; if present, `unclosed_message_agent = False`.
   - **Normative `agent_result` payload**: When `!unclosed_message_agent`, omit `unclosed_message_agent`, `rewake_remaining`, and `notice`. When `unclosed_message_agent == True` and `agent_result` is delivered:
     - `will_auto_close`: `unclosed_message_agent: true`, `rewake_remaining: 1`, `notice: "Child finished turn with an unclosed message_agent; session auto-closed with 1 rewake remaining (call message_agent to wake and continue once, or ignore if no reply is needed)."`
     - `!auto_close_flag`: `unclosed_message_agent: true`, `rewake_remaining: "unlimited"`, `notice: "Child finished turn with an unclosed message_agent; session remains open (call message_agent to reply and continue, or ignore if no reply is needed)."`
     - `auto_close_flag && !will_auto_close`: `unclosed_message_agent: true`, `rewake_remaining: 1`, `notice: "Child finished turn with an unclosed message_agent; auto-close is currently deferred so session remains open (call message_agent to reply and continue, or ignore if no reply is needed)."`
3. **Subtree subscription propagation & observability**:
   - Dynamic `unsubscribe` (`isRemove`) MUST also prune `lifecycle = 'closed'` agent descendants with `rewake_quota >= 1` (both `descriptor_json` and `next_descriptor_json`, keeping `lifecycle = 'closed'`). Dynamic `subscribe` (`isAdd`) targeting `"all"` (or an open ancestor) with `include_future = True` MUST also propagate to `closed(rewake_quota >= 1)` descendants with silent limit capping (`raise_on_limit = False`); direct `subscribe` targeting a closed child still raises `session_closed`.
   - Default active child `list` (`include_closed = false`) excludes `closed` sessions (including `rewake_quota = 1`). `status`, `inspect` (CLI & runtime), and `list(include_closed = true)` expose `"rewake_remaining": <int>` whenever `rewake_quota > 0`.
   - Parent sessions can inspect child trees (`idx_sessions_parent`, `idx_sessions_root`), child `todo` runtime state, status, and paginated child `{p}messages`.

---

## 3. Query-Based Subtree Event Subscriptions (`sub.v2`), Coalesced Wakes & Self-Healing

Reference: `power_loop/runtime/event_subscriptions.py`, `power-loop-ts/src/runtime/event_subscriptions.ts`.

### 3.1 Storage, Zero-Overhead Hot Path & Structural Invariants

- Pure-agent session trees (`session_kind = 'agent'`, non-`workflow_node`) store active subscriptions in `descriptor.config["event_subscriptions"]` as a list of `EventSubscriptionRecord` dicts so plain `send` and `periodic_tick` incur **+0 SQL**.
- **Pre-birth inheritance & `creation_identity_hash` isolation**: `create_child` MUST accept subscription lists separately (`extra_subscriptions` / `default_subscriptions`) and MUST NOT include `event_subscriptions` in the raw pre-inheritance descriptor hashed into `creation_identity_hash` (preventing wall-clock `expires_at_ms` TTL values from triggering `creation_conflict` on idempotent retry). Persisted `descriptor_hash` reflects the effective descriptor after inheritance.
- **`configure_session` preservation invariant**: Inside `configure_session`'s row-locked transaction, when the incoming `descriptor.config` does NOT explicitly include the `"event_subscriptions"` key, the store MUST preserve any existing `event_subscriptions` from the current effective descriptor (`next_descriptor_json ?? descriptor_json`) so host config refreshes (such as root session sync on new turns) never erase dynamic `sub_session="all"` seed subscriptions.
- **`closing` / `rebind_children` depth shifting & seed preservation invariant**: When deleting ancestors (`delete_sessions`) or rebinding children (`rebind_children`) changes a surviving subtree's depth:
  - `allowed_subscribers` MUST include `ancestors ∪ {self_sid}` so surviving nodes retain their own `sub_session="all"` seed rules.
  - For subscriptions whose subscriber moved by `delta`, compute `new_origin = origin_depth + delta`, `new_min = min_depth + delta`, and `new_max = null if max_depth is None else max_depth + delta`. If `new_origin < 0`, `new_min < 1`, or `(new_max is not None and (new_max < new_min or new_max < new_node_depth))`, **DROP** the rule (never clamp, preserving `sub.v2` relative depth & `sub_id` identity). Otherwise update `origin_depth = new_origin`, `min_depth = new_min`, `max_depth = new_max`, and `subscriber_is_root = (new_origin == 0)` (correctly handling both upward root promotion and downward demotion).
  - For subscriptions owned by an unmoved shared ancestor, prune ONLY on the upper bound (`max_depth is not None and new_depth > max_depth`), preserving relay rules on intermediate nodes where `new_depth < min_depth`.
- **Dynamic `subscribe` / `unsubscribe` locking & traversal**:
  - Traverse all descendants (including `closed`/`suspended`) via `parent_session_id` (ordered `CASE WHEN lifecycle='open' THEN 0 ELSE 1 END, depth ASC, session_id ASC`, chunking `IN (...)` to `<= 200` items, separating `MAX_OPEN_SUBTREE_NODES = 256` and `MAX_SCAN_NODES = 10_000` with fast `CapacityError`) to build `all_descendant_sids` for inbox cleanup and to reach surviving `open` descendants beneath closed intermediates.
  - Lock target nodes in deep-first order (`depth DESC, session_id ASC`), locking `caller_sid` last with unconditional `lifecycle == 'open'` (for `subscribe`) and active `owner_epoch` lease-fencing verification (for all dynamic `subscribe` and `unsubscribe` calls whenever `owner_epoch` is active, including exact-target and `future:off` calls), and re-verify locked target/subtree topology (`lifecycle`, ancestry to `caller_sid`, `depth`, `parent_session_id`, and no newly spawned children under locked parents) before committing, retrying on concurrent topology change or PG `40P01` / MySQL `1213` deadlocks.
  - `unsubscribe` voids both un-claimed `wake=0` and `wake=1` matching `sub_evt:` rows (scanned via ANSI `item_id LIKE 'sub!_evt:%' ESCAPE '!'` + app-level `startswith("sub_evt:")`) with `status='void', terminal_status='cancelled', cancel_by='removed', error_code='unsubscribed'`, updates `pending_count` / `pending_bytes` / `wake_pending_count` (flipping `execution_state='queued'` to `'idle'` when `wake_pending_count` drops to `0`, evaluating `execution_state=CASE ...` before `wake_pending_count=...` for MySQL left-to-right semantics), and NEVER decrements monotonic `wake_inbox_seq`.

### 3.2 Subscription Schema V2, Quotas & V1 Read Tolerance

| Field / Limit | Valid Values / Constraints |
|---|---|
| `sub_id` | `"sub_" + sha256_canonical(["sub.v2", subscriber_sid, rel_min, rel_max, list(definitions), list(names), list(events), list(tools)])[:16]` (relative depths; TTL & delivery excluded for in-place refresh) |
| `subscriber_session_id` | Owning ancestor/caller `session_id` (same `tenant_id` / `principal_id`) |
| `subscriber_is_root` | Boolean (`parent_session_id is None`) |
| `origin_depth` | Integer `>= 0` (subscriber's current `agent_depth`) |
| `min_depth`, `max_depth` | Absolute depth bounds (`min_depth >= 1`; `max_depth` is `null` or integer `>= min_depth`) |
| `definitions` | Sorted deduplicated `string[]` matching `specialist_definition` or `specialist_definition_aliases`; empty = wildcard |
| `names` | Sorted deduplicated `string[]` matching `config.name`; empty = wildcard |
| `events` | Non-empty sorted subset of `("spawned", "completed", "failed", "cancelled", "waiting", "tool_completed", "tool_failed")`; default `("spawned", "completed", "failed", "waiting")` |
| `tools` | Required non-empty exact tool whitelist (`1..16`, no `'*'`) when `tool_completed` or `tool_failed` is subscribed |
| `wake_mode` | `"coalesced"` (default), `"immediate"`, `"passive"` (aggregation rank: `immediate > coalesced > passive`) |
| `passive_events` | Subset of `events` forced to silent inbox-only (`wake=0`, no `coalesce_due_ms`) |
| `coalesce_seconds` | Integer `0..300`, default `10` |
| `delivery` | `"follow_up"` (default), `"steer"` (aggregation rank: `steer > follow_up`; conflicts with `wake_mode="passive"`) |
| `expires_at_ms` | UTC epoch milliseconds deadline or `null` (permanent); enforced on ingress & inheritance, never drops already-queued coalesced egress |
| `include_future` | Boolean, default `true`; `false` (snapshot mode, dynamic `subscribe` only) prevents inheritance into subsequently spawned children |
| `MAX_SUBSCRIPTIONS_PER_SUBSCRIBER` | `8` per `(session, subscriber_session_id)` |
| `MAX_TOTAL_SUBSCRIPTIONS_PER_SESSION` | `24` across all subscribers on a single session |
| `MAX_TOOL_EVENTS_PER_SEND` | `10` (11th matching tool event emits `[truncated: reached 10 tool events this send] ...`) |
| `MAX_TOOLS_WHITELIST` | `16` (non-empty `tools` rejected unless `tool_completed`/`tool_failed` is subscribed; empty `tools: []` tolerated) |
| `MAX_SUBSCRIPTION_DEPTH` | `64` (ASCII digits `^[0-9]+$` in DSL; safe integer in JSON) |
| `MAX_IDENTITY_FILTER_ITEMS` / `LEN` | `16` entries per `definitions`/`names`, max `128` chars per entry; max `8` rule clauses per `subscribe` call |
| `MAX_TTL_SECONDS` | `604800` (7 days) |

- **V1 persisted read tolerance**: Tolerant readers (`parse_persisted_subscriptions`) MUST accept legacy V1 entries lacking `definitions`, `names`, `expires_at_ms`, `include_future` (defaulting to `[]`, `[]`, `null`, `true`), ignore any legacy `scope` key, and preserve the persisted `sub_id` verbatim. Write paths emit V2 exclusively.
- **Passive-delivery isolation (`D290-P1-3`)**: `aggregate_matching_rules` computes `best_delivery` only across non-`passive` matched hits (`eff_mode != "passive"`), defaulting to `"follow_up"` when all hits are `passive`, so a `steer` rule with `passive_events` never hijacks a coexisting `coalesced` rule.

### 3.3 Deterministic Delivery, `meta_json` & Coalesced Wake Self-Healing

- Event inbox `item_id` is deterministic 56-character `subtree_event_message_id(...)` (`"sub_evt:" + sha256[:48]`, see `02-protocol-43.md §4`), ensuring idempotent delivery across retries and workers.
- Envelope header line: `[SYSTEM · SUBTREE_EVENT · 子孙任务事件推送]`, followed by structured `- key: value` lines (`event`, `source_session_id`, `agent_depth`, `timestamp_utc`, optional `send_index`, `rounds`, `tool_name`, `summary`, `error`, etc.).
- `meta_json` schema: `{"sub_evt": {"event_type", "source_session_id", "source_send_index", "tool_call_id", "planned_delay_s", "sub_ids", optional "host_managed_wake": true}, optional "coalesce_due_ms": <epoch_ms>}`.
- Coalesced wakes enqueue with `wake = 0` initially and promote via `promote_pending_wake` after `coalesce_seconds`; both `promote_pending_wake` and startup self-healing (`_recover_coalesced_sub_evts` / `findCoalescedSubEvtsWithDue`) MUST skip rows with `meta.sub_evt.host_managed_wake === true` unless `include_host_managed=True`, scan via `item_id LIKE 'sub!_evt:%' ESCAPE '!'` + `startswith("sub_evt:")`, and quarantine malformed `sub_evt:` rows with `error_code='corrupt_sub_evt'`.

---

## 4. Retention Cleanup Predicates

Reference: `power_loop/runtime/store/retention.py`.

- Orphaned session-scoped `shared:*` rows (where `session_id NOT LIKE 'blackboard:%'`, owning session row no longer exists, and `updated_at < cutoff`) are swept in bounded batches using `{p}idx_runtime_state_key` / `{p}idx_runtime_retention`.
- Retention cursors use ASCII `0x1F` (Unit Separator) prefixed opaque tokens (`\x1flc:`, `\x1flci:`, `\x1fsid:gt:`, `\x1fsid:ge:`, `\x1fsupp:`).
