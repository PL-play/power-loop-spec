# Conformance SUT Runner Protocol (`RUNNER_PROTOCOL.md`)

> Protocol version: `v18.43.0` (Schema 18 + Protocol 43)

Any `power-loop` implementation (Python, TypeScript, Go, Rust, …) plugs into [`verify_python_ref.py`](./verify_python_ref.py) and [`interop_runner.py`](./interop_runner.py) by implementing a black-box CLI process communicating via **JSON Lines over `stdin` / `stdout`**.

---

## 1. Framing & Transport Rules

- **Input (`stdin`)**: One UTF-8 JSON object per line (`\n`-terminated):
  ```json
  { "id": "req-1", "op": "canonical_hash", "params": { ... } }
  ```
- **Output (`stdout`)**: Exactly one UTF-8 JSON object per line matching `id`:
  - Success:
    ```json
    { "id": "req-1", "ok": true, "result": { ... } }
    ```
  - Error (expected validation error or unexpected failure):
    ```json
    { "id": "req-1", "ok": false, "error": { "code": "invalid_options", "message": "..." } }
    ```
- **Diagnostics (`stderr`)**: Free-form logs only; MUST NEVER write non-JSON output to `stdout`.
- **EOF**: Close cleanly with exit code `0` on `stdin` EOF.
- **Database Safety & DSN Conventions**:
  - SQLite `dsn` values may be bare filesystem paths (e.g. `/tmp/pl_spec_xxx/test.db`), `:memory:`, or `sqlite://...` URLs.
  - Any non-SQLite `dsn` (`postgresql://...`, `postgres://...`, `mysql://...`) MUST have a database name ending in `_test`; SUTs MUST refuse non-`_test` database names with `ok: false` and `error.code = "unsafe_test_dsn"`.

---

## 2. Required Operations (`op`)

### 2.1 Health & Pure Protocol Operations

| `op` | `params` | `result` (when `ok: true`) |
|---|---|---|
| `ping` | `{}` | `{ "implementation": str, "version": str, "schema_version": 18, "protocol_version": 43 }` |
| `canonical_hash` | `{ "input": any }` or `{ "special_float": "NaN" \| "Infinity" \| "-Infinity" }` | `{ "canonical": str, "sha256": str }` (non-finite MUST return `ok: false`, `code: "invalid_options"`) |
| `table_prefix_check` | `{ "prefix": str }` | `{ "valid": true }` (invalid MUST return `ok: false`, `code: "invalid_options"`) |
| `provision_lock_key` | `{ "prefix": str }` | `{ "pg_lock_int64": str, "mysql_lock_name": str }` *(decimal string for `pg_lock_int64` to preserve full signed 64-bit precision across IEEE-754 JSON runtimes such as JS/TS)* |
| `domain_hash` | `{ "formula": str, "params": object }` | `{ "value": str }` (supports all formulas in `vectors/canonical_hash.json`) |
| `validate_entity` | `{ "entity": str, "params": object }` | `{ "valid": true }` (invalid MUST return `ok: false` with protocol `error.code`) |
| `fold_stats_case` | `{ "scenario": str, ... }` | For `fold_stats_eviction_cap`: `{ "v": 3, "sends": int, "rows": int, "tokens": int, "maximum": int, "dedup_len": int }`; for `fold_stats_compact_reset`: `{ "v": 3, "sends": 0, "rows": 0, "tokens": int, "maximum": int, "compact_to_send": int, "dedup": {} }` *(omit random `revision`)* |
| `compile_workflow_yaml` | `{ "yaml": str, "output_mode"?: "text" \| "file" }` | `{ "name": str, "agent_ids": [str], "contains_fileref": bool }` |
| `plan_continuation` | `{ "spec": object, "node_id": str }` | `{ "invalidated": [str] }` |
| `slim_tool_args` | `{ "raw_args": any, "arg_max_value_chars"?: int, "arg_max_total_chars"?: int }` | `{ "slimmed": str }` |
| `projection_policy_fingerprint` | `{ "config"?: { "version"?: int, "max_chars"?: int, "arg_max_value_chars"?: int, "arg_max_total_chars"?: int, "max_tools_per_batch"?: int, "recency_aware"?: bool, "hot_window"?: int, "deduplicate"?: bool, "render"?: object } }` *(all keys in `snake_case`)* | `{ "fingerprint": str, "tag": str }` *(full 64-hex SHA-256 and 16-hex prefix)* |
| `project_and_render` | Mode `"accepts_version"`: `{ "mode": "accepts_version", "rep_version": int, "row_version": int }`; Mode `"project_and_render"`: `{ "mode": "project_and_render", "send_index": int, "send_rows": [...], "max_chars"?: int, "arg_max_value_chars"?: int, "arg_max_total_chars"?: int, "max_tools_per_batch"?: int, "render_config"?: object }`; Mode `"render_rows"`: `{ "mode": "render_rows", "rows": [...], "arg_max_value_chars"?: int, "arg_max_total_chars"?: int, "max_tools_per_batch"?: int, "render_config"?: object }` | Mode `"accepts_version"`: `{ "accepted": bool }`; Mode `"project_and_render"`: `{ "projected_rows": [...], "messages": [...] }`; Mode `"render_rows"`: `{ "messages": [...] }` |
| `sanitize_request_messages` | `{ "messages": [...], "strict"?: bool, "target_model"?: str \| null }` | `{ "messages": [...] }` |
| `request_repair_kind` | `{ "status_code": int \| null, "detail": str }` | `{ "kind": "context" \| "format" \| null }` |

> **Lone-surrogate transport convention**: Because UTF-8 JSON Lines cannot carry unpaired UTF-16 surrogates directly, SUTs implementing `slim_tool_args`, `project_and_render`, and `sanitize_request_messages` MUST recursively replace the sentinel token `"__LONE_SURROGATE__"` with `"\uD800"` in both object keys and string values of their parsed input parameters before running the algorithm.

### 2.2 Storage & Conformance Scenario Operations

| `op` | `params` | `result` |
|---|---|---|
| `provision_schema` | `{ "dsn": str, "table_prefix": str }` | `{ "version": 18, "store_id": str, "protocol_version": 43 }` |
| `verify_schema` | `{ "dsn": str, "table_prefix": str }` | `{ "verified": true, "store_id": str }` |
| `run_inbox_case` | `{ "dsn": str, "table_prefix": str, "scenario": str }` | `{ "passed": true, "details": object }` |
| `run_ddl_check_case` | `{ "dsn": str, "table_prefix": str, "table": str, "mutation": str }` | `{ "rejected": true }` *(MUST return `ok: true` with `result.rejected = true` when the DB CHECK constraint rejects the illegal write; `ok: false` is reserved for unexpected errors)* |
| `run_lease_case` | `{ "dsn": str, "table_prefix": str, "scenario": str }` | `{ "passed": true, "details": object }` |
| `run_projection_case` | `{ "dsn": str, "table_prefix": str, "dialect": str, "scenario": str }` | `{ "passed": true, "details": object }` |
| `run_workflow_case` | `{ "dsn": str, "table_prefix": str, "scenario": str }` | `{ "passed": true, "details": object }` |

### 2.3 Cross-Language Interop Operations (`interop_runner.py`)

Used by two separate SUT processes (`SUT-A` and `SUT-B`) sharing one PostgreSQL/MySQL `_test` database and `table_prefix`:

| `op` | `params` | `result` |
|---|---|---|
| `interop_client_submit` | `{ "dsn": str, "table_prefix": str, "session_id"?: str, "message_id": str, "body": any, "tenant_id": str, "principal_id": str }` | `{ "store_id": str, "session_id": str, "message_id": str, "newly_accepted": bool }` |
| `interop_client_wait` | `{ "dsn": str, "table_prefix": str, "session_id": str, "message_id": str, "tenant_id": str, "principal_id": str, "timeout_ms": int }` | `{ "status": str, "final_text": str, "send_index": int \| null, "result_seq": int \| null }` |
| `interop_worker_step` | `{ "dsn": str, "table_prefix": str, "session_id": str, "node_id": str, "boot_id": str, "reply_text": str, "ttl_s"?: float }` | `{ "claimed": bool, "owner_epoch": int, "is_reclaimed": bool, "send_index": int, "status": str, "final_text": str }` *(MUST attempt `claim()` first; if `claim()` returns `None`, MUST automatically fall back to `reclaim_running()` so expired-lease crash takeovers succeed seamlessly)* |
| `interop_worker_claim_and_abandon` | `{ "dsn": str, "table_prefix": str, "session_id": str, "node_id": str, "boot_id": str, "ttl_s": float }` | `{ "claimed": true, "owner_epoch": int, "send_index": int, "message_seq": int, "abandon_token": str }` |
| `interop_worker_stale_commit` | `{ "dsn": str, "table_prefix": str, "abandon_token": str }` | `{ "fenced": true, "error_type": str }` |
