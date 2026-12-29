# 02 · Protocol 43 Specification

> Normative reference: `power-loop` reference implementation (`power_loop/agent/{runtime_types,runtime_transport,runtime_store}.py`, `power_loop/runtime/store/store.py`, `power_loop/runtime/event_subscriptions.py`, `power_loop/workflow/runner.py`).
> Conformance vectors: [`vectors/canonical_hash.json`](../vectors/canonical_hash.json), [`vectors/descriptor_validation.json`](../vectors/descriptor_validation.json).

---

## 1. Canonical JSON & SHA-256 Hashing

Every cross-language hash (`descriptor_hash`, `creation_identity_hash`, `request_hash`, deterministic IDs, and `TransportPacket` byte-size limit checks) relies on byte-identical Canonical JSON serialization.

### 1.1 Normative Algorithm

Reference Python definition:
```python
def canonical(value) -> str:
    return json.dumps(
        plain(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )

def sha256_canonical(value) -> str:
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()
```

Where `plain(value)` recursively converts structured objects (dataclasses / records) into plain maps (`{field_name: plain(field_value)}`), mappings into plain objects, and tuples/lists into JSON arrays.

### 1.2 Mandatory Cross-Language Pitfalls

All non-Python SDKs (TypeScript, Go, Rust, etc.) MUST enforce these exact semantics:

1. **Unicode Code Point Key Ordering (CRITICAL JS/TS TRAP)**:
   - Python `sort_keys=True` sorts object keys by **Unicode code point order** (equivalently UTF-8 byte order).
   - JavaScript / TypeScript default `Array.prototype.sort()` compares strings by **UTF-16 code unit order**, which **diverges** when comparing BMP code points `U+E000..U+FFFF` against supplementary-plane code points `U+10000..U+10FFFF` (e.g., Emoji `😀` = `U+1F600`, UTF-16 `0xD83D 0xDE00`):
     - Code point order (REQUIRED): `"\uFF00"` (`0xFF00`) `<` `"😀"` (`0x1F600`)
     - UTF-16 order (WRONG): `"😀"` (`0xD83D`) `<` `"\uFF00"` (`0xFF00`)
   - Non-Python SDKs MUST sort object keys using a Unicode code point comparator (iterating `codePointAt()` / Go `[]rune` or UTF-8 string bytes).
2. **Compact Separators & Unescaped Unicode**:
   - Use `","` between items and `":"` between key and value with zero extra whitespace.
   - Emit valid UTF-8 characters directly (`ensure_ascii=False`), escaping only standard JSON control characters (`"`, `\`, `\b`, `\f`, `\n`, `\r`, `\t`, and `U+0000..U+001F` as `\u00xx` lowercase hex).
3. **Strict JSON — Reject Non-Finite Numbers & Undefined**:
   - `NaN`, `+Infinity`, and `-Infinity` MUST be rejected (`RuntimeRequestError("invalid_options", "strict JSON required")`).
   - In JS/TS, `undefined` object properties or unsupported values (functions, symbols, BigInt outside safe JSON schema) MUST NOT silently diverge from Python's explicit `null` fields; dataclasses serialize `None` as JSON `null`.
4. **Numeric Representation**:
   - Booleans serialize as `true` / `false` (strictly distinct from `1` / `0`).
   - Integers serialize without a decimal point (`0`, `1`, `-42`, `9007199254740991`).
   - Negative zero float `-0.0`: note Python serializes float `-0.0` as `"-0.0"` and `1.0` as `"1.0"`, whereas JS has a single `number` type where `JSON.stringify(-0)` is `"0"` and `1.0 === 1`. Cross-language protocol payloads MUST use integer JSON numbers for counters/versions/timestamps and avoid relying on `-0.0` or trailing `.0` float distinctions in hashed structs.
5. **SHA-256 Digest**:
   - Encode the canonical JSON string as UTF-8 bytes and return the 64-character **lowercase** hexadecimal SHA-256 digest.

---

## 2. Identifiers & Reserved Prefixes

### 2.1 `identifier(value, limit = 64)`

A value is a valid identifier iff ALL of the following hold:
1. It is a string (`str`).
2. `0 < len(value) <= limit` (UTF-32 / Unicode code point length; default `limit = 64`, `255` for `store_id`, `session_id`, `tenant_id`, `principal_id`, and `*@215` refs).
3. No leading or trailing whitespace: `value == value.strip()`.
4. Every character is printable (`value.isprintable()` in Python Unicode categories — rejects control characters such as `\n`, `\r`, `\t`, `\x00`, `\x1f`, `\x7f`).

Violation raises `RuntimeRequestError("invalid_options", "invalid identifier")`.

### 2.2 Reserved Input ID Prefixes

```text
RESERVED_INPUT_PREFIXES = ("res_", "wfc_", "sys_")
```

Public `accept()` calls MUST reject any `message_id` starting with a reserved prefix with `RuntimeRequestError("invalid_options", "reserved message_id prefix")` and **0 SQL**.

---

## 3. Core Wire & Storage Contracts

### 3.1 `TargetRef`, `InputRef`, `TrustedActor`

- `TargetRef(store_id, session_id)`: both identifiers with `limit = 255`.
- `InputRef(store_id, session_id, message_id)`: `store_id` (`limit = 255`), `session_id` (`limit = 255`), `message_id` (`limit = 64`).
- `TrustedActor(tenant_id, principal_id, session_id, call_ref = None, tool_call_id = None)`:
  - `tenant_id` (`limit = 255`), `principal_id` (`limit = 255`).
  - `session_id`: `null` (host/root actor) or identifier (`limit = 255`).

### 3.2 `RuntimeDescriptor`

```json
{
  "schema_version": 2,
  "kind": "agent",
  "definition_ref": "agent/default@215",
  "model_profile_ref": "model/default@215",
  "tool_profile_ref": "tools/default@215",
  "hook_profile_ref": "hooks/default@215",
  "resource_profile_ref": "res/default@215",
  "config": {},
  "host_context": {}
}
```

Validation rules:
1. `schema_version` MUST equal `2`; `kind` MUST be in `{"agent", "workflow_driver", "background"}`. Otherwise raise `RuntimeRequestError("definition_unavailable")`.
2. `definition_ref`, `tool_profile_ref`, `hook_profile_ref`, `resource_profile_ref` MUST each be valid identifiers (`limit = 255`) AND end with `"@215"`. Otherwise raise `RuntimeRequestError("definition_unavailable", ref)`.
3. `model_profile_ref`: may be `null` (e.g., non-LLM `workflow_driver` / `background` descriptors); if non-null, MUST be a valid identifier (`limit = 255`) ending with `"@215"`.
4. `config` and `host_context` MUST be strict JSON (deep-frozen / detached from caller).

### 3.3 `TransportPacket` & Channels

```json
{
  "protocol_version": 43,
  "namespace": "default",
  "message_id": "msg_1",
  "target": { "store_id": "store_...", "session_id": "sess_..." },
  "channel": "work",
  "input_ref": null,
  "payload": null
}
```

Validation & Transport rules:
1. `protocol_version` MUST equal `43` (`RuntimeRequestError("invalid_options", "unsupported message protocol")`).
2. `namespace` MUST be non-empty; `channel` MUST be in `{"activation", "work", "control", "output"}` (`RuntimeRequestError("invalid_options", "invalid notification binding")`).
3. `payload` MUST be strict JSON (or `null`).
4. `MemoryMessageTransport`:
   - `capabilities.max_bytes = 1_048_576` — checked against `len(utf8(canonical(packet)))`; exceeding raises `CapacityError` (`code = "capacity_exceeded"`).
   - Maximum `4096` active subscriptions per transport (`CapacityError`).
   - Channel `"activation"` uses round-robin delivery to **one** matching subscriber; other channels fan out to all matching subscribers.
   - Bounded subscriber queue: `256` for `"output"`, `1024` for other channels. When an `"output"` queue overflows, it is cleared and a single session-scoped `gap` packet (`message_id = binding.message_id or "gap"`, `input_ref = null`, `payload = {"kind": "gap"}`) is enqueued before the incoming packet.
5. Default zero-middleware Wake Transports:
   - `InMemoryWakeTransport`: single-process, 0 SQL.
   - `DatabasePollingWakeTransport`: multi-process bounded scan using `{p}idx_session_recovery` (default page `limit = 32`).

---

## 4. Deterministic Identity & Hash Formulas

All formulas below use `sha256_canonical(...)` defined in §1:

| Artifact | Formula |
|---|---|
| `descriptor_hash` | `sha256_canonical(descriptor)` |
| Root/generic `creation_identity_hash` | `sha256_canonical([store_id, parent_session_id, plain(creation_call_ref), creation_tool_call_id, descriptor, start_input_message_id])` |
| Child `session_id` (`create_child`) | `"ses_" + sha256_canonical(["child", parent.store_id, parent.session_id, call_ref.to_dict(), tool_call_id])[:56]` |
| Child `start` `message_id` | `"inp_" + sha256_canonical(["child_start", parent.store_id, session_id])[:56]` |
| Child `creation_identity_hash` | `sha256_canonical([parent.store_id, parent.session_id, call_ref.to_dict(), tool_call_id, raw_descriptor, start_input_ref])` *(binds raw pre-inheritance descriptor; persisted `descriptor_hash` evolves with inherited/dynamic `event_subscriptions`)* |
| Workflow driver `session_id` | `"ses_" + sha256_canonical(["workflow_driver", caller.store_id, caller.session_id, message_id, call_ref_dict_or_null, tool_call_id])[:56]` |
| Workflow driver `start` `message_id` | `"inp_" + sha256_canonical(["workflow_start", caller.store_id, driver_session_id])[:56]` |
| Workflow node `send` `message_id` | `"inp_" + sha256_canonical(["workflow_node_send", call_ref.to_dict(), tool_call_id])[:56]` |
| `request_hash` (without `max_rounds`) | `sha256_canonical([43, target.store_id, target.session_id, body, priority])` |
| `request_hash` (with `max_rounds`) | `sha256_canonical([43, target.store_id, target.session_id, body, priority, {"max_rounds": max_rounds}])` |
| `result_message_id` | `"res_" + sha256_canonical([child.store_id, child.session_id, ("send:" + str(send_index)) if send_index is not None else ("input:" + start_input.message_id), result_kind])[:56]` |
| Query subscription `sub_id` (`sub.v2`) | `"sub_" + sha256_canonical(["sub.v2", subscriber_sid, rel_min, rel_max, list(definitions), list(names), list(events), list(tools)])[:16]` *(relative depth anchored: `rel_min = min_depth - origin_depth`, `rel_max = None if max_depth is None else max_depth - origin_depth`; `definitions`, `names`, `events`, and `tools` are deduplicated and code-point sorted before hashing; `expires_at_ms`, `include_future`, `wake_mode`, `passive_events`, `coalesce_seconds`, and `delivery` are intentionally excluded so re-subscribing refreshes TTL/delivery in place without allocating a new slot)* |
| Subtree event `subtree_event_message_id` (lifecycle) | `"sub_evt:" + sha256_canonical(["sub_evt.v1", store_id, subscriber_sid, source_sid, None if event_type == "spawned" else norm_send_index, event_type])[:48]` *(where `norm_send_index(x) = x if isinstance(x, int) and not isinstance(x, bool) and x >= 1 else None`)* |
| Subtree event `subtree_event_message_id` (tool) | `"sub_evt:" + sha256_canonical(["sub_evt.v1", store_id, subscriber_sid, source_sid, norm_send_index, tool_call_id or "", event_type])[:48]` |
| Workflow journal node key | `"workflow:node:" + sha256_canonical(["workflow_journal_node", driver.store_id, driver.session_id, run_id, node_path, iteration_path, attempt, continuation])` |
| Inline fold dedup hash (`fold_dedup_hash`) | `sha256(utf8(key if isinstance(key, str) else json.dumps(key, ensure_ascii=False, sort_keys=True)))[:12]` *(Note: non-string keys use Python default `json.dumps` separators `(", ", ": ")`)* |
| `message_agent` direction envelope contract | Parent→child (`parent_to_child`) MUST enqueue with `follow_up_queue.kind = "user"` and `item_id` prefixed with `"ma_"` or `"msg_"`; child→parent (`child_to_parent`) MUST enqueue with `follow_up_queue.kind = "system_notice"` and `item_id` prefixed with `"ma_"` or `"msg_"`. |

---

## 5. Standard Error Codes

### 5.1 `RuntimeRequestError.code`

Complete set of protocol error codes raised by `power-loop 14.14.0`:

`ambiguous_target`, `budget_exceeded`, `cancelled`, `capability_unavailable`, `capacity_exceeded`, `context_budget_exceeded`, `creation_conflict`, `deadline_expired`, `definition_unavailable`, `feature_unavailable`, `forbidden`, `invalid_options`, `limit_exceeded`, `model_call_purpose_invalid`, `not_found`, `pending_source_unavailable`, `projection_unavailable`, `request_conflict`, `resource_unavailable`, `result_delivery_failed`, `session_closed`, `session_suspended`, `target_not_resumable`, `timer_limit_reached`, `workflow_continuation_broken`, `workflow_journal_missing`, `workflow_origin_missing`, `workflow_result_source_not_terminal`, `wrong_store`.

### 5.2 Runtime & Store Error Classes

- `CapacityError`: subclass of `RuntimeRequestError` with fixed `code = "capacity_exceeded"`.
- `StoreError`: commit outcome unknown (`code = "store_commit_unknown"`, carries `input_ref` for safe idempotent retry/inspection).
- `SessionLeaseLost`: raised when a fenced write observes changed `owner_epoch` or lost ownership.
- `SessionBusy`: raised by `close()` when session is not idle, has `wake_pending_count > 0`, has `waiting_continuation` inputs, or has open/suspended `linked` children.
- `WaitTimeout`: client wait exceeded `deadline_ms`.
