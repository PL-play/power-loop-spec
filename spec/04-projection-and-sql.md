# 04 · Context Projection (v2 Native Tool-Skeleton), Self-Heal, Inline Fold Stats & Frozen SQL Budgets

> Normative baseline: Schema 18 / Protocol 43 (Fidelity-Split Anti-Imitation Projection & Frozen SQL Budgets).
> Conformance vectors:
> - [`vectors/projection_fold.json`](../vectors/projection_fold.json)
> - [`vectors/native_projection_and_sanitize.json`](../vectors/native_projection_and_sanitize.json)

---

## 1. `{p}project_messages` Projection Model

`{p}project_messages` stores pre-projected, compacted context-window views derived from `{p}messages`, avoiding full-history scans on every LLM turn.

### 1.1 Row Kinds & Uniqueness

Uniqueness constraint: `{p}uq_project_send_kind (session_id, send_index, kind)`.

| `kind` | Produced When | Semantics |
|---|---|---|
| `"user"` | End of a `send` (paired with `"project"` in `PendingProjection`) | Projected user/merged-inbox prompt for `send_index` (`rendered_text` is `NULL`; rendered live with `[#{n}] `) |
| `"project"` | End of a `send` | Projected assistant/tool work for `send_index` (`projector_version = 2`, `rendered_text` is `NULL`), storing structured `content_json` (`tools[]` + `final_text`) that renders as native `assistant(tool_calls)` + `tool` protocol messages |
| `"compact"` | Context compaction (`repair(mode="compact")` / auto-compact / `FoldStrategy`) | Folded summary covering `compact_from_send..compact_to_send` (`source_seq_lo..source_seq_hi`). `rendered_text` stores pure summary text (or `NULL` so `content_json.summary` is read); `render_compact_row` prepends `fold_note` at render time (never double-prefix). Rolled-forward compacts inherit `prior.compact_from_send`. |
| `"seed"` | Initial imported/seeded history (`send_index = 0` or explicit seed) | Seeded messages or text; never marked stale by `projector_version` |
| `"repaired"` | Crash takeover, `repair(heal_broken / fold_tools_to_text)`, or Line 3 HTTP 400 fallback | Anti-imitation repaired/archived turn superseding `project` (or whole turn when `replace_turn` is true) strictly when `rep.id > max(user.id, project.id)`; never marked stale by `projector_version`. Canonical `content_json` fields: optional `messages` array, optional `text`, optional `role` (`"user"` \| `"assistant"`), optional `replace_turn` bool, optional `folded_on_400` bool. |

### 1.2 Coverage & Ordering Indexes

- `{p}idx_project_coverage (session_id, kind, projector_version, source_seq_hi, completed_through_send_index)`: verifies whether projected rows cover up to the session's current `send_index` / `next_seq` for the active `projector_version`.
- `{p}idx_project_compact_order (session_id, kind, send_index, compact_to_send)`: locates the latest compaction boundary (`compact_to_send`) to slice the active context window without scanning older compacted turns.
- `{p}idx_projection_session_id (session_id, id)`: deterministic pagination for log inspection / export.

---

### 1.3 `ProjectedRepresentation` v2 — Fidelity-Split Anti-Imitation Projection

**Why Rev.4 Fidelity-Split exists**:
- Legacy v1 collapsed finished tool calls into plain-text `role: "assistant"` lines (`#N [tools] ...`), causing models to imitate plain-text tool syntax instead of invoking function calling.
- Earlier projection revisions introduced native `assistant(tool_calls)` + `tool` skeletons, but `slimToolArgs()` injected synthetic placeholder values (`"<omitted>"`, `"…[omitted N chars]"`, `"<omitted array/object>"`) into `assistant.tool_calls[].function.arguments`. Because `role: "assistant"` acts as an in-context few-shot demonstration paired with a successful `role: "tool"` receipt, fast/reasoning models imitated `"<omitted>"` verbatim as real `task`/`message` arguments!
- **Rev.4 First-Principles Invariant (Zero Synthetic Values & Zero Incomplete Calls in `assistant`)**:
  1. `assistant.tool_calls[].function.arguments` MUST ONLY ever contain **100% verbatim, unmodified, complete original arguments** — NEVER `"<omitted>"`, NEVER `"…[omitted N chars]"`, NEVER `"<omitted array/object>"`, and NEVER stripped required parameters.
  2. When EVERY tool call in a finished `send` fits within `(argMaxValueChars, argMaxTotalChars)` verbatim, render the send as **native `assistant(tool_calls)` + `tool` + closing `assistant`**.
  3. When ANY tool call in a finished `send` exceeds budget (or is grouped/cold/legacy without verbatim args), render the send's tool history as a **read-only `role: "user"` `[History digest · send #N ...]` block** carrying compact per-call Memory Cues (locating keys + first-80-char payload preview + char count + exact `seq` coordinate for `recall_send(send_index=N, seq=S)`), followed by the genuine closing `role: "assistant"` reply (`final_text` or `tool_only_tail`). `sanitizeRequestMessages` Pass 4 merges the `user` input row and digest cleanly into a single `user` turn.
  4. **Schema 18 zero DDL changes**, **frozen SQL budgets intact**, **KV Prompt Cache 100% stable**, and **legacy v1 / Rev.3 `<omitted>` DB rows automatically detoxified on render with 0 rebuild SQL**.

#### 1.3.1 Stored `project` Row Payload (`projector_version = 2`, `rendered_text = NULL`)

```json
{
  "tools": [
    {
      "name": "read_file",
      "call_id": "call_abc123",
      "args": "{\"path\":\"apps/demo/index.html\"}",
      "result": "<!doctype html>...",
      "truncated": true,
      "seq": 14,
      "call_seq": 13,
      "k": "file:apps/demo/index.html"
    },
    {
      "name": "spawn_agent",
      "call_id": "call_def456",
      "args_condensed": true,
      "arg_summary": "action=\"create\", name=\"maker\", task(1420c): \"Verify the 7 hotfix files and publish v2…\"",
      "result": "{\"session_id\":\"ses_123\"}",
      "seq": 16,
      "call_seq": 15
    },
    {
      "name": "__user__",
      "text": "Please publish now",
      "seq": 17
    }
  ],
  "final_text": "Published v1."
}
```

- `name` (`string`, required): tool name, or `"__user__"` for mid-send user/steering/reminder injections.
- `call_id` (`string | null`): original call ID kept for audit/`recall_send` linkage only (NEVER emitted directly on wire during render).
- When `analyzeToolArgs()` determines the call fits **verbatim** (`complete === true`):
  - `args` (`string`): exact canonical compact JSON object string of the original arguments (zero truncation, zero placeholders).
  - `args_condensed` and `arg_summary` are omitted.
- When `analyzeToolArgs()` determines the call **exceeds budget** (`complete === false`):
  - `args_condensed` (`true`): marks the call as condensed so the renderer routes this send to the read-only `role: "user"` History Digest.
  - `arg_summary` (`string`): deterministic Memory Cue produced by `summarizeToolArgs()` (short locating keys first, oversized payload previews + char counts second, capped at 320 code points).
  - `args` is omitted (zero `"<omitted>"` stored in `project_messages`).
- `result` / `s` / custom `ToolDefinition.project()` fields: bounded result summary; `"truncated": true` is stamped ONLY when the raw result exceeded `max_chars` (by Unicode code points).
- `seq` (`int | null`): `messages.seq` of the paired `role="tool"` row.
- `call_seq` (`int | null`): `messages.seq` of the issuing `role="assistant"` row.
- `k` (`string`, optional): cross-send dedup key.
- `group_id` / `n` / `seqs` (optional): `tool_archive` merged consecutive-call group metadata.
- `final_text` (`string | null`): last non-empty `assistant` text in the send **excluding** any row carrying `meta._guard_rejected === true`, truncated by Unicode code points to `max_chars` (`<= 0` means unlimited).

#### 1.3.2 Deterministic `analyzeToolArgs`, `summarizeToolArgs` & Zero-Placeholder `slimToolArgs`

All counting and slicing MUST use **Unicode code points** (`len(s)` / `s[:n]` in Python; `Array.from(s)` in JavaScript/TypeScript), and all lone UTF-16 surrogates (`\uD800..\uDFFF` unpaired) MUST be replaced with `\uFFFD` before canonical JSON serialization. Keys MUST be sorted by Unicode code-point order (`sort_keys=True` / `compareCodePoints`).

1. **Legacy placeholder detector (`hasLegacyPlaceholder(value)`)**: returns `true` iff any string (top-level or nested) equals `"<omitted>"`, matches `/…\[omitted \d+ chars\]$/`, matches `/^<omitted (?:array|object), \d+ chars>$/`, OR any dict/object contains a key in `_LEGACY_FAKE_ARG_KEYS` (`"_distilled"`, `"_grouped"`). `analyzeToolArgs` MUST evaluate `hasLegacyPlaceholder(parsed)` BEFORE stripping `_LEGACY_FAKE_ARG_KEYS` so legacy distilled rows route to the read-only History Digest instead of rendering as `"complete"` empty `{}` calls.
2. **Parse & clean**:
   - If `rawArgs` is a JSON string: trim; if empty → empty object `{}` (`complete = true`); else parse with **strict JSON** (rejecting `NaN`/`Infinity`). If parsing fails or result is not a plain object → invalid (`complete = false`, `slimToolArgs` returns `"{}"`).
   - Drop legacy synthetic keys (`_distilled`, `_grouped`), sanitize lone surrogates in keys/strings, replace non-finite floats with `null`, sort keys by Unicode code-point order, and construct cleaned dicts safely against `"__proto__"` (null-prototype objects in JS/TS).
3. **`analyzeToolArgs(rawArgs, { argMaxValueChars=120, argMaxTotalChars=240 })`**:
   - Verbatim fit holds iff: valid object, `!hasLegacyPlaceholder(cleanObj)`, every string value has `cpLen(v) <= argMaxValueChars` (when `> 0`), every array/object value has `cpLen(canonicalCompactJson(v)) <= argMaxValueChars` (when `> 0`), AND `cpLen(canonicalCompactJson(cleanObj)) <= argMaxTotalChars` (when `> 0`).
   - If verbatim fit: `{ complete: true, verbatimJson: encoded, argSummary: "" }`.
   - Else: `{ complete: false, verbatimJson: null, argSummary: summarizeToolArgs(cleanObj) }`.
4. **`summarizeToolArgs(cleanObj, { previewChars=80, maxSummaryChars=320 })`**:
   - Helper `singleLinePreview(s, max)`: sanitize lone surrogates, collapse ASCII whitespace runs `[ \t\r\n\f\v]+` to `" "`, strip leading/trailing ASCII whitespace, truncate to `max` code points + `"…"` if longer.
   - Partition keys (code-point sorted within each group):
     - **Short locating keys first**: `null | boolean | number` (`k=<json>`), strings with `cpLen <= 48` (`k=<json of singleLinePreview(v, 48)>`), arrays/objects whose canonical JSON has `cpLen <= 48` (`k=<json>`).
     - **Oversized payload cues second**: strings `L > 48` → `k(<L>c): <json of singleLinePreview(v, previewChars)>`; arrays of count `n` & serialized len `L` → `k[<n>](<L>c)`; objects with sorted top-level keys `ks` & serialized len `L` → `k{<first 4 keys[,…]>}(<L>c)`.
   - Join with `", "`; truncate to `maxSummaryChars` code points + `"…"` if longer.
5. **Zero-placeholder `slimToolArgs(rawArgs, { argMaxValueChars=120, argMaxTotalChars=240 })`** (public utility):
   - NEVER emits `"<omitted>"`, `"…[omitted N chars]"`, or `"<omitted array/object>"`.
   - **Pass 1 (key filtering)**: retain ONLY keys whose original value fits `argMaxValueChars` (when `> 0`) and is not a legacy placeholder; drop oversized keys completely.
   - **Pass 2 (key deletion)**: if canonical JSON still exceeds `argMaxTotalChars` (when `> 0`), sort keys by `(entryCost DESC, keyCodePoint ASC)` and delete keys until `cpLen(encoded) <= argMaxTotalChars` (fallback `"{}"`).

#### 1.3.3 Fidelity-Split Rendering (`project` row → `LLMMessage[]`)

- **Digest routing (`needsDigest`)**:
  - If `include_tools === false` or there are 0 valid non-`__user__` tool entries → `needsDigest = false`.
  - Else `needsDigest = true` iff `isCold === true` OR ANY valid tool entry has:
    - `entry.args_condensed === true`, OR `entry.group_id` present, OR `entry.args` missing/`null`, OR invalid/non-object `entry.args`, OR `hasLegacyPlaceholder` detected in `entry.args` (automatically detoxifying legacy Rev.3 `"<omitted>"` rows!).
- **Path 1 — Verbatim Native Tool-Skeleton (`needsDigest === false`)**:
  - Deterministic projected tool call ID: `pl_s{sendIndex}_{toolIdx}` (`sendIndex` defaults to `0` if null).
  - Batch consecutive non-`__user__` entries sharing the same `call_seq` (flushing at `maxToolsPerBatch = 16` or `call_seq` change) into `assistant(tool_calls)` + ordered `tool` messages. Every `function.arguments` is 100% verbatim original JSON.
  - Mid-send `"__user__"` flushes batch, emits `assistant(tool_only_tail)` if preceded by `tool`, then `user(text)`.
  - Turn closing: `assistant(final_text)` (without `#{n} ` prefix) if non-empty and `include_final_text`, else `assistant(tool_only_tail)` if `out` non-empty, else `assistant(empty_project)`.
- **Path 2 — Read-Only `role: "user"` History Digest (`needsDigest === true`)**:
  - Emits ZERO `assistant.tool_calls`.
  - Emits ONE `{ "role": "user", "content": lines.join("\n") }`:
    - Header: `[History digest · send #{N} · read-only record; call recall_send(send_index={N}, seq=S) for full call args & output]` (or `[History digest · read-only record]` when `sendIndex == null`).
    - Chronological lines:
      - `__user__`: `- [mid-send user · seq={seq}] <singleLinePreview(text, 240)>` when `seq != null`, else `- [mid-send user] <singleLinePreview(text, 240)>`
      - Grouped (`group_id`): truncate ONLY raw `s`/`result` body with `singleLinePreview(rawBody, cap)` FIRST, then append `[grouped {n} calls; recall_send(send_index={N}, group_id="{gid}")]` (or `[grouped {n} calls; group_id="{gid}"]` when `sendIndex == null`) AFTER truncation if `"recall_send("` is not already present in the truncated preview, emitting `- [group={gid}, {n} calls] {name} -> {previewWithRecall}` so right-truncation NEVER clips away `group_id` or `recall_send(...)`.
      - Tool call: `- [seq={seq} | call_seq={call_seq}] {name}({argCue}) -> {resultCue}` (appending ` [truncated]` when `entry.truncated === true` and no `recall_send(` is present; legacy `"<omitted>"` values are stripped and never emitted!).
  - Followed by ONE closing `{ "role": "assistant", "content": final_text || tool_only_tail }`.
  - `sanitizeRequestMessages` Pass 4 automatically merges the preceding `kind="user"` row and this digest `role: "user"` row into one clean `user` message followed by `assistant`.
- **KV Prompt Cache invariance**: `recency_aware` MUST default to `false` so historical rendered bytes never mutate as `send_index` advances until `FoldStrategy` compacts a span.

#### 1.3.4 Backward Compatibility (`v1` & Rev.3 Rows & Staleness Immunity)

- `ProjectedRepresentation(version=2)` MUST accept `projector_version` in `{1, 2}` (`acceptsVersion(v)` returns `true` for `1` and `2`), directly rendering legacy v1 rows and Rev.3 `<omitted>` rows via the clean `role: "user"` History Digest with **0 extra rebuild SQL**.
- Rows with `kind` in `("seed", "repaired")` MUST NEVER be marked stale due to `projector_version`.
- `resolveSendProjections`: when a non-`replace_turn` `repaired` row with `folded_on_400: true` and no `messages` array supersedes a `project` row, implementations MUST preserve the `project` row's non-empty `final_text` if not already present in the repaired text.

---

### 1.4 Pre-LLM Line 2 Sanitizer (0 SQL) & Line 3 HTTP 400/413/422 Self-Heal

#### 1.4.1 Deterministic Index-Free `tool_call_id` Rewriting

Universal safe ID pattern: `^[A-Za-z0-9_-]{1,40}$` (intersection of OpenAI `<= 40` and Anthropic `<= 64`).

- Valid, non-colliding `rawId`: **kept verbatim**.
- Non-empty invalid or colliding `rawId`: maintain `collisionCount[rawId]` (starting at `0`, incremented on each use of `rawId` that requires rewriting or after first valid use).
  - First rewrite of an invalid/overlong `rawId` (`k = 0`): `seed = rawId`.
  - Subsequent collision (`k >= 1`): `seed = f"{rawId}#{k}"`.
  - Rewritten ID: `f"cid_{sha256(utf8(seed)).hexdigest()[:16]}"` (20 chars, independent of array index `msgIdx` so prefix compaction never invalidates downstream KV cache!). If the hashed ID still collides with `usedIds`, increment `k` and recompute until unique.
- Empty / null / whitespace `rawId`: maintain `emptyOcc[(sanitizedName, repairedArgs)]` starting at `0`.
  - `seed = f"empty:{sanitizedName}:{repairedArgs}#{occ}"`.
  - Rewritten ID: `f"cid_{sha256(utf8(seed)).hexdigest()[:16]}"` (if still in `usedIds`, increment `occ` and recompute until unique).

#### 1.4.2 Normative 5-Pass Execution Order (`sanitizeRequestMessages`)

Implementations MUST execute these 5 passes in exact order:

1. **Pass 0 (Metadata & Cross-Model Reasoning)**: Pop `_reasoning_model`; if `targetModel` is specified and `origin != null && (!origin || origin !== targetModel)`, delete `reasoning_content` and `thinking_blocks`. Strip internal `_`-prefixed transport keys (`_source_send_index`, `_reasoning_model`).
2. **Pass 1 (Role Normalization, Tool Validation & Remap)**:
   - Track `seenNonSystem` — set to `true` **only when a non-`system` message is actually appended to `pass1`** (so a dropped leading empty `assistant` or orphan `tool` never demotes a subsequent leading `system` message).
   - Convert `system_notice` (`role == "system_notice"` or `meta.kind == "system_notice"`) to `role: "user"`:
     - If `content` is a string: trim it; drop if empty; if it does not already start with `"[system_notice"`, wrap as `"[system_notice · " + trimmed + "]"`.
     - If `content` is non-string (e.g. multimodal block list): drop if empty/falsy; otherwise join `"[system_notice]"` in front via content join (`[{"type": "text", "text": "[system_notice]"}, ...blocks]`).
   - Convert non-leading `role: "system"` (when `seenNonSystem` is `true`) to `role: "user"` (`[Recalled Memory]\n` if `name` starts with `memory_`, else `[System Context]\n`).
   - For `role: "assistant"`:
     - Accept `tool_calls` as an array OR a strict JSON string encoding an array (non-array treated as empty). For each item, read `function.name` / `function.arguments` with legacy fallback to top-level `tc.name` / `tc.arguments`.
     - Sanitize `function.name`: must be a string; `.strip()` first; drop the call if empty; normalize by Unicode code point (`re.sub(r"[^A-Za-z0-9_-]", "_", trimmed)[:64]` in Python, `/[^A-Za-z0-9_-]/gu` + code-point slice in JS/TS so non-BMP characters like `"a😀b"` become `"a_b"`), falling back to `"tool"` if empty or all underscores.
     - Repair `function.arguments` using **strict JSON** (rejecting `NaN`/`Infinity`): `None`/`undefined` → `"{}"`; `dict`/plain object → `canonicalCompactJson(raw)`; string → if trimmed empty `"{}"`, else if strict-valid JSON object string return lone-surrogate-sanitized string verbatim, else if strict-valid other JSON return `canonicalCompactJson({"_value": parsed})`, else `canonicalCompactJson({"_raw": sanitizeLoneSurrogates(raw)})`; other JSON primitives/arrays (`list`/`int`/`float`/`bool`) → `canonicalCompactJson({"_value": raw})`.
     - Assign deterministic ID via §1.4.1, push `(rewrittenId, sanitizedName)` into FIFO `pendingRemap[rawId]` (**including `rawId == ""`**).
     - Drop any `assistant` message with no surviving `tool_calls` and empty/whitespace `content` (do NOT retain `thinking_blocks`-only empty assistant messages).
   - For `role: "tool"`: pop FIFO from `pendingRemap[rawTid]` (including `""`); drop if no match; otherwise set `tool_call_id = rewrittenId` AND `name = sanitizedName`.
   - Any other role clears `pendingRemap`.
3. **Pass 2 (Dangling Tool Closure)**: Before any non-`tool` message and at end-of-history, synthesize `{ "role": "tool", "tool_call_id": id, "name": name, "content": "[interrupted: tool result missing]" }` for all open calls.
4. **Pass 3 (`strict: true` Archival Fold, optional)**:
   - Compute `boundary = max((i for i, m in enumerate(pass2) if m["role"] == "user" or m.get("tool_calls")), default=0)`.
   - For each `assistant(tool_calls)` at `i < boundary` and its contiguous paired `tool` results (`j = i+1..` while `j < boundary` and `pass2[j]["role"] == "tool"`): collapse the whole group into **one** `{ "role": "assistant", "content": ... }` message (deleting `tool_calls`, `tool_call_id`, and `name`). Start lines with trimmed non-empty `assistant.content` (if any), followed by one line per paired `tool` result: `[Archived history] Earlier step used tool "<name>" and got result: <snippet_120>` (where `snippet_120` replaces `\n` with space, trims, and truncates to 120 Unicode code points + `"…"` if longer), joined with `"\n"` (fallback `"[Archived history]"` if empty).
   - Any standalone `role: "tool"` at `i < boundary` is similarly rewritten to `{ "role": "assistant", "content": '[Archived history] Earlier step used tool "<name>" and got result: <snippet_120>' }` with `tool_call_id` and `name` deleted.
5. **Pass 4 (Consecutive Same-Role Merge & Leading System Collapse)**:
   - Merge consecutive messages with identical `role` in `("system", "user", "assistant")` (never merging `role: "tool"`, and never merging into a preceding `assistant` that has `tool_calls`): join `content` with `"\n\n"`, inherit `tool_calls`, join `reasoning_content`, concatenate `thinking_blocks`.
   - Before wire send, collapse any leading `role: "system"` message into `request.systemPrompt` and remove it from `messages`.

#### 1.4.3 Line 3 HTTP 400/413/422 Error Classification & Anti-Imitation Archive

- `requestRepairKind(statusCode, detail)`:
  - Only `400`, `413`, `422` are repairable; all other 4xx return `null`.
  - `"context"`: `statusCode == 413` OR `detail.lower()` contains any of `context_length`, `context window`, `context length`, `too many tokens`, `maximum context`, `prompt is too long`, `token limit`, `request_too_large`, `上下文超长`, `上下文长度`.
  - `"format"`: `statusCode in (400, 422)` AND `detail.lower()` contains any of `messages`, `tool_call`, `tool_use`, `tool result`, `tool_result`, `reasoning_content`, `message role`, `roles must`, `invalid json`, `unexpected role`.
  - Otherwise `null`.
- **Line 3 Preconditions & Context Recovery**:
  - Triggers ONLY when `repairKind != null`, **0 streamed output** was emitted (`!streamedText && !streamedThink`), and at most **1 repaired retry per round**.
  - On `kind == "context"`: Step A first attempts in-send distillation; it suffices ONLY when `freedTokens >= max(500, floor(estTokens * 0.15))`. Otherwise Step B feeds the post-Step-A messages into a **request-only** single summary (`DefaultCompactor(keepLastN=1)`, never splicing `history` so sink sequence alignment stays intact).
- All Line 3 / `heal_broken` / takeover / `fold_tools_to_text` text fallbacks MUST use anti-imitation prose (`[Archived history] Earlier step used tool "<name>" and got result: <snippet>` / `[Archived history] Earlier interrupted tool execution (<name>) was closed without a recorded result.`) — NEVER `#N [tools]`, `[tool_call] name(...)`, or `[folded_tool:name]`.
- `upsertRepairedProjection` MUST hold the session lock and verify `owner_epoch` when provided (`SessionLeaseLost` on mismatch), invalidate `fold_stats_json`, and perform same-tx `DELETE + INSERT` with active `projector_version`.

---

### 1.5 In-Send Context Fuse (`insendDistillTokens`)

When no external `tool_context` engine is active and `insendDistillTokens > 0`:
- Runs in memory after `compactor` and before `LLM_BEFORE` on `roundIndex > 0`, performing **0 DB writes** and leaving `{p}messages` immutable.
- Triggers when `total >= insendDistillTokens` (using real provider `prompt_tokens` delta anchor when available) and distills oldest completed tool pairs of the **current send only** until freeing down to `85%` of `insendDistillTokens` (protecting the latest `hotTail` calls, `keepTools`, `bash` calls with `context_policy="keep"`, and `<preserve>` marked outputs).
- Distilled pair rewrite:
  - `assistant.tool_calls[j].function.arguments` MUST be set to **`"{}"`** (NEVER inject fake schema keys such as `_distilled` or `"<omitted>"`).
  - `tool.content` MUST carry a compact argument cue (when original arguments were non-empty) plus the exact `recall_send` pointer:
    `[archived from send #<N> seq=<S>; input: <argCue>; call recall_send(send_index=<N>, seq=<S>) for full args & output]\n<distilled_summary>` (omitting `; input: ...` when original args were empty).

---

## 2. Inline `sessions.fold_stats_json` (Zero KV SQL)

All fold aggregates and bounded cross-send tool-result deduplication metadata live inline inside `sessions.fold_stats_json`.

**CRITICAL INVARIANT**: Implementations MUST perform **0 reads and 0 writes** to `{p}session_runtime_state` for projection folding. Legacy keys `__pl_projection_fold` / `__pl_projection_fold/*` MUST NEVER be written.

### 2.1 `fold_stats_json` Schema (`v = 3`) & Language-Neutral Policy Fingerprint (`v2`)

```json
{
  "v": 3,
  "store_id": "store_...",
  "policy": "<16-hex policy fingerprint>",
  "compact_to_send": null,
  "tokens": 420,
  "rows": 4,
  "sends": 2,
  "maximum": 2,
  "dedup": {
    "a1b2c3d4e5f6": 2
  },
  "revision": "<16-hex random token>"
}
```

**Language-neutral `ProjectionFoldPolicy` fingerprint (`v3`)**:
To guarantee live same-DB TS ↔ Python interoperability without cold rebuilds, `policy` is `sha256(utf8(canonicalCompactJson(identity)))[:16]` where `identity` is:
```json
[
  "projection-fold-statistics-v3",
  4,
  "projection",
  2,
  {
    "arg_max_total_chars": 240,
    "arg_max_value_chars": 120,
    "max_chars": 300,
    "max_tools_per_batch": 16,
    "recency_aware": false,
    "render": {
      "empty_project": "(no output)",
      "fold_note": "[older sends {range} folded — recall_send(send_index=N) to expand]",
      "include_final_text": true,
      "include_tools": true,
      "project_tag": "#{n} ",
      "tool_arg_sep": ", ",
      "tool_only_tail": "(turn completed)",
      "tool_sep": "; ",
      "tools_header": "[tools] ",
      "user_tag": "[#{n}] "
    }
  },
  0,
  false
]
```
All 10 `render` keys MUST be serialized in `snake_case` across all language SDKs. Index `1` (`4`) is `CHARS_PER_TOKEN`. The last two elements are `effective_hot_window` (`hot_window` if `recency_aware` else `0`) and `deduplicate` (`bool`).

Invalidation sentinel (written under session lock when external projection mutations occur):
```json
{
  "v": 3,
  "invalid": true,
  "revision": "<16-hex random token>",
  "compact_to_send": null,
  "dedup": {}
}
```

### 2.2 Deduplication Map & Deterministic Eviction (`FOLD_DEDUP_MAX_KEYS = 512`)

1. Each tool dedup key `k` is hashed via `fold_dedup_hash(k)`:
   - If `k` is a string: `sha256(utf8(k)).hexdigest()[:12]`.
   - Otherwise: `sha256(utf8(json.dumps(k, ensure_ascii=False, sort_keys=True))).hexdigest()[:12]`.
2. `dedup` maps `12-hex-hash -> latest_send_index (int)`.
3. When `len(dedup) > 512`, evict the oldest entries by sorting `(hash, send_index)` ascending by `(send_index, hash)` and retaining only the **last 512** entries (deterministic tie-break by hash).
4. On `compact_reset = True` (compaction boundary written):
   - `sends = 0`, `rows = 0`, `tokens = max(0, token_delta)`, `maximum = send_index`, `compact_to_send = send_index`, `dedup = {}`, new `revision`.
5. Validity check (`_state_ok`):
   - `v == 3`, not `invalid`, matching `store_id` and `policy` (`policy.fingerprint[:16]`), `dedup` is a dict, and `tokens`, `rows`, `sends`, `maximum` are non-negative integers (strictly not booleans).
   - Malformed or stale `fold_stats_json` is rebuilt from `{p}project_messages`, never trusted blindly.

---

## 3. Frozen 3-Dialect SQL Statement Budgets

Every SDK implementation MUST include an instrumented SQL counter in its test suite and enforce the frozen SQL statement budgets across **SQLite**, **PostgreSQL 16**, and **MySQL 8.4**.

### 3.1 SQL Classification Categories

| Category | Scope | Budget Requirement |
|---|---|---|
| `session_control` | `sessions`, `follow_up_queue`, `session_runtime_state` control SQL, process guards, accept/claim/final control reads & writes | Bounded per table below; **`+0` per extra tool round** |
| `message` | `messages`, `project_messages` inserts & window reads (`SELECT LAST_INSERT_ID()` on MySQL) | Fixed 3 business SQL on cold 1-round send; +1 read on warm session; `+(1 + tools_per_round)` per extra tool round |
| `periodic` | `batch_renew`, `discover_unfinished` / `poll_notifications`, timer sweeps, retention, throttled `updated_at` touch | Bounded per periodic tick below |
| `billing` | Billing writes (owned by host service, NOT SDK) | **MUST be `0`** |
| `legacy_job_control` | Any reference to the 15 `FORBIDDEN_TABLES` or legacy job columns (`target_job_id`, `claim_token`, etc.) | **MUST be `0`** |

### 3.2 Frozen Budget Table

| Scenario | SQLite | PostgreSQL 16 | MySQL 8.4 | Notes |
|---|---:|---:|---:|---|
| **Fused 2-tx `send` (`accept_and_claim` + `final`) — total fixed SQL** | `<= 7` | `<= 7` | `<= 8` | 2 control txs: core control `3 / 3 / 4` + business `3` (`user` msg, `assistant` msg, 1 multi-row `project_messages` insert) (+1 read on warm session) |
| **Standard 3-tx `send` (`accept` + `claim` + `final`) — total fixed SQL** | `<= 10` | `<= 10` | `<= 11` | 3 control txs: core control `5 / 5 / 6` + business `3` + warm read/result overhead |
| **Per-tool-round `session_control` SQL delta** | `+0` | `+0` | `+0` | Adding tool rounds MUST NOT execute any extra `session_control` SQL (piggyback boundary state via `SessionHolding`); `message` delta = `1 + tools_per_round` per extra round |
| **Periodic node maintenance tick** | `<= 3` | `<= 3` | `<= 4` | `batch_renew` + bounded recovery / wake discovery |
| **`session_runtime_state` SQL on plain send** | `0` | `0` | `0` | Inline `fold_stats_json` eliminates all projection KV SQL |
| **`legacy_job_control` & `billing` SQL** | `0` | `0` | `0` | Strictly forbidden in SDK |
