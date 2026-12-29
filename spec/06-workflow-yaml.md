# 06 · YAML Workflow Specification & `resume_run` Semantics

> Normative reference: `power-loop` `v14.14.0` (`801b202`), files `power_loop/workflow/{yaml,spec,engine,runner,continuation,journal,admission,result,facade,tool}.py`.
> Conformance vectors: [`vectors/workflow_dag.json`](../vectors/workflow_dag.json).

---

## 1. GitHub Actions-Style YAML Grammar (`workflow/yaml.py`)

### 1.1 Strict YAML 1.2 Parsing Rules

1. **Duplicate Keys Forbidden**: Any mapping with repeated keys MUST fail compilation (never silently overwrite).
2. **YAML 1.2 Booleans Only**: Only `true` / `True` / `TRUE` and `false` / `False` / `FALSE` parse as booleans. YAML 1.1 legacy booleans (`yes`, `no`, `on`, `off`, `y`, `n`) MUST remain strings (preventing the Norway problem and preserving `on:` for explicit false-friend diagnostics).
3. **Aggregated Diagnostics**: `WorkflowYamlError` aggregates **all** validation problems into `problems: list[str]` in a single pass.
4. **Explicit GHA False-Friend Diagnostics**: Unsupported GitHub Actions keys (`runs-on`, `steps`, `run`, `on`, `env`, `container`, `services`, `permissions`, `concurrency`) MUST produce targeted errors explaining why they are unsupported.

### 1.2 Allowed Keys

- **Top-level keys**: `name`, `inputs`, `jobs`, `timeout-minutes`, `loops`, `concurrency-scope`.
- **Job-level keys**: `name`, `uses`, `prompt`, `needs`, `with`, `continue-on-error`, `retry`, `fallback`, `output-file`, `strategy`, `continuation`, `tools`, `role-mode`, `skills`, `outputs`, `if`, `thinking`, `reason`, `system-prompt-prefix`, `system_prompt_prefix`.
- **Loop-level keys**: `jobs`, `until`, `max-iterations`, `continue`, `on-exhausted`, `strategy`.
- **Job ID regex**: `^[A-Za-z_][\w-]*$`.
- **`uses` XOR `prompt`**: Every job MUST define **either** `uses` (`skill:<skill>/<path>` or `file:<workspace_path>.md`) **or** `prompt` (inline instructions) — defining both or neither is a compile error.
- **Inline-only keys**: `tools`, `role-mode`, `skills`, `outputs` are allowed only on inline roles (`prompt:` or `uses: file:`), NOT on platform-pinned `uses: skill:` roles.

### 1.3 DAG Edges, Expressions & File References

- `needs: <job_id> | [<job_id>, ...]`: defines DAG edges. Jobs without `needs` (or sharing satisfied upstream dependencies) execute implicitly in parallel (`ParallelNode`, `_FANOUT = 64` clamped by host `max_concurrency`).
- Cycles or references to unknown job IDs MUST fail compilation.
- **Expression scope rule**: Role bodies (`prompt:` or `uses: file:`) may ONLY reference `${{ inputs.<key> }}`. Runtime upstream data (`${{ needs.<job>.output }}`, `${{ needs.<job>.outputs.<k> }}`, `${{ matrix.<var> }}`) MUST be passed through the job's `with:` mapping (not interpolated directly inside `prompt:`).
- **Output mode (`output_mode`: `"text"` default vs `"file"`)**: In `"text"` mode, `output-file` and file-output references (`${{ needs.<job>.output }}` / line slices) are rejected (use structured `outputs:` or plain `needs:`); in `"file"` mode, file-reference placeholders compile to `@@FILEREF:<path>[line_slice]@@` (line-sliced previews, default `DEFAULT_PREVIEW_LINES = 80`, step slicing forbidden).

---

## 2. Compiled `WorkflowSpec` JSON IR (`workflow/spec.py`)

Top-level object: `{"name": str, "input"?: str, "budget"?: ..., "timeout_s"?: ..., "root": <Node>}`.

Six node types:
1. `agent`: `{"type": "agent", "id": unique_str, "spec": <AgentSpec>, "input"?: str, "inputs_from"?: [str], "output_schema"?: {"name", "schema", "strict"?}, "when"?: {"ref", "op", "value"?}, "fallback"?: <Node>, "output_file"?: str, "continue_on_error"?: bool, "retry"?: ..., "continuation"?: ...}`
2. `sequence`: `{"type": "sequence", "steps": [<Node>, ...]}`
3. `parallel`: `{"type": "parallel", "branches": [<Node>, ...], "max_concurrency"?: int}`
4. `foreach`: `{"type": "foreach", "id"?: str, "as": var, "items"?: [...], "items_from"?: "node_id.key", "body": <Node>, "parallel"?: bool, "max_concurrency"?: int}`
5. `branch`: `{"type": "branch", "on": "node_id.key", "cases": {val: <Node>}, "default"?: <Node>}`
6. `loop`: `{"type": "loop", "id": str, "body": <Node>, "until": {"ref", "op"?, "value"?}, "max_iterations"?: 1..10, "continue_nodes"?: [str], "on_exhausted"?: "fail" | "continue"}`

`when` / `until` operators: `eq`, `ne`, `in`, `truthy`, `falsy`.

---

## 3. Session-Core `workflow_driver` Execution (`workflow/runner.py`)

1. **Driver Session**:
   - `session_kind = "workflow_driver"`, `cancel_propagation = "independent"`.
   - Deterministic driver `session_id` and `start` input ID (see `02-protocol-43.md §4`).
   - Frozen workflow spec stored inside `descriptor.config["workflow"]`.
   - Non-LLM session occupying `0` model concurrency slots; executes 1 Claim + 1 Final per run.
2. **Wave Creation & Leaf Results**:
   - Same-wave leaf agents are created atomically in one `create_many` transaction.
   - Leaf completions deliver `kind = "workflow_node_result"` into the driver's `{p}follow_up_queue`.
   - Continuations (`ContinuationPolicy` / `LoopNode.continue_nodes`) send `kind = "workflow_continue"` to the existing leaf session.
3. **Journal Persistence**:
   - Run state saved in `{p}session_runtime_state` under `workflow:run:<run_id>`.
   - Per-node outcomes saved under `workflow:node:<sha256>`.
   - On completion, `final()` settles `start_input_message_id`, sets `aggregate_delivered = true`, updates journal `status`, and atomically delivers `kind = "workflow_result"` to the caller session.

---

## 4. Post-Completion `resume_run` & Dependency Tail Recomputation

Reference: `power_loop/workflow/runner.py:resume_run`, `power_loop/workflow/continuation.py:plan_continuation`.

### 4.1 Admission Guards

`resume_run(client, target, *, node_id, message, message_id, actor)`:
1. Target session MUST exist and have `session_kind == "workflow_driver"` (else `RuntimeRequestError("not_found")`).
2. Saved run journal `workflow:run:<run_id>` MUST exist and have `aggregate_delivered == true`. If the workflow is still running (or sibling nodes in the same graph have not finished), MUST fail with:
   ```text
   RuntimeRequestError("target_not_resumable", "Use send for a running leaf.")
   ```
3. `plan_continuation(spec, node_id)` validates `node_id` is an `AgentNode` not inside a `ForeachNode` body or another `AgentNode`'s fallback, and computes the exact monotone downstream closure `invalidated`.
4. If `spec.budget` is configured, checks cumulative usage against `SharedBudget`; if exhausted, raises `RuntimeRequestError("budget_exceeded", ...)`.
5. Enqueues a new input on the driver session:
   ```json
   { "workflow_resume": { "node_id": "<node_id>", "message": "<message>" } }
   ```

### 4.2 Downstream Closure Rules (`plan_continuation`)

- **Target node**: included in `invalidated` (`reason = "target"`).
- **Sequence tail**: any subsequent step in an enclosing `SequenceNode` is conservatively invalidated (`reason = "sequence"`).
- **Parallel siblings**: remain reusable (NOT invalidated) unless reached by an explicit dependency edge: `inputs_from`, `when`, `{{node.key}}` template, `@@FILEREF:...@@` file output match, `branch.on`, `foreach.items_from`, or external `loop.until`.
- **Upstream nodes**: remain untouched and are NOT re-executed; their prior results are reused directly from the journal.
- **History & Status**:
  - The resumed node receives the new `message` as a follow-up send on its existing leaf session (preserving all prior messages in `{p}messages` for `workflow(action="logs")`).
  - Re-executed downstream nodes update their journal entries and the run journal's final `status` / `result`.
