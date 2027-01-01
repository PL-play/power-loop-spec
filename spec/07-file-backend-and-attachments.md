# 07. `FileBackend`, Async Multimodal Attachments & `onBeforeFinal`

> Additive host-extension contract for **Power-Loop Session-Core (Schema 18 / Protocol 43)**.
> Does **not** alter Schema 18 DDL, Protocol 43 wire frames, or frozen per-round SQL budgets (`<= 7/7/8` fused, `<= 10/10/11` standard, `+0` control SQL per tool round, `<= 3/3/4` `periodicTick`).

---

## 1. Motivation

Default SDK tools (`read_file`, `write_file`, `edit_file`, `apply_patch`, `glob`, `grep`, `load_skill`, `view_image`, `recall`, `workflow`) and multimodal attachment serialization historically accessed local host files via synchronous OS syscalls (`fs.*` / `pathlib.Path`). In stateless multi-node deployments where worker processes have no mounted workspace disk and delegate file operations to a remote sandbox daemon, the SDK provides pluggable file access symmetric to `ShellBackend`.

---

## 2. `FileBackend` Abstraction

`RuntimeEnv` adds an optional `fileBackend` (`file_backend` in Python) field defaulting to `LocalFileBackend` (`DEFAULT_FILE_BACKEND`), preserving zero-configuration single-machine behavior.

### 2.1 Types & Cross-Language Mapping

- **`FileRootKind`**: `"workspace" | "skills" | "readonly"`
- **`ResolvedFileTarget`**:
  - `rootKind` / `root_kind`: `FileRootKind`
  - `rootPath` / `root_path`: `string` / `str` — canonical logical root identifier (`workspaceDir`, `skillsDir`, or a configured `readOnlyRoots` entry)
  - `relPath` / `rel_path`: `string` / `str` — normalized POSIX relative path without leading `/` and guaranteed free of `..` traversal
- **`FileStat`** & **`DirEntry`** (TypeScript ↔ Python field mapping):

| Concept | TypeScript (`power-loop-ts`) | Python (`power-loop`) | Notes |
|---|---|---|---|
| Regular file flag | `isFile: boolean` | `is_file: bool` | Regular file only (false for FIFO/device/dir) |
| Directory flag | `isDirectory: boolean` | `is_dir: bool` | — |
| Symlink flag | `isSymbolicLink: boolean` | `is_symlink: bool` | — |
| File size (bytes) | `size: number` | `size: int` | — |
| Modification time | `mtimeMs: number` + `mtimeNs?: bigint` | `mtime_ns: int` | TS `edit_file` uses `mtimeNs` (fallback `trunc(mtimeMs) * 1_000_000`) |
| POSIX mode bits | `mode: number` | `mode: int` | Masked to permission bits (`mode & 0o777`) |
| `DirEntry` fields | `{ name, isFile, isDirectory, isSymbolicLink }` | `DirEntry(name, is_file, is_dir, is_symlink)` | — |
| Execution model | `async` (`Promise<...>`) | synchronous (run in worker thread pool by tool dispatcher) | Both languages keep tool-round SQL budget untouched |

### 2.2 Path Normalization & Root Authorization Rules

Every `resolveTarget(rawPath, env, access: "read" | "write")` implementation (both local and remote/lexical) MUST enforce:

1. **Input hygiene**: Reject empty paths, any `\0` (NUL byte), and on POSIX (`/` separator) reject raw backslashes `\` so malformed segments can never leak into `relPath`.
2. **Exact subpath boundary**: Subpath containment MUST check `rel === "" || (rel !== ".." && !rel.startsWith(".." + sep) && !isAbsolute(rel))` — never `!rel.startsWith("..")`, which fails on filenames starting with `..` (e.g., `..evil` under a nested read-only root).
3. **4-tier root precedence**:
   1. `readOnlyRoots`: matches first (even if nested inside `workspace` or `home`). Permits `access === "read"` only; MUST throw on `access === "write"`.
   2. `skillsDir` (**only when NOT inside `workspaceDir`**): permits `access === "read"` only (`rootKind: "skills"`); MUST throw on `access === "write"`.
   3. `workspaceDir`: permits both `"read"` and `"write"` (`rootKind: "workspace"`).
   4. `homeDir` allowlist (`.cache`, `logs`, and `skillsDir` if under `homeDir`): `.cache` and `logs` permit `"read"`/`"write"`; `skillsDir` permits `"read"` only and MUST throw on `"write"`. All other paths under `homeDir` or outside authorized roots MUST throw.
4. **Diskless lexical mode**: Remote backends MUST use pure lexical normalization (`lexicalCanonicalizePath` / `lexicalResolveTarget`) and MUST NOT invoke host `lstatSync` / `realpathSync`.

### 2.3 Required & Optional Operations

| Method (TS / Python) | Semantics |
|---|---|
| `resolveTarget` / `resolve_target` | Resolve and authorize a raw path per §2.2. |
| `readBytes` / `read_bytes` | Read up to `maxBytes` / `max_bytes` starting at `offset` (**truncating return**: returns at most `maxBytes` bytes without throwing on larger files; callers enforcing a hard limit `L` MUST request `maxBytes = L + 1` and reject when `returned.length > L`). |
| `writeBytes` / `write_bytes` | Write complete bytes to target file (creating parent directories when `mkdirp` is true). |
| `appendBytes` / `append_bytes` | Append bytes to target file. |
| `stat` | Return `FileStat` (following symlinks where supported) or `null`/`None` if missing. |
| `lstat` | Return `FileStat` (without following symlinks) or `null`/`None` if missing. |
| `readdir` | Return directory entries (`DirEntry[]` / `list[DirEntry]`). |
| `mkdir` | Create directory (`recursive` supported). |
| `rm` | Remove file or directory (`recursive`, `force` supported). |
| `chmod` | Set permission mode bits (`mode & 0o777`). |
| `glob?` / `glob` (optional) | Optional server-side pushdown glob returning normalized relative paths. |
| `grep?` / `grep` (optional) | Optional server-side pushdown search accepting `{ pattern, glob?, caseInsensitive?, includeHidden?, contextLines?, maxMatches? }` and returning `{ path, line, text }[]`. Callers MUST also filter hidden segments client-side when `includeHidden` is false. |

Fallback directory walks over remote backends MUST bound visited entries (e.g., `10_000` for `glob`, `2_000` for `grep`) to prevent unbounded RPC fan-out.

---

## 3. Asynchronous Multimodal Attachment Loading

To prevent diskless workers from silently dropping image/PDF attachments when host disk paths do not exist:

- Introduce `AttachmentReader`:
  - TypeScript: `(ref: AttachmentRef) => Promise<Uint8Array | null>`
  - Python: `Callable[[AttachmentRef], bytes | None]` (exported at package root `power_loop.AttachmentReader`)
- TypeScript provides `prepareAttachmentAsync` and `renderMessageContentAsync` (retaining synchronous `prepareAttachment` / `renderMessageContent` for backward compatibility). `OpenAICompatibleChatClient` and `AnthropicChatClient` serialize user messages asynchronously and accept an optional `attachmentReader` via client/provider config.
- `createAttachmentRef` / `create_attachment_ref` preserves logical `@workspace/...` and `@home/...` prefixes verbatim and avoids host `Path.resolve()` / `fs` syscalls when a non-local `fileBackend` is active.
- When no explicit `attachmentReader` is configured and the active `RuntimeEnv` carries a non-local `fileBackend`, attachment rendering automatically reads bytes via `fileBackend.resolveTarget` + `fileBackend.stat` + `fileBackend.readBytes(target, { maxBytes: 20 MiB + 1 })`, degrading explicitly to `image-unreadable` / `pdf-unreadable` if missing, non-regular, or exceeding `20 MiB`.

---

## 4. `ExecutionEnvironment.onBeforeFinal`

`ExecutionEnvironment` adds an optional pre-finalization hook alongside `aclose`:

- TypeScript: `onBeforeFinal?: () => Promise<void>`
- Python: `on_before_final: Callable[[], Awaitable[None]] | None = None`

### Ordering, Lease-Loss & Failure Semantics

1. **Strict ordering**: `onBeforeFinal` MUST execute **strictly before** `port.final(...)` / `inputs.final(...)` commits the turn and releases the session lease, for both standard turns (`runBatch`) and background sessions (`runBackgroundBatch`).
2. **At-most-once**: `onBeforeFinal` executes at most once per claimed turn.
3. **Lease-loss fencing**: Immediately before invoking `onBeforeFinal` (on both normal and error/cancel paths), the worker MUST verify that session ownership has not already been lost (TS: `!(controller.signal.aborted && controller.signal.reason instanceof SessionLeaseLost)`; Python: `not (ownership is not None and ownership.lost)`). If ownership is already lost, `onBeforeFinal` MUST be skipped and the worker MUST exit without calling `final()`.
4. **Explicit failure (including on cancel)**: Unlike `aclose()` (which is best-effort cleanup in `finally`), non-`SessionLeaseLost` errors thrown by `onBeforeFinal` MUST NOT be silently swallowed:
   - On a normal or background completion, an `onBeforeFinal` failure aborts committing `completed` and commits `status = "failed"` with the hook error detail.
   - On a cancelled turn where `onBeforeFinal` fails, both TS and Python commit `status = "failed"` (rather than masking the workspace flush failure behind `cancelled`).
5. **Crash-recovery reclaimed fast-path**: When a claimed batch is settled immediately without local turn execution (e.g., `reclaimedWasCancelled` or `reclaimedHasAssistant` in `pipeline.ts`), `onBeforeFinal` is intentionally skipped because no local workspace writes occurred on this worker. Host factories that acquire a workspace lease inside `factory.build(...)` MUST ensure `aclose()` idempotently releases any still-held workspace lease as a fallback.
