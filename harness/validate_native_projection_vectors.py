#!/usr/bin/env python3
"""Self-contained normative reference validator for vectors/native_projection_and_sanitize.json.

Validates every vector in vectors/native_projection_and_sanitize.json against the exact
`spec/04-projection-and-sql.md` algorithms, checking Unicode code-point
handling, lone surrogate safety, strict JSON parsing (rejecting NaN/Infinity), SHA-256
policy & tool_call_id hashes, v1/v2 rendering, KV-cache prefix invariance, Line 2 5-pass
sanitization, and Line 3 error classification.
"""
from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from collections import deque
from pathlib import Path
from typing import Any

SPEC_ROOT = Path(__file__).resolve().parent.parent
VECTORS_PATH = SPEC_ROOT / "vectors" / "native_projection_and_sanitize.json"

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,40}$")
TOOL_NAME_SANITIZE_RE = re.compile(r"[^A-Za-z0-9_-]")
LEGACY_FAKE_ARG_KEYS = frozenset({"_distilled", "_grouped"})
TOOL_META_KEYS = frozenset(
    {
        "name",
        "call_id",
        "args",
        "args_condensed",
        "arg_summary",
        "seq",
        "call_seq",
        "k",
        "truncated",
        "group_id",
        "n",
        "seqs",
    }
)
LEGACY_OMITTED_SUFFIX_RE = re.compile(r"…\[omitted \d+ chars\]$")
LEGACY_OMITTED_CONTAINER_RE = re.compile(r"^<omitted (?:array|object), \d+ chars>$")
ASCII_WS_RE = re.compile(r"[ \t\r\n\f\v]+")
LONE_SURROGATE_MARKER = "__LONE_SURROGATE__"

DEFAULT_RENDER_CONFIG: dict[str, Any] = {
    "empty_project": "(no output)",
    "fold_note": "[older sends {range} folded — recall_send(send_index=N) to expand]",
    "include_final_text": True,
    "include_tools": True,
    "project_tag": "#{n} ",
    "tool_arg_sep": ", ",
    "tool_only_tail": "(turn completed)",
    "tool_sep": "; ",
    "tools_header": "[tools] ",
    "user_tag": "[#{n}] ",
}


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"Non-standard JSON constant not permitted: {token}")


def strict_json_loads(s: str) -> Any:
    return json.loads(s, parse_constant=_reject_json_constant)


def expand_test_markers(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace(LONE_SURROGATE_MARKER, "\ud800")
    if isinstance(value, list):
        return [expand_test_markers(x) for x in value]
    if isinstance(value, dict):
        return {expand_test_markers(k): expand_test_markers(v) for k, v in value.items()}
    return value


def sanitize_lone_surrogates(s: str) -> str:
    out = []
    for ch in s:
        cp = ord(ch)
        if 0xD800 <= cp <= 0xDFFF:
            out.append("\ufffd")
        else:
            out.append(ch)
    return "".join(out)


def sanitize_json_value(v: Any) -> Any:
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else None
    if isinstance(v, str):
        return sanitize_lone_surrogates(v)
    if isinstance(v, list):
        return [sanitize_json_value(x) for x in v]
    if isinstance(v, dict):
        return {sanitize_lone_surrogates(str(k)): sanitize_json_value(val) for k, val in v.items()}
    return sanitize_lone_surrogates(str(v))


def canonical_compact_json(obj: Any) -> str:
    return json.dumps(sanitize_json_value(obj), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def truncate_cp(val: Any, max_chars: int) -> str:
    s = sanitize_lone_surrogates("" if val is None else str(val))
    if max_chars <= 0 or len(s) <= max_chars:
        return s
    return s[:max_chars] + "…"


def sanitize_tool_name(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    trimmed = raw.strip()
    if not trimmed:
        return None
    cleaned = TOOL_NAME_SANITIZE_RE.sub("_", trimmed)[:64]
    if not cleaned or all(c == "_" for c in cleaned):
        return "tool"
    return cleaned


def has_legacy_placeholder(v: Any) -> bool:
    if isinstance(v, str):
        return (
            v == "<omitted>"
            or bool(LEGACY_OMITTED_SUFFIX_RE.search(v))
            or bool(LEGACY_OMITTED_CONTAINER_RE.match(v))
        )
    if isinstance(v, list):
        return any(has_legacy_placeholder(x) for x in v)
    if isinstance(v, dict):
        return any((k in LEGACY_FAKE_ARG_KEYS) or has_legacy_placeholder(val) for k, val in v.items())
    return False


def single_line_preview(val: Any, max_chars: int) -> str:
    s = sanitize_lone_surrogates("" if val is None else str(val))
    s = ASCII_WS_RE.sub(" ", s).strip(" \t\r\n\f\v")
    if max_chars <= 0 or len(s) <= max_chars:
        return s
    return s[:max_chars] + "…"


def _clean_args_dict(parsed: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for raw_k in sorted(parsed.keys(), key=lambda x: sanitize_lone_surrogates(str(x))):
        k = sanitize_lone_surrogates(str(raw_k))
        if k in LEGACY_FAKE_ARG_KEYS:
            continue
        out[k] = sanitize_json_value(parsed[raw_k])
    return out


def summarize_tool_args(
    clean_obj: dict[str, Any],
    *,
    preview_chars: int = 80,
    max_summary_chars: int = 320,
) -> str:
    short_parts: list[str] = []
    large_parts: list[str] = []
    for k in sorted(clean_obj.keys()):
        v = clean_obj[k]
        if v is None or isinstance(v, (bool, int, float)):
            short_parts.append(f"{k}={canonical_compact_json(v)}")
        elif isinstance(v, str):
            sv = sanitize_lone_surrogates(v)
            if len(sv) <= 48:
                short_parts.append(f"{k}={canonical_compact_json(single_line_preview(sv, 48))}")
            else:
                large_parts.append(f"{k}({len(sv)}c): {canonical_compact_json(single_line_preview(sv, preview_chars))}")
        elif isinstance(v, list):
            ser = canonical_compact_json(v)
            if len(ser) <= 48:
                short_parts.append(f"{k}={ser}")
            else:
                large_parts.append(f"{k}[{len(v)}]({len(ser)}c)")
        elif isinstance(v, dict):
            ser = canonical_compact_json(v)
            if len(ser) <= 48:
                short_parts.append(f"{k}={ser}")
            else:
                ks = sorted(v.keys())
                key_label = ",".join(ks[:4]) + (",…" if len(ks) > 4 else "")
                large_parts.append(f"{k}{{{key_label}}}({len(ser)}c)")
        else:
            sv = sanitize_lone_surrogates(str(v))
            if len(sv) <= 48:
                short_parts.append(f"{k}={canonical_compact_json(single_line_preview(sv, 48))}")
            else:
                large_parts.append(f"{k}({len(sv)}c): {canonical_compact_json(single_line_preview(sv, preview_chars))}")
    joined = ", ".join(short_parts + large_parts)
    if max_summary_chars > 0 and len(joined) > max_summary_chars:
        return joined[:max_summary_chars] + "…"
    return joined


def analyze_tool_args(
    raw_args: Any,
    *,
    arg_max_value_chars: int = 120,
    arg_max_total_chars: int = 240,
) -> tuple[bool, str | None, str]:
    if raw_args is None:
        return True, "{}", ""
    parsed: Any = raw_args
    if isinstance(raw_args, str):
        s = raw_args.strip()
        if not s:
            return True, "{}", ""
        try:
            parsed = strict_json_loads(s)
        except ValueError:
            return False, None, ""
    if not isinstance(parsed, dict):
        return False, None, ""

    had_legacy = has_legacy_placeholder(parsed)
    clean_obj = _clean_args_dict(parsed)
    all_fit = not had_legacy and not has_legacy_placeholder(clean_obj)
    if all_fit and arg_max_value_chars > 0:
        for v in clean_obj.values():
            if isinstance(v, str):
                if len(v) > arg_max_value_chars:
                    all_fit = False
                    break
            elif isinstance(v, (list, dict)):
                if len(canonical_compact_json(v)) > arg_max_value_chars:
                    all_fit = False
                    break
    encoded = canonical_compact_json(clean_obj)
    if all_fit and (arg_max_total_chars <= 0 or len(encoded) <= arg_max_total_chars):
        return True, encoded, ""

    stripped = had_legacy
    safe_for_summary: dict[str, Any] = {}
    for k, v in clean_obj.items():
        if has_legacy_placeholder(v):
            stripped = True
        else:
            safe_for_summary[k] = v
    summary = summarize_tool_args(safe_for_summary)
    if stripped:
        summary = f"{summary}, (condensed)" if summary else "(condensed)"
    return False, None, summary


def slim_tool_args(
    raw_args: Any,
    *,
    arg_max_value_chars: int = 120,
    arg_max_total_chars: int = 240,
) -> str:
    """Zero-placeholder argument slimmer (Spec 04 §1.3.2).
    NEVER emits '<omitted>', '…[omitted N chars]', or '<omitted array/object>'.
    Retains only genuine verbatim-fitting key-value pairs; drops oversized keys."""
    parsed: Any = raw_args
    if isinstance(raw_args, str):
        s = raw_args.strip()
        if not s:
            return "{}"
        try:
            parsed = strict_json_loads(s)
        except ValueError:
            return "{}"
    if not isinstance(parsed, dict):
        return "{}"

    clean_obj = _clean_args_dict(parsed)
    out: dict[str, Any] = {}
    for k, v in clean_obj.items():
        if has_legacy_placeholder(v):
            continue
        if isinstance(v, str):
            if arg_max_value_chars <= 0 or len(v) <= arg_max_value_chars:
                out[k] = v
        elif isinstance(v, (list, dict)):
            if arg_max_value_chars <= 0 or len(canonical_compact_json(v)) <= arg_max_value_chars:
                out[k] = v
        else:
            out[k] = v

    encoded = canonical_compact_json(out)
    if arg_max_total_chars <= 0 or len(encoded) <= arg_max_total_chars:
        return encoded

    entry_costs = {k: len(canonical_compact_json({k: out[k]})) for k in out}
    order = sorted(out.keys(), key=lambda k: (-entry_costs[k], k))
    for k in order:
        del out[k]
        encoded = canonical_compact_json(out)
        if len(encoded) <= arg_max_total_chars:
            return encoded

    return "{}"


def policy_fingerprint(cfg: dict[str, Any] | None = None) -> tuple[str, str]:
    c = dict(cfg or {})
    render = {**DEFAULT_RENDER_CONFIG, **(c.get("render") or {})}
    recency_aware = bool(c.get("recency_aware", False))
    hot_window = int(c.get("hot_window", 4))
    eff_hot_window = max(0, hot_window) if recency_aware else 0
    deduplicate = bool(c.get("deduplicate", False))
    identity = [
        "projection-fold-statistics-v3",
        4,
        "projection",
        int(c.get("version", 2)),
        {
            "arg_max_total_chars": int(c.get("arg_max_total_chars", 240)),
            "arg_max_value_chars": int(c.get("arg_max_value_chars", 120)),
            "max_chars": int(c.get("max_chars", 300)),
            "max_tools_per_batch": int(c.get("max_tools_per_batch", 16)),
            "recency_aware": recency_aware,
            "render": render,
        },
        eff_hot_window,
        deduplicate,
    ]
    fp = sha256_hex(canonical_compact_json(identity))
    return fp, fp[:16]


def accepts_version(rep_version: int, row_version: int) -> bool:
    return row_version == rep_version or (rep_version == 2 and row_version == 1)


def project_send_v2(
    send_rows: list[dict[str, Any]],
    *,
    send_index: int,
    max_chars: int = 300,
    arg_max_value_chars: int = 120,
    arg_max_total_chars: int = 240,
) -> list[dict[str, Any]]:
    results: dict[str, deque[tuple[str | None, int | None]]] = {}
    for r in send_rows:
        if r.get("role") == "tool":
            key = str(r.get("tool_call_id") or "")
            results.setdefault(key, deque()).append((r.get("content"), r.get("seq")))

    tools: list[dict[str, Any]] = []
    inputs: list[str] = []
    final_text: str | None = None
    seen_assistant = False

    for r in send_rows:
        role = r.get("role")
        meta = r.get("meta") if isinstance(r.get("meta"), dict) else {}
        if role == "user":
            text = sanitize_lone_surrogates("" if r.get("content") is None else str(r.get("content")))
            if seen_assistant or meta.get("context_timeline") is True:
                tools.append({"name": "__user__", "text": text, "seq": r.get("seq")})
            else:
                inputs.append(text)
            continue
        if role != "assistant":
            continue
        seen_assistant = True
        if (
            isinstance(r.get("content"), str)
            and r["content"].strip()
            and meta.get("_guard_rejected") is not True
        ):
            final_text = r["content"]
        for tc in r.get("tool_calls") or []:
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
            name = str(fn.get("name") or tc.get("name") or "tool")
            raw_cid = tc.get("id")
            call_id = str(raw_cid) if raw_cid else None
            complete, verbatim_json, arg_summary = analyze_tool_args(
                fn.get("arguments"),
                arg_max_value_chars=arg_max_value_chars,
                arg_max_total_chars=arg_max_total_chars,
            )
            bucket = results.get(str(raw_cid or ""))
            if bucket:
                res_content, res_seq = bucket.popleft()
                raw_str = sanitize_lone_surrogates("" if res_content is None else str(res_content))
                was_truncated = max_chars > 0 and len(raw_str) > max_chars
                entry: dict[str, Any] = {
                    "name": name,
                    "call_id": call_id,
                    "result": truncate_cp(raw_str, max_chars),
                    "seq": res_seq,
                    "call_seq": r.get("seq"),
                }
                if was_truncated:
                    entry["truncated"] = True
            else:
                entry = {
                    "name": name,
                    "call_id": call_id,
                    "result": "<missing>",
                    "seq": None,
                    "call_seq": r.get("seq"),
                }
            if complete and verbatim_json is not None:
                entry["args"] = verbatim_json
            else:
                entry["args_condensed"] = True
                entry["arg_summary"] = arg_summary
            tools.append(entry)

    rows: list[dict[str, Any]] = []
    if inputs:
        rows.append({"kind": "user", "send_index": send_index, "content": {"input": inputs}, "rendered_text": None})
    rows.append(
        {
            "kind": "project",
            "send_index": send_index,
            "content": {
                "tools": tools,
                "final_text": truncate_cp(final_text, max_chars) if final_text else None,
            },
            "rendered_text": None,
        }
    )
    return rows


def _entry_is_verbatim_complete(
    entry: dict[str, Any], arg_max_value_chars: int = 120, arg_max_total_chars: int = 240
) -> bool:
    if entry.get("args_condensed") is True or entry.get("group_id"):
        return False
    if "args" not in entry or entry["args"] is None:
        return False
    raw = entry["args"]
    if isinstance(raw, str):
        s = sanitize_lone_surrogates(raw).strip()
        if not s:
            return False
        complete, _, _ = analyze_tool_args(
            s,
            arg_max_value_chars=arg_max_value_chars,
            arg_max_total_chars=arg_max_total_chars,
        )
        return complete
    if isinstance(raw, dict):
        complete, _, _ = analyze_tool_args(
            raw,
            arg_max_value_chars=arg_max_value_chars,
            arg_max_total_chars=arg_max_total_chars,
        )
        return complete
    return False


def _safe_render_args(entry: dict[str, Any], arg_max_value_chars: int = 120, arg_max_total_chars: int = 240) -> str:
    raw = entry.get("args")
    if isinstance(raw, str):
        s = sanitize_lone_surrogates(raw).strip()
        if s:
            try:
                parsed = strict_json_loads(s)
            except ValueError:
                parsed = None
            if isinstance(parsed, dict):
                return canonical_compact_json(_clean_args_dict(parsed))
        return "{}"
    if isinstance(raw, dict):
        return canonical_compact_json(_clean_args_dict(raw))
    return "{}"


def _format_digest_arg_cue(entry: dict[str, Any]) -> str:
    explicit = entry.get("arg_summary")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    raw = entry.get("args")
    parsed: Any = None
    if isinstance(raw, str):
        s = raw.strip()
        if s:
            try:
                parsed = strict_json_loads(s)
            except ValueError:
                parsed = None
    elif isinstance(raw, dict):
        parsed = raw
    if not isinstance(parsed, dict):
        return ""
    had_legacy = has_legacy_placeholder(parsed)
    clean = _clean_args_dict(parsed)
    stripped = had_legacy
    safe: dict[str, Any] = {}
    for k, v in clean.items():
        if has_legacy_placeholder(v):
            stripped = True
        else:
            safe[k] = v
    cue = summarize_tool_args(safe)
    if stripped:
        cue = f"{cue}, (condensed)" if cue else "(condensed)"
    return cue


def _format_digest_result_cue(entry: dict[str, Any], max_chars: int = 300) -> str:
    cap = max_chars if max_chars > 0 else 300
    if entry.get("s") is not None:
        raw = str(entry["s"])
    elif entry.get("result") is not None:
        raw = str(entry["result"])
    else:
        extra = {k: v for k, v in entry.items() if k not in TOOL_META_KEYS}
        if extra:
            raw = str(extra["summary"]) if list(extra.keys()) == ["summary"] else canonical_compact_json(extra)
        else:
            raw = "(ok)"
    text = single_line_preview(raw, cap)
    if not text:
        text = "(ok)"
    if entry.get("truncated") is True and "recall_send(" not in text:
        text = f"{text} [truncated]"
    return text


def _format_tool_result_content(entry: dict[str, Any], send_index: int | None) -> str:
    if entry.get("group_id"):
        body = str(entry.get("s") if entry.get("s") is not None else (entry.get("result") or "")).strip()
        if "recall_send(" not in body:
            if send_index is not None:
                suffix = f'[grouped {entry.get("n", "?")} calls; recall_send(send_index={send_index}, group_id="{entry["group_id"]}")]'
            else:
                suffix = f'[grouped {entry.get("n", "?")} calls; group_id="{entry["group_id"]}"]'
            body = f"{body}\n{suffix}" if body else suffix
        return body or "(ok)"
    if entry.get("s") is not None:
        text = str(entry["s"])
        return text if text.strip() else "(ok)"
    if entry.get("result") is not None:
        text = str(entry["result"])
        if entry.get("truncated") is True and send_index is not None and entry.get("seq") is not None:
            text = f"{text}\n[truncated; recall_send(send_index={send_index}, seq={entry['seq']})]"
        return text if text.strip() else "(ok)"
    extra = {k: v for k, v in entry.items() if k not in TOOL_META_KEYS}
    if extra:
        if list(extra.keys()) == ["summary"]:
            text = str(extra["summary"])
            return text if text.strip() else "(ok)"
        return canonical_compact_json(extra)
    return "(ok)"


def render_rows_v2(
    rows: list[dict[str, Any]],
    *,
    max_chars: int = 300,
    arg_max_value_chars: int = 120,
    arg_max_total_chars: int = 240,
    max_tools_per_batch: int = 16,
    render_config: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    cfg = {**DEFAULT_RENDER_CONFIG, **(render_config or {})}
    out: list[dict[str, Any]] = []
    for r in rows:
        kind = r.get("kind")
        si = r.get("send_index")
        content = r.get("content") if isinstance(r.get("content"), dict) else {}
        if kind in ("seed", "repaired") and isinstance(content.get("messages"), list) and content["messages"]:
            for m in content["messages"]:
                if isinstance(m, dict) and m.get("role"):
                    out.append(dict(m))
            continue
        if kind == "user":
            raw_inputs = content.get("input")
            if raw_inputs is None:
                raw_inputs = content.get("human") or []
            if not isinstance(raw_inputs, list):
                raw_inputs = [raw_inputs]
            tag = cfg["user_tag"].replace("{n}", str(si)) if (si is not None and cfg["user_tag"]) else ""
            out.append({"role": "user", "content": tag + "\n".join(str(x) for x in raw_inputs)})
            continue
        if kind == "seed":
            text = r.get("rendered_text") or str(content.get("rendered") or content.get("text") or "")
            out.append({"role": "user", "content": str(text)})
            continue
        if kind == "compact":
            text = r.get("rendered_text") or str(content.get("summary") or "")
            lo, hi = r.get("compact_from_send"), r.get("compact_to_send")
            if lo is not None and hi is not None and hi >= lo and hi > 0:
                rng = f"#{lo}" if lo == hi else f"#{lo}–#{hi}"
                note = cfg["fold_note"].replace("{range}", rng)
                out.append({"role": "user", "content": f"{note}\n{text}"})
            else:
                out.append({"role": "user", "content": str(text)})
            continue
        if kind == "repaired":
            text = r.get("rendered_text") or str(content.get("text") or "[repaired]")
            role = "user" if content.get("role") == "user" else "assistant"
            out.append({"role": role, "content": str(text)})
            continue
        if kind != "project":
            continue

        row_out: list[dict[str, Any]] = []
        raw_tools = content.get("tools") if isinstance(content.get("tools"), list) else []
        valid_tool_entries = [
            e
            for e in raw_tools
            if isinstance(e, dict)
            and e.get("name") != "__user__"
            and sanitize_tool_name(e.get("name")) is not None
        ]
        needs_digest = bool(
            cfg["include_tools"]
            and valid_tool_entries
            and any(
                not _entry_is_verbatim_complete(e, arg_max_value_chars, arg_max_total_chars)
                for e in valid_tool_entries
            )
        )

        if needs_digest:
            header = (
                f"[History digest · send #{si} · read-only record; call recall_send(send_index={si}, seq=S) for full call args & output]"
                if si is not None
                else "[History digest · read-only record]"
            )
            lines: list[str] = [header]
            for entry in raw_tools:
                if not isinstance(entry, dict):
                    continue
                raw_name = entry.get("name")
                if raw_name == "__user__":
                    u_text = single_line_preview(entry.get("text") or "", 240)
                    if u_text:
                        u_label = (
                            f"[mid-send user · seq={entry['seq']}]"
                            if entry.get("seq") is not None
                            else "[mid-send user]"
                        )
                        lines.append(f"- {u_label} {u_text}")
                    continue
                sname = sanitize_tool_name(raw_name)
                if sname is None:
                    continue
                if entry.get("group_id"):
                    cap = max_chars if max_chars > 0 else 300
                    raw_body = str(
                        entry.get("s") if entry.get("s") is not None else (entry.get("result") or "")
                    ).strip()
                    body_preview = single_line_preview(raw_body, cap)
                    if "recall_send(" in body_preview:
                        body = body_preview
                    else:
                        if si is not None:
                            suffix = f'[grouped {entry.get("n", "?")} calls; recall_send(send_index={si}, group_id="{entry["group_id"]}")]'
                        else:
                            suffix = f'[grouped {entry.get("n", "?")} calls; group_id="{entry["group_id"]}"]'
                        body = f"{body_preview} {suffix}" if body_preview else suffix
                    lines.append(f"- [group={entry['group_id']}, {entry.get('n', '?')} calls] {sname} -> {body}")
                    continue
                coord = (
                    f"seq={entry['seq']}"
                    if entry.get("seq") is not None
                    else (f"call_seq={entry['call_seq']}" if entry.get("call_seq") is not None else "")
                )
                arg_cue = _format_digest_arg_cue(entry)
                res_cue = _format_digest_result_cue(entry, max_chars=max_chars)
                prefix = f"- {coord} " if coord else "- "
                lines.append(f"{prefix}{sname}({arg_cue}) -> {res_cue}")
            row_out.append({"role": "user", "content": "\n".join(lines)})
            ft = content.get("final_text")
            if isinstance(ft, str) and ft.strip() and cfg["include_final_text"]:
                row_out.append({"role": "assistant", "content": ft})
            else:
                row_out.append({"role": "assistant", "content": cfg["tool_only_tail"]})
            out.extend(row_out)
            continue

        batch: list[tuple[int, dict[str, Any]]] = []
        batch_call_seq: int | None = None
        si_label = 0 if si is None else int(si)

        def flush_batch() -> None:
            nonlocal batch, batch_call_seq
            if not batch:
                return
            tcs = []
            tool_msgs = []
            for idx, entry in batch:
                sname = sanitize_tool_name(entry.get("name")) or "tool"
                cid = f"pl_s{si_label}_{idx}"
                tcs.append(
                    {
                        "id": cid,
                        "type": "function",
                        "function": {
                            "name": sname,
                            "arguments": _safe_render_args(entry, arg_max_value_chars, arg_max_total_chars),
                        },
                    }
                )
                tool_msgs.append(
                    {
                        "role": "tool",
                        "tool_call_id": cid,
                        "name": sname,
                        "content": _format_tool_result_content(entry, si),
                    }
                )
            row_out.append({"role": "assistant", "content": "", "tool_calls": tcs})
            row_out.extend(tool_msgs)
            batch = []
            batch_call_seq = None

        for idx, entry in enumerate(raw_tools):
            if not isinstance(entry, dict):
                continue
            raw_name = entry.get("name")
            if raw_name == "__user__":
                flush_batch()
                u_text = str(entry.get("text") or "")
                if u_text.strip():
                    if row_out and row_out[-1].get("role") == "tool":
                        row_out.append({"role": "assistant", "content": cfg["tool_only_tail"]})
                    row_out.append({"role": "user", "content": u_text})
                continue
            if not cfg["include_tools"]:
                continue
            if sanitize_tool_name(raw_name) is None:
                continue
            cseq = entry.get("call_seq")
            if batch:
                different_seq = (
                    (cseq is not None and batch_call_seq is not None and cseq != batch_call_seq)
                    or ((cseq is None) != (batch_call_seq is None))
                )
                if len(batch) >= max_tools_per_batch or different_seq:
                    flush_batch()
            if not batch:
                batch_call_seq = cseq
            batch.append((idx, entry))

        flush_batch()

        ft = content.get("final_text")
        if isinstance(ft, str) and ft.strip() and cfg["include_final_text"]:
            row_out.append({"role": "assistant", "content": ft})
        elif row_out:
            row_out.append({"role": "assistant", "content": cfg["tool_only_tail"]})
        else:
            row_out.append({"role": "assistant", "content": cfg["empty_project"]})
        out.extend(row_out)
    return out


def _repair_json_args(raw: Any) -> str:
    if raw is None:
        return "{}"
    if isinstance(raw, dict):
        return canonical_compact_json(raw)
    if isinstance(raw, str):
        clean_raw = sanitize_lone_surrogates(raw)
        s = clean_raw.strip()
        if not s:
            return "{}"
        try:
            parsed = strict_json_loads(s)
            if isinstance(parsed, dict):
                return clean_raw
            return canonical_compact_json({"_value": parsed})
        except ValueError:
            return canonical_compact_json({"_raw": clean_raw})
    if isinstance(raw, (list, int, float, bool)):
        return canonical_compact_json({"_value": raw})
    return "{}"


def _join_content(left: Any, right: Any) -> Any:
    if not left:
        return right
    if not right:
        return left
    if isinstance(left, str) and isinstance(right, str):
        return left + "\n\n" + right

    def blocks(v: Any) -> list[Any]:
        return v if isinstance(v, list) else [{"type": "text", "text": v}]

    return [*blocks(left), *blocks(right)]


def _snippet_120(val: Any) -> str:
    s = sanitize_lone_surrogates("" if val is None else str(val)).replace("\n", " ").strip()
    if len(s) <= 120:
        return s
    return s[:120] + "…"


def sanitize_request_messages_v2(
    messages: list[dict[str, Any]],
    *,
    strict: bool = False,
    target_model: str | None = None,
) -> list[dict[str, Any]]:
    # Pass 0: metadata & cross-model reasoning strip
    pass0: list[dict[str, Any]] = []
    for orig in messages:
        msg = copy.deepcopy(orig)
        origin = msg.pop("_reasoning_model", None)
        if target_model is not None and origin is not None and (not origin or origin != target_model):
            msg.pop("reasoning_content", None)
            msg.pop("thinking_blocks", None)
        for k in [k for k in msg.keys() if isinstance(k, str) and k.startswith("_")]:
            msg.pop(k, None)
        pass0.append(msg)

    # Pass 1: role normalization, tool validation & deterministic index-free remap
    used_ids: set[str] = set()
    collision_count: dict[str, int] = {}
    empty_occ: dict[tuple[str, str], int] = {}
    pending_remap: dict[str, deque[tuple[str, str]]] = {}
    pass1: list[dict[str, Any]] = []
    seen_non_system = False

    def allocate_id(raw_id: str, sname: str, repaired_args: str) -> str:
        if raw_id:
            if SAFE_ID_RE.match(raw_id) and raw_id not in used_ids:
                used_ids.add(raw_id)
                collision_count[raw_id] = collision_count.get(raw_id, 0) + 1
                return raw_id
            k = collision_count.get(raw_id, 0)
            while True:
                collision_count[raw_id] = k + 1
                seed = raw_id if k == 0 else f"{raw_id}#{k}"
                cid = f"cid_{sha256_hex(seed)[:16]}"
                if cid not in used_ids:
                    used_ids.add(cid)
                    return cid
                k += 1
        bucket_key = (sname, repaired_args)
        occ = empty_occ.get(bucket_key, 0)
        while True:
            empty_occ[bucket_key] = occ + 1
            seed = f"empty:{sname}:{repaired_args}#{occ}"
            cid = f"cid_{sha256_hex(seed)[:16]}"
            if cid not in used_ids:
                used_ids.add(cid)
                return cid
            occ += 1

    for msg in pass0:
        role = msg.get("role")
        meta = msg.get("meta") if isinstance(msg.get("meta"), dict) else {}
        is_notice = role == "system_notice" or meta.get("kind") == "system_notice"
        if is_notice:
            raw_c = msg.get("content")
            if isinstance(raw_c, str):
                text = raw_c.strip()
                if not text:
                    continue
                if not text.startswith("[system_notice"):
                    text = f"[system_notice · {text}]"
                msg = {"role": "user", "content": text}
            else:
                if not raw_c:
                    continue
                msg = {"role": "user", "content": _join_content("[system_notice]", raw_c)}
            seen_non_system = True
            pending_remap = {}
            pass1.append(msg)
            continue

        if role == "system":
            if seen_non_system:
                prefix = "[Recalled Memory]\n" if str(msg.get("name") or "").startswith("memory_") else "[System Context]\n"
                raw_c = msg.get("content")
                if isinstance(raw_c, str):
                    new_c: Any = f"{prefix}{raw_c}"
                elif isinstance(raw_c, list):
                    new_c = [{"type": "text", "text": prefix}, *raw_c]
                else:
                    new_c = f"{prefix}{'' if raw_c is None else raw_c}"
                out_m: dict[str, Any] = {"role": "user", "content": new_c}
                if msg.get("name"):
                    out_m["name"] = msg["name"]
                pending_remap = {}
                pass1.append(out_m)
            else:
                pass1.append(msg)
            continue

        if role == "assistant":
            tcs_raw = msg.get("tool_calls")
            if isinstance(tcs_raw, str):
                try:
                    tcs_raw = strict_json_loads(tcs_raw)
                except ValueError:
                    tcs_raw = []
            if not isinstance(tcs_raw, list):
                tcs_raw = []
            calls: list[dict[str, Any]] = []
            turn_remap: dict[str, deque[tuple[str, str]]] = {}
            for raw_tc in tcs_raw:
                if not isinstance(raw_tc, dict):
                    continue
                fn_raw = raw_tc.get("function")
                if isinstance(fn_raw, dict):
                    raw_name = fn_raw.get("name")
                    raw_args = fn_raw.get("arguments")
                else:
                    raw_name = raw_tc.get("name")
                    raw_args = raw_tc.get("arguments")
                sname = sanitize_tool_name(raw_name)
                if sname is None:
                    continue
                repaired_args = _repair_json_args(raw_args)
                raw_cid = raw_tc.get("id")
                raw_cid_str = raw_cid.strip() if isinstance(raw_cid, str) else ""
                cid = allocate_id(raw_cid_str, sname, repaired_args)
                turn_remap.setdefault(raw_cid_str, deque()).append((cid, sname))
                calls.append(
                    {
                        "id": cid,
                        "type": "function",
                        "function": {"name": sname, "arguments": repaired_args},
                    }
                )
            if calls:
                msg["tool_calls"] = calls
                pending_remap = turn_remap
                seen_non_system = True
                pass1.append(msg)
            else:
                msg.pop("tool_calls", None)
                c = msg.get("content")
                if c is None or (isinstance(c, str) and not c.strip()) or (isinstance(c, list) and len(c) == 0):
                    continue
                pending_remap = {}
                seen_non_system = True
                pass1.append(msg)
            continue

        if role == "tool":
            raw_tid = msg.get("tool_call_id")
            raw_tid_str = raw_tid.strip() if isinstance(raw_tid, str) else ""
            q = pending_remap.get(raw_tid_str)
            if not q:
                continue
            rewritten_id, sname = q.popleft()
            msg["tool_call_id"] = rewritten_id
            msg["name"] = sname
            seen_non_system = True
            pass1.append(msg)
            continue

        pending_remap = {}
        seen_non_system = True
        pass1.append(msg)

    # Pass 2: dangling tool closure
    pass2: list[dict[str, Any]] = []
    open_calls: list[tuple[str, str]] = []

    def flush_open() -> None:
        nonlocal open_calls
        for cid, sname in open_calls:
            pass2.append(
                {
                    "role": "tool",
                    "tool_call_id": cid,
                    "name": sname,
                    "content": "[interrupted: tool result missing]",
                }
            )
        open_calls = []

    for msg in pass1:
        if msg.get("role") == "tool":
            tid = msg.get("tool_call_id")
            idx_match = next((i for i, (c, _) in enumerate(open_calls) if c == tid), None)
            if idx_match is not None:
                open_calls.pop(idx_match)
                pass2.append(msg)
            continue
        if open_calls:
            flush_open()
        pass2.append(msg)
        if msg.get("role") == "assistant" and msg.get("tool_calls"):
            open_calls = [(tc["id"], tc["function"]["name"]) for tc in msg["tool_calls"]]
    if open_calls:
        flush_open()

    # Pass 3: strict archival fold (anti-imitation prose, removing tool_calls/name/tool_call_id)
    if strict:
        boundary = max(
            (i for i, m in enumerate(pass2) if m.get("role") == "user" or m.get("tool_calls")),
            default=0,
        )
        pass3: list[dict[str, Any]] = []
        i = 0
        while i < len(pass2):
            m = pass2[i]
            if i < boundary and m.get("role") == "assistant" and m.get("tool_calls"):
                call_names = {tc["id"]: tc["function"]["name"] for tc in m["tool_calls"]}
                parts: list[str] = []
                if isinstance(m.get("content"), str) and m["content"].strip():
                    parts.append(m["content"].strip())
                j = i + 1
                while j < boundary and pass2[j].get("role") == "tool":
                    tm = pass2[j]
                    tname = tm.get("name") or call_names.get(str(tm.get("tool_call_id") or ""), "tool")
                    parts.append(
                        f'[Archived history] Earlier step used tool "{tname}" and got result: {_snippet_120(tm.get("content"))}'
                    )
                    j += 1
                pass3.append({"role": "assistant", "content": "\n".join(parts) or "[Archived history]"})
                i = j
                continue
            if i < boundary and m.get("role") == "tool":
                tname = m.get("name") or "tool"
                pass3.append(
                    {
                        "role": "assistant",
                        "content": f'[Archived history] Earlier step used tool "{tname}" and got result: {_snippet_120(m.get("content"))}',
                    }
                )
                i += 1
                continue
            pass3.append(m)
            i += 1
    else:
        pass3 = pass2

    # Pass 4: consecutive same-role merge (system, user, assistant when prev has no tool_calls)
    out: list[dict[str, Any]] = []
    for msg in pass3:
        if (
            out
            and msg.get("role") == out[-1].get("role")
            and msg.get("role") in ("system", "user", "assistant")
            and not (msg.get("role") == "assistant" and out[-1].get("tool_calls"))
        ):
            prev = out[-1]
            prev["content"] = _join_content(prev.get("content"), msg.get("content"))
            if msg.get("tool_calls"):
                prev["tool_calls"] = msg["tool_calls"]
            if msg.get("reasoning_content"):
                prev["reasoning_content"] = _join_content(prev.get("reasoning_content"), msg["reasoning_content"])
            if msg.get("thinking_blocks"):
                prev["thinking_blocks"] = [*(prev.get("thinking_blocks") or []), *msg["thinking_blocks"]]
        else:
            out.append(msg)
    return out


def request_repair_kind(status_code: int | None, detail: str) -> str | None:
    if status_code not in (400, 413, 422):
        return None
    low = (detail or "").lower()
    if status_code == 413 or any(
        w in low
        for w in (
            "context_length",
            "context window",
            "context length",
            "too many tokens",
            "maximum context",
            "prompt is too long",
            "token limit",
            "request_too_large",
            "上下文超长",
            "上下文长度",
        )
    ):
        return "context"
    if status_code in (400, 422) and any(
        w in low
        for w in (
            "messages",
            "tool_call",
            "tool_use",
            "tool result",
            "tool_result",
            "reasoning_content",
            "message role",
            "roles must",
            "invalid json",
            "unexpected role",
        )
    ):
        return "format"
    return None


def main() -> int:
    doc = json.loads(VECTORS_PATH.read_text(encoding="utf-8"))
    passed = 0
    failures: list[str] = []

    def check(label: str, actual: Any, expected: Any) -> None:
        nonlocal passed
        if actual == expected:
            passed += 1
        else:
            failures.append(f"FAIL [{label}]:\n  actual:   {actual!r}\n  expected: {expected!r}")

    for c in doc["slim_tool_args_cases"]:
        raw = expand_test_markers(c["raw_args"])
        actual = slim_tool_args(
            raw,
            arg_max_value_chars=c.get("arg_max_value_chars", 120),
            arg_max_total_chars=c.get("arg_max_total_chars", 240),
        )
        check(f"slim_tool_args.{c['id']}", actual, c["expected"])
        parsed = strict_json_loads(actual)
        assert isinstance(parsed, dict), f"{c['id']}: not a JSON object"
        actual.encode("utf-8")

    for c in doc["policy_fingerprint_cases"]:
        fp, tag = policy_fingerprint(c.get("config"))
        check(f"policy.{c['id']}.fingerprint", fp, c["expected_fingerprint"])
        check(f"policy.{c['id']}.tag", tag, c["expected_tag"])

    for c in doc["projection_render_cases"]:
        mode = c["mode"]
        if mode == "accepts_version":
            actual = accepts_version(int(c["rep_version"]), int(c["row_version"]))
            check(f"projection.{c['id']}", actual, c["expected_accepted"])
        elif mode == "project_and_render":
            proj_rows = project_send_v2(
                expand_test_markers(c["send_rows"]),
                send_index=int(c["send_index"]),
                max_chars=c.get("max_chars", 300),
                arg_max_value_chars=c.get("arg_max_value_chars", 120),
                arg_max_total_chars=c.get("arg_max_total_chars", 240),
            )
            rendered = render_rows_v2(
                proj_rows,
                max_chars=c.get("max_chars", 300),
                arg_max_value_chars=c.get("arg_max_value_chars", 120),
                arg_max_total_chars=c.get("arg_max_total_chars", 240),
                max_tools_per_batch=c.get("max_tools_per_batch", 16),
                render_config=c.get("render_config"),
            )
            if "expected_projected_rows" in c:
                check(f"projection.{c['id']}.rows", proj_rows, c["expected_projected_rows"])
            check(f"projection.{c['id']}.messages", rendered, c["expected_messages"])
            for idx, m in enumerate(rendered):
                if m["role"] == "assistant" and isinstance(m.get("content"), str):
                    assert not re.search(r"^\s*#\d+\s+\[tools\]", m["content"], re.M), f"{c['id']}: leaked #N [tools]"
                if m["role"] == "assistant":
                    for tc in m.get("tool_calls") or []:
                        raw_a = tc["function"]["arguments"]
                        assert not has_legacy_placeholder(strict_json_loads(raw_a)), f"{c['id']}: leaked placeholder in assistant tool_calls"
                if m["role"] == "tool" and idx + 1 < len(rendered):
                    assert rendered[idx + 1]["role"] != "user", f"{c['id']}: illegal tool->user jump"
        elif mode == "render_rows":
            rendered = render_rows_v2(
                expand_test_markers(c["rows"]),
                max_chars=c.get("max_chars", 300),
                arg_max_value_chars=c.get("arg_max_value_chars", 120),
                arg_max_total_chars=c.get("arg_max_total_chars", 240),
                max_tools_per_batch=c.get("max_tools_per_batch", 16),
                render_config=c.get("render_config"),
            )
            check(f"projection.{c['id']}.messages", rendered, c["expected_messages"])
            for idx, m in enumerate(rendered):
                if m["role"] == "assistant":
                    for tc in m.get("tool_calls") or []:
                        raw_a = tc["function"]["arguments"]
                        assert not has_legacy_placeholder(strict_json_loads(raw_a)), f"{c['id']}: leaked placeholder in assistant tool_calls"
                if m["role"] == "tool" and idx + 1 < len(rendered):
                    assert rendered[idx + 1]["role"] != "user", f"{c['id']}: illegal tool->user jump"
        else:
            failures.append(f"Unknown projection mode: {mode}")

    for c in doc["sanitize_request_messages_cases"]:
        msgs_in = expand_test_markers(c["messages"])
        actual = sanitize_request_messages_v2(
            msgs_in,
            strict=bool(c.get("strict", False)),
            target_model=c.get("target_model"),
        )
        check(f"sanitize.{c['id']}", actual, c["expected_messages"])
        actual2 = sanitize_request_messages_v2(
            msgs_in,
            strict=bool(c.get("strict", False)),
            target_model=c.get("target_model"),
        )
        check(f"sanitize.{c['id']}.deterministic", actual2, actual)
        for m in actual:
            for tc in m.get("tool_calls") or []:
                assert SAFE_ID_RE.match(tc["id"]), f"{c['id']}: invalid id {tc['id']!r}"
                assert re.match(r"^[A-Za-z0-9_-]{1,64}$", tc["function"]["name"]), f"{c['id']}: invalid name"
                parsed = strict_json_loads(tc["function"]["arguments"])
                assert isinstance(parsed, dict), f"{c['id']}: non-object args"

    for c in doc["request_repair_kind_cases"]:
        actual = request_repair_kind(c.get("status_code"), c.get("detail", ""))
        check(f"repair_kind.{c['id']}", actual, c["expected_kind"])

    print(f"validate_native_projection_vectors: passed={passed}, failed={len(failures)}")
    if failures:
        for f in failures:
            print(f)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
