#!/usr/bin/env python3
"""Python reference SUT adapter speaking harness/RUNNER_PROTOCOL.md.

Always invoke with `python -B` (PYTHONDONTWRITEBYTECODE=1) so no stray bytecode is
written when invoked as an external conformance harness.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

_ENV_PY_ROOT = os.environ.get("POWER_LOOP_PY_ROOT", "").strip()
if _ENV_PY_ROOT and _ENV_PY_ROOT not in sys.path:
    sys.path.insert(0, _ENV_PY_ROOT)
else:
    for _candidate in (
        Path(__file__).resolve().parents[2],
        Path(__file__).resolve().parents[2] / "power-loop",
    ):
        if (_candidate / "power_loop" / "__init__.py").is_file() and str(_candidate) not in sys.path:
            sys.path.insert(0, str(_candidate))
            break

import power_loop
from power_loop import (
    AgentHooks,
    AgentLoopConfig,
    ExecutionEnvironment,
    LLMResponse,
    LLMService,
    LLMStreamChunk,
    RegistryRuntimeFactory,
    Runtime,
    RuntimeDescriptor,
    RuntimeRequestError,
    TargetRef,
    TrustedActor,
)
from power_loop.agent.runtime_store import RuntimeInputStore, now_ms
from power_loop.agent.runtime_transport import MemoryMessageTransport, TransportPacket
from power_loop.agent.runtime_types import (
    PROTOCOL_VERSION,
    RESERVED_INPUT_PREFIXES,
    InputRef,
    canonical,
    identifier,
    result_message_id,
    sha256_canonical,
)
from power_loop.contracts.errors import SessionBusy, SessionLeaseLost
from power_loop.runtime.event_subscriptions import _compute_sub_id, subtree_event_message_id
from power_loop.runtime.history_sanitize import sanitize_request_messages
from power_loop.runtime.message_ref import MessageRef
from power_loop.runtime.representation import (
    ProjectedRepresentation,
    ProjectionFoldPolicy,
    ProjectionRenderConfig,
    slim_tool_args,
)
from power_loop.runtime.retry import classify_repair_kind
from power_loop.runtime.store.factory import open_store
from power_loop.runtime.store.projection_fold import fold_dedup_hash, update_fold_stats
from power_loop.runtime.store.types import MessageRow, ProjectMessageRow
from power_loop.runtime.store.schema import (
    StoreSchemaError,
    _mysql_lock_name,
    _provision_lock_key,
    validate_table_prefix,
)
from power_loop.runtime.store.session_native_ddl import CONTRACT_TABLES, FORBIDDEN_TABLES
from power_loop.runtime.store.task_schema import TASK_PROTOCOL_VERSION, TASK_SCHEMA_VERSION, verify_task_schema
from power_loop.workflow.continuation import plan_continuation
from power_loop.workflow.journal import node_key as workflow_node_key
from power_loop.workflow.journal import read as read_workflow_journal
from power_loop.workflow.runner import resume_run, submit as submit_workflow
from power_loop.workflow.spec import WorkflowSpec, WorkflowSpecError
from power_loop.workflow.yaml import WorkflowYamlError


def assert_test_dsn(dsn: str) -> None:
    if dsn == ":memory:" or dsn.startswith(("sqlite:", "/", "./")):
        return
    parsed = urlparse(dsn)
    if parsed.scheme.split("+", 1)[0].lower() in ("sqlite", "sqlite3", ""):
        return
    db_name = parsed.path.rstrip("/").split("/")[-1]
    if not db_name.endswith("_test"):
        raise RuntimeRequestError("unsafe_test_dsn", f"database name {db_name!r} must end with '_test'")


_LONE_SURROGATE_MARKER = "__LONE_SURROGATE__"


def _expand_test_markers(obj: Any) -> Any:
    if isinstance(obj, str):
        return obj.replace(_LONE_SURROGATE_MARKER, "\ud800")
    if isinstance(obj, list):
        return [_expand_test_markers(x) for x in obj]
    if isinstance(obj, dict):
        return {_expand_test_markers(k): _expand_test_markers(v) for k, v in obj.items()}
    return obj


def _replace_special_floats(obj: Any) -> Any:
    if obj == "__NAN__":
        return float("nan")
    if obj == "__INF__":
        return float("inf")
    if obj == "__NINF__":
        return float("-inf")
    if isinstance(obj, dict):
        return {k: _replace_special_floats(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_replace_special_floats(v) for v in obj]
    return obj


def _make_descriptor(kind: str = "agent", def_ref: str = "spec.agent@215", config: dict | None = None) -> RuntimeDescriptor:
    return RuntimeDescriptor(
        schema_version=2,
        kind=kind,  # type: ignore[arg-type]
        definition_ref=def_ref,
        model_profile_ref=None,
        tool_profile_ref="spec.tools@215",
        hook_profile_ref="spec.hooks@215",
        resource_profile_ref="spec.resources@215",
        config=config or {},
        host_context={},
    )


@dataclass
class _FixedModel(LLMService):
    reply: str = "ok"
    calls: list[str] = field(default_factory=list)
    by_system_prefix: dict[str, str] = field(default_factory=dict)
    delay_s: float = 0.0
    gate: asyncio.Event | None = None
    entered: asyncio.Event | None = None

    async def complete(self, request, **kwargs) -> LLMResponse:
        sys_text = str(getattr(request, "system_prompt", None) or "")
        for m in request.messages:
            if m.get("role") == "system":
                sys_text += "\n" + str(m.get("content") or "")
        self.calls.append(sys_text)
        if self.entered is not None:
            self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        if self.delay_s > 0:
            await asyncio.sleep(self.delay_s)
        for key, text in self.by_system_prefix.items():
            if key in sys_text:
                return LLMResponse(raw_text=text)
        return LLMResponse(raw_text=self.reply)

    def stream(self, request):
        async def _empty():
            if False:
                yield LLMStreamChunk()
        return _empty()

    async def close(self) -> None:
        return None


def _collect_agent_ids(node: dict[str, Any]) -> list[str]:
    out: list[str] = []
    if node.get("type") == "agent" and node.get("id"):
        out.append(str(node["id"]))
    for key in ("steps", "branches"):
        for child in node.get(key) or []:
            out.extend(_collect_agent_ids(child))
    if isinstance(node.get("body"), dict):
        out.extend(_collect_agent_ids(node["body"]))
    if isinstance(node.get("cases"), dict):
        for child in node["cases"].values():
            if isinstance(child, dict):
                out.extend(_collect_agent_ids(child))
    if isinstance(node.get("default"), dict):
        out.extend(_collect_agent_ids(node["default"]))
    if isinstance(node.get("fallback"), dict):
        out.extend(_collect_agent_ids(node["fallback"]))
    return out


class SqlCounterWrapper:
    """Transparent Database wrapper counting SQL statements by category."""

    def __init__(self, inner):
        self._inner = inner
        self.records: list[str] = []

    @property
    def dialect(self):
        return self._inner.dialect

    def __getattr__(self, name):
        return getattr(self._inner, name)

    async def execute(self, sql, params=()):
        self.records.append(str(sql))
        return await self._inner.execute(sql, params)

    async def fetchone(self, sql, params=()):
        self.records.append(str(sql))
        return await self._inner.fetchone(sql, params)

    async def fetchall(self, sql, params=()):
        self.records.append(str(sql))
        return await self._inner.fetchall(sql, params)

    def transaction(self):
        parent = self
        inner_cm = self._inner.transaction()

        class _TxWrap:
            def __init__(self, tx):
                self._tx = tx

            def __getattr__(self, name):
                return getattr(self._tx, name)

            async def execute(self, sql, params=()):
                parent.records.append(str(sql))
                return await self._tx.execute(sql, params)

            async def execute_packed(self, sql, params=()):
                parent.records.append(str(sql))
                return await self._tx.execute_packed(sql, params)

            async def fetchone(self, sql, params=()):
                parent.records.append(str(sql))
                return await self._tx.fetchone(sql, params)

            async def fetchall(self, sql, params=()):
                parent.records.append(str(sql))
                return await self._tx.fetchall(sql, params)

        class _CM:
            async def __aenter__(self):
                tx = await inner_cm.__aenter__()
                return _TxWrap(tx)

            async def __aexit__(self, *exc):
                return await inner_cm.__aexit__(*exc)

        return _CM()


class PythonRefSUT:
    def __init__(self):
        self._abandoned: dict[str, dict[str, Any]] = {}

    async def handle(self, op: str, params: dict[str, Any]) -> dict[str, Any]:
        fn = getattr(self, f"op_{op}", None)
        if fn is None:
            raise RuntimeRequestError("invalid_options", f"unknown op {op!r}")
        return await fn(params)

    async def op_ping(self, params: dict[str, Any]) -> dict[str, Any]:
        return {
            "implementation": "power-loop-python",
            "version": power_loop.__version__,
            "schema_version": TASK_SCHEMA_VERSION,
            "protocol_version": TASK_PROTOCOL_VERSION,
        }

    async def op_canonical_hash(self, params: dict[str, Any]) -> dict[str, Any]:
        if "special_float" in params:
            val = float(params["special_float"])
            try:
                c = canonical(val)
            except (TypeError, ValueError) as exc:
                raise RuntimeRequestError("invalid_options", str(exc)) from exc
            return {"canonical": c, "sha256": sha256_canonical(val)}
        val = params["input"]
        return {"canonical": canonical(val), "sha256": sha256_canonical(val)}

    async def op_table_prefix_check(self, params: dict[str, Any]) -> dict[str, Any]:
        try:
            validate_table_prefix(params["prefix"])
        except ValueError as exc:
            raise RuntimeRequestError("invalid_options", str(exc)) from exc
        return {"valid": True}

    async def op_provision_lock_key(self, params: dict[str, Any]) -> dict[str, Any]:
        prefix = params["prefix"]
        return {
            "pg_lock_int64": str(_provision_lock_key(prefix)),
            "mysql_lock_name": _mysql_lock_name(prefix),
        }

    async def op_domain_hash(self, params: dict[str, Any]) -> dict[str, Any]:
        formula = params["formula"]
        p = params["params"]
        if formula == "descriptor_hash":
            d = RuntimeDescriptor(**p["descriptor"])
            return {"value": sha256_canonical(d)}
        if formula == "root_creation_identity_hash":
            d = RuntimeDescriptor(**p["descriptor"])
            v = sha256_canonical([
                p["store_id"], p["parent_session_id"], p["creation_call_ref"],
                p["creation_tool_call_id"], d, p["start_input_message_id"],
            ])
            return {"value": v}
        if formula == "child_session_id":
            v = "ses_" + sha256_canonical([
                "child", p["store_id"], p["parent_session_id"], p["call_ref"], p["tool_call_id"],
            ])[:56]
            return {"value": v}
        if formula == "child_start_message_id":
            v = "inp_" + sha256_canonical(["child_start", p["store_id"], p["session_id"]])[:56]
            return {"value": v}
        if formula == "child_creation_identity_hash":
            d = RuntimeDescriptor(**p["descriptor"])
            start = InputRef(**p["start_input"])
            v = sha256_canonical([
                p["store_id"], p["parent_session_id"], p["call_ref"], p["tool_call_id"], d, start,
            ])
            return {"value": v}
        if formula == "workflow_driver_session_id":
            v = "ses_" + sha256_canonical([
                "workflow_driver", p["store_id"], p["caller_session_id"],
                p["message_id"], p["call_ref"], p["tool_call_id"],
            ])[:56]
            return {"value": v}
        if formula == "workflow_start_message_id":
            v = "inp_" + sha256_canonical(["workflow_start", p["store_id"], p["driver_session_id"]])[:56]
            return {"value": v}
        if formula == "request_hash":
            target = TargetRef(p["store_id"], p["session_id"])
            if p.get("max_rounds") is None:
                v = RuntimeInputStore.request_hash(target, p["body"], p["priority"])
            else:
                v = sha256_canonical([
                    PROTOCOL_VERSION, target.store_id, target.session_id,
                    p["body"], p["priority"], {"max_rounds": p["max_rounds"]},
                ])
            return {"value": v}
        if formula == "result_message_id":
            t = TargetRef(p["store_id"], p["session_id"])
            s = InputRef(p["store_id"], p["session_id"], p["start_message_id"])
            return {"value": result_message_id(t, s, p["send_index"], p["result_kind"])}
        if formula == "sub_id":
            v = _compute_sub_id(
                p["subscriber_sid"],
                p["rel_min"],
                p["rel_max"],
                tuple(p["definitions"]),
                tuple(p["names"]),
                tuple(p["events"]),
                tuple(p["tools"]),
            )
            return {"value": v}
        if formula == "subtree_event_message_id":
            v = subtree_event_message_id(
                p["store_id"], p["subscriber_sid"], p["source_sid"],
                event_type=p["event_type"], send_index=p["send_index"], tool_call_id=p["tool_call_id"],
            )
            return {"value": v}
        if formula == "workflow_journal_node_key":
            d_target = TargetRef(p["store_id"], p["driver_session_id"])
            v = workflow_node_key(
                d_target, p["run_id"], p["node_path"], p["iteration_path"], p["attempt"], p["continuation"],
            )
            return {"value": v}
        if formula == "fold_dedup_hash":
            return {"value": fold_dedup_hash(p["key"])}
        raise RuntimeRequestError("invalid_options", f"unknown formula {formula!r}")

    async def op_validate_entity(self, params: dict[str, Any]) -> dict[str, Any]:
        entity = params["entity"]
        p = _replace_special_floats(params["params"])
        if entity == "identifier":
            identifier(p["value"], p.get("limit", 64))
            return {"valid": True}
        if entity == "target_ref":
            TargetRef(p["store_id"], p["session_id"])
            return {"valid": True}
        if entity == "input_ref":
            InputRef(p["store_id"], p["session_id"], p["message_id"])
            return {"valid": True}
        if entity == "trusted_actor":
            TrustedActor(p["tenant_id"], p["principal_id"], p["session_id"])
            return {"valid": True}
        if entity == "runtime_descriptor":
            RuntimeDescriptor(**p)
            return {"valid": True}
        if entity == "transport_packet":
            t = TargetRef(**p["target"])
            iref = InputRef(**p["input_ref"]) if p.get("input_ref") else None
            TransportPacket(
                protocol_version=p["protocol_version"],
                namespace=p["namespace"],
                message_id=p["message_id"],
                target=t,
                channel=p["channel"],
                input_ref=iref,
                payload=p.get("payload"),
            )
            return {"valid": True}
        if entity == "transport_packet_publish":
            t = TargetRef(**p["target"])
            pkt = TransportPacket(
                protocol_version=p["protocol_version"],
                namespace=p["namespace"],
                message_id=p["message_id"],
                target=t,
                channel=p["channel"],
                payload={"pad": "x" * int(p["payload_padding_bytes"])},
            )
            tr = MemoryMessageTransport()
            try:
                await tr.publish(pkt)
            finally:
                await tr.aclose()
            return {"valid": True}
        if entity == "public_message_id":
            mid = p["message_id"]
            identifier(mid)
            if mid.startswith(RESERVED_INPUT_PREFIXES):
                raise RuntimeRequestError("invalid_options", "reserved message_id prefix")
            return {"valid": True}
        raise RuntimeRequestError("invalid_options", f"unknown entity {entity!r}")

    async def op_provision_schema(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        try:
            return {
                "version": TASK_SCHEMA_VERSION,
                "store_id": store.store_id,
                "protocol_version": TASK_PROTOCOL_VERSION,
            }
        finally:
            await store.close()

    async def op_verify_schema(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="verify")
        try:
            await verify_task_schema(store._db, prefix)
            return {"verified": True, "store_id": store.store_id}
        finally:
            await store.close()

    async def op_run_ddl_check_case(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        mutation = params["mutation"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        try:
            db = store._db
            s = store.t.sessions
            q = store.t.follow_up_queue
            h64 = "a" * 64
            now = now_ms()
            # Ensure a valid base session exists for follow_up_queue tests
            base_sid = "sess_ddl_base"
            await db.execute(
                f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                "created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (base_sid, base_sid, "agent", "{}", h64, h64, "t", "u", "linked", now, now),
            )
            rejected = False
            try:
                if mutation == "insert_short_descriptor_hash":
                    await db.execute(
                        f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                        "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                        "created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        ("s_bad1", "s_bad1", "agent", "{}", "short", h64, "t", "u", "linked", now, now),
                    )
                elif mutation == "insert_running_without_owner":
                    await db.execute(
                        f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                        "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                        "execution_state,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        ("s_bad2", "s_bad2", "agent", "{}", h64, h64, "t", "u", "linked", "running", now, now),
                    )
                elif mutation == "insert_idle_with_owner":
                    await db.execute(
                        f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                        "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                        "execution_state,owner_node_id,owner_boot_id,owner_lease_until_ms,created_at,updated_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        ("s_bad3", "s_bad3", "agent", "{}", h64, h64, "t", "u", "linked", "idle", "n1", "b1", now + 1000, now, now),
                    )
                elif mutation == "insert_partial_owner_triad":
                    await db.execute(
                        f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                        "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                        "execution_state,owner_node_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        ("s_bad4", "s_bad4", "agent", "{}", h64, h64, "t", "u", "linked", "running", "n1", now, now),
                    )
                elif mutation == "insert_bad_session_kind":
                    await db.execute(
                        f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                        "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                        "created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        ("s_bad5", "s_bad5", "invalid_kind", "{}", h64, h64, "t", "u", "linked", now, now),
                    )
                elif mutation == "insert_next_seq_zero":
                    await db.execute(
                        f"INSERT INTO {s} (session_id,root_session_id,session_kind,descriptor_json,"
                        "descriptor_hash,creation_identity_hash,tenant_id,principal_id,cancel_propagation,"
                        "next_seq,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        ("s_bad6", "s_bad6", "agent", "{}", h64, h64, "t", "u", "linked", 0, now, now),
                    )
                elif mutation == "insert_pending_with_delivered_send_index":
                    await db.execute(
                        f"INSERT INTO {q} (session_id,item_id,status,content_json,meta_json,request_hash,"
                        "created_at,delivered_send_index) VALUES (?,?,?,?,?,?,?,?)",
                        (base_sid, "q1", "pending", "{}", "{}", h64, now, 1),
                    )
                elif mutation == "insert_void_without_terminal_status":
                    await db.execute(
                        f"INSERT INTO {q} (session_id,item_id,status,content_json,meta_json,request_hash,"
                        "created_at) VALUES (?,?,?,?,?,?,?)",
                        (base_sid, "q2", "void", "{}", "{}", h64, now),
                    )
                elif mutation == "insert_delivered_without_delivered_send_index":
                    await db.execute(
                        f"INSERT INTO {q} (session_id,item_id,status,content_json,meta_json,request_hash,"
                        "created_at) VALUES (?,?,?,?,?,?,?)",
                        (base_sid, "q3", "delivered", "{}", "{}", h64, now),
                    )
                elif mutation == "insert_delivered_terminal_missing_completed_at":
                    await db.execute(
                        f"INSERT INTO {q} (session_id,item_id,status,content_json,meta_json,request_hash,"
                        "created_at,delivered_send_index,terminal_status,result_send_index) VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (base_sid, "q4", "delivered", "{}", "{}", h64, now, 1, "completed", 1),
                    )
                elif mutation == "insert_waiting_continuation_with_terminal_status":
                    await db.execute(
                        f"INSERT INTO {q} (session_id,item_id,status,content_json,meta_json,request_hash,"
                        "created_at,delivered_send_index,terminal_status) VALUES (?,?,?,?,?,?,?,?,?)",
                        (base_sid, "q5", "waiting_continuation", "{}", "{}", h64, now, 1, "completed"),
                    )
                elif mutation == "insert_half_continuation_pair":
                    await db.execute(
                        f"INSERT INTO {q} (session_id,item_id,status,content_json,meta_json,request_hash,"
                        "created_at,continuation_of) VALUES (?,?,?,?,?,?,?,?)",
                        (base_sid, "q6", "pending", "{}", "{}", h64, now, "orig_item"),
                    )
                else:
                    raise RuntimeRequestError("invalid_options", f"unknown mutation {mutation!r}")
            except Exception as exc:
                if isinstance(exc, RuntimeRequestError):
                    raise
                rejected = True
            return {"rejected": rejected}
        finally:
            await store.close()

    async def op_run_inbox_case(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix, scenario = params["dsn"], params["table_prefix"], params["scenario"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        try:
            port = RuntimeInputStore(store)
            actor = TrustedActor("t1", "u1", None)
            desc = _make_descriptor()
            target = await port.create_session(desc, actor=actor)

            if scenario == "accept_wake_true":
                rcpt = await port.accept(target, "hello", message_id="m1", actor=actor, wake=True)
                s = await store._db.fetchone(f"SELECT * FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert rcpt.newly_accepted is True
                assert s["execution_state"] == "queued"
                assert int(s["inbox_version"]) == 1
                assert int(s["wake_inbox_seq"]) == 1
                assert int(s["wake_pending_count"]) == 1
                assert int(s["pending_count"]) == 1
                assert int(s["pending_bytes"]) > 0
                return {"passed": True, "details": {"execution_state": s["execution_state"]}}

            if scenario == "accept_wake_false":
                rcpt = await port.accept(target, "passive", message_id="m1", actor=actor, wake=False)
                s = await store._db.fetchone(f"SELECT * FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert rcpt.newly_accepted is True
                assert s["execution_state"] == "idle"
                assert int(s["inbox_version"]) == 1
                assert int(s["wake_inbox_seq"]) == 0
                assert int(s["wake_pending_count"]) == 0
                assert int(s["pending_count"]) == 1
                assert int(s["pending_bytes"]) > 0
                return {"passed": True, "details": {"execution_state": s["execution_state"]}}

            if scenario == "accept_idempotent_duplicate":
                r1 = await port.accept(target, {"k": "v"}, message_id="m_dup", actor=actor)
                r2 = await port.accept(target, {"k": "v"}, message_id="m_dup", actor=actor)
                s = await store._db.fetchone(f"SELECT pending_count FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert r1.newly_accepted is True and r2.newly_accepted is False
                assert int(s["pending_count"]) == 1
                return {"passed": True, "details": {"r1": r1.newly_accepted, "r2": r2.newly_accepted}}

            if scenario == "accept_request_conflict":
                await port.accept(target, "v1", message_id="m_conf", actor=actor)
                got_code = None
                try:
                    await port.accept(target, "v2", message_id="m_conf", actor=actor)
                except RuntimeRequestError as exc:
                    got_code = exc.code
                assert got_code == "request_conflict", got_code
                return {"passed": True, "details": {"error_code": got_code}}

            if scenario == "accept_reserved_prefix_rejected":
                codes = []
                for bad_id in ("res_1", "wfc_1", "sys_1"):
                    try:
                        await port.accept(target, "x", message_id=bad_id, actor=actor, public=True)
                    except RuntimeRequestError as exc:
                        codes.append(exc.code)
                assert codes == ["invalid_options", "invalid_options", "invalid_options"], codes
                return {"passed": True, "details": {"codes": codes}}

            if scenario == "priority_urgent_before_normal":
                await port.accept(target, "first_normal", message_id="m_norm", actor=actor, priority="normal")
                await port.accept(target, "second_urgent", message_id="m_urg", actor=actor, priority="urgent")
                batch = await port.claim(target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert batch is not None
                ids = [ref.message_id for ref in batch.input_refs]
                assert ids == ["m_urg", "m_norm"], ids
                return {"passed": True, "details": {"order": ids}}

            if scenario == "waiting_continuation_roundtrip":
                # Create child session under target (max_agent_depth=2 so child can spawn grandchild)
                root_desc = _make_descriptor(config={"max_agent_depth": 2, "agent_depth": 0})
                child_desc = _make_descriptor(config={"max_agent_depth": 2, "agent_depth": 1})
                gc_desc = _make_descriptor(config={"max_agent_depth": 2, "agent_depth": 2})
                deep_root = await port.create_session(root_desc, actor=actor)
                call_ref1 = MessageRef(store.store_id, deep_root.session_id, 1, 1, "assistant", "tc_c1", 1, 0)
                parent_actor = TrustedActor("t1", "u1", deep_root.session_id, call_ref=call_ref1, tool_call_id="tc_c1")
                child_target, child_start, _ = await port.create_child(
                    child_desc, parent=deep_root, actor=parent_actor, call_ref=call_ref1,
                    tool_call_id="tc_c1", body="child task", require_assistant_call=False,
                )
                cbatch = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert cbatch is not None
                call_ref2 = MessageRef(store.store_id, child_target.session_id, 2, 1, "assistant", "tc_gc1", 1, 0)
                child_actor = TrustedActor("t1", "u1", child_target.session_id, call_ref=call_ref2, tool_call_id="tc_gc1")
                gc_target, _gc_start, _ = await port.create_child(
                    gc_desc, parent=child_target, actor=child_actor, call_ref=call_ref2,
                    tool_call_id="tc_gc1", body="grandchild task", require_assistant_call=False,
                )
                f1 = await port.final(cbatch, status="completed", final_text="", turn_passed=True)
                assert f1.awaiting_continuation is True
                row = await store._db.fetchone(
                    f"SELECT status,terminal_status,delivered_send_index FROM {store.t.follow_up_queue} "
                    "WHERE session_id=? AND item_id=?",
                    (child_target.session_id, child_start.message_id),
                )
                s = await store._db.fetchone(f"SELECT execution_state FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,))
                assert row["status"] == "waiting_continuation" and row["terminal_status"] is None, dict(row)
                assert int(row["delivered_send_index"]) == 1
                assert s["execution_state"] == "idle"
                # Finish grandchild -> delivers agent_result to child -> child runs send 2 & settles waiting_continuation
                gcbatch = await port.claim(gc_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert gcbatch is not None
                await port.final(gcbatch, status="completed", final_text="gc done", deliver_to_parent=True)
                cbatch2 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert cbatch2 is not None
                await port.final(cbatch2, status="completed", final_text="child finished", deliver_to_parent=True)
                row2 = await store._db.fetchone(
                    f"SELECT status,terminal_status,completed_at FROM {store.t.follow_up_queue} "
                    "WHERE session_id=? AND item_id=?",
                    (child_target.session_id, child_start.message_id),
                )
                assert row2["status"] == "delivered" and row2["terminal_status"] == "completed" and row2["completed_at"] is not None, dict(row2)
                return {"passed": True, "details": {"final_status": row2["terminal_status"]}}

            if scenario == "cancel_voids_pending":
                await port.accept(target, "queued1", message_id="m_c1", actor=actor)
                rcpt = await port.cancel(target, actor=actor, scope="self", reason="user_stop")
                row = await store._db.fetchone(
                    f"SELECT status,terminal_status,delivered_send_index FROM {store.t.follow_up_queue} "
                    "WHERE session_id=? AND item_id=?",
                    (target.session_id, "m_c1"),
                )
                s = await store._db.fetchone(f"SELECT pending_count,execution_state FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert row["status"] == "void" and row["terminal_status"] == "cancelled" and row["delivered_send_index"] is None
                assert int(s["pending_count"]) == 0 and s["execution_state"] == "idle"
                return {"passed": True, "details": {"cancel_state": rcpt.state}}

            if scenario == "child_to_parent_result_delivery":
                call_ref = MessageRef(store.store_id, target.session_id, 1, 1, "assistant", "tc_1", 1, 0)
                parent_actor = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref, tool_call_id="tc_1")
                child_target, start_ref, _ = await port.create_child(
                    desc, parent=target, actor=parent_actor, call_ref=call_ref,
                    tool_call_id="tc_1", body="child task", require_assistant_call=False,
                )
                cbatch = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert cbatch is not None
                fbatch = await port.final(cbatch, status="completed", final_text="child answer", deliver_to_parent=True)
                expected_res_id = result_message_id(child_target, start_ref, cbatch.send_index, "agent_result")
                prow = await store._db.fetchone(
                    f"SELECT item_id,kind,status FROM {store.t.follow_up_queue} WHERE session_id=? AND item_id=?",
                    (target.session_id, expected_res_id),
                )
                assert prow is not None and prow["kind"] == "agent_result" and prow["status"] == "pending"
                return {"passed": True, "details": {"result_item_id": prow["item_id"]}}

            if scenario == "close_busy_and_idle":
                await port.accept(target, "wake_item", message_id="m_w1", actor=actor, wake=True)
                busy_raised = False
                try:
                    await port.close(target, actor=actor)
                except SessionBusy:
                    busy_raised = True
                assert busy_raised is True
                # Drain and complete wake item
                b = await port.claim(target, node_id="n1", boot_id="b1", ttl_s=30.0)
                await port.final(b, status="completed", final_text="ok")
                # Enqueue passive wake=0 item while idle, then close()
                await port.accept(target, "passive_item", message_id="m_p0", actor=actor, wake=False)
                await port.close(target, actor=actor)
                s = await store._db.fetchone(f"SELECT lifecycle,pending_count FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                qrow = await store._db.fetchone(
                    f"SELECT status,terminal_status,error_code FROM {store.t.follow_up_queue} WHERE session_id=? AND item_id=?",
                    (target.session_id, "m_p0"),
                )
                assert s["lifecycle"] == "closed" and int(s["pending_count"]) == 0
                assert qrow["status"] == "void" and qrow["terminal_status"] == "cancelled" and qrow["error_code"] == "session_closed"
                return {"passed": True, "details": {"lifecycle": s["lifecycle"], "error_code": qrow["error_code"]}}

            if scenario == "rewake_quota_reopen_and_exhaust":
                call_ref = MessageRef(store.store_id, target.session_id, 1, 1, "assistant", "tc_rw1", 1, 0)
                parent_actor = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref, tool_call_id="tc_rw1")
                ac_desc = _make_descriptor(config={"child_spec": {"auto_close": True}})
                child_target, start_ref, _ = await port.create_child(
                    ac_desc, parent=target, actor=parent_actor, call_ref=call_ref,
                    tool_call_id="tc_rw1", body="child task", require_assistant_call=False,
                )
                cb1 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert cb1 is not None
                # Stamp unclosed outbound message_agent seq on child route
                srow = await store._db.fetchone(f"SELECT result_route_json, next_seq FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,))
                route = json.loads(srow["result_route_json"])
                route["last_outbound_msg_seq"] = max(int(srow["next_seq"]) - 1, 1)
                route["last_outbound_msg_id"] = "msg_c2p_1"
                await store._db.execute(
                    f"UPDATE {store.t.sessions} SET result_route_json=? WHERE session_id=?",
                    (json.dumps(route, separators=(",", ":")), child_target.session_id),
                )
                fb1 = await port.final(cb1, status="completed", final_text="turn1 done", deliver_to_parent=True)
                assert fb1.auto_closed is True and fb1.unclosed_message_agent is True and fb1.rewake_remaining == 1
                s1 = await store._db.fetchone(f"SELECT lifecycle, result_route_json FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,))
                r1 = json.loads(s1["result_route_json"])
                assert s1["lifecycle"] == "closed" and r1.get("rewake_quota") == 1 and "last_outbound_msg_seq" not in r1
                res_id1 = result_message_id(child_target, start_ref, cb1.send_index, "agent_result")
                prow1 = await store._db.fetchone(f"SELECT content_json FROM {store.t.follow_up_queue} WHERE session_id=? AND item_id=?", (target.session_id, res_id1))
                p1_body = json.loads(prow1["content_json"])
                assert p1_body.get("unclosed_message_agent") is True and p1_body.get("rewake_remaining") == 1 and p1_body.get("notice")
                # wake=False must NOT burn rewake_quota
                wake_false_err = None
                try:
                    await port.accept(child_target, "silent", message_id="msg_p2c_nowake", actor=parent_actor, wake=False)
                except RuntimeRequestError as exc:
                    wake_false_err = exc.code
                assert wake_false_err == "session_closed"
                # Direct parent accept(wake=True) reopens 1 -> 0
                rcpt2 = await port.accept(child_target, "Option A", message_id="msg_p2c_reopen", actor=parent_actor, wake=True)
                assert rcpt2.newly_accepted is True
                s2 = await store._db.fetchone(f"SELECT lifecycle, execution_state, result_route_json FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,))
                assert s2["lifecycle"] == "open" and s2["execution_state"] == "queued"
                assert "rewake_quota" not in json.loads(s2["result_route_json"])
                cb2 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                assert cb2 is not None
                fb2 = await port.final(cb2, status="completed", final_text="turn2 done", deliver_to_parent=True)
                assert fb2.auto_closed is True and fb2.unclosed_message_agent is False
                # Now closed with quota=0: new message fails session_closed, idempotent retry succeeds!
                closed_err = None
                try:
                    await port.accept(child_target, "Another", message_id="msg_p2c_after", actor=parent_actor, wake=True)
                except RuntimeRequestError as exc:
                    closed_err = exc.code
                assert closed_err == "session_closed"
                rcpt_retry = await port.accept(child_target, "Option A", message_id="msg_p2c_reopen", actor=parent_actor, wake=True)
                assert rcpt_retry.newly_accepted is False
                return {"passed": True, "details": {"reopened": True, "retry_newly_accepted": rcpt_retry.newly_accepted}}

            if scenario == "rewake_quota_cleared_by_close_and_cancel":
                call_ref1 = MessageRef(store.store_id, target.session_id, 1, 1, "assistant", "tc_cl1", 1, 0)
                parent_actor1 = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref1, tool_call_id="tc_cl1")
                ac_desc = _make_descriptor(config={"child_spec": {"auto_close": True}})
                c1, _, _ = await port.create_child(
                    ac_desc, parent=target, actor=parent_actor1, call_ref=call_ref1,
                    tool_call_id="tc_cl1", body="task1", require_assistant_call=False,
                )
                b1 = await port.claim(c1, node_id="n1", boot_id="b1", ttl_s=30.0)
                r = json.loads((await store._db.fetchone(f"SELECT result_route_json FROM {store.t.sessions} WHERE session_id=?", (c1.session_id,)))["result_route_json"])
                r["last_outbound_msg_seq"] = 1
                await store._db.execute(f"UPDATE {store.t.sessions} SET result_route_json=? WHERE session_id=?", (json.dumps(r), c1.session_id))
                await port.final(b1, status="completed", final_text="d1", deliver_to_parent=True)
                # Explicit close() on closed(rewake_quota=1) must strip quota
                await port.close(c1, actor=parent_actor1)
                err1 = None
                try:
                    await port.accept(c1, "hi", message_id="msg_after_close", actor=parent_actor1, wake=True)
                except RuntimeRequestError as exc:
                    err1 = exc.code
                assert err1 == "session_closed"
                # Subtree cancel on parent must strip quota on closed(rewake_quota=1) child c2
                call_ref2 = MessageRef(store.store_id, target.session_id, 2, 1, "assistant", "tc_cl2", 1, 0)
                parent_actor2 = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref2, tool_call_id="tc_cl2")
                c2, _, _ = await port.create_child(
                    ac_desc, parent=target, actor=parent_actor2, call_ref=call_ref2,
                    tool_call_id="tc_cl2", body="task2", require_assistant_call=False,
                )
                b2 = await port.claim(c2, node_id="n1", boot_id="b1", ttl_s=30.0)
                r2 = json.loads((await store._db.fetchone(f"SELECT result_route_json FROM {store.t.sessions} WHERE session_id=?", (c2.session_id,)))["result_route_json"])
                r2["last_outbound_msg_seq"] = 1
                await store._db.execute(f"UPDATE {store.t.sessions} SET result_route_json=? WHERE session_id=?", (json.dumps(r2), c2.session_id))
                await port.final(b2, status="completed", final_text="d2", deliver_to_parent=True)
                await port.cancel(target, scope="subtree", actor=actor, cancel_by="user", reason="stop")
                err2 = None
                try:
                    await port.accept(c2, "hi2", message_id="msg_after_cancel", actor=parent_actor2, wake=True)
                except RuntimeRequestError as exc:
                    err2 = exc.code
                assert err2 == "session_closed"
                return {"passed": True, "details": {"after_close": err1, "after_cancel": err2}}

            if scenario == "parent_msg_direction_and_non_completed_cleanup":
                call_ref = MessageRef(store.store_id, target.session_id, 1, 1, "assistant", "tc_dir", 1, 0)
                parent_actor = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref, tool_call_id="tc_dir")
                ac_desc = _make_descriptor(config={"child_spec": {"auto_close": True}})
                child_target, _, _ = await port.create_child(
                    ac_desc, parent=target, actor=parent_actor, call_ref=call_ref,
                    tool_call_id="tc_dir", body="task", require_assistant_call=False,
                )
                cb1 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                r = json.loads((await store._db.fetchone(f"SELECT result_route_json FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,)))["result_route_json"])
                r["last_outbound_msg_seq"] = 1
                await store._db.execute(f"UPDATE {store.t.sessions} SET result_route_json=? WHERE session_id=?", (json.dumps(r), child_target.session_id))
                # Failed terminal final() MUST clear last_outbound_msg_seq and NOT auto_close
                fb_fail = await port.final(cb1, status="failed", error="boom", deliver_to_parent=True)
                assert fb_fail.auto_closed is False
                r_after_fail = json.loads((await store._db.fetchone(f"SELECT result_route_json FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,)))["result_route_json"])
                assert "last_outbound_msg_seq" not in r_after_fail
                # Next turn: simulate grandchild system_notice with msg_ prefix + new outbound stamp -> must NOT falsely close
                await port.accept(child_target, "grandchild note", message_id="msg_gc_note", actor=actor, kind="system_notice", wake=True)
                cb2 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                r2 = json.loads((await store._db.fetchone(f"SELECT result_route_json FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,)))["result_route_json"])
                r2["last_outbound_msg_seq"] = 1
                await store._db.execute(f"UPDATE {store.t.sessions} SET result_route_json=? WHERE session_id=?", (json.dumps(r2), child_target.session_id))
                fb2 = await port.final(cb2, status="completed", final_text="ok", deliver_to_parent=True)
                assert fb2.unclosed_message_agent is True and fb2.rewake_remaining == 1
                return {"passed": True, "details": {"unclosed_after_sys_notice": fb2.unclosed_message_agent}}

            if scenario == "queued_parent_reply_closes_unclosed_message":
                call_ref = MessageRef(store.store_id, target.session_id, 1, 1, "assistant", "tc_qr", 1, 0)
                parent_actor = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref, tool_call_id="tc_qr")
                ac_desc = _make_descriptor(config={"child_spec": {"auto_close": True}})
                child_target, _, _ = await port.create_child(
                    ac_desc, parent=target, actor=parent_actor, call_ref=call_ref,
                    tool_call_id="tc_qr", body="task", require_assistant_call=False,
                )
                cb1 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                r = json.loads((await store._db.fetchone(f"SELECT result_route_json FROM {store.t.sessions} WHERE session_id=?", (child_target.session_id,)))["result_route_json"])
                r["last_outbound_msg_seq"] = 1
                await store._db.execute(f"UPDATE {store.t.sessions} SET result_route_json=? WHERE session_id=?", (json.dumps(r), child_target.session_id))
                # Parent replies while child is still running (queued in follow_up_queue)
                await port.accept(child_target, "parent reply", message_id="msg_p2c_queued", actor=parent_actor, kind="user", wake=True)
                fb1 = await port.final(cb1, status="completed", final_text="done1", deliver_to_parent=True)
                assert fb1.unclosed_message_agent is False and fb1.auto_closed is False
                return {"passed": True, "details": {"unclosed_when_queued": fb1.unclosed_message_agent}}

            if scenario == "auto_close_deferred_on_nonwake_pending":
                call_ref = MessageRef(store.store_id, target.session_id, 1, 1, "assistant", "tc_nw", 1, 0)
                parent_actor = TrustedActor("t1", "u1", target.session_id, call_ref=call_ref, tool_call_id="tc_nw")
                ac_desc = _make_descriptor(config={"child_spec": {"auto_close": True}})
                child_target, _, _ = await port.create_child(
                    ac_desc, parent=target, actor=parent_actor, call_ref=call_ref,
                    tool_call_id="tc_nw", body="task", require_assistant_call=False,
                )
                cb1 = await port.claim(child_target, node_id="n1", boot_id="b1", ttl_s=30.0)
                await port.accept(child_target, "coalesced event", message_id="m_nw_pending", actor=parent_actor, wake=False)
                fb1 = await port.final(cb1, status="completed", final_text="done", deliver_to_parent=True)
                s_after = await store._db.fetchone(
                    f"SELECT lifecycle,execution_state,pending_count,wake_pending_count FROM {store.t.sessions} WHERE session_id=?",
                    (child_target.session_id,),
                )
                q_after = await store._db.fetchone(
                    f"SELECT status FROM {store.t.follow_up_queue} WHERE session_id=? AND item_id=?",
                    (child_target.session_id, "m_nw_pending"),
                )
                assert fb1.auto_closed is False
                assert s_after["lifecycle"] == "open" and s_after["execution_state"] == "idle"
                assert int(s_after["pending_count"]) == 1 and int(s_after["wake_pending_count"]) == 0
                assert q_after is not None and q_after["status"] == "pending"
                return {"passed": True, "details": {"lifecycle": s_after["lifecycle"], "pending_count": int(s_after["pending_count"])}}

            raise RuntimeRequestError("invalid_options", f"unknown inbox scenario {scenario!r}")
        finally:
            await store.close()

    async def op_run_lease_case(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix, scenario = params["dsn"], params["table_prefix"], params["scenario"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        try:
            port = RuntimeInputStore(store)
            actor = TrustedActor("t1", "u1", None)
            target = await port.create_session(_make_descriptor(), actor=actor)
            await port.accept(target, "work", message_id="m_lease", actor=actor)

            if scenario == "cold_claim":
                b = await port.claim(target, node_id="nodeA", boot_id="bootA", ttl_s=30.0)
                assert b is not None and b.owner_epoch == 1 and b.is_reclaimed is False
                s = await store._db.fetchone(f"SELECT * FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert s["execution_state"] == "running" and int(s["owner_epoch"]) == 1
                assert s["owner_node_id"] == "nodeA" and s["owner_boot_id"] == "bootA" and s["owner_lease_until_ms"] is not None
                return {"passed": True, "details": {"owner_epoch": b.owner_epoch}}

            if scenario == "concurrent_claim_blocked":
                b1 = await port.claim(target, node_id="nodeA", boot_id="bootA", ttl_s=30.0)
                b2 = await port.claim(target, node_id="nodeB", boot_id="bootB", ttl_s=30.0)
                assert b1 is not None and b1.owner_epoch == 1 and b2 is None
                return {"passed": True, "details": {"b2": None}}

            if scenario == "batch_renew_preserves_epoch":
                b1 = await port.claim(target, node_id="nodeA", boot_id="bootA", ttl_s=5.0)
                assert b1 is not None
                before = await store._db.fetchone(f"SELECT owner_epoch,owner_lease_until_ms FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                renewed = await port.batch_renew(node_id="nodeA", boot_id="bootA", ttl_s=60.0)
                after = await store._db.fetchone(f"SELECT owner_epoch,owner_lease_until_ms FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert len(renewed) == 1 and int(after["owner_epoch"]) == 1
                assert int(after["owner_lease_until_ms"]) > int(before["owner_lease_until_ms"])
                return {"passed": True, "details": {"epoch": int(after["owner_epoch"])}}

            if scenario == "expired_lease_takeover":
                b1 = await port.claim(target, node_id="nodeA", boot_id="bootA", ttl_s=0.15)
                assert b1 is not None and b1.owner_epoch == 1
                await asyncio.sleep(0.28)
                expired = await port.discover_expired_leases(limit=32)
                assert any(r["session_id"] == target.session_id for r in expired), expired
                b2 = await port.reclaim_running(target, expected_epoch=1, node_id="nodeB", boot_id="bootB", ttl_s=30.0)
                assert b2 is not None and b2.owner_epoch == 2 and b2.is_reclaimed is True and b2.owner_node_id == "nodeB"
                return {"passed": True, "details": {"epoch": b2.owner_epoch, "is_reclaimed": b2.is_reclaimed}}

            if scenario == "stale_worker_fenced_on_final":
                b1 = await port.claim(target, node_id="nodeA", boot_id="bootA", ttl_s=0.15)
                assert b1 is not None and b1.owner_epoch == 1
                await asyncio.sleep(0.28)
                b2 = await port.reclaim_running(target, expected_epoch=1, node_id="nodeB", boot_id="bootB", ttl_s=30.0)
                assert b2 is not None and b2.owner_epoch == 2
                fenced = False
                try:
                    await port.final(b1, status="completed", final_text="stale_write")
                except SessionLeaseLost:
                    fenced = True
                assert fenced is True
                s = await store._db.fetchone(f"SELECT execution_state,owner_epoch,owner_node_id FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                assert s["execution_state"] == "running" and int(s["owner_epoch"]) == 2 and s["owner_node_id"] == "nodeB"
                return {"passed": True, "details": {"fenced": True}}

            if scenario == "graceful_release_takeover":
                b1 = await port.claim(target, node_id="nodeA", boot_id="bootA", ttl_s=60.0)
                assert b1 is not None and b1.owner_epoch == 1
                released = await port.graceful_release(node_id="nodeA", boot_id="bootA")
                assert released == 1
                b2 = await port.reclaim_running(target, expected_epoch=1, node_id="nodeB", boot_id="bootB", ttl_s=30.0)
                assert b2 is not None and b2.owner_epoch == 2 and b2.is_reclaimed is True
                return {"passed": True, "details": {"released": released, "new_epoch": b2.owner_epoch}}

            raise RuntimeRequestError("invalid_options", f"unknown lease scenario {scenario!r}")
        finally:
            await store.close()

    async def op_fold_stats_case(self, params: dict[str, Any]) -> dict[str, Any]:
        scenario = params["scenario"]
        if scenario == "fold_stats_eviction_cap":
            state = None
            for step in params["sends"]:
                state = update_fold_stats(
                    state,
                    send_index=int(step["send_index"]),
                    dedup_keys=step["dedup_keys"],
                    token_delta=int(step["token_delta"]),
                    row_delta=int(step["row_delta"]),
                    max_keys=int(params["max_keys"]),
                )
            assert state is not None
            return {
                "v": state["v"],
                "sends": state["sends"],
                "rows": state["rows"],
                "tokens": state["tokens"],
                "maximum": state["maximum"],
                "dedup_len": len(state["dedup"]),
            }
        if scenario == "fold_stats_compact_reset":
            base = update_fold_stats(None, send_index=1, dedup_keys=["k1", "k2"], token_delta=99, row_delta=2)
            reset = update_fold_stats(
                base,
                send_index=int(params["send_index"]),
                token_delta=int(params["token_delta"]),
                compact_reset=True,
            )
            return {k: reset[k] for k in ("v", "sends", "rows", "tokens", "maximum", "compact_to_send", "dedup")}
        raise RuntimeRequestError("invalid_options", f"unknown fold_stats scenario {scenario!r}")

    async def op_run_projection_case(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix, scenario = params["dsn"], params["table_prefix"], params["scenario"]
        dialect = params["dialect"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        counter = SqlCounterWrapper(store._db)
        is_budget_case = scenario in ("single_turn_sql_budget_fused", "single_turn_sql_budget_standard")
        if is_budget_case:
            store._db = counter
        model = _FixedModel(reply="projected reply")
        factory = RegistryRuntimeFactory()
        cfg = AgentLoopConfig(context_budget_tokens=10**9)

        async def build(descriptor, context):
            return ExecutionEnvironment(model, None, cfg, hooks=AgentHooks())

        factory.register("spec.agent@215", build)
        fuse_flag = scenario != "single_turn_sql_budget_standard"
        rt = Runtime(store=store, factory=factory, node_id="n_proj", boot_id="b_proj", capacity=2, recovery_interval_s=None, fuse_local_send=fuse_flag)
        actor = TrustedActor("t1", "u1", None)
        try:
            await rt.worker.start()
            target = await rt.client.create_session(_make_descriptor(), actor=actor)
            if scenario == "multi_turn_projection_zero_kv":
                for i in (1, 2):
                    rcpt = await rt.client.send(target, f"turn {i}", message_id=f"m_p_{i}", actor=actor)
                    res = await rt.client.wait(rcpt.input_ref, actor=actor, deadline_ms=now_ms() + 15000)
                    assert res.status == "completed"
                while rt.worker._tasks:
                    await asyncio.wait(tuple(rt.worker._tasks))
                prows = await store._db.fetchall(
                    f"SELECT send_index,kind FROM {store.t.project_messages} WHERE session_id=? ORDER BY send_index,kind",
                    (target.session_id,),
                )
                kinds = [(int(r["send_index"]), r["kind"]) for r in prows]
                assert (1, "user") in kinds and (1, "project") in kinds and (2, "user") in kinds and (2, "project") in kinds, kinds
                srow = await store._db.fetchone(f"SELECT fold_stats_json FROM {store.t.sessions} WHERE session_id=?", (target.session_id,))
                fstats = json.loads(srow["fold_stats_json"])
                assert fstats["v"] == 3 and int(fstats["sends"]) >= 2, fstats
                kv_cnt = await store._db.fetchone(
                    f"SELECT COUNT(*) AS c FROM {store.t.session_runtime_state} WHERE state_key LIKE '__pl_projection_fold%'",
                )
                assert int(kv_cnt["c"]) == 0
                return {"passed": True, "details": {"project_rows": len(prows), "fold_v": fstats["v"], "kv_rows": 0}}

            if scenario == "repair_compact_fold":
                for i in (1, 2, 3):
                    rcpt = await rt.client.send(target, f"turn {i}", message_id=f"m_c_{i}", actor=actor)
                    res = await rt.client.wait(rcpt.input_ref, actor=actor, deadline_ms=now_ms() + 15000)
                    assert res.status == "completed"
                while rt.worker._tasks:
                    await asyncio.wait(tuple(rt.worker._tasks))
                rep = await rt.client.repair(target, mode="compact", actor=actor)
                assert rep.mode == "compact"
                crows = await store._db.fetchall(
                    f"SELECT kind,compact_from_send,compact_to_send FROM {store.t.project_messages} "
                    "WHERE session_id=? AND kind='compact'",
                    (target.session_id,),
                )
                assert len(crows) >= 1 and crows[-1]["compact_to_send"] is not None
                return {"passed": True, "details": {"compact_rows": len(crows), "compact_to_send": int(crows[-1]["compact_to_send"])}}

            if is_budget_case:
                counter.records.clear()
                rcpt = await rt.client.send(target, "budget check", message_id="m_bud_1", actor=actor)
                res = await rt.client.wait(rcpt.input_ref, actor=actor, deadline_ms=now_ms() + 15000)
                while rt.worker._tasks:
                    await asyncio.wait(tuple(rt.worker._tasks))
                assert res.status == "completed"
                sqls = [s.lower() for s in counter.records]
                legacy_hits = [s for s in sqls if any(t in s for t in FORBIDDEN_TABLES)]
                kv_hits = [s for s in sqls if "session_runtime_state" in s]
                # Exclude wait/result read polling noise; count core write/read statements on fused/standard path
                non_select_result = [s for s in sqls if "select " not in s[:12] or "follow_up_queue" not in s or "for update" in s]
                if scenario == "single_turn_sql_budget_fused":
                    limit = 8 if dialect == "mysql" else 7
                else:
                    limit = 11 if dialect == "mysql" else 10
                assert len(legacy_hits) == 0, legacy_hits
                assert len(kv_hits) == 0, kv_hits
                assert len(non_select_result) <= limit, {"scenario": scenario, "count": len(non_select_result), "limit": limit, "sqls": non_select_result}
                return {"passed": True, "details": {"scenario": scenario, "sql_count": len(non_select_result), "limit": limit, "kv_sql": 0}}

            raise RuntimeRequestError("invalid_options", f"unknown projection scenario {scenario!r}")
        finally:
            await rt.worker.shutdown(timeout_s=2, cancel_running=True)
            await rt.client.aclose()
            await rt.transport.aclose()
            await store.close()

    async def op_compile_workflow_yaml(self, params: dict[str, Any]) -> dict[str, Any]:
        try:
            spec = WorkflowSpec.from_yaml(params["yaml"], output_mode=params.get("output_mode", "text"))
        except (WorkflowYamlError, WorkflowSpecError) as exc:
            raise RuntimeRequestError("invalid_options", str(exc)) from exc
        d = spec.to_dict()
        serialized = json.dumps(d, ensure_ascii=False)
        return {
            "name": d["name"],
            "agent_ids": _collect_agent_ids(d["root"]),
            "contains_fileref": "@@FILEREF:" in serialized,
        }

    async def op_plan_continuation(self, params: dict[str, Any]) -> dict[str, Any]:
        try:
            spec = WorkflowSpec.from_json(params["spec"])
            plan = plan_continuation(spec, params["node_id"])
        except Exception as exc:
            raise RuntimeRequestError("invalid_options", str(exc)) from exc
        return {"invalidated": sorted(plan.invalidated)}

    async def op_run_workflow_case(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix, scenario = params["dsn"], params["table_prefix"], params["scenario"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        actor = TrustedActor("t1", "u1", None)

        spec_dict = {
            "name": "wf_3step",
            "input": "topic",
            "root": {
                "type": "sequence",
                "steps": [
                    {"type": "agent", "id": "A", "spec": {"name": "A", "system_prompt": "NODE_A"}},
                    {"type": "agent", "id": "B", "spec": {"name": "B", "system_prompt": "NODE_B"}, "inputs_from": ["A"]},
                    {"type": "agent", "id": "C", "spec": {"name": "C", "system_prompt": "NODE_C"}, "inputs_from": ["B"]},
                ],
            },
        }

        gate = asyncio.Event() if scenario == "resume_run_while_running_rejected" else None
        entered = asyncio.Event() if scenario == "resume_run_while_running_rejected" else None
        model = _FixedModel(
            by_system_prefix={"NODE_A": "out_A", "NODE_B": "out_B", "NODE_C": "out_C"},
            gate=gate,
            entered=entered,
        )
        factory = RegistryRuntimeFactory()
        cfg = AgentLoopConfig(context_budget_tokens=10**9)

        async def build(descriptor, context):
            return ExecutionEnvironment(model, None, cfg, hooks=AgentHooks())

        factory.register("spec.agent@215", build)
        rt = Runtime(store=store, factory=factory, node_id="n_wf", boot_id="b_wf", capacity=4, recovery_interval_s=None, fuse_local_send=False)
        try:
            await rt.worker.start()
            parent = await rt.client.create_session(_make_descriptor(), actor=actor)
            spec = WorkflowSpec.from_json(spec_dict)
            handle = await submit_workflow(
                rt.client, parent, spec, message_id="wf_run_1", actor=actor, descriptor=_make_descriptor(),
            )

            if scenario == "resume_run_while_running_rejected":
                assert entered is not None and gate is not None
                await asyncio.wait_for(entered.wait(), timeout=10.0)
                got_code = None
                try:
                    await resume_run(
                        rt.client, handle.target, node_id="B", message="too early",
                        message_id="wf_resume_early", actor=actor,
                    )
                except RuntimeRequestError as exc:
                    got_code = exc.code
                finally:
                    gate.set()
                await handle.wait(deadline_ms=now_ms() + 15000)
                assert got_code == "target_not_resumable", got_code
                return {"passed": True, "details": {"error_code": got_code}}

            wf_res = await handle.wait(deadline_ms=now_ms() + 20000)
            assert wf_res.status == "completed"
            journal_doc = await read_workflow_journal(store, parent.session_id, handle.input_ref.message_id)
            assert journal_doc is not None and journal_doc["aggregate_delivered"] is True
            assert journal_doc["status"] == "completed"

            if scenario == "dag_3_node_complete":
                prow = await store._db.fetchone(
                    f"SELECT kind,status FROM {store.t.follow_up_queue} WHERE session_id=? AND kind='workflow_result'",
                    (parent.session_id,),
                )
                assert prow is not None and prow["kind"] == "workflow_result"
                return {"passed": True, "details": {"status": journal_doc["status"], "nodes": len(journal_doc["nodes"])}}

            if scenario == "resume_run_mid_node":
                calls_before = list(model.calls)
                a_before = sum("NODE_A" in c for c in calls_before)
                b_before = sum("NODE_B" in c for c in calls_before)
                c_before = sum("NODE_C" in c for c in calls_before)
                assert (a_before, b_before, c_before) == (1, 1, 1), (a_before, b_before, c_before)

                model.by_system_prefix["NODE_B"] = "out_B_revised"
                model.by_system_prefix["NODE_C"] = "out_C_revised"
                resumed = await resume_run(
                    rt.client, handle.target, node_id="B", message="revise B please",
                    message_id="wf_resume_1", actor=actor,
                )
                r2 = await resumed.wait(deadline_ms=now_ms() + 20000)
                assert r2.status == "completed"
                a_after = sum("NODE_A" in c for c in model.calls)
                b_after = sum("NODE_B" in c for c in model.calls)
                c_after = sum("NODE_C" in c for c in model.calls)
                assert a_after == 1, f"Node A should NOT re-run, got {a_after}"
                assert b_after == 2 and c_after == 2, (a_after, b_after, c_after)
                # Verify prior B messages preserved in messages table
                b_nodes = [n for n in journal_doc["nodes"] if n.get("path") == "B"]
                assert b_nodes, journal_doc["nodes"]
                b_sid = b_nodes[0]["session_id"]
                b_msgs = await store._db.fetchall(
                    f"SELECT role,content FROM {store.t.messages} WHERE session_id=? ORDER BY seq ASC",
                    (b_sid,),
                )
                contents = [str(m["content"] or "") for m in b_msgs]
                assert any("out_B" in x for x in contents) and any("out_B_revised" in x for x in contents), contents
                return {"passed": True, "details": {"a_runs": a_after, "b_runs": b_after, "c_runs": c_after, "b_msg_count": len(b_msgs)}}

            raise RuntimeRequestError("invalid_options", f"unknown workflow scenario {scenario!r}")
        finally:
            await rt.worker.shutdown(timeout_s=3, cancel_running=True)
            await rt.client.aclose()
            await rt.transport.aclose()
            await store.close()

    # ── Interop operations ───────────────────────────────────────────────────

    async def op_interop_client_submit(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="auto_create")
        try:
            port = RuntimeInputStore(store)
            actor = TrustedActor(params["tenant_id"], params["principal_id"], None)
            sid = params.get("session_id")
            if sid:
                row = await store._db.fetchone(f"SELECT session_id FROM {store.t.sessions} WHERE session_id=?", (sid,))
                if row is None:
                    target = await port.create_session(_make_descriptor(), actor=actor, options={"session_id": sid})
                else:
                    target = TargetRef(store.store_id, sid)
            else:
                target = await port.create_session(_make_descriptor(), actor=actor)
            rcpt = await port.accept(target, params["body"], message_id=params["message_id"], actor=actor)
            return {
                "store_id": store.store_id,
                "session_id": target.session_id,
                "message_id": rcpt.message_id,
                "newly_accepted": rcpt.newly_accepted,
            }
        finally:
            await store.close()

    async def op_interop_client_wait(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="verify")
        try:
            port = RuntimeInputStore(store)
            actor = TrustedActor(params["tenant_id"], params["principal_id"], None)
            ref = InputRef(store.store_id, params["session_id"], params["message_id"])
            deadline = time.monotonic() + float(params.get("timeout_ms", 10000)) / 1000.0
            while time.monotonic() < deadline:
                res = await port.get_result(ref, actor=actor)
                if res is not None:
                    return {
                        "status": res.status,
                        "final_text": res.final_text,
                        "send_index": res.send_index,
                        "result_seq": res.result_seq,
                    }
                await asyncio.sleep(0.05)
            raise RuntimeRequestError("deadline_expired", "interop_client_wait timed out")
        finally:
            await store.close()

    async def op_interop_worker_step(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="verify")
        try:
            port = RuntimeInputStore(store)
            target = TargetRef(store.store_id, params["session_id"])
            batch = await port.claim(
                target,
                node_id=params["node_id"],
                boot_id=params["boot_id"],
                ttl_s=float(params.get("ttl_s", 30.0)),
            )
            if batch is None:
                batch = await port.reclaim_running(
                    target,
                    node_id=params["node_id"],
                    boot_id=params["boot_id"],
                    ttl_s=float(params.get("ttl_s", 30.0)),
                )
            if batch is None:
                return {"claimed": False}
            reply = params["reply_text"]
            await port.final(batch, status="completed", final_text=reply)
            return {
                "claimed": True,
                "owner_epoch": batch.owner_epoch,
                "is_reclaimed": batch.is_reclaimed,
                "send_index": batch.send_index,
                "status": "completed",
                "final_text": reply,
            }
        finally:
            await store.close()

    async def op_interop_worker_claim_and_abandon(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        store = await open_store(dsn, table_prefix=prefix, schema="verify")
        try:
            port = RuntimeInputStore(store)
            target = TargetRef(store.store_id, params["session_id"])
            batch = await port.claim(
                target,
                node_id=params["node_id"],
                boot_id=params["boot_id"],
                ttl_s=float(params.get("ttl_s", 0.2)),
            )
            if batch is None:
                return {"claimed": False}
            token = f"ab_{batch.target.session_id}_{batch.owner_epoch}"
            self._abandoned[token] = {"batch": batch, "prefix": prefix}
            return {
                "claimed": True,
                "owner_epoch": batch.owner_epoch,
                "send_index": batch.send_index,
                "message_seq": batch.message_seq,
                "abandon_token": token,
            }
        finally:
            await store.close()

    async def op_slim_tool_args(self, params: dict[str, Any]) -> dict[str, Any]:
        p = _expand_test_markers(params)
        slimmed = slim_tool_args(
            p.get("raw_args"),
            arg_max_value_chars=int(p.get("arg_max_value_chars", 120)),
            arg_max_total_chars=int(p.get("arg_max_total_chars", 240)),
        )
        return {"slimmed": slimmed}

    async def op_projection_policy_fingerprint(self, params: dict[str, Any]) -> dict[str, Any]:
        cfg = dict(params.get("config") or {})
        rc = ProjectionRenderConfig.from_dict(cfg.get("render"))
        rep = ProjectedRepresentation(
            version=int(cfg.get("version", 2)),
            max_chars=int(cfg.get("max_chars", 300)),
            arg_max_value_chars=int(cfg.get("arg_max_value_chars", 120)),
            arg_max_total_chars=int(cfg.get("arg_max_total_chars", 240)),
            max_tools_per_batch=int(cfg.get("max_tools_per_batch", 16)),
            recency_aware=bool(cfg.get("recency_aware", False)),
            hot_window=int(cfg.get("hot_window", 4)),
            render_config=rc,
        )
        deduplicate = bool(cfg.get("deduplicate", False))
        if not deduplicate:
            policy = rep.fold_statistics_policy()
            assert policy is not None
        else:
            eff_hot = rep.hot_window if rep.recency_aware else 0
            from dataclasses import fields as dc_fields
            policy = ProjectionFoldPolicy.for_renderer(
                rep,
                config={
                    "arg_max_total_chars": int(rep.arg_max_total_chars),
                    "arg_max_value_chars": int(rep.arg_max_value_chars),
                    "max_chars": int(rep.max_chars),
                    "max_tools_per_batch": int(rep.max_tools_per_batch),
                    "recency_aware": bool(rep.recency_aware),
                    "render": {f.name: getattr(rep.render_config, f.name) for f in dc_fields(rep.render_config)},
                },
                hot_window=eff_hot,
                deduplicate=True,
            )
        return {"fingerprint": policy.fingerprint, "tag": policy.fingerprint[:16]}

    async def op_project_and_render(self, params: dict[str, Any]) -> dict[str, Any]:
        p = _expand_test_markers(params)
        mode = str(p.get("mode") or "")
        if mode == "accepts_version":
            rep = ProjectedRepresentation(version=int(p.get("rep_version", 2)))
            return {"accepted": rep.accepts_version(int(p["row_version"]))}
        rc = ProjectionRenderConfig.from_dict(p.get("render_config"))
        rep = ProjectedRepresentation(
            max_chars=int(p.get("max_chars", 300)),
            arg_max_value_chars=int(p.get("arg_max_value_chars", 120)),
            arg_max_total_chars=int(p.get("arg_max_total_chars", 240)),
            max_tools_per_batch=int(p.get("max_tools_per_batch", 16)),
            render_config=rc,
        )
        if mode == "project_and_render":
            send_index = int(p.get("send_index", 1))
            raw_rows = p.get("send_rows") or []
            send_rows: list[MessageRow] = []
            for idx, r in enumerate(raw_rows):
                send_rows.append(
                    MessageRow(
                        session_id="spec",
                        seq=int(r.get("seq", idx + 1)),
                        role=str(r.get("role") or ""),
                        content=r.get("content"),
                        name=r.get("name"),
                        tool_calls=r.get("tool_calls"),
                        tool_call_id=r.get("tool_call_id"),
                        round_index=int(r.get("round_index", 0)),
                        state="active",
                        meta=r.get("meta") if isinstance(r.get("meta"), dict) else None,
                        send_index=send_index,
                        created_at=0,
                    )
                )
            projected = rep.project_send(send_rows, send_index=send_index, tool_registry=None)
            projected_rows = [
                {
                    "kind": r.kind,
                    "send_index": send_index,
                    "content": r.content,
                    "rendered_text": r.rendered_text,
                }
                for r in projected.rows
            ]
            msg_rows = [
                ProjectMessageRow(
                    session_id="spec",
                    send_index=send_index,
                    kind=r.kind,
                    content=r.content,
                    rendered_text=r.rendered_text,
                    source_seq_lo=projected.source_seq_lo,
                    source_seq_hi=projected.source_seq_hi,
                    compact_from_send=None,
                    compact_to_send=None,
                    projector_version=rep.version,
                    token_estimate=None,
                    created_at=0,
                    completed_through_send_index=send_index,
                )
                for r in projected.rows
            ]
            return {"projected_rows": projected_rows, "messages": rep.render(msg_rows)}
        if mode == "render_rows":
            raw_rows = p.get("rows") or []
            msg_rows = [
                ProjectMessageRow(
                    session_id="spec",
                    send_index=None if r.get("send_index") is None else int(r["send_index"]),  # type: ignore[arg-type]
                    kind=str(r.get("kind") or ""),
                    content=r.get("content") if isinstance(r.get("content"), dict) else {},
                    rendered_text=r.get("rendered_text"),
                    source_seq_lo=r.get("source_seq_lo"),
                    source_seq_hi=r.get("source_seq_hi"),
                    compact_from_send=r.get("compact_from_send"),
                    compact_to_send=r.get("compact_to_send"),
                    projector_version=int(r.get("projector_version", 2)),
                    token_estimate=None,
                    created_at=0,
                    id=r.get("id"),
                    completed_through_send_index=int(r.get("completed_through_send_index") or 0),
                )
                for r in raw_rows
            ]
            return {"messages": rep.render(msg_rows)}
        raise RuntimeRequestError("invalid_options", f"unknown project_and_render mode {mode!r}")

    async def op_sanitize_request_messages(self, params: dict[str, Any]) -> dict[str, Any]:
        p = _expand_test_markers(params)
        raw_tm = p.get("target_model")
        msgs = sanitize_request_messages(
            list(p.get("messages") or []),
            strict=bool(p.get("strict", False)),
            target_model=None if raw_tm is None else str(raw_tm),
        )
        return {"messages": msgs}

    async def op_request_repair_kind(self, params: dict[str, Any]) -> dict[str, Any]:
        sc = params.get("status_code")
        kind = classify_repair_kind(None if sc is None else int(sc), str(params.get("detail") or ""))
        return {"kind": kind}

    async def op_interop_worker_stale_commit(self, params: dict[str, Any]) -> dict[str, Any]:
        dsn, prefix = params["dsn"], params["table_prefix"]
        assert_test_dsn(dsn)
        saved = self._abandoned.get(params["abandon_token"])
        if saved is None:
            raise RuntimeRequestError("not_found", "unknown abandon_token")
        store = await open_store(dsn, table_prefix=prefix, schema="verify")
        try:
            port = RuntimeInputStore(store)
            try:
                await port.final(saved["batch"], status="completed", final_text="stale_should_fail")
            except SessionLeaseLost as exc:
                return {"fenced": True, "error_type": type(exc).__name__}
            return {"fenced": False, "error_type": None}
        finally:
            await store.close()


async def main() -> int:
    sut = PythonRefSUT()
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)

    while True:
        raw = await reader.readline()
        if not raw:
            break
        line = raw.decode("utf-8").strip()
        if not line:
            continue
        req = json.loads(line)
        req_id = req.get("id")
        try:
            res = await sut.handle(req["op"], req.get("params") or {})
            resp = {"id": req_id, "ok": True, "result": res}
        except RuntimeRequestError as exc:
            resp = {"id": req_id, "ok": False, "error": {"code": exc.code, "message": str(exc)}}
        except StoreSchemaError as exc:
            resp = {"id": req_id, "ok": False, "error": {"code": "schema_error", "message": str(exc)}}
        except Exception as exc:
            code = getattr(exc, "code", type(exc).__name__)
            resp = {"id": req_id, "ok": False, "error": {"code": str(code), "message": str(exc)}}
        sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
