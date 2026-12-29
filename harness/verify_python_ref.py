#!/usr/bin/env python3
"""Language-agnostic Conformance Suite runner + Python reference parity verifier.

Default invocation verifies a sibling `power-loop` checkout (or `$POWER_LOOP_PY_ROOT`) against
ddl/, spec constants, and all 7 JSON suites in vectors/ across SQLite,
PostgreSQL 16, and MySQL 8.4.

Future SDKs (power-loop-ts, power-loop-go, ...) pass `--sut-cmd "<command>"` and
`--skip-static-python-check` to run the exact same executable suite.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse

SPEC_ROOT = Path(__file__).resolve().parent.parent


def _detect_default_power_loop() -> Path | None:
    env_root = os.environ.get("POWER_LOOP_PY_ROOT", "").strip()
    if env_root:
        return Path(env_root)
    for candidate in (SPEC_ROOT.parent, SPEC_ROOT.parent / "power-loop"):
        if (candidate / "power_loop" / "__init__.py").is_file():
            return candidate
    return None


DEFAULT_POWER_LOOP = _detect_default_power_loop()
CONTRACT_TABLES = (
    "sessions",
    "follow_up_queue",
    "messages",
    "session_runtime_state",
    "project_messages",
)


def assert_test_dsn(dsn: str) -> None:
    if dsn == ":memory:" or dsn.startswith(("sqlite:", "/", "./")):
        return
    parsed = urlparse(dsn)
    if parsed.scheme.split("+", 1)[0].lower() in ("sqlite", "sqlite3", ""):
        return
    db_name = parsed.path.rstrip("/").split("/")[-1]
    if not db_name.endswith("_test"):
        raise SystemExit(f"REFUSED: non-SQLite test DSN database {db_name!r} MUST end with '_test'")


def render_ddl_statements(dialect: str, prefix: str, store_id: str) -> list[str]:
    text = (SPEC_ROOT / "ddl" / f"{dialect}.sql").read_text(encoding="utf-8")
    rendered = text.replace("{{prefix}}", prefix).replace("{{store_id}}", store_id)
    return [s.strip() for s in rendered.split(";") if s.strip()]


def normalize_sql(sql: str) -> str:
    return re.sub(r"\s+", " ", sql.strip())


class SutClient:
    def __init__(self, cmd: list[str], env: dict[str, str] | None = None):
        merged_env = dict(os.environ)
        merged_env["PYTHONDONTWRITEBYTECODE"] = "1"
        if env:
            merged_env.update(env)
        self._proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=merged_env,
        )
        self._seq = 0

    def call(self, op: str, params: dict[str, Any]) -> dict[str, Any]:
        assert self._proc.stdin is not None and self._proc.stdout is not None
        self._seq += 1
        req_id = f"r{self._seq}"
        payload = json.dumps({"id": req_id, "op": op, "params": params}, ensure_ascii=False)
        self._proc.stdin.write(payload + "\n")
        self._proc.stdin.flush()
        line = self._proc.stdout.readline()
        if not line:
            err = self._proc.stderr.read() if self._proc.stderr else ""
            raise RuntimeError(f"SUT exited prematurely on op={op}: {err}")
        resp = json.loads(line)
        if resp.get("id") != req_id:
            raise RuntimeError(f"Mismatched SUT response id: {resp}")
        return resp

    def close(self) -> None:
        if self._proc.stdin:
            self._proc.stdin.close()
        self._proc.wait(timeout=10)


def check_static_python_parity(power_loop_path: Path | None) -> list[tuple[str, bool, str]]:
    if power_loop_path is not None and str(power_loop_path) not in sys.path:
        sys.path.insert(0, str(power_loop_path))
    import power_loop
    from power_loop.runtime.store.schema import CURRENT_SCHEMA_VERSION, provisioning_ddl
    from power_loop.runtime.store.session_native_ddl import (
        CONTRACT_TABLES as PY_CONTRACT,
        FORBIDDEN_TABLES as PY_FORBIDDEN,
        INDEXES as PY_INDEXES,
        session_native_ddl,
    )
    from power_loop.runtime.store.task_schema import TASK_PROTOCOL_VERSION, TASK_SCHEMA_VERSION

    results: list[tuple[str, bool, str]] = []
    results.append(("python_version_v14", power_loop.__version__.startswith("14."), power_loop.__version__))
    results.append(("schema_18_protocol_43", (CURRENT_SCHEMA_VERSION, TASK_SCHEMA_VERSION, TASK_PROTOCOL_VERSION) == (18, 18, 43), "18/18/43"))
    results.append(("contract_tables_5", tuple(PY_CONTRACT) == CONTRACT_TABLES, str(PY_CONTRACT)))
    results.append(("forbidden_tables_15", len(PY_FORBIDDEN) == 15, str(len(PY_FORBIDDEN))))
    results.append(("secondary_indexes_15", len(PY_INDEXES) == 15, str(len(PY_INDEXES))))

    for dialect in ("sqlite", "postgres", "mysql"):
        fake_db = SimpleNamespace(dialect=SimpleNamespace(name=dialect, ddl=lambda p, d=dialect: session_native_ddl(d, p)))
        py_stmts = provisioning_ddl(fake_db, "pl_")
        m = re.search(r"store_[0-9a-f]{32}", py_stmts[-1])
        assert m is not None
        spec_stmts = render_ddl_statements(dialect, "pl_", m.group(0))
        ok = len(py_stmts) == len(spec_stmts) and all(
            normalize_sql(a) == normalize_sql(b) for a, b in zip(py_stmts, spec_stmts)
        )
        results.append((f"ddl_parity_{dialect}", ok, f"{len(spec_stmts)} stmts"))
    return results


async def _exec_raw_sql(dsn: str, dialect: str, statements: list[str]) -> None:
    if dialect == "sqlite":
        import sqlite3
        path = dsn.replace("sqlite:////", "/").replace("sqlite:///", "")
        conn = sqlite3.connect(path)
        try:
            for st in statements:
                conn.execute(st)
            conn.commit()
        finally:
            conn.close()
        return
    if dialect == "postgres":
        import asyncpg
        conn = await asyncpg.connect(dsn)
        try:
            for st in statements:
                await conn.execute(st)
        finally:
            await conn.close()
        return
    if dialect == "mysql":
        import warnings
        import aiomysql
        parsed = urlparse(dsn)
        conn = await aiomysql.connect(
            host=parsed.hostname or "127.0.0.1",
            port=parsed.port or 3306,
            user=parsed.username or "root",
            password=parsed.password or "",
            db=parsed.path.lstrip("/"),
            autocommit=True,
        )
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                async with conn.cursor() as cur:
                    for st in statements:
                        await cur.execute(st)
        finally:
            conn.close()
        return
    raise ValueError(dialect)


async def _drop_prefixed_tables(dsn: str, dialect: str, prefix: str) -> None:
    if dialect == "sqlite":
        return
    stmts = [f"DROP TABLE IF EXISTS {prefix}{t}" for t in (*CONTRACT_TABLES, "schema_migrations")]
    await _exec_raw_sql(dsn, dialect, stmts)


def run_suite(args: argparse.Namespace) -> int:
    failures: list[str] = []
    passed = 0

    def record(label: str, ok: bool, detail: str = "") -> None:
        nonlocal passed
        if ok:
            passed += 1
        else:
            failures.append(f"FAIL [{label}]: {detail}")
            print(f"  FAIL [{label}]: {detail}")

    # 1. Static Python parity
    pl_path = Path(args.power_loop_path) if args.power_loop_path else None
    if not args.skip_static_python_check:
        print("== [1/7] Static Python reference parity ==")
        for name, ok, detail in check_static_python_parity(pl_path):
            record(f"static.{name}", ok, detail)

    sut_cmd = shlex.split(args.sut_cmd) if args.sut_cmd else [
        sys.executable, "-B", str(SPEC_ROOT / "harness" / "python_ref_sut.py"),
    ]
    sut_env = {"POWER_LOOP_PY_ROOT": str(pl_path)} if (pl_path is not None and not args.sut_cmd) else None
    sut = SutClient(sut_cmd, env=sut_env)
    try:
        ping = sut.call("ping", {})
        record("sut.ping", ping["ok"] and ping["result"]["schema_version"] == 18 and ping["result"]["protocol_version"] == 43, str(ping))

        # 2. canonical_hash.json
        print("== [2/7] vectors/canonical_hash.json ==")
        ch = json.loads((SPEC_ROOT / "vectors" / "canonical_hash.json").read_text(encoding="utf-8"))
        for c in ch["canonical_cases"]:
            req = {"special_float": c["special_float"]} if "special_float" in c else {"input": c["input"]}
            r = sut.call("canonical_hash", req)
            if c["expect_ok"]:
                ok = r["ok"] and r["result"]["canonical"] == c["expected_canonical"] and r["result"]["sha256"] == c["expected_sha256"]
            else:
                ok = (not r["ok"]) and r["error"]["code"] == c["expected_error_code"]
            record(f"canonical.{c['id']}", ok, str(r))

        for c in ch["table_prefix_cases"]:
            r = sut.call("table_prefix_check", {"prefix": c["prefix"]})
            ok = r["ok"] if c["expect_ok"] else (not r["ok"])
            record(f"prefix.{c['id']}", ok, str(r))

        for c in ch["provision_lock_cases"]:
            r = sut.call("provision_lock_key", {"prefix": c["prefix"]})
            ok = (
                r["ok"]
                and str(r["result"]["pg_lock_int64"]) == str(c["expected_pg_lock_int64"])
                and r["result"]["mysql_lock_name"] == c["expected_mysql_lock_name"]
            )
            record(f"lock.{c['id']}", ok, str(r))

        for c in ch["domain_hash_cases"]:
            r = sut.call("domain_hash", {"formula": c["formula"], "params": c["params"]})
            ok = r["ok"] and r["result"]["value"] == c["expected"]
            record(f"domain_hash.{c['id']}", ok, str(r))

        # 3. descriptor_validation.json
        print("== [3/7] vectors/descriptor_validation.json ==")
        dv = json.loads((SPEC_ROOT / "vectors" / "descriptor_validation.json").read_text(encoding="utf-8"))
        for c in dv["cases"]:
            r = sut.call("validate_entity", {"entity": c["entity"], "params": c["params"]})
            if c["expect_ok"]:
                ok = r["ok"]
            else:
                ok = (not r["ok"]) and r["error"]["code"] == c["expected_error_code"]
            record(f"validate.{c['id']}", ok, str(r))

        # Pure workflow & fold_stats cases (dialect-independent)
        print("== [4/7] Pure fold_stats + YAML workflow compilation & continuation plans ==")
        pf = json.loads((SPEC_ROOT / "vectors" / "projection_fold.json").read_text(encoding="utf-8"))
        for c in pf["fold_stats_cases"]:
            r = sut.call("fold_stats_case", c)
            if c["scenario"] == "fold_stats_eviction_cap":
                ok = (
                    r["ok"]
                    and r["result"]["sends"] == c["expected_sends"]
                    and r["result"]["rows"] == c["expected_rows"]
                    and r["result"]["tokens"] == c["expected_tokens"]
                    and r["result"]["maximum"] == c["expected_maximum"]
                    and r["result"]["dedup_len"] == c["expected_dedup_len"]
                )
            else:
                ok = r["ok"] and r["result"] == c["expected"]
            record(f"fold_stats.{c['id']}", ok, str(r))

        wf = json.loads((SPEC_ROOT / "vectors" / "workflow_dag.json").read_text(encoding="utf-8"))
        for c in wf["yaml_compile_cases"]:
            r = sut.call("compile_workflow_yaml", {"yaml": c["yaml"], "output_mode": c.get("output_mode", "text")})
            if c["expect_ok"]:
                ok = (
                    r["ok"]
                    and r["result"]["name"] == c["expected_name"]
                    and set(r["result"]["agent_ids"]) == set(c["expected_agent_ids"])
                    and (not c.get("expected_contains_fileref") or r["result"]["contains_fileref"] is True)
                )
            else:
                ok = not r["ok"]
            record(f"yaml.{c['id']}", ok, str(r))

        for c in wf["continuation_plan_cases"]:
            r = sut.call("plan_continuation", {"spec": c["spec"], "node_id": c["node_id"]})
            if c["expect_ok"]:
                ok = r["ok"] and r["result"]["invalidated"] == c["expected_invalidated"]
            else:
                ok = not r["ok"]
            record(f"continuation.{c['id']}", ok, str(r))

        if not args.skip_native_projection:
            print("== [4b/7] vectors/native_projection_and_sanitize.json ==")
            np_doc = json.loads((SPEC_ROOT / "vectors" / "native_projection_and_sanitize.json").read_text(encoding="utf-8"))
            for c in np_doc["slim_tool_args_cases"]:
                r = sut.call("slim_tool_args", {
                    "raw_args": c["raw_args"],
                    "arg_max_value_chars": c.get("arg_max_value_chars", 120),
                    "arg_max_total_chars": c.get("arg_max_total_chars", 240),
                })
                res = r.get("result") or {}
                record(f"native.slim_tool_args.{c['id']}", r["ok"] and res.get("slimmed") == c["expected"], str(r))
            for c in np_doc["policy_fingerprint_cases"]:
                r = sut.call("projection_policy_fingerprint", {"config": c.get("config", {})})
                res = r.get("result") or {}
                ok = (
                    r["ok"]
                    and res.get("fingerprint") == c["expected_fingerprint"]
                    and res.get("tag") == c["expected_tag"]
                )
                record(f"native.policy.{c['id']}", ok, str(r))
            for c in np_doc["projection_render_cases"]:
                req_params = {k: v for k, v in c.items() if k != "id" and not k.startswith("expected_")}
                r = sut.call("project_and_render", req_params)
                res = r.get("result") or {}
                if c["mode"] == "accepts_version":
                    ok = r["ok"] and res.get("accepted") == c["expected_accepted"]
                else:
                    ok = r["ok"] and res.get("messages") == c["expected_messages"]
                    if ok and "expected_projected_rows" in c:
                        ok = res.get("projected_rows") == c["expected_projected_rows"]
                record(f"native.projection.{c['id']}", ok, str(r))
            for c in np_doc["sanitize_request_messages_cases"]:
                r = sut.call("sanitize_request_messages", {
                    "messages": c["messages"],
                    "strict": bool(c.get("strict", False)),
                    "target_model": c.get("target_model"),
                })
                r2 = sut.call("sanitize_request_messages", {
                    "messages": c["messages"],
                    "strict": bool(c.get("strict", False)),
                    "target_model": c.get("target_model"),
                })
                res1 = r.get("result") or {}
                res2 = r2.get("result") or {}
                ok = (
                    r["ok"]
                    and r2["ok"]
                    and res1.get("messages") == c["expected_messages"]
                    and res2.get("messages") == res1.get("messages")
                )
                record(f"native.sanitize.{c['id']}", ok, str(r))
            for c in np_doc["request_repair_kind_cases"]:
                r = sut.call("request_repair_kind", {
                    "status_code": c.get("status_code"),
                    "detail": c.get("detail", ""),
                })
                res = r.get("result") or {}
                record(f"native.repair_kind.{c['id']}", r["ok"] and res.get("kind") == c["expected_kind"], str(r))

        # Dialect-backed suites
        dialects = [d.strip() for d in args.dialects.split(",") if d.strip()]
        inbox_doc = json.loads((SPEC_ROOT / "vectors" / "inbox_transitions.json").read_text(encoding="utf-8"))
        lease_doc = json.loads((SPEC_ROOT / "vectors" / "lease_fencing.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory(prefix="pl_spec_") as tmpdir:
            for dialect in dialects:
                if dialect == "sqlite":
                    dsn_factory = lambda tag: str(Path(tmpdir) / f"{tag}.db")
                elif dialect == "postgres":
                    if not args.pg_dsn:
                        raise SystemExit("--pg-dsn is required when 'postgres' is in --dialects")
                    assert_test_dsn(args.pg_dsn)
                    dsn_factory = lambda _tag: args.pg_dsn
                elif dialect == "mysql":
                    if not args.mysql_dsn:
                        raise SystemExit("--mysql-dsn is required when 'mysql' is in --dialects")
                    assert_test_dsn(args.mysql_dsn)
                    dsn_factory = lambda _tag: args.mysql_dsn
                else:
                    raise SystemExit(f"Unknown dialect: {dialect}")

                print(f"== [5/7] Bilateral DDL & verify_schema ({dialect}) ==")
                # (a) Spec DDL template -> SUT verify_schema
                pref_a = f"s18_{secrets.token_hex(4)}_"
                dsn_a = dsn_factory(f"ddl_a_{pref_a}")
                try:
                    stmts = render_ddl_statements(dialect, pref_a, "store_" + secrets.token_hex(16))
                    asyncio.run(_exec_raw_sql(dsn_a, dialect, stmts))
                    vr = sut.call("verify_schema", {"dsn": dsn_a, "table_prefix": pref_a})
                    record(f"ddl.{dialect}.spec_ddl_verified_by_sut", vr["ok"] and vr["result"]["verified"] is True, str(vr))
                    if dialect == "postgres":
                        # Dropping text_pattern_ops must fail verify_schema
                        asyncio.run(_exec_raw_sql(dsn_a, dialect, [
                            f"DROP INDEX {pref_a}idx_runtime_state_key",
                            f"CREATE INDEX {pref_a}idx_runtime_state_key ON {pref_a}session_runtime_state(state_key,session_id)",
                        ]))
                        vr_bad = sut.call("verify_schema", {"dsn": dsn_a, "table_prefix": pref_a})
                        record("ddl.postgres.reject_missing_text_pattern_ops", not vr_bad["ok"], str(vr_bad))
                finally:
                    asyncio.run(_drop_prefixed_tables(dsn_a, dialect, pref_a))

                # (b) SUT provision_schema -> SUT verify_schema
                pref_b = f"s18_{secrets.token_hex(4)}_"
                dsn_b = dsn_factory(f"ddl_b_{pref_b}")
                try:
                    pr = sut.call("provision_schema", {"dsn": dsn_b, "table_prefix": pref_b})
                    vr = sut.call("verify_schema", {"dsn": dsn_b, "table_prefix": pref_b})
                    record(f"ddl.{dialect}.sut_provision_and_verify", pr["ok"] and vr["ok"], f"{pr} / {vr}")
                finally:
                    asyncio.run(_drop_prefixed_tables(dsn_b, dialect, pref_b))

                # (c) Unstamped sessions table must fail verify_schema and provision_schema
                pref_c = f"s18_{secrets.token_hex(4)}_"
                dsn_c = dsn_factory(f"ddl_c_{pref_c}")
                try:
                    asyncio.run(_exec_raw_sql(dsn_c, dialect, [f"CREATE TABLE {pref_c}sessions (session_id VARCHAR(64) PRIMARY KEY)"]))
                    pr_un = sut.call("provision_schema", {"dsn": dsn_c, "table_prefix": pref_c})
                    vr_un = sut.call("verify_schema", {"dsn": dsn_c, "table_prefix": pref_c})
                    record(f"ddl.{dialect}.reject_unstamped_store", (not pr_un["ok"]) and (not vr_un["ok"]), f"{pr_un} / {vr_un}")
                finally:
                    asyncio.run(_drop_prefixed_tables(dsn_c, dialect, pref_c))

                print(f"== [6/7] Inbox, DDL CHECKs & Lease Fencing ({dialect}) ==")
                for c in inbox_doc["ddl_check_cases"]:
                    pref = f"s18_{secrets.token_hex(4)}_"
                    dsn = dsn_factory(f"chk_{c['id']}_{pref}")
                    try:
                        r = sut.call("run_ddl_check_case", {"dsn": dsn, "table_prefix": pref, "table": c["table"], "mutation": c["mutation"]})
                        ok = r["ok"] and r["result"]["rejected"] is True
                        record(f"ddl_check.{dialect}.{c['id']}", ok, str(r))
                    finally:
                        asyncio.run(_drop_prefixed_tables(dsn, dialect, pref))

                for c in inbox_doc["store_cases"]:
                    pref = f"s18_{secrets.token_hex(4)}_"
                    dsn = dsn_factory(f"inb_{c['id']}_{pref}")
                    try:
                        r = sut.call("run_inbox_case", {"dsn": dsn, "table_prefix": pref, "scenario": c["scenario"]})
                        record(f"inbox.{dialect}.{c['id']}", r["ok"] and r["result"].get("passed") is True, str(r))
                    finally:
                        asyncio.run(_drop_prefixed_tables(dsn, dialect, pref))

                for c in lease_doc["cases"]:
                    pref = f"s18_{secrets.token_hex(4)}_"
                    dsn = dsn_factory(f"lse_{c['id']}_{pref}")
                    try:
                        r = sut.call("run_lease_case", {"dsn": dsn, "table_prefix": pref, "scenario": c["scenario"]})
                        record(f"lease.{dialect}.{c['id']}", r["ok"] and r["result"].get("passed") is True, str(r))
                    finally:
                        asyncio.run(_drop_prefixed_tables(dsn, dialect, pref))

                print(f"== [7/7] Projection Fold, SQL Budgets & Workflow DAG ({dialect}) ==")
                for c in pf["store_cases"]:
                    pref = f"s18_{secrets.token_hex(4)}_"
                    dsn = dsn_factory(f"prj_{c['id']}_{pref}")
                    try:
                        r = sut.call("run_projection_case", {"dsn": dsn, "table_prefix": pref, "dialect": dialect, "scenario": c["scenario"]})
                        record(f"projection.{dialect}.{c['id']}", r["ok"] and r["result"].get("passed") is True, str(r))
                    finally:
                        asyncio.run(_drop_prefixed_tables(dsn, dialect, pref))

                for c in wf["runtime_cases"]:
                    pref = f"s18_{secrets.token_hex(4)}_"
                    dsn = dsn_factory(f"wf_{c['id']}_{pref}")
                    try:
                        r = sut.call("run_workflow_case", {"dsn": dsn, "table_prefix": pref, "scenario": c["scenario"]})
                        record(f"workflow.{dialect}.{c['id']}", r["ok"] and r["result"].get("passed") is True, str(r))
                    finally:
                        asyncio.run(_drop_prefixed_tables(dsn, dialect, pref))
    finally:
        sut.close()

    print(f"\nSUMMARY: passed={passed}, failed={len(failures)}")
    if failures:
        for f in failures:
            print(" ", f)
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify a power-loop SUT against power-loop-spec v18.43.0")
    parser.add_argument("--sut-cmd", default="", help="Command line to start SUT speaking RUNNER_PROTOCOL.md")
    parser.add_argument("--dialects", default="sqlite", help="Comma-separated dialects: sqlite,postgres,mysql")
    parser.add_argument("--pg-dsn", default=os.environ.get("POWER_LOOP_SPEC_PG_DSN", ""), help="Isolated PG *_test DSN")
    parser.add_argument("--mysql-dsn", default=os.environ.get("POWER_LOOP_SPEC_MYSQL_DSN", ""), help="Isolated MySQL *_test DSN")
    parser.add_argument("--power-loop-path", default=str(DEFAULT_POWER_LOOP) if DEFAULT_POWER_LOOP else "")
    parser.add_argument("--skip-static-python-check", action="store_true")
    parser.add_argument("--skip-native-projection", action="store_true")
    return run_suite(parser.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
