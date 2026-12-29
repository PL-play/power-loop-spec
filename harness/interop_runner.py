#!/usr/bin/env python3
"""Cross-process / Cross-language Interop Runner on a shared *_test database.

Spawns two independent SUT processes (--sut-a and --sut-b) speaking
harness/RUNNER_PROTOCOL.md against the exact same PostgreSQL/MySQL *_test
database and table_prefix, verifying:
  1. A (Client) -> B (Worker) -> A (Result)
  2. B (Client) -> A (Worker) -> B (Result)
  3. A claims short lease & abandons -> lease expires -> B reclaims (epoch+1), stale A fenced, B completes
  4. B claims short lease & abandons -> lease expires -> A reclaims (epoch+1), stale B fenced, A completes
"""
from __future__ import annotations

import argparse
import asyncio
import secrets
import shlex
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

from verify_python_ref import SutClient, _drop_prefixed_tables, assert_test_dsn

SPEC_ROOT = Path(__file__).resolve().parent.parent


def _detect_dialect(dsn: str) -> str:
    scheme = urlparse(dsn).scheme.split("+", 1)[0].lower()
    if scheme in ("postgres", "postgresql"):
        return "postgres"
    if scheme == "mysql":
        return "mysql"
    raise SystemExit(f"interop_runner requires a shared server database (postgres or mysql), got {scheme!r}")


def run_interop(sut_a_cmd: str, sut_b_cmd: str, dsn: str) -> int:
    assert_test_dsn(dsn)
    dialect = _detect_dialect(dsn)
    prefix = f"pl_iop_{secrets.token_hex(4)}_"

    sut_a = SutClient(shlex.split(sut_a_cmd))
    sut_b = SutClient(shlex.split(sut_b_cmd))
    failures: list[str] = []
    passed = 0

    def check(name: str, cond: bool, detail: str = "") -> None:
        nonlocal passed
        if cond:
            passed += 1
            print(f"  PASS [{name}] {detail}")
        else:
            failures.append(f"FAIL [{name}]: {detail}")
            print(f"  FAIL [{name}]: {detail}")

    try:
        pa = sut_a.call("ping", {})
        pb = sut_b.call("ping", {})
        check("ping_both", pa["ok"] and pb["ok"], f"A={pa.get('result')} B={pb.get('result')}")

        # Provision with A, verify with B (bilateral schema interop)
        prov = sut_a.call("provision_schema", {"dsn": dsn, "table_prefix": prefix})
        ver_b = sut_b.call("verify_schema", {"dsn": dsn, "table_prefix": prefix})
        check("bilateral_schema_verify", prov["ok"] and ver_b["ok"] and ver_b["result"]["verified"] is True, f"prefix={prefix}")

        # Scenario 1: A submits -> B executes -> A reads result
        s1_sub = sut_a.call("interop_client_submit", {
            "dsn": dsn, "table_prefix": prefix, "message_id": "iop_m1",
            "body": "hello from A", "tenant_id": "t_iop", "principal_id": "u_iop",
        })
        assert s1_sub["ok"], s1_sub
        sid1 = s1_sub["result"]["session_id"]
        s1_wrk = sut_b.call("interop_worker_step", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid1,
            "node_id": "workerB", "boot_id": "bootB1", "reply_text": "handled by B",
        })
        s1_res = sut_a.call("interop_client_wait", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid1, "message_id": "iop_m1",
            "tenant_id": "t_iop", "principal_id": "u_iop", "timeout_ms": 5000,
        })
        check(
            "scenario_1_A_to_B",
            s1_wrk["ok"] and s1_wrk["result"]["claimed"] is True
            and s1_res["ok"] and s1_res["result"]["status"] == "completed"
            and s1_res["result"]["final_text"] == "handled by B",
            str(s1_res.get("result")),
        )

        # Scenario 2: B submits -> A executes -> B reads result
        s2_sub = sut_b.call("interop_client_submit", {
            "dsn": dsn, "table_prefix": prefix, "message_id": "iop_m2",
            "body": "hello from B", "tenant_id": "t_iop", "principal_id": "u_iop",
        })
        assert s2_sub["ok"], s2_sub
        sid2 = s2_sub["result"]["session_id"]
        s2_wrk = sut_a.call("interop_worker_step", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid2,
            "node_id": "workerA", "boot_id": "bootA1", "reply_text": "handled by A",
        })
        s2_res = sut_b.call("interop_client_wait", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid2, "message_id": "iop_m2",
            "tenant_id": "t_iop", "principal_id": "u_iop", "timeout_ms": 5000,
        })
        check(
            "scenario_2_B_to_A",
            s2_wrk["ok"] and s2_wrk["result"]["claimed"] is True
            and s2_res["ok"] and s2_res["result"]["status"] == "completed"
            and s2_res["result"]["final_text"] == "handled by A",
            str(s2_res.get("result")),
        )

        # Scenario 3: A claims & abandons -> expires -> B reclaims (epoch=2), stale A fenced
        s3_sub = sut_a.call("interop_client_submit", {
            "dsn": dsn, "table_prefix": prefix, "message_id": "iop_m3",
            "body": "crash A test", "tenant_id": "t_iop", "principal_id": "u_iop",
        })
        assert s3_sub["ok"], s3_sub
        sid3 = s3_sub["result"]["session_id"]
        s3_ab = sut_a.call("interop_worker_claim_and_abandon", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid3,
            "node_id": "workerA", "boot_id": "bootA_crash", "ttl_s": 0.2,
        })
        assert s3_ab["ok"] and s3_ab["result"]["owner_epoch"] == 1, s3_ab
        time.sleep(0.35)
        s3_take = sut_b.call("interop_worker_step", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid3,
            "node_id": "workerB", "boot_id": "bootB_takeover", "reply_text": "recovered by B",
        })
        s3_fence = sut_a.call("interop_worker_stale_commit", {
            "dsn": dsn, "table_prefix": prefix, "abandon_token": s3_ab["result"]["abandon_token"],
        })
        s3_res = sut_a.call("interop_client_wait", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid3, "message_id": "iop_m3",
            "tenant_id": "t_iop", "principal_id": "u_iop", "timeout_ms": 5000,
        })
        check(
            "scenario_3_crash_A_takeover_B",
            s3_take["ok"] and s3_take["result"]["owner_epoch"] == 2 and s3_take["result"]["is_reclaimed"] is True
            and s3_fence["ok"] and s3_fence["result"]["fenced"] is True
            and s3_res["ok"] and s3_res["result"]["final_text"] == "recovered by B",
            f"takeover={s3_take.get('result')} fence={s3_fence.get('result')}",
        )

        # Scenario 4: B claims & abandons -> expires -> A reclaims (epoch=2), stale B fenced
        s4_sub = sut_b.call("interop_client_submit", {
            "dsn": dsn, "table_prefix": prefix, "message_id": "iop_m4",
            "body": "crash B test", "tenant_id": "t_iop", "principal_id": "u_iop",
        })
        assert s4_sub["ok"], s4_sub
        sid4 = s4_sub["result"]["session_id"]
        s4_ab = sut_b.call("interop_worker_claim_and_abandon", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid4,
            "node_id": "workerB", "boot_id": "bootB_crash", "ttl_s": 0.2,
        })
        assert s4_ab["ok"] and s4_ab["result"]["owner_epoch"] == 1, s4_ab
        time.sleep(0.35)
        s4_take = sut_a.call("interop_worker_step", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid4,
            "node_id": "workerA", "boot_id": "bootA_takeover", "reply_text": "recovered by A",
        })
        s4_fence = sut_b.call("interop_worker_stale_commit", {
            "dsn": dsn, "table_prefix": prefix, "abandon_token": s4_ab["result"]["abandon_token"],
        })
        s4_res = sut_b.call("interop_client_wait", {
            "dsn": dsn, "table_prefix": prefix, "session_id": sid4, "message_id": "iop_m4",
            "tenant_id": "t_iop", "principal_id": "u_iop", "timeout_ms": 5000,
        })
        check(
            "scenario_4_crash_B_takeover_A",
            s4_take["ok"] and s4_take["result"]["owner_epoch"] == 2 and s4_take["result"]["is_reclaimed"] is True
            and s4_fence["ok"] and s4_fence["result"]["fenced"] is True
            and s4_res["ok"] and s4_res["result"]["final_text"] == "recovered by A",
            f"takeover={s4_take.get('result')} fence={s4_fence.get('result')}",
        )
    finally:
        sut_a.close()
        sut_b.close()
        asyncio.run(_drop_prefixed_tables(dsn, dialect, prefix))

    print(f"\nINTEROP SUMMARY: passed={passed}, failed={len(failures)}")
    return 1 if failures else 0


def main() -> int:
    default_py = f"{sys.executable} -B {SPEC_ROOT / 'harness' / 'python_ref_sut.py'}"
    parser = argparse.ArgumentParser(description="Cross-process / Cross-language Interop Runner")
    parser.add_argument("--sut-a", default=default_py)
    parser.add_argument("--sut-b", default=default_py)
    parser.add_argument("--dsn", required=True, help="Shared PostgreSQL/MySQL *_test DSN")
    args = parser.parse_args()
    return run_interop(args.sut_a, args.sut_b, args.dsn)


if __name__ == "__main__":
    raise SystemExit(main())
