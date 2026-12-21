"""End-to-end durable LangGraph SCADA HITL demo for alarm ALM-1042 on PUMP-01.

Demonstrates:
1. Starting a remediation workflow for PUMP-01 (alarm ALM-1042) backed by SQLite
   (checkpoints.db) and pausing at the `human_approval_gate` interrupt().
2. Closing the SqliteSaver connection completely and reopening a fresh SqliteSaver
   connection to prove durable state recovery across process restarts.
3. Resuming execution with Command(resume=...) carrying the operator's approval
   payload and printing the final append-only `audit_trail`.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure project root is importable when invoked as `python3 agent/run_demo.py`.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.types import Command

from agent.remediation_graph import (
    DEFAULT_CHECKPOINT_DB,
    compile_remediation_graph,
)

ASSET_ID = "PUMP-01"
EXPECTED_ALARM_ID = "ALM-1042"
OPERATOR_RESUME_PAYLOAD: dict[str, Any] = {
    "decision": "APPROVE",
    "operator": "Chisty Sohail",
    "comment": "LOTO verified; approved standby transfer to PUMP-02",
}


def _banner(title: str) -> None:
    line = "=" * 80
    print(f"\n{line}\n{title}\n{line}")


def _pretty(data: Any) -> str:
    return json.dumps(data, indent=2, default=str)


def _count_checkpoints(db_path: Path, thread_id: str) -> int:
    with sqlite3.connect(str(db_path)) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM checkpoints WHERE thread_id = ?",
            (thread_id,),
        ).fetchone()
    return int(row[0]) if row else 0


def run_demo(
    db_path: Path = DEFAULT_CHECKPOINT_DB,
    thread_id: str | None = None,
) -> dict[str, Any]:
    """Execute the full durable HITL pause -> restart -> resume -> audit trail demo."""
    resolved_db = Path(db_path).resolve()
    resolved_db.parent.mkdir(parents=True, exist_ok=True)

    run_thread_id = thread_id or (
        f"scada-alm-1042-pump-01-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    config = {"configurable": {"thread_id": run_thread_id}}

    _banner("SCADA HITL DURABLE WORKFLOW E2E DEMO (ALM-1042 / PUMP-01)")
    print(f"Checkpoint DB : {resolved_db}")
    print(f"Thread ID     : {run_thread_id}")
    print(f"Target Asset  : {ASSET_ID} (Expected Alarm: {EXPECTED_ALARM_ID})")

    # ------------------------------------------------------------------
    # PHASE 1: Open SqliteSaver #1, run until human_approval_gate interrupt
    # ------------------------------------------------------------------
    _banner("PHASE 1: INGEST ALARM, DIAGNOSE WITH GEMINI, PAUSE AT HUMAN APPROVAL GATE")
    conn_phase1 = sqlite3.connect(str(resolved_db), check_same_thread=False)
    try:
        saver_phase1 = SqliteSaver(conn_phase1)
        saver_phase1.setup()
        graph_phase1 = compile_remediation_graph(checkpointer=saver_phase1)

        paused_result = graph_phase1.invoke({"asset_id": ASSET_ID}, config=config)
        paused_snapshot = graph_phase1.get_state(config)
        paused_state = dict(paused_snapshot.values)
        paused_next = list(paused_snapshot.next)
        interrupts = [item.value for item in paused_result.get("__interrupt__", [])]

        if paused_state.get("alarm", {}).get("alarm_id") != EXPECTED_ALARM_ID:
            raise RuntimeError(
                f"Expected alarm {EXPECTED_ALARM_ID}, got {paused_state.get('alarm')}"
            )
        if paused_next != ["human_approval_gate"] or not interrupts:
            raise RuntimeError(
                f"Workflow did not pause at human_approval_gate (next={paused_next})"
            )

        paused_audit_trail = list(paused_state.get("audit_trail", []))

        print(f"Next Node(s)      : {paused_next}")
        print(f"Execution Status  : {paused_state.get('execution_status')}")
        print(f"Interrupt Count   : {len(interrupts)}")
        print("\n--- Interrupt Payload (human_approval_gate) ---")
        print(_pretty(interrupts[0]))
        print("\n--- Paused Workflow State Snapshot ---")
        print(_pretty(paused_state))
    finally:
        # Simulate process shutdown by explicitly closing SQLite connection #1.
        conn_phase1.close()

    # Drop references to Phase 1 in-memory graph and checkpointer objects.
    del graph_phase1
    del saver_phase1

    persisted_rows = _count_checkpoints(resolved_db, run_thread_id)
    _banner("SIMULATED PROCESS RESTART: SQLITE CONNECTION #1 CLOSED")
    print(f"Connection #1 closed cleanly. Persisted checkpoints in {resolved_db.name}: {persisted_rows}")

    # ------------------------------------------------------------------
    # PHASE 2: Open fresh SqliteSaver #2, verify recovered state, resume
    # ------------------------------------------------------------------
    _banner("PHASE 2: REOPEN FRESH SQLITESAVER CONNECTION & RECOVER DURABLE STATE")
    conn_phase2 = sqlite3.connect(str(resolved_db), check_same_thread=False)
    try:
        saver_phase2 = SqliteSaver(conn_phase2)
        saver_phase2.setup()
        graph_phase2 = compile_remediation_graph(checkpointer=saver_phase2)

        recovered_snapshot = graph_phase2.get_state(config)
        recovered_state = dict(recovered_snapshot.values)
        recovered_next = list(recovered_snapshot.next)

        print("Recovered checkpoint from fresh SqliteSaver connection:")
        print(
            _pretty(
                {
                    "thread_id": run_thread_id,
                    "recovered_next_nodes": recovered_next,
                    "asset_id": recovered_state.get("asset_id"),
                    "alarm_id": recovered_state.get("alarm", {}).get("alarm_id"),
                    "risk_level": recovered_state.get("risk_level"),
                    "execution_status": recovered_state.get("execution_status"),
                    "recovered_audit_entries": len(recovered_state.get("audit_trail", [])),
                }
            )
        )

        if recovered_next != ["human_approval_gate"]:
            raise RuntimeError(
                f"Expected recovered next node ['human_approval_gate'], got {recovered_next}"
            )

        _banner("PHASE 3: RESUME WORKFLOW WITH OPERATOR APPROVAL COMMAND")
        print("Submitting Command(resume=...):")
        print(_pretty(OPERATOR_RESUME_PAYLOAD))

        final_result = graph_phase2.invoke(
            Command(resume=OPERATOR_RESUME_PAYLOAD),
            config=config,
        )
        final_snapshot = graph_phase2.get_state(config)
        final_state = dict(final_result)
        final_next = list(final_snapshot.next)
    finally:
        conn_phase2.close()

    final_audit_trail = list(final_state.get("audit_trail", []))
    append_only_verified = final_audit_trail[: len(paused_audit_trail)] == paused_audit_trail

    _banner("PHASE 4: FINAL EXECUTION SUMMARY & APPEND-ONLY AUDIT TRAIL")
    print(
        _pretty(
            {
                "thread_id": run_thread_id,
                "next_nodes": final_next,
                "execution_status": final_state.get("execution_status"),
                "operator_decision": final_state.get("operator_decision"),
                "operator_id": final_state.get("operator_id"),
                "operator_notes": final_state.get("operator_notes"),
                "append_only_prefix_verified": append_only_verified,
                "execution_actions": final_state.get("execution_actions", []),
            }
        )
    )

    print("\n--- FINAL APPEND-ONLY AUDIT TRAIL ---")
    print(_pretty(final_audit_trail))

    return final_state


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    run_demo()


if __name__ == "__main__":
    main()
