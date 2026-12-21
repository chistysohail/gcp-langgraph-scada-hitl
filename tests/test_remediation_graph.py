"""Unit and durable integration tests for agent/remediation_graph.py."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from agent.remediation_graph import (
    DiagnosisPlan,
    ingest_alarm,
    resume_remediation,
    start_remediation,
)


def _stub_planner(
    alarm: dict[str, Any],
    telemetry: dict[str, Any],
    standby_asset_id: str,
) -> DiagnosisPlan:
    """Deterministic stub planner for fast offline unit tests."""
    is_critical = alarm["severity"] == "CRITICAL"
    return DiagnosisPlan(
        root_cause_summary=(
            f"Fault {telemetry['fault_code']} on {telemetry['asset_id']} "
            f"({alarm['code']}={alarm['observed_value']} {alarm['unit']} > "
            f"{alarm['threshold_value']} {alarm['unit']})."
        ),
        risk_level="CRITICAL" if is_critical else "HIGH",
        remediation_plan=[
            f"Verify standby readiness on {standby_asset_id}.",
            f"Perform bumpless load transfer from {telemetry['asset_id']} to {standby_asset_id}.",
            f"Isolate {telemetry['asset_id']} via {telemetry['isolation_breaker']} and valves.",
        ],
        loto_checklist=[
            f"Open and lock breaker {telemetry['isolation_breaker']} with personal padlock.",
            f"Close and chain-lock suction valve {telemetry['suction_valve']}.",
            f"Close discharge valve {telemetry['discharge_valve']} and verify zero-energy bleed.",
        ],
    )


def test_ingest_alarm_pump_and_compressor() -> None:
    pump_out = ingest_alarm({"asset_id": "pump-01"})
    assert pump_out["asset_id"] == "PUMP-01"
    assert pump_out["alarm"]["alarm_id"] == "ALM-1042"
    assert pump_out["telemetry"]["fault_code"] == "E-BRG-04"
    assert pump_out["standby_asset_id"] == "PUMP-02"
    assert pump_out["audit_trail"][0]["event"] == "ALARM_INGESTED"

    comp_out = ingest_alarm({"asset_id": "COMPRESSOR-03"})
    assert comp_out["asset_id"] == "COMPRESSOR-03"
    assert comp_out["alarm"]["alarm_id"] == "ALM-1089"
    assert comp_out["telemetry"]["fault_code"] == "E-DISCH-HI"
    assert comp_out["standby_asset_id"] == "COMPRESSOR-04"
    assert comp_out["audit_trail"][0]["event"] == "ALARM_INGESTED"


def test_ingest_alarm_rejects_unknown_asset() -> None:
    with pytest.raises(ValueError, match="Unsupported asset_id"):
        ingest_alarm({"asset_id": "TURBINE-99"})


def test_durable_approve_flow_persists_in_sqlite_and_executes(tmp_path: Path) -> None:
    db_path = tmp_path / "checkpoints.db"
    thread_id = "incident-pump01-approve"

    # Phase 1: Start workflow and confirm pause at human_approval_gate
    paused = start_remediation(
        asset_id="PUMP-01",
        thread_id=thread_id,
        db_path=db_path,
        planner_fn=_stub_planner,
    )
    assert paused["next_nodes"] == ["human_approval_gate"]
    assert paused["state"]["execution_status"] == "PENDING_APPROVAL"
    assert paused["state"]["risk_level"] == "HIGH"
    assert len(paused["interrupts"]) == 1
    interrupt_payload = paused["interrupts"][0]
    assert interrupt_payload["action_required"] == "OPERATOR_APPROVAL"
    assert interrupt_payload["asset_id"] == "PUMP-01"
    assert interrupt_payload["standby_asset_id"] == "PUMP-02"
    assert len(interrupt_payload["loto_checklist"]) >= 3

    # Verify SQLite checkpoint file was created and contains persisted state for thread_id
    assert db_path.exists()
    with sqlite3.connect(db_path) as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM checkpoints WHERE thread_id = ?",
            (thread_id,),
        ).fetchone()[0]
    assert count >= 2

    # Phase 2: Resume on a fresh SQLite connection using Command(resume=...)
    resumed = resume_remediation(
        thread_id=thread_id,
        decision={
            "decision": "APPROVE",
            "operator_id": "op-bay-a-07",
            "notes": "Confirmed PUMP-02 standby pressure and field LOTO crew ready.",
        },
        db_path=db_path,
        planner_fn=_stub_planner,
    )
    assert resumed["next_nodes"] == []
    assert resumed["interrupts"] == []
    final_state = resumed["state"]
    assert final_state["operator_decision"] == "APPROVE"
    assert final_state["operator_id"] == "op-bay-a-07"
    assert final_state["execution_status"] == "EXECUTED"

    action_names = [a["action"] for a in final_state["execution_actions"]]
    assert "STANDBY_PUMP_TRANSFER" in action_names
    assert "OT_SAFE_ISOLATION" in action_names
    assert "APPLY_LOTO_INHIBIT" in action_names

    events = [e["event"] for e in final_state["audit_trail"]]
    assert events == [
        "ALARM_INGESTED",
        "PLAN_GENERATED",
        "OPERATOR_DECISION_RECORDED",
        "OT_REMEDIATION_EXECUTED",
    ]


def test_durable_reject_flow_aborts_safely(tmp_path: Path) -> None:
    db_path = tmp_path / "checkpoints.db"
    thread_id = "incident-comp03-reject"

    paused = start_remediation(
        asset_id="COMPRESSOR-03",
        thread_id=thread_id,
        db_path=db_path,
        planner_fn=_stub_planner,
    )
    assert paused["next_nodes"] == ["human_approval_gate"]
    assert paused["state"]["risk_level"] == "CRITICAL"

    resumed = resume_remediation(
        thread_id=thread_id,
        decision={
            "decision": "REJECT",
            "operator_id": "op-skid-b-12",
            "notes": "Hold transfer until downstream relief header inspection completes.",
        },
        db_path=db_path,
        planner_fn=_stub_planner,
    )
    assert resumed["next_nodes"] == []
    final_state = resumed["state"]
    assert final_state["operator_decision"] == "REJECT"
    assert final_state["execution_status"] == "ABORTED"
    assert final_state["execution_actions"][0]["action"] == "ABORT_OT_ACTUATION"
    assert final_state["execution_actions"][0]["status"] == "ABORTED_SAFELY"

    events = [e["event"] for e in final_state["audit_trail"]]
    assert events == [
        "ALARM_INGESTED",
        "PLAN_GENERATED",
        "OPERATOR_DECISION_RECORDED",
        "OT_REMEDIATION_ABORTED",
    ]


def test_resume_accepts_operator_and_comment_aliases(tmp_path: Path) -> None:
    db_path = tmp_path / "checkpoints.db"
    thread_id = "incident-operator-comment-alias"

    paused = start_remediation(
        asset_id="PUMP-01",
        thread_id=thread_id,
        db_path=db_path,
        planner_fn=_stub_planner,
    )
    assert paused["next_nodes"] == ["human_approval_gate"]

    resumed = resume_remediation(
        thread_id=thread_id,
        decision={
            "decision": "APPROVE",
            "operator": "Chisty Sohail",
            "comment": "LOTO verified; approved standby transfer to PUMP-02",
        },
        db_path=db_path,
        planner_fn=_stub_planner,
    )
    final_state = resumed["state"]
    assert final_state["operator_decision"] == "APPROVE"
    assert final_state["operator_id"] == "Chisty Sohail"
    assert (
        final_state["operator_notes"]
        == "LOTO verified; approved standby transfer to PUMP-02"
    )
    assert final_state["execution_status"] == "EXECUTED"


def test_invalid_operator_decision_raises_value_error(tmp_path: Path) -> None:
    db_path = tmp_path / "checkpoints.db"
    thread_id = "incident-invalid-decision"

    start_remediation(
        asset_id="PUMP-01",
        thread_id=thread_id,
        db_path=db_path,
        planner_fn=_stub_planner,
    )

    with pytest.raises(ValueError, match="Invalid operator decision"):
        resume_remediation(
            thread_id=thread_id,
            decision="MAYBE",
            db_path=db_path,
            planner_fn=_stub_planner,
        )


@pytest.mark.skipif(
    not os.getenv("GOOGLE_API_KEY"),
    reason="GOOGLE_API_KEY not configured for live Gemini verification",
)
def test_live_gemini_diagnose_interrupt_and_resume(tmp_path: Path) -> None:
    """End-to-end verification against live Gemini (gemini-3.5-flash-lite) + SqliteSaver."""
    db_path = tmp_path / "checkpoints.db"
    thread_id = "live-gemini-pump01"

    paused = start_remediation(
        asset_id="PUMP-01",
        thread_id=thread_id,
        db_path=db_path,
    )
    assert paused["next_nodes"] == ["human_approval_gate"]
    assert paused["state"]["risk_level"] in {"LOW", "MEDIUM", "HIGH", "CRITICAL"}
    assert len(paused["state"]["remediation_plan"]) >= 2
    assert len(paused["state"]["loto_checklist"]) >= 3
    assert len(paused["interrupts"]) == 1

    resumed = resume_remediation(
        thread_id=thread_id,
        decision={
            "decision": "APPROVE",
            "operator_id": "live-test-operator",
            "notes": "Verified Gemini-generated LOTO checklist.",
        },
        db_path=db_path,
    )
    assert resumed["next_nodes"] == []
    assert resumed["state"]["execution_status"] == "EXECUTED"
    assert [e["event"] for e in resumed["state"]["audit_trail"]] == [
        "ALARM_INGESTED",
        "PLAN_GENERATED",
        "OPERATOR_DECISION_RECORDED",
        "OT_REMEDIATION_EXECUTED",
    ]
