"""Durable LangGraph SCADA remediation workflow with Human-in-the-Loop (HITL) approval.

Nodes:
1. ingest_alarm        - Loads SCADA asset alarm & real-time telemetry for PUMP-01 or COMPRESSOR-03.
2. diagnose_and_plan   - Calls Gemini to generate a structured remediation plan, risk level, and LOTO checklist.
3. human_approval_gate - Pauses execution via LangGraph interrupt() for operator Approve/Reject decision.
4. execute_or_abort    - Resumes via Command(resume=...) to execute simulated OT safe-isolation &
                         standby transfer with an audit trail, or abort safely.
"""

from __future__ import annotations

import argparse
import json
import logging
import operator
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated, Any, Callable, Iterator, Literal, TypedDict

from dotenv import load_dotenv
from google import genai
from google.genai import errors as genai_errors
from google.genai import types
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_GEMINI_MODEL = "gemini-3.5-flash-lite"
DEFAULT_CHECKPOINT_DB = PROJECT_ROOT / os.getenv("CHECKPOINT_DB_PATH", "checkpoints.db")


class DiagnosisPlan(BaseModel):
    """Structured Gemini output for SCADA incident remediation and LOTO safety."""

    root_cause_summary: str = Field(
        description="Concise engineering root-cause analysis based on SCADA alarm and telemetry."
    )
    risk_level: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"] = Field(
        description="Operational and personnel safety risk classification."
    )
    remediation_plan: list[str] = Field(
        min_length=2,
        description="Ordered OT remediation steps covering safe isolation and standby equipment transfer.",
    )
    loto_checklist: list[str] = Field(
        min_length=3,
        description="Mandatory Lockout/Tagout (LOTO) verification items prior to maintenance.",
    )


class RemediationState(TypedDict, total=False):
    """Durable workflow state persisted across interrupts in SQLite."""

    asset_id: str
    alarm: dict[str, Any]
    telemetry: dict[str, Any]
    standby_asset_id: str
    diagnosis: str
    risk_level: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    remediation_plan: list[str]
    loto_checklist: list[str]
    operator_decision: Literal["APPROVE", "REJECT"]
    operator_id: str
    operator_notes: str
    execution_status: Literal["PENDING_APPROVAL", "EXECUTED", "ABORTED"]
    execution_actions: list[dict[str, Any]]
    audit_trail: Annotated[list[dict[str, Any]], operator.add]


# Realistic SCADA alarm + telemetry fixtures aligned with industrial OT assets.
SCADA_ASSET_CATALOG: dict[str, dict[str, Any]] = {
    "PUMP-01": {
        "standby_asset_id": "PUMP-02",
        "alarm": {
            "alarm_id": "ALM-1042",
            "asset_id": "PUMP-01",
            "severity": "HIGH",
            "code": "VIB_HI",
            "message": "High drive-end bearing vibration detected on PUMP-01",
            "observed_value": 9.4,
            "threshold_value": 7.1,
            "unit": "mm/s",
            "acknowledged": False,
        },
        "telemetry": {
            "asset_id": "PUMP-01",
            "name": "Primary Cooling Water Pump #1",
            "asset_type": "CentrifugalPump",
            "zone": "Cooling-Bay-A",
            "protocol": "Modbus-TCP",
            "status": "WARNING",
            "temperature_c": 84.6,
            "pressure_bar": 6.2,
            "vibration_mms": 9.4,
            "flow_rate_m3h": 215.0,
            "plc_scan_time_ms": 14,
            "fault_code": "E-BRG-04",
            "isolation_breaker": "MCC-BAY-A-BKR-01",
            "suction_valve": "MOV-CW-101A",
            "discharge_valve": "MOV-CW-102A",
            "diagnostics_notes": [
                "Drive-end bearing temperature elevated above 80 C warning threshold",
                "RMS vibration exceeds ISO 10816 Zone C limit (7.1 mm/s)",
                "Standby pump PUMP-02 verified healthy in AUTO-STANDBY mode",
            ],
        },
    },
    "COMPRESSOR-03": {
        "standby_asset_id": "COMPRESSOR-04",
        "alarm": {
            "alarm_id": "ALM-1089",
            "asset_id": "COMPRESSOR-03",
            "severity": "CRITICAL",
            "code": "PRESS_HIHI",
            "message": "Discharge pressure above HI-HI alarm setpoint on COMPRESSOR-03",
            "observed_value": 18.7,
            "threshold_value": 18.0,
            "unit": "bar",
            "acknowledged": False,
        },
        "telemetry": {
            "asset_id": "COMPRESSOR-03",
            "name": "High-Pressure Gas Compressor #3",
            "asset_type": "ReciprocatingCompressor",
            "zone": "Compression-Skid-B",
            "protocol": "OPC-UA",
            "status": "CRITICAL",
            "temperature_c": 112.3,
            "pressure_bar": 18.7,
            "vibration_mms": 11.8,
            "flow_rate_m3h": 410.5,
            "plc_scan_time_ms": 18,
            "fault_code": "E-DISCH-HI",
            "isolation_breaker": "MCC-SKID-B-BKR-03",
            "suction_valve": "ESD-GC-301",
            "discharge_valve": "ESD-GC-302",
            "diagnostics_notes": [
                "Discharge pressure exceeded 18.0 bar high-high trip warning",
                "Discharge valve sticking suspected based on pressure ripple",
                "Standby unit COMPRESSOR-04 pre-lubed and ready for load transfer",
            ],
        },
    },
}

SUPPORTED_ASSETS: tuple[str, ...] = tuple(SCADA_ASSET_CATALOG.keys())

PlannerFn = Callable[[dict[str, Any], dict[str, Any], str], DiagnosisPlan]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _audit_event(node: str, event: str, details: dict[str, Any]) -> dict[str, Any]:
    return {
        "timestamp_utc": _utc_now_iso(),
        "node": node,
        "event": event,
        "details": details,
    }


def ingest_alarm(state: RemediationState) -> dict[str, Any]:
    """Node 1: Load asset alarm and SCADA telemetry for PUMP-01 or COMPRESSOR-03."""
    raw_asset_id = state.get("asset_id", "")
    normalized_id = raw_asset_id.strip().upper()

    if normalized_id not in SCADA_ASSET_CATALOG:
        raise ValueError(
            f"Unsupported asset_id '{raw_asset_id}'. Supported assets: {', '.join(SUPPORTED_ASSETS)}"
        )

    record = SCADA_ASSET_CATALOG[normalized_id]
    alarm = {**record["alarm"], "triggered_at_utc": _utc_now_iso()}
    telemetry = {
        **record["telemetry"],
        "diagnostics_notes": list(record["telemetry"]["diagnostics_notes"]),
    }
    standby_asset_id = record["standby_asset_id"]

    logger.info(
        "Ingested SCADA alarm %s (%s) for %s [standby=%s]",
        alarm["alarm_id"],
        alarm["code"],
        normalized_id,
        standby_asset_id,
    )

    return {
        "asset_id": normalized_id,
        "alarm": alarm,
        "telemetry": telemetry,
        "standby_asset_id": standby_asset_id,
        "audit_trail": [
            _audit_event(
                node="ingest_alarm",
                event="ALARM_INGESTED",
                details={
                    "asset_id": normalized_id,
                    "alarm_id": alarm["alarm_id"],
                    "alarm_code": alarm["code"],
                    "severity": alarm["severity"],
                    "observed_value": alarm["observed_value"],
                    "threshold_value": alarm["threshold_value"],
                    "unit": alarm["unit"],
                    "standby_asset_id": standby_asset_id,
                },
            )
        ],
    }


def call_gemini_planner(
    alarm: dict[str, Any],
    telemetry: dict[str, Any],
    standby_asset_id: str,
) -> DiagnosisPlan:
    """Invoke Gemini to produce a structured remediation plan, risk level, and LOTO checklist."""
    load_dotenv(PROJECT_ROOT / ".env")
    api_key = os.getenv("GOOGLE_API_KEY")
    if not api_key:
        raise RuntimeError(
            "GOOGLE_API_KEY is not set. Configure it in .env or the environment."
        )

    model_name = os.getenv("GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
    client = genai.Client(api_key=api_key)

    prompt = (
        "You are a Principal OT/SCADA Reliability & Safety Engineer.\n"
        "Analyze the industrial alarm and live PLC telemetry below and produce:\n"
        "1. root_cause_summary: concise technical root-cause analysis.\n"
        "2. risk_level: one of LOW, MEDIUM, HIGH, CRITICAL.\n"
        "3. remediation_plan: ordered, actionable steps including safe OT isolation and "
        f"controlled transfer to standby asset {standby_asset_id}.\n"
        "4. loto_checklist: concrete Lockout/Tagout (OSHA 1910.147) verification steps referencing "
        "the asset's isolation breaker and suction/discharge valves.\n\n"
        f"ALARM:\n{json.dumps(alarm, indent=2)}\n\n"
        f"TELEMETRY:\n{json.dumps(telemetry, indent=2)}\n"
    )

    last_err: Exception | None = None
    response = None
    for attempt in range(1, 5):
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=DiagnosisPlan,
                    temperature=0.2,
                ),
            )
            break
        except genai_errors.APIError as exc:
            last_err = exc
            if exc.code in {429, 500, 502, 503, 504} and attempt < 4:
                backoff_s = 1.5 * attempt
                logger.warning(
                    "Transient Gemini API error (%s) on attempt %d/4; retrying in %.1fs",
                    exc.code,
                    attempt,
                    backoff_s,
                )
                time.sleep(backoff_s)
                continue
            raise

    if response is None:
        raise RuntimeError(f"Gemini request failed after retries: {last_err}")

    if response.parsed is not None:
        if isinstance(response.parsed, DiagnosisPlan):
            return response.parsed
        return DiagnosisPlan.model_validate(response.parsed)

    if not response.text:
        raise RuntimeError("Gemini returned an empty response while generating DiagnosisPlan.")

    return DiagnosisPlan.model_validate_json(response.text)


def diagnose_and_plan(
    state: RemediationState,
    *,
    planner_fn: PlannerFn | None = None,
) -> dict[str, Any]:
    """Node 2: Call Gemini to generate structured remediation plan, risk level, and LOTO checklist."""
    planner = planner_fn or call_gemini_planner
    plan = planner(
        state["alarm"],
        state["telemetry"],
        state["standby_asset_id"],
    )

    model_used = (
        os.getenv("GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
        if planner_fn is None
        else getattr(planner_fn, "__name__", "custom_planner")
    )

    logger.info(
        "Generated remediation plan for %s [risk=%s, steps=%d, loto=%d]",
        state["asset_id"],
        plan.risk_level,
        len(plan.remediation_plan),
        len(plan.loto_checklist),
    )

    return {
        "diagnosis": plan.root_cause_summary,
        "risk_level": plan.risk_level,
        "remediation_plan": plan.remediation_plan,
        "loto_checklist": plan.loto_checklist,
        "execution_status": "PENDING_APPROVAL",
        "audit_trail": [
            _audit_event(
                node="diagnose_and_plan",
                event="PLAN_GENERATED",
                details={
                    "asset_id": state["asset_id"],
                    "model": model_used,
                    "risk_level": plan.risk_level,
                    "remediation_step_count": len(plan.remediation_plan),
                    "loto_item_count": len(plan.loto_checklist),
                },
            )
        ],
    }


def _normalize_operator_decision(
    resume_value: Any,
) -> tuple[Literal["APPROVE", "REJECT"], str, str]:
    """Normalize operator resume payload into (decision, operator_id, operator_notes)."""
    operator_id = "scada-operator"
    operator_notes = ""

    if isinstance(resume_value, str):
        raw_decision = resume_value.strip().upper()
    elif isinstance(resume_value, dict):
        operator_id = str(
            resume_value.get("operator_id")
            or resume_value.get("operator")
            or operator_id
        )
        operator_notes = str(
            resume_value.get("notes")
            or resume_value.get("comment")
            or resume_value.get("reason")
            or ""
        )
        if "decision" in resume_value and resume_value["decision"] is not None:
            raw_decision = str(resume_value["decision"]).strip().upper()
        elif "approved" in resume_value:
            raw_decision = "APPROVE" if bool(resume_value["approved"]) else "REJECT"
        else:
            raise ValueError(
                "Resume payload dict must contain 'decision' ('APPROVE'/'REJECT') or 'approved' (bool)."
            )
    else:
        raise ValueError(
            "Resume payload must be 'APPROVE'/'REJECT' or a dict with 'decision'/'approved'."
        )

    approve_aliases = {"APPROVE", "APPROVED", "YES", "Y"}
    reject_aliases = {"REJECT", "REJECTED", "ABORT", "NO", "N"}

    if raw_decision in approve_aliases:
        return "APPROVE", operator_id, operator_notes
    if raw_decision in reject_aliases:
        return "REJECT", operator_id, operator_notes

    raise ValueError(
        f"Invalid operator decision '{raw_decision}'. Expected APPROVE or REJECT."
    )


def human_approval_gate(state: RemediationState) -> dict[str, Any]:
    """Node 3: Pause workflow with LangGraph interrupt() for human operator Approve/Reject."""
    approval_request = {
        "action_required": "OPERATOR_APPROVAL",
        "prompt": (
            f"Operator approval required before OT actuation on {state['asset_id']} "
            f"(standby transfer to {state['standby_asset_id']}). Reply APPROVE or REJECT."
        ),
        "asset_id": state["asset_id"],
        "standby_asset_id": state["standby_asset_id"],
        "alarm_id": state["alarm"]["alarm_id"],
        "risk_level": state["risk_level"],
        "diagnosis": state["diagnosis"],
        "remediation_plan": state["remediation_plan"],
        "loto_checklist": state["loto_checklist"],
        "allowed_decisions": ["APPROVE", "REJECT"],
    }

    resume_payload = interrupt(approval_request)
    decision, operator_id, operator_notes = _normalize_operator_decision(resume_payload)

    logger.info(
        "Operator %s submitted decision=%s for %s",
        operator_id,
        decision,
        state["asset_id"],
    )

    return {
        "operator_decision": decision,
        "operator_id": operator_id,
        "operator_notes": operator_notes,
        "audit_trail": [
            _audit_event(
                node="human_approval_gate",
                event="OPERATOR_DECISION_RECORDED",
                details={
                    "asset_id": state["asset_id"],
                    "decision": decision,
                    "operator_id": operator_id,
                    "operator_notes": operator_notes,
                },
            )
        ],
    }


def execute_or_abort(state: RemediationState) -> dict[str, Any]:
    """Node 4: Execute simulated OT safe-isolation & standby transfer, or abort safely."""
    asset_id = state["asset_id"]
    standby_id = state["standby_asset_id"]
    telemetry = state["telemetry"]
    decision = state.get("operator_decision", "REJECT")
    operator_id = state.get("operator_id", "scada-operator")

    if decision == "APPROVE":
        actions = [
            {
                "step": 1,
                "action": "VERIFY_STANDBY_INTERLOCKS",
                "target": standby_id,
                "protocol": telemetry["protocol"],
                "status": "SIMULATED_OK",
                "detail": f"Verified {standby_id} permissive interlocks, lube pressure, and AUTO-STANDBY readiness.",
            },
            {
                "step": 2,
                "action": "STANDBY_PUMP_TRANSFER",
                "target": standby_id,
                "protocol": telemetry["protocol"],
                "status": "SIMULATED_OK",
                "detail": (
                    f"Initiated bumpless load transfer from {asset_id} to standby unit {standby_id}; "
                    f"header flow stabilized at {telemetry['flow_rate_m3h']} m3/h."
                ),
            },
            {
                "step": 3,
                "action": "OT_SAFE_ISOLATION",
                "target": asset_id,
                "protocol": telemetry["protocol"],
                "status": "SIMULATED_OK",
                "detail": (
                    f"Ramped down {asset_id}, opened breaker {telemetry['isolation_breaker']}, "
                    f"closed suction valve {telemetry['suction_valve']} and discharge valve "
                    f"{telemetry['discharge_valve']}, verified zero-energy bleed."
                ),
            },
            {
                "step": 4,
                "action": "APPLY_LOTO_INHIBIT",
                "target": asset_id,
                "protocol": telemetry["protocol"],
                "status": "SIMULATED_OK",
                "detail": (
                    f"Applied PLC LOTO inhibit tag on {asset_id} ({len(state.get('loto_checklist', []))} "
                    f"LOTO checklist items logged) authorized by {operator_id}."
                ),
            },
        ]

        logger.info(
            "Executed simulated OT safe-isolation on %s and standby transfer to %s",
            asset_id,
            standby_id,
        )

        return {
            "execution_status": "EXECUTED",
            "execution_actions": actions,
            "audit_trail": [
                _audit_event(
                    node="execute_or_abort",
                    event="OT_REMEDIATION_EXECUTED",
                    details={
                        "asset_id": asset_id,
                        "standby_asset_id": standby_id,
                        "operator_id": operator_id,
                        "actions_executed": [a["action"] for a in actions],
                        "simulated": True,
                    },
                )
            ],
        }

    abort_actions = [
        {
            "step": 1,
            "action": "ABORT_OT_ACTUATION",
            "target": asset_id,
            "protocol": telemetry["protocol"],
            "status": "ABORTED_SAFELY",
            "detail": (
                f"Operator {operator_id} rejected automated remediation for {asset_id}. "
                "Zero PLC/SCADA write commands issued; asset remains under manual supervision."
            ),
        },
        {
            "step": 2,
            "action": "ESCALATE_TO_SHIFT_SUPERVISOR",
            "target": asset_id,
            "protocol": "SCADA-HMI",
            "status": "LOGGED",
            "detail": (
                f"Alarm {state['alarm']['alarm_id']} escalated to shift supervisor with "
                f"operator notes: {state.get('operator_notes') or 'None provided'}."
            ),
        },
    ]

    logger.info("Aborted OT remediation safely for %s (operator=%s)", asset_id, operator_id)

    return {
        "execution_status": "ABORTED",
        "execution_actions": abort_actions,
        "audit_trail": [
            _audit_event(
                node="execute_or_abort",
                event="OT_REMEDIATION_ABORTED",
                details={
                    "asset_id": asset_id,
                    "operator_id": operator_id,
                    "operator_notes": state.get("operator_notes", ""),
                    "plc_writes_issued": 0,
                },
            )
        ],
    }


def build_workflow_builder(planner_fn: PlannerFn | None = None) -> StateGraph:
    """Construct the 4-node SCADA HITL remediation StateGraph."""
    builder = StateGraph(RemediationState)

    def _diagnose_node(state: RemediationState) -> dict[str, Any]:
        return diagnose_and_plan(state, planner_fn=planner_fn)

    builder.add_node("ingest_alarm", ingest_alarm)
    builder.add_node("diagnose_and_plan", _diagnose_node)
    builder.add_node("human_approval_gate", human_approval_gate)
    builder.add_node("execute_or_abort", execute_or_abort)

    builder.add_edge(START, "ingest_alarm")
    builder.add_edge("ingest_alarm", "diagnose_and_plan")
    builder.add_edge("diagnose_and_plan", "human_approval_gate")
    builder.add_edge("human_approval_gate", "execute_or_abort")
    builder.add_edge("execute_or_abort", END)

    return builder


def compile_remediation_graph(
    checkpointer: BaseCheckpointSaver,
    planner_fn: PlannerFn | None = None,
):
    """Compile the remediation graph with a durable checkpointer."""
    return build_workflow_builder(planner_fn=planner_fn).compile(checkpointer=checkpointer)


@contextmanager
def open_remediation_graph(
    db_path: str | Path | None = None,
    planner_fn: PlannerFn | None = None,
) -> Iterator[tuple[Any, SqliteSaver]]:
    """Open a SQLite-backed SqliteSaver (checkpoints.db) and yield the compiled graph."""
    resolved_path = Path(db_path) if db_path is not None else DEFAULT_CHECKPOINT_DB
    resolved_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(resolved_path), check_same_thread=False)
    try:
        checkpointer = SqliteSaver(conn)
        checkpointer.setup()
        graph = compile_remediation_graph(checkpointer=checkpointer, planner_fn=planner_fn)
        yield graph, checkpointer
    finally:
        conn.close()


def start_remediation(
    asset_id: str,
    thread_id: str,
    db_path: str | Path | None = None,
    planner_fn: PlannerFn | None = None,
) -> dict[str, Any]:
    """Start a remediation workflow thread until it pauses at human_approval_gate."""
    config = {"configurable": {"thread_id": thread_id}}
    with open_remediation_graph(db_path=db_path, planner_fn=planner_fn) as (graph, _):
        result = graph.invoke({"asset_id": asset_id}, config=config)
        snapshot = graph.get_state(config)
        interrupts = [item.value for item in result.get("__interrupt__", [])]
        return {
            "thread_id": thread_id,
            "state": dict(snapshot.values),
            "next_nodes": list(snapshot.next),
            "interrupts": interrupts,
        }


def resume_remediation(
    thread_id: str,
    decision: str | dict[str, Any],
    db_path: str | Path | None = None,
    planner_fn: PlannerFn | None = None,
) -> dict[str, Any]:
    """Resume a paused remediation thread from SQLite using Command(resume=...)."""
    config = {"configurable": {"thread_id": thread_id}}
    with open_remediation_graph(db_path=db_path, planner_fn=planner_fn) as (graph, _):
        result = graph.invoke(Command(resume=decision), config=config)
        snapshot = graph.get_state(config)
        return {
            "thread_id": thread_id,
            "state": dict(result),
            "next_nodes": list(snapshot.next),
            "interrupts": [item.value for item in result.get("__interrupt__", [])],
        }


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run or resume the durable LangGraph SCADA HITL remediation workflow."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    start_cmd = sub.add_parser("start", help="Ingest alarm, plan with Gemini, and pause for approval.")
    start_cmd.add_argument("--asset", default="PUMP-01", choices=SUPPORTED_ASSETS)
    start_cmd.add_argument("--thread-id", required=True)
    start_cmd.add_argument("--db-path", default=str(DEFAULT_CHECKPOINT_DB))

    resume_cmd = sub.add_parser("resume", help="Resume a paused workflow with APPROVE or REJECT.")
    resume_cmd.add_argument("--thread-id", required=True)
    resume_cmd.add_argument("--decision", required=True, choices=["APPROVE", "REJECT"])
    resume_cmd.add_argument("--operator-id", default="shift-op-01")
    resume_cmd.add_argument("--notes", default="")
    resume_cmd.add_argument("--db-path", default=str(DEFAULT_CHECKPOINT_DB))

    return parser


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = _build_cli_parser().parse_args()

    if args.command == "start":
        output = start_remediation(
            asset_id=args.asset,
            thread_id=args.thread_id,
            db_path=args.db_path,
        )
    else:
        output = resume_remediation(
            thread_id=args.thread_id,
            decision={
                "decision": args.decision,
                "operator_id": args.operator_id,
                "notes": args.notes,
            },
            db_path=args.db_path,
        )

    print(json.dumps(output, indent=2, default=str))


if __name__ == "__main__":
    main()
