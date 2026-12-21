<img width="1344" height="756" alt="gcp project 6" src="https://github.com/user-attachments/assets/54091910-7926-422c-bae8-d9b42d770954" />

# GCP LangGraph SCADA HITL — Durable OT Remediation Workflow

[![Python 3.12](https://img.shields.io/badge/Python-3.12-blue.svg)](https://www.python.org/)
[![LangGraph](https://img.shields.io/badge/LangGraph-Durable%20HITL-orange.svg)](https://github.com/langchain-ai/langgraph)
[![Gemini](https://img.shields.io/badge/Gemini-3.5%20Flash%20Lite-4285F4.svg)](https://ai.google.dev/)
[![Tests](https://img.shields.io/badge/pytest-7%2F7%20passing-brightgreen.svg)](docs/evidence/pytest_workflow.log)
[![Infrastructure Cost](https://img.shields.io/badge/Cloud%20Cost-%240.00-success.svg)](#000-testing--infrastructure-cost-breakdown)

A production-style **Human-in-the-Loop (HITL)** industrial SCADA/OT incident remediation workflow built with **LangGraph**, **SQLite (`SqliteSaver`) durable checkpointing**, and **Google Gemini (`gemini-3.5-flash-lite`)** structured outputs.

When a critical industrial alarm fires (e.g., `ALM-1042` high drive-end bearing vibration on `PUMP-01`, or `ALM-1089` high-high discharge pressure on `COMPRESSOR-03`), the agent diagnoses telemetry and generates a structured OSHA 1910.147 Lockout/Tagout (LOTO) & standby-transfer plan—then **hard-pauses execution via `interrupt()`** and persists full state to SQLite. Even across complete process restarts or operator shift handovers, the workflow recovers cleanly from disk and executes (or safely aborts) only after explicit human sign-off via `Command(resume=...)`, producing an immutable, append-only `audit_trail`.

---

## Everyday Analogy: University Chemistry Lab Safety Sign-Off

Think of this workflow like a **high-hazard University Chemistry Lab protocol where a researcher cannot run a procedure without a supervising professor's written safety sign-off**:

1. **Lab Sensor Alert (`ingest_alarm`)**: A bench monitor flags dangerous vibration (`9.4 mm/s` vs. the `7.1 mm/s` ISO limit) and rising temperature (`84.6 °C`) on `PUMP-01` (`ALM-1042`).
2. **Graduate Researcher (`diagnose_and_plan` | Gemini 3.5 Flash-Lite)**: The researcher analyzes the telemetry, diagnoses drive-end bearing degradation, and drafts a structured 4-step standby transfer to `PUMP-02` along with a 5-item OSHA Lockout/Tagout (LOTO) safety checklist.
3. **Supervising Professor's Signature (`human_approval_gate` + `interrupt()`)**: The workflow hard-pauses execution and writes its exact state to SQLite (`checkpoints.db`). The system can never touch live breakers or valves without human sign-off—and because the safety binder is persisted on disk, the pending approval survives overnight restarts or shift handovers intact.
4. **Verified Experiment (`Command(resume=...)` -> `execute_or_abort`)**:
   - **APPROVE**: Once the professor signs off, the system executes the safe switchover to `PUMP-02`, isolates `PUMP-01`, and records every action in an immutable `audit_trail`.
   - **REJECT**: The procedure aborts cleanly with zero PLC writes, leaves the equipment untouched under manual control, and logs the veto to the immutable `audit_trail`.

### Why Agentic AI + Durable HITL Instead of Traditional if/else Scripts

- **Multi-Signal Diagnosis Over Brittle Thresholds**: Static `if/else` rules can trip a single alarm limit, but real industrial incidents combine vibration, temperature, flow, and asset topology. Using Gemini with schema-validated structured outputs synthesizes noisy telemetry into a root-cause hypothesis, risk rating, and asset-specific LOTO checklist rather than maintaining hundreds of fragile hardcoded playbooks.
- **Hard Execution Interlocks Instead of Blind Automation**: An LLM alone should never write directly to PLCs or switchgear, and a naive script running in memory loses its place if the process crashes while waiting for an operator. LangGraph `interrupt()` backed by SQLite (`checkpoints.db`) enforces a deterministic approval barrier that survives restarts, shift handovers, and network blips.
- **Compliance & Auditability by Design**: Unlike ad-hoc automation scripts, every state transition—alarm ingestion, AI-generated plan, human operator identity/rationale, and executed (or aborted) OT action—is preserved in an append-only `audit_trail` suitable for OSHA LOTO and post-incident reviews.

---

## Durable State-Machine Architecture

The 4-node LangGraph state machine persists every state transition into SQLite (`checkpoints.db`). The `human_approval_gate` node halts execution with LangGraph `interrupt()`, allowing the Python process and SQLite connection to terminate completely before a fresh process/connection reloads the checkpoint by `thread_id` and resumes with `Command(resume=...)`.

```mermaid
stateDiagram-v2
    [*] --> ingest_alarm: invoke(asset_id, thread_id)

    state "1. ingest_alarm" as ingest_alarm
    state "2. diagnose_and_plan (Gemini Structured Output)" as diagnose_and_plan
    state "3. human_approval_gate (LangGraph interrupt)" as human_approval_gate

    ingest_alarm --> diagnose_and_plan: Alarm + PLC telemetry loaded\n[audit: ALARM_INGESTED]
    diagnose_and_plan --> human_approval_gate: DiagnosisPlan + LOTO checklist\nstatus = PENDING_APPROVAL\n[audit: PLAN_GENERATED]

    state "Durable SQLite Pause (checkpoints.db)" as DurablePause {
        state "Checkpoint Persisted via SqliteSaver" as CheckpointSaved
        state "Process Shutdown / Connection #1 Closed" as ProcessRestart
        state "Fresh Process / SqliteSaver #2 Recovery" as FreshRecovery

        CheckpointSaved --> ProcessRestart: interrupt(approval_request)\nnext = human_approval_gate
        ProcessRestart --> FreshRecovery: Reopen checkpoints.db\nget_state(thread_id)
    }

    human_approval_gate --> CheckpointSaved: Hard pause before OT writes
    FreshRecovery --> human_approval_gate: Command(resume={decision, operator, comment})

    state "4. execute_or_abort" as execute_or_abort
    state "OT Safe Isolation & Standby Transfer" as Executed
    state "Safe Abort & Supervisor Escalation" as Aborted

    human_approval_gate --> execute_or_abort: Decision validated\n[audit: OPERATOR_DECISION_RECORDED]
    execute_or_abort --> Executed: decision == APPROVE\nstatus = EXECUTED\n[audit: OT_REMEDIATION_EXECUTED]
    execute_or_abort --> Aborted: decision == REJECT\nstatus = ABORTED (0 PLC writes)\n[audit: OT_REMEDIATION_ABORTED]

    Executed --> [*]
    Aborted --> [*]
```

---

## Repository Structure

```text
gcp-langgraph-scada-hitl/
├── agent/
│   ├── __init__.py                 # Package exports
│   ├── remediation_graph.py        # 4-node LangGraph StateGraph, Gemini DiagnosisPlan, SqliteSaver & CLI
│   └── run_demo.py                 # End-to-end ALM-1042 / PUMP-01 pause -> restart -> resume demo
├── tests/
│   ├── __init__.py
│   └── test_remediation_graph.py   # 7 pytest unit + durable SQLite + live Gemini integration tests
├── docs/
│   ├── INTERVIEW_NOTES.md          # Architecture trade-offs, IAM/Secret Manager security & failure modes
│   └── evidence/
│       ├── pytest_workflow.log     # Verified 7/7 pytest execution output
│       └── e2e_hitl_run.log        # Verified live ALM-1042 pause -> restart -> resume trace
├── .env.example                    # Non-secret environment template
├── .gitignore                      # Ignores .env, *.db, *.db-shm, *.db-wal, checkpoints.db*
└── README.md
```

---

## Local Setup & Run Commands

### 1. Prerequisites & Environment Configuration

Activate the Python virtual environment and configure your Gemini API key in `.env` (`.env` and `*.db` are strictly ignored by Git):

```bash
cd ~/projects/gcp-langgraph-scada-hitl
source ~/venv/bin/activate

cp .env.example .env
# Edit .env and set GOOGLE_API_KEY=<your-gemini-api-key>
# Optional overrides:
#   GEMINI_MODEL=gemini-3.5-flash-lite
#   CHECKPOINT_DB_PATH=checkpoints.db
```

### 2. Run the Full Test Suite (`pytest`)

Runs 6 deterministic offline unit/durable-SQLite tests plus 1 live Gemini end-to-end test (auto-skipped if `GOOGLE_API_KEY` is unset):

```bash
source ~/venv/bin/activate
pytest -v
```

### 3. Run the End-to-End Durable Restart Demo (`ALM-1042` / `PUMP-01`)

Executes Phase 1 (ingest + live Gemini plan + `interrupt()`), explicitly closes SQLite connection #1 and deletes in-memory graph objects to simulate a process restart, reopens a fresh `SqliteSaver` connection in Phase 2, submits `Command(resume=...)` in Phase 3, and verifies the append-only `audit_trail` in Phase 4:

```bash
source ~/venv/bin/activate
python3 agent/run_demo.py
```

### 4. Run Across Separate OS Processes via the CLI

You can also exercise real cross-process persistence directly using `agent/remediation_graph.py`:

```bash
source ~/venv/bin/activate

# Process 1: Start workflow and pause at human_approval_gate
python3 agent/remediation_graph.py start \
  --asset PUMP-01 \
  --thread-id incident-alm-1042-cli

# Process 2 (after Process 1 has exited): Approve or Reject from SQLite checkpoint
python3 agent/remediation_graph.py resume \
  --thread-id incident-alm-1042-cli \
  --decision APPROVE \
  --operator-id "shift-op-01" \
  --notes "LOTO verified; approved standby transfer to PUMP-02"
```

Supported assets: `PUMP-01` (standby `PUMP-02`, alarm `ALM-1042`) and `COMPRESSOR-03` (standby `COMPRESSOR-04`, alarm `ALM-1089`).

---

## Verified Evidence Outputs

All test and live execution traces are captured verbatim in [`docs/evidence/`](docs/evidence/).

### 1. Pytest Verification ([`docs/evidence/pytest_workflow.log`](docs/evidence/pytest_workflow.log))

All **7/7 tests passed in 3.55s**, covering alarm ingestion, invalid asset rejection, durable SQLite approve/reject flows, operator payload alias normalization, invalid decision validation, and a live Gemini `gemini-3.5-flash-lite` interrupt-and-resume cycle:

```text
platform linux -- Python 3.12.3, pytest-9.2.0, pluggy-1.7.0 -- /home/db/venv/bin/python3
collecting ... collected 7 items

tests/test_remediation_graph.py::test_ingest_alarm_pump_and_compressor PASSED [ 14%]
tests/test_remediation_graph.py::test_ingest_alarm_rejects_unknown_asset PASSED [ 28%]
tests/test_remediation_graph.py::test_durable_approve_flow_persists_in_sqlite_and_executes PASSED [ 42%]
tests/test_remediation_graph.py::test_durable_reject_flow_aborts_safely PASSED [ 57%]
tests/test_remediation_graph.py::test_resume_accepts_operator_and_comment_aliases PASSED [ 71%]
tests/test_remediation_graph.py::test_invalid_operator_decision_raises_value_error PASSED [ 85%]
tests/test_remediation_graph.py::test_live_gemini_diagnose_interrupt_and_resume PASSED [100%]

============================== 7 passed in 3.55s ===============================
```

### 2. End-to-End Durable HITL Trace ([`docs/evidence/e2e_hitl_run.log`](docs/evidence/e2e_hitl_run.log))

Verified live run for thread `scada-alm-1042-pump-01-20261221T060544Z` (`PUMP-01` / `ALM-1042`):

- **Phase 1 (Ingest -> Gemini Plan -> Interrupt)**:
  - `POST https://generativelanguage.googleapis.com/v1/models/gemini-3.5-flash-lite:generateContent "HTTP/1.1 200 OK"`
  - Generated `risk=HIGH`, `4` remediation steps, `6` OSHA 1910.147 LOTO checklist items referencing breaker `MCC-BAY-A-BKR-01` and valves `MOV-CW-101A` / `MOV-CW-102A`.
  - Paused with `Next Node(s): ['human_approval_gate']`, `Execution Status: PENDING_APPROVAL`, `Interrupt Count: 1`.
- **Simulated Process Restart**:
  - `Connection #1 closed cleanly. Persisted checkpoints in checkpoints.db: 4`
- **Phase 2 (Fresh `SqliteSaver` Recovery)**:
  - Reopened `checkpoints.db` on a new connection and recovered `recovered_next_nodes: ["human_approval_gate"]`, `alarm_id: "ALM-1042"`, `risk_level: "HIGH"`, `recovered_audit_entries: 2`.
- **Phase 3 & 4 (`Command(resume=...)` -> Execution & Append-Only Audit Trail)**:
  - Submitted `{"decision": "APPROVE", "operator": "Chisty Sohail", "comment": "LOTO verified; approved standby transfer to PUMP-02"}`.
  - Final state: `next_nodes: []`, `execution_status: "EXECUTED"`, `append_only_prefix_verified: true`.
  - Simulated OT actions completed (`SIMULATED_OK`): `VERIFY_STANDBY_INTERLOCKS` (`PUMP-02`) -> `STANDBY_PUMP_TRANSFER` (`PUMP-02`, `215.0 m3/h`) -> `OT_SAFE_ISOLATION` (`PUMP-01`) -> `APPLY_LOTO_INHIBIT` (`PUMP-01`, 6 LOTO items).
  - Final append-only `audit_trail` event sequence:
    1. `ALARM_INGESTED` (`ingest_alarm`)
    2. `PLAN_GENERATED` (`diagnose_and_plan`, model `gemini-3.5-flash-lite`)
    3. `OPERATOR_DECISION_RECORDED` (`human_approval_gate`, `APPROVE` by `Chisty Sohail`)
    4. `OT_REMEDIATION_EXECUTED` (`execute_or_abort`, `simulated: true`)

---

## $0.00 Testing & Infrastructure Cost Breakdown

This project is architected for zero-cost local durable execution and verification without provisioning any billable GCP infrastructure.

| Component | Service / Implementation | Usage During Verification | Cost (USD) |
| :--- | :--- | :--- | :---: |
| **Workflow State & Checkpointing** | Local SQLite (`langgraph-checkpoint-sqlite` / `checkpoints.db`) | 4 checkpoints persisted in E2E trace + `tmp_path` test DBs | **$0.00** |
| **LLM Diagnosis & LOTO Planning** | Google Gemini API (`gemini-3.5-flash-lite`) | 2 live structured-output API calls (free tier quota) | **$0.00** |
| **Orchestration & Test Runtime** | Local Python 3.12 + LangGraph + `pytest` | 7/7 tests in 3.55s + `agent/run_demo.py` | **$0.00** |
| **Cloud Compute / DB / Networking** | Cloud Run / Cloud SQL / GKE / NAT Gateway | **Not provisioned** (0 billable GCP resources created) | **$0.00** |
| **Source Control & Evidence Hosting** | GitHub Public Repository | Git push + `docs/evidence/` logs | **$0.00** |
| **Total** | | | **$0.00** |

### Local Cleanup & Teardown

Because zero billable GCP resources or Terraform stacks are provisioned by this repository, `terraform destroy` is not required. To reset local runtime artifacts:

```bash
rm -f checkpoints.db checkpoints.db-shm checkpoints.db-wal
```

---

## Further Reading

- [`docs/INTERVIEW_NOTES.md`](docs/INTERVIEW_NOTES.md) — Architecture trade-offs (`SqliteSaver` vs Postgres/Cloud SQL, `interrupt()` vs polling), GCP security hardening (IAM, Secret Manager, Workload Identity), and failure/idempotency handling.
