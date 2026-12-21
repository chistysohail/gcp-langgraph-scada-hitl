# Architecture & Interview Notes — GCP LangGraph SCADA HITL

## 1. Architecture Trade-offs

### Durable Checkpointing: `SqliteSaver` vs. Cloud SQL (PostgreSQL) / Firestore
- **Current Implementation (`SqliteSaver`)**: Ideal for edge/plant-floor OT gateways, deterministic unit/integration testing, and $0.00 local verification. Full graph state (`RemediationState`) and interrupt metadata survive process crashes and restarts via `checkpoints.db`.
- **Production Scale-Out Trade-off**: SQLite allows only a single writer at a time and binds durability to local disk. In a multi-replica Cloud Run deployment handling concurrent plant alarms across sites, swap `SqliteSaver` for LangGraph's `PostgresSaver` backed by Cloud SQL (`db-f1-micro` for low-traffic dev/staging or regional HA PostgreSQL for production) so any container replica can resume any `thread_id`.

### Human-in-the-Loop Pattern: LangGraph `interrupt()` vs. External State Polling
- **Why `interrupt()` + `Command(resume=...)`**:
  - Zero compute is held open while waiting minutes or hours for a shift operator to inspect field valves and verify LOTO tags.
  - Resuming replays from the exact interrupted node (`human_approval_gate`) without re-running `ingest_alarm` or spending duplicate LLM tokens in `diagnose_and_plan`.
  - Enforces a strict boundary between probabilistic AI reasoning (`diagnose_and_plan`) and deterministic OT actuation (`execute_or_abort`).

### Structured Outputs & Auditability
- `DiagnosisPlan` (Pydantic schema enforced via `response_schema`) guarantees typed `risk_level`, ordered `remediation_plan`, and minimum 3-item `loto_checklist` before reaching the operator gate.
- `audit_trail` uses `Annotated[list[dict[str, Any]], operator.add]` so LangGraph appends new events monotonically across checkpoints without overwriting earlier records—verified in `agent/run_demo.py` via `append_only_prefix_verified: true`.

---

## 2. Security (IAM, Secret Manager & OT Safety Boundaries)

- **Local Secret Hygiene**: API credentials live exclusively in `.env` (gitignored) and never enter source files, checkpoint logs, or `docs/evidence/`. `.env.example` contains placeholder values only.
- **GCP Production Hardening**:
  - Store `GOOGLE_API_KEY` (or migrate to Vertex AI ADC with no static API keys) in **Google Cloud Secret Manager** and mount it at runtime on a dedicated Cloud Run service account with least-privilege `roles/secretmanager.secretAccessor`.
  - Authenticate operator `Command(resume=...)` API calls through **Identity-Aware Proxy (IAP) / OIDC** with RBAC verifying that the caller holds a certified `OT_SHIFT_OPERATOR` role before recording `operator_id` in the audit trail.
  - **Purdue Model Network Isolation**: Keep LLM inference in the IT/Cloud DMZ; communicate with OT PLCs (`Modbus-TCP` / `OPC-UA`) only through an unidirectional or brokered industrial gateway that validates signed, operator-approved actuation commands.

---

## 3. Failure Handling & Idempotency

- **Transient Gemini API Failures**: `call_gemini_planner` implements bounded exponential-style backoff (up to 4 attempts) specifically for retryable HTTP codes (`429`, `500`, `502`, `503`, `504`), failing fast on permanent client/auth errors (`400`, `401`, `403`).
- **Invalid Inputs & Operator Payloads**:
  - `ingest_alarm` validates asset identifiers against `SCADA_ASSET_CATALOG` and raises `ValueError` for unknown assets.
  - `_normalize_operator_decision` strictly validates resume payloads and raises `ValueError` on ambiguous decisions (e.g., `"MAYBE"`), preventing accidental execution.
- **Fail-Safe Default**: `execute_or_abort` defaults to `REJECT` if `operator_decision` is absent, issuing **0 PLC/SCADA write commands** (`ABORT_OT_ACTUATION`) and escalating to the shift supervisor.
- **Process Crash Mid-Workflow**: Because LangGraph writes a checkpoint after every superstep, a crash after `diagnose_and_plan` or while paused at `human_approval_gate` loses zero state and resumes cleanly using the same `thread_id`. In production OT actuation, PLC write steps should additionally carry idempotency keys (`thread_id` + `step`) to guard against duplicate actuation on network retries.
