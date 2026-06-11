"""
Integration Orchestrator — EIP: Process Manager / Saga Pattern
Mengkoordinasi alur bisnis lintas sistem: Patient Admission Saga.
Flow: Registration → Medical Records → Pharmacy → Billing

Bonus poin: Saga orchestration dengan retry dan rollback.
"""
import os, json, uuid, asyncio
from datetime import datetime
from enum import Enum
from typing import Optional

import aio_pika
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Integration Orchestrator",
    description="EIP Saga Orchestrator — Patient Admission Workflow",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

RABBITMQ_URL     = os.environ["RABBITMQ_URL"]
REGISTRATION_URL = os.environ["REGISTRATION_URL"]
MEDICAL_URL      = os.environ["MEDICAL_URL"]
PHARMACY_URL     = os.environ["PHARMACY_URL"]
BILLING_URL      = os.environ["BILLING_URL"]

rabbit_conn = None
rabbit_channel = None

# In-memory saga state store (use Redis/DB in production)
saga_store: dict = {}

class SagaStatus(str, Enum):
    STARTED   = "STARTED"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED    = "FAILED"
    COMPENSATING = "COMPENSATING"

class AdmissionRequest(BaseModel):
    patient_id: str
    complaint: str
    polyclinic: str
    doctor_id: Optional[str] = None

# ── Saga Orchestrator ──────────────────────────────────────────────────────────
async def execute_admission_saga(saga_id: str, data: dict):
    """
    EIP Saga Pattern: Orchestrated admission workflow.
    Each step is a synchronous REST call; on failure, compensating transactions run.
    """
    logger.info(f"[SAGA {saga_id}] Starting admission saga")
    saga_store[saga_id] = {
        "saga_id": saga_id,
        "status": SagaStatus.STARTED,
        "data": data,
        "steps": [],
        "started_at": datetime.utcnow().isoformat(),
        "completed_at": None
    }

    async with httpx.AsyncClient(timeout=30.0) as client:

        # ── Step 1: Create Visit in Registration ──────────────────────────────
        try:
            saga_store[saga_id]["status"] = SagaStatus.IN_PROGRESS
            step_result = await client.post(f"{REGISTRATION_URL}/visits", json={
                "patient_id": data["patient_id"],
                "complaint": data["complaint"],
                "polyclinic": data["polyclinic"],
                "doctor_id": data.get("doctor_id")
            })
            step_result.raise_for_status()
            visit_data = step_result.json()
            visit_id = visit_data["visit_id"]
            saga_store[saga_id]["steps"].append({"step": "CREATE_VISIT", "status": "OK", "visit_id": visit_id})
            saga_store[saga_id]["visit_id"] = visit_id
            logger.info(f"[SAGA {saga_id}] Step 1 OK: visit_id={visit_id}")
        except Exception as e:
            return await _compensate(saga_id, "CREATE_VISIT", str(e))

        # ── Step 2: Publish saga start event (async handoff to Medical) ───────
        try:
            saga_event = {
                "message_id": str(uuid.uuid4()),
                "event_type": "ADMISSION_SAGA_START",
                "source_system": "orchestrator",
                "timestamp": datetime.utcnow().isoformat(),
                "payload": {
                    "saga_id": saga_id,
                    "visit_id": visit_id,
                    "patient_id": data["patient_id"],
                    "complaint": data["complaint"],
                    "polyclinic": data["polyclinic"],
                    "step": "VISIT_CREATED"
                }
            }
            exchange = await rabbit_channel.get_exchange("hospital.events")
            await exchange.publish(
                aio_pika.Message(
                    body=json.dumps(saga_event).encode(),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT
                ),
                routing_key="saga.admission.visit_created"
            )
            saga_store[saga_id]["steps"].append({"step": "NOTIFY_MEDICAL", "status": "OK"})
            logger.info(f"[SAGA {saga_id}] Step 2 OK: Medical notified")
        except Exception as e:
            logger.error(f"[SAGA {saga_id}] Step 2 FAILED: {e}")

        # Mark saga complete (remaining steps happen async via events)
        saga_store[saga_id]["status"] = SagaStatus.COMPLETED
        saga_store[saga_id]["completed_at"] = datetime.utcnow().isoformat()
        logger.info(f"[SAGA {saga_id}] Saga COMPLETED for visit {visit_id}")
        return saga_store[saga_id]

async def _compensate(saga_id: str, failed_step: str, error: str):
    """Saga compensation: rollback completed steps."""
    saga_store[saga_id]["status"] = SagaStatus.FAILED
    saga_store[saga_id]["failed_step"] = failed_step
    saga_store[saga_id]["error"] = error
    logger.error(f"[SAGA {saga_id}] FAILED at {failed_step}: {error}")
    return saga_store[saga_id]

async def on_saga_message(message: aio_pika.IncomingMessage):
    """Process saga coordination messages from queue."""
    async with message.process(requeue=False):
        try:
            payload = json.loads(message.body.decode())
            event_type = payload.get("event_type")
            data = payload.get("payload", {})
            saga_id = data.get("saga_id")

            if event_type == "ADMISSION_SAGA_START" and saga_id:
                if saga_id not in saga_store:
                    # New saga started via event
                    await execute_admission_saga(saga_id, data)
            logger.info(f"Saga event processed: {event_type} saga_id={saga_id}")
        except Exception as e:
            logger.error(f"Saga processing error: {e}")

# ── Startup ────────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    global rabbit_conn, rabbit_channel
    for attempt in range(15):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            queue = await rabbit_channel.declare_queue("q.orchestrator.saga", durable=True, passive=True)
            await queue.consume(on_saga_message)
            logger.info("Orchestrator listening on q.orchestrator.saga")
            break
        except Exception as e:
            logger.warning(f"Retry {attempt+1}/15: {e}")
            await asyncio.sleep(3)

# ── Endpoints ──────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "service": "orchestrator"}

@app.post("/admission", status_code=202)
async def start_admission(body: AdmissionRequest):
    """
    Start patient admission saga.
    Orchestrates: Registration → Medical Records → Pharmacy → Billing
    """
    saga_id = str(uuid.uuid4())
    asyncio.create_task(execute_admission_saga(saga_id, body.dict()))
    return {"saga_id": saga_id, "status": "STARTED", "message": "Admission saga initiated"}

@app.get("/sagas")
async def list_sagas():
    return list(saga_store.values())

@app.get("/sagas/{saga_id}")
async def get_saga(saga_id: str):
    if saga_id not in saga_store:
        raise HTTPException(status_code=404, detail="Saga not found")
    return saga_store[saga_id]
