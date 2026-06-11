"""
Registration Service — REST/JSON format
Sistem pendaftaran pasien rumah sakit.
EIP Role: Message Endpoint (Producer) — publish event ke RabbitMQ
"""
import os, json, uuid, asyncio
from datetime import date, datetime
from typing import Optional

import aio_pika
import asyncpg
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Registration Service",
    description="Hospital Patient Registration — JSON/REST",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error(f"Unhandled exception on {request.method} {request.url.path}: {type(exc).__name__}: {exc}", exc_info=True)
    return JSONResponse(status_code=500, content={"detail": f"{type(exc).__name__}: {str(exc)}"})

# ── Config ────────────────────────────────────────────────────────────────────
DB_DSN = (
    f"postgresql://{os.environ['DB_USER']}:{os.environ['DB_PASSWORD']}"
    f"@{os.environ['DB_HOST']}:{os.environ['DB_PORT']}/{os.environ['DB_NAME']}"
)
RABBITMQ_URL = os.environ["RABBITMQ_URL"]
PROCESSED_IDS: set = set()   # Idempotency store (in-memory; use Redis in prod)

# ── Globals ────────────────────────────────────────────────────────────────────
db_pool: asyncpg.Pool = None
rabbit_conn: aio_pika.RobustConnection = None
rabbit_channel: aio_pika.Channel = None

# ── Models ─────────────────────────────────────────────────────────────────────
class PatientCreate(BaseModel):
    name: str = Field(..., example="Budi Santoso")
    dob: date = Field(..., example="1990-05-20")
    gender: str = Field(..., example="M")
    address: str = Field(..., example="Jl. Merdeka No. 1, Jakarta")
    phone: str = Field(..., example="081234567890")
    nik: str = Field(..., example="3271012345678901")

class VisitCreate(BaseModel):
    patient_id: str
    complaint: str
    doctor_id: Optional[str] = None
    polyclinic: str = Field(..., example="Poli Umum")

# ── Canonical Data Model (CDM) ─────────────────────────────────────────────────
def build_cdm_patient_event(event_type: str, patient: dict, extra: dict = None) -> dict:
    """Build Canonical Data Model message for inter-service communication."""
    return {
        "message_id": str(uuid.uuid4()),
        "event_type": event_type,
        "source_system": "registration",
        "source_format": "json",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "1.0",
        "payload": {
            "patient": {
                "id": str(patient["id"]),
                "name": patient["name"],
                "dob": patient["dob"].isoformat() if hasattr(patient["dob"], "isoformat") else patient["dob"],
                "gender": patient["gender"],
                "nik": patient["nik"],
                "phone": patient["phone"],
                "address": patient["address"]
            },
            **(extra or {})
        }
    }

# ── Startup / Shutdown ─────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    global db_pool, rabbit_conn, rabbit_channel
    # Retry DB connection
    for attempt in range(10):
        try:
            db_pool = await asyncpg.create_pool(DB_DSN, min_size=2, max_size=10)
            logger.info("DB connected")
            break
        except Exception as e:
            logger.warning(f"DB retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

    # Retry RabbitMQ connection
    for attempt in range(10):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            await rabbit_channel.set_qos(prefetch_count=10)
            logger.info("RabbitMQ connected")
            break
        except Exception as e:
            logger.warning(f"RabbitMQ retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

@app.on_event("shutdown")
async def shutdown():
    if db_pool:
        await db_pool.close()
    if rabbit_conn:
        await rabbit_conn.close()

# ── Helpers ────────────────────────────────────────────────────────────────────
async def publish_event(routing_key: str, payload: dict):
    """EIP: Message Endpoint — publish to hospital.events exchange."""
    msg = aio_pika.Message(
        body=json.dumps(payload).encode(),
        content_type="application/json",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=payload.get("message_id", str(uuid.uuid4())),
    )
    exchange = await rabbit_channel.get_exchange("hospital.events")
    await exchange.publish(msg, routing_key=routing_key)
    logger.info(f"Published [{routing_key}] message_id={payload.get('message_id')}")

# ── Endpoints ──────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "service": "registration", "timestamp": datetime.utcnow().isoformat()}

@app.post("/patients", status_code=201)
async def register_patient(body: PatientCreate):
    """Register new patient and publish PATIENT_REGISTERED event."""
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    if rabbit_channel is None:
        raise HTTPException(status_code=503, detail="Message broker not connected")

    # Idempotency: check NIK
    existing = await db_pool.fetchrow("SELECT id FROM patients WHERE nik=$1", body.nik)
    if existing:
        raise HTTPException(status_code=409, detail=f"Patient with NIK {body.nik} already registered")

    patient_id = str(uuid.uuid4())
    await db_pool.execute(
        """INSERT INTO patients (id, name, dob, gender, address, phone, nik, created_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8)""",
        patient_id, body.name, body.dob, body.gender,
        body.address, body.phone, body.nik, datetime.utcnow()
    )

    patient = dict(id=patient_id, name=body.name, dob=body.dob, gender=body.gender,
                   nik=body.nik, phone=body.phone, address=body.address)

    # Publish CDM event → triggers Medical Records + Billing (Publish-Subscribe via fanout)
    event = build_cdm_patient_event("PATIENT_REGISTERED", patient)
    try:
        await publish_event("registration.patient.registered", event)
        # Also publish to fanout exchange (Publish-Subscribe EIP)
        fanout_exchange = await rabbit_channel.get_exchange("hospital.fanout.patient_registered")
        msg = aio_pika.Message(
            body=json.dumps(event).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await fanout_exchange.publish(msg, routing_key="")
        logger.info(f"Fanout published for patient {patient_id}")
    except Exception as e:
        logger.error(f"Failed to publish RabbitMQ event for patient {patient_id}: {e}")
        # Patient sudah tersimpan di DB, kembalikan sukses tapi log warning
        # Event bisa di-replay manual jika diperlukan

    return {"patient_id": patient_id, "message": "Patient registered successfully"}

@app.post("/visits", status_code=201)
async def create_visit(body: VisitCreate):
    """Create visit record and trigger admission saga."""
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    if rabbit_channel is None:
        raise HTTPException(status_code=503, detail="Message broker not connected")

    patient = await db_pool.fetchrow("SELECT * FROM patients WHERE id=$1", body.patient_id)
    if not patient:
        raise HTTPException(status_code=404, detail="Patient not found")

    visit_id = str(uuid.uuid4())
    await db_pool.execute(
        """INSERT INTO visits (id, patient_id, complaint, doctor_id, polyclinic, status, created_at)
           VALUES ($1,$2,$3,$4,$5,'OPEN',$6)""",
        visit_id, body.patient_id, body.complaint,
        body.doctor_id, body.polyclinic, datetime.utcnow()
    )

    # Trigger admission saga (Orchestration EIP)
    saga_event = {
        "message_id": str(uuid.uuid4()),
        "event_type": "ADMISSION_SAGA_START",
        "source_system": "registration",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "1.0",
        "payload": {
            "saga_id": str(uuid.uuid4()),
            "visit_id": visit_id,
            "patient_id": body.patient_id,
            "patient_name": patient["name"],
            "complaint": body.complaint,
            "polyclinic": body.polyclinic,
            "step": "REGISTRATION_COMPLETE"
        }
    }
    try:
        await publish_event("saga.admission.start", saga_event)
    except Exception as e:
        logger.error(f"Failed to publish saga event for visit {visit_id}: {e}")

    return {"visit_id": visit_id, "patient_id": body.patient_id, "status": "OPEN"}

@app.get("/patients")
async def list_patients():
    rows = await db_pool.fetch("SELECT id, name, dob, gender, phone, nik, created_at FROM patients ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]

@app.get("/patients/{patient_id}")
async def get_patient(patient_id: str):
    row = await db_pool.fetchrow("SELECT * FROM patients WHERE id=$1", patient_id)
    if not row:
        raise HTTPException(status_code=404, detail="Patient not found")
    return dict(row)

@app.get("/visits")
async def list_visits():
    rows = await db_pool.fetch(
        """SELECT v.*, p.name as patient_name FROM visits v
           JOIN patients p ON p.id=v.patient_id
           ORDER BY v.created_at DESC LIMIT 50"""
    )
    return [dict(r) for r in rows]