"""
Medical Records Service — XML/SOAP-style format (heterogenitas!)
Sistem rekam medis — expose data dalam format XML.
EIP Role: Message Endpoint (Consumer + Producer), menerima dari integrasi layer
"""
import os, uuid, asyncio, json
from datetime import datetime
from typing import Optional
from xml.etree.ElementTree import Element, SubElement, tostring, fromstring
from xml.dom import minidom

import aio_pika
import asyncpg
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Medical Records Service",
    description="Hospital Medical Records — XML format (demonstrates heterogeneity)",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error(f"Unhandled exception on {request.method} {request.url.path}: {type(exc).__name__}: {exc}", exc_info=True)
    return JSONResponse(status_code=500, content={"detail": f"{type(exc).__name__}: {str(exc)}"})

DB_DSN = (
    f"postgresql://{os.environ['DB_USER']}:{os.environ['DB_PASSWORD']}"
    f"@{os.environ['DB_HOST']}:{os.environ['DB_PORT']}/{os.environ['DB_NAME']}"
)
RABBITMQ_URL = os.environ["RABBITMQ_URL"]

db_pool: asyncpg.Pool = None
rabbit_conn = None
rabbit_channel = None

# ── XML Helpers (format asli sistem ini adalah XML) ───────────────────────────
def record_to_xml(record: dict) -> str:
    """Convert medical record dict to XML string — native format of this system."""
    root = Element("MedicalRecord")
    root.set("xmlns", "urn:hospital:medical:v1")
    root.set("version", "1.0")

    for key, value in record.items():
        child = SubElement(root, _to_camel(key))
        child.text = str(value) if value is not None else ""

    return minidom.parseString(tostring(root, encoding="unicode")).toprettyxml(indent="  ")

def _to_camel(snake_str: str) -> str:
    components = snake_str.split("_")
    return components[0] + "".join(x.title() for x in components[1:])

def build_prescription_xml(visit_id: str, patient_id: str, drugs: list) -> str:
    """Build XML prescription document to send to Pharmacy."""
    root = Element("PrescriptionDocument")
    root.set("xmlns", "urn:hospital:prescription:v1")
    root.set("docId", str(uuid.uuid4()))
    root.set("issuedAt", datetime.utcnow().isoformat())

    meta = SubElement(root, "Metadata")
    SubElement(meta, "VisitId").text = visit_id
    SubElement(meta, "PatientId").text = patient_id
    SubElement(meta, "IssuedBy").text = "medical-records-service"

    drugs_el = SubElement(root, "DrugList")
    for drug in drugs:
        drug_el = SubElement(drugs_el, "Drug")
        SubElement(drug_el, "Name").text = drug.get("name", "")
        SubElement(drug_el, "Dosage").text = drug.get("dosage", "")
        SubElement(drug_el, "Quantity").text = str(drug.get("quantity", 1))
        SubElement(drug_el, "Instructions").text = drug.get("instructions", "")

    return minidom.parseString(tostring(root, encoding="unicode")).toprettyxml(indent="  ")

# ── Models ─────────────────────────────────────────────────────────────────────
class DiagnosisCreate(BaseModel):
    visit_id: str
    patient_id: str
    diagnosis_code: str = Field(..., example="J06.9")
    diagnosis_name: str = Field(..., example="Upper Respiratory Tract Infection")
    notes: str = Field(..., example="Pasien mengeluh batuk pilek 3 hari")
    doctor_id: str
    prescriptions: Optional[list] = []

# ── Startup ────────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    global db_pool, rabbit_conn, rabbit_channel
    for attempt in range(10):
        try:
            db_pool = await asyncpg.create_pool(DB_DSN, min_size=2, max_size=10)
            logger.info("DB connected")
            break
        except Exception as e:
            logger.warning(f"DB retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

    for attempt in range(10):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            # Subscribe to medical.inbound queue (from Pub-Sub)
            queue = await rabbit_channel.declare_queue("q.medical.inbound", durable=True, passive=True)
            await queue.consume(on_message_from_integration)
            logger.info("RabbitMQ connected, listening q.medical.inbound")
            break
        except Exception as e:
            logger.warning(f"RabbitMQ retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

async def on_message_from_integration(message: aio_pika.IncomingMessage):
    """EIP: Message Consumer — receive CDM message from integration layer."""
    async with message.process(requeue=True):
        try:
            payload = json.loads(message.body.decode())
            event_type = payload.get("event_type")
            logger.info(f"Received event: {event_type}")

            if event_type == "PATIENT_REGISTERED":
                patient = payload["payload"]["patient"]
                # Auto-create patient record in medical system
                existing = await db_pool.fetchrow(
                    "SELECT id FROM patient_records WHERE patient_id=$1", patient["id"]
                )
                if not existing:
                    await db_pool.execute(
                        """INSERT INTO patient_records (id, patient_id, patient_name, dob, gender, created_at)
                           VALUES ($1,$2,$3,$4,$5,$6)""",
                        str(uuid.uuid4()), patient["id"], patient["name"],
                        patient["dob"], patient["gender"], datetime.utcnow()
                    )
                    logger.info(f"Auto-created medical record for patient {patient['id']}")

        except Exception as e:
            logger.error(f"Error processing message: {e}")
            raise

# ── Endpoints ──────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "service": "medical-records", "format": "XML"}

@app.post("/diagnoses", status_code=201)
async def create_diagnosis(body: DiagnosisCreate):
    """Create diagnosis and publish prescription to Pharmacy via integration layer."""
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    if rabbit_channel is None:
        raise HTTPException(status_code=503, detail="Message broker not connected")

    record_id = str(uuid.uuid4())
    await db_pool.execute(
        """INSERT INTO diagnoses (id, visit_id, patient_id, diagnosis_code, diagnosis_name, notes, doctor_id, created_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8)""",
        record_id, body.visit_id, body.patient_id, body.diagnosis_code,
        body.diagnosis_name, body.notes, body.doctor_id, datetime.utcnow()
    )

    if body.prescriptions:
        # Build XML prescription (native format) and publish to transformer
        xml_prescription = build_prescription_xml(body.visit_id, body.patient_id, body.prescriptions)

        xml_envelope = {
            "message_id": str(uuid.uuid4()),
            "event_type": "PRESCRIPTION_ISSUED",
            "source_system": "medical-records",
            "source_format": "xml",   # ← Transformer must convert XML→JSON for pharmacy
            "timestamp": datetime.utcnow().isoformat(),
            "payload_xml": xml_prescription,
            "metadata": {
                "visit_id": body.visit_id,
                "patient_id": body.patient_id,
                "diagnosis_id": record_id
            }
        }
        try:
            exchange = await rabbit_channel.get_exchange("hospital.events")
            msg = aio_pika.Message(
                body=json.dumps(xml_envelope).encode(),
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            )
            await exchange.publish(msg, routing_key="medical.prescription.issued")
            logger.info(f"Published XML prescription for visit {body.visit_id}")

            # Also trigger billing event
            billing_event = {
                "message_id": str(uuid.uuid4()),
                "event_type": "DIAGNOSIS_COMPLETE",
                "source_system": "medical-records",
                "source_format": "json",
                "timestamp": datetime.utcnow().isoformat(),
                "payload": {
                    "visit_id": body.visit_id,
                    "patient_id": body.patient_id,
                    "diagnosis_id": record_id,
                    "diagnosis_code": body.diagnosis_code,
                    "consultation_fee": 150000
                }
            }
            await exchange.publish(
                aio_pika.Message(
                    body=json.dumps(billing_event).encode(),
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key="medical.diagnosis.complete"
            )
        except Exception as e:
            logger.error(f"Failed to publish RabbitMQ event for diagnosis {record_id}: {e}")

    return {"diagnosis_id": record_id, "visit_id": body.visit_id}

@app.get("/diagnoses/{visit_id}", response_class=Response)
async def get_diagnosis_xml(visit_id: str):
    """Return diagnosis in XML format (native system format)."""
    rows = await db_pool.fetch("SELECT * FROM diagnoses WHERE visit_id=$1", visit_id)
    if not rows:
        raise HTTPException(status_code=404, detail="No diagnoses found for this visit")

    records = []
    for row in rows:
        records.append({
            "id": str(row["id"]),
            "visit_id": str(row["visit_id"]),
            "patient_id": str(row["patient_id"]),
            "diagnosis_code": row["diagnosis_code"],
            "diagnosis_name": row["diagnosis_name"],
            "notes": row["notes"],
            "doctor_id": str(row["doctor_id"]) if row["doctor_id"] else "",
            "created_at": str(row["created_at"])
        })

    xml = record_to_xml(records[0])
    return Response(content=xml, media_type="application/xml")

@app.get("/diagnoses/{visit_id}/json")
async def get_diagnosis_json(visit_id: str):
    """Return diagnosis in JSON (for API gateway consumers)."""
    rows = await db_pool.fetch("SELECT * FROM diagnoses WHERE visit_id=$1", visit_id)
    return [dict(r) for r in rows]

@app.get("/patient-records")
async def list_patient_records():
    rows = await db_pool.fetch("SELECT * FROM patient_records ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]