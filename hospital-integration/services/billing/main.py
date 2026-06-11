"""
Billing Service — REST/JSON
Sistem billing/tagihan — aggregates charges from Registration, Medical, Pharmacy.
EIP Role: Aggregator Pattern — mengumpulkan biaya dari berbagai sumber
"""
import os, uuid, asyncio, json
from datetime import datetime
from typing import Optional

import aio_pika
import asyncpg
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Billing Service",
    description="Hospital Billing — EIP Aggregator Pattern",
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

# ── Startup ────────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    global db_pool, rabbit_conn, rabbit_channel
    for attempt in range(10):
        try:
            db_pool = await asyncpg.create_pool(DB_DSN, min_size=2, max_size=10)
            break
        except Exception as e:
            logger.warning(f"DB retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

    for attempt in range(10):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            # Consume from billing charges queue
            queue = await rabbit_channel.declare_queue("q.billing.charges", durable=True, passive=True)
            await queue.consume(on_billing_event)
            logger.info("Billing service listening on q.billing.charges")
            break
        except Exception as e:
            logger.warning(f"RabbitMQ retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

async def on_billing_event(message: aio_pika.IncomingMessage):
    """
    EIP: Aggregator — collect charges from multiple sources for one visit.
    Handles: PATIENT_REGISTERED, DIAGNOSIS_COMPLETE, DRUGS_DISPENSED
    """
    async with message.process(requeue=True):
        try:
            payload = json.loads(message.body.decode())
            event_type = payload.get("event_type")
            data = payload.get("payload", {})
            logger.info(f"Billing event received: {event_type}")

            if event_type == "PATIENT_REGISTERED":
                patient = data.get("patient", data)
                # Create billing account for new patient
                existing = await db_pool.fetchrow(
                    "SELECT id FROM billing_accounts WHERE patient_id=$1", patient["id"]
                )
                if not existing:
                    await db_pool.execute(
                        """INSERT INTO billing_accounts (id, patient_id, patient_name, created_at)
                           VALUES ($1,$2,$3,$4)""",
                        str(uuid.uuid4()), patient["id"], patient["name"], datetime.utcnow()
                    )
                    logger.info(f"Created billing account for patient {patient['id']}")

            elif event_type == "DIAGNOSIS_COMPLETE":
                # Add consultation fee
                visit_id = data["visit_id"]
                await _add_charge(
                    visit_id=visit_id,
                    patient_id=data["patient_id"],
                    charge_type="CONSULTATION",
                    description=f"Consultation fee - {data.get('diagnosis_code', '')}",
                    amount=data.get("consultation_fee", 150000)
                )

            elif event_type == "DRUGS_DISPENSED":
                # Add drug costs (Aggregator completes the bill)
                visit_id = data["visit_id"]
                await _add_charge(
                    visit_id=visit_id,
                    patient_id=data["patient_id"],
                    charge_type="PHARMACY",
                    description="Drug/Medicine charges",
                    amount=data.get("drug_cost", 0)
                )
                # Try to finalize invoice
                await _try_finalize_invoice(visit_id)

        except Exception as e:
            logger.error(f"Billing error: {e}")
            raise

async def _add_charge(visit_id: str, patient_id: str, charge_type: str, description: str, amount: float):
    """Add a charge line item, idempotent on (visit_id, charge_type)."""
    existing = await db_pool.fetchrow(
        "SELECT id FROM charge_items WHERE visit_id=$1 AND charge_type=$2",
        visit_id, charge_type
    )
    if existing:
        logger.warning(f"Charge {charge_type} for visit {visit_id} already exists, skipping")
        return

    # Ensure invoice exists
    invoice = await db_pool.fetchrow("SELECT id FROM invoices WHERE visit_id=$1", visit_id)
    if not invoice:
        invoice_id = str(uuid.uuid4())
        await db_pool.execute(
            """INSERT INTO invoices (id, visit_id, patient_id, status, total_amount, created_at)
               VALUES ($1,$2,$3,'PENDING',0,$4)""",
            invoice_id, visit_id, patient_id, datetime.utcnow()
        )
        invoice = await db_pool.fetchrow("SELECT id FROM invoices WHERE visit_id=$1", visit_id)

    await db_pool.execute(
        """INSERT INTO charge_items (id, invoice_id, visit_id, charge_type, description, amount, created_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7)""",
        str(uuid.uuid4()), str(invoice["id"]), visit_id, charge_type, description, amount, datetime.utcnow()
    )
    # Update total
    await db_pool.execute(
        "UPDATE invoices SET total_amount = (SELECT COALESCE(SUM(c.amount),0) FROM charge_items c WHERE c.invoice_id=$1) WHERE id=$1",
        str(invoice["id"])
    )
    logger.info(f"Added charge {charge_type}: Rp{amount:,.0f} for visit {visit_id}")

async def _try_finalize_invoice(visit_id: str):
    """Attempt to finalize invoice when all charges are present (Aggregator completion)."""
    charges = await db_pool.fetch(
        "SELECT charge_type FROM charge_items WHERE visit_id=$1", visit_id
    )
    charge_types = {c["charge_type"] for c in charges}
    if "CONSULTATION" in charge_types and "PHARMACY" in charge_types:
        await db_pool.execute(
            "UPDATE invoices SET status='READY_FOR_PAYMENT', finalized_at=NOW() WHERE visit_id=$1 AND status='PENDING'",
            visit_id
        )
        logger.info(f"Invoice FINALIZED for visit {visit_id}")

# ── Endpoints ──────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "service": "billing"}

@app.get("/invoices/{visit_id}")
async def get_invoice(visit_id: str):
    invoice = await db_pool.fetchrow("SELECT * FROM invoices WHERE visit_id=$1", visit_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Invoice not found")
    charges = await db_pool.fetch("SELECT * FROM charge_items WHERE visit_id=$1", visit_id)
    return {
        "invoice": dict(invoice),
        "charge_items": [dict(c) for c in charges]
    }

@app.get("/invoices")
async def list_invoices():
    rows = await db_pool.fetch("SELECT * FROM invoices ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]

@app.post("/invoices/{visit_id}/pay")
async def pay_invoice(visit_id: str):
    if db_pool is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    invoice = await db_pool.fetchrow("SELECT * FROM invoices WHERE visit_id=$1", visit_id)
    if not invoice:
        raise HTTPException(status_code=404, detail="Invoice not found")
    if invoice["status"] == "PAID":
        raise HTTPException(status_code=409, detail="Invoice already paid")
    await db_pool.execute(
        "UPDATE invoices SET status='PAID', paid_at=NOW() WHERE visit_id=$1", visit_id
    )
    return {"message": "Invoice paid successfully", "visit_id": visit_id}

@app.get("/accounts")
async def list_accounts():
    rows = await db_pool.fetch("SELECT * FROM billing_accounts ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]
