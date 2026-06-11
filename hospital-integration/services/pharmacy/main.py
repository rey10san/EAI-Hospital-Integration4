"""
Pharmacy Service — JSON/REST + MongoDB
Sistem farmasi — mengelola stok obat dan dispensing resep.
EIP Role: Message Endpoint (Consumer), menerima pesan dari transformer
"""
import os, uuid, asyncio, json
from datetime import datetime
from typing import Optional, List

import aio_pika
from motor.motor_asyncio import AsyncIOMotorClient
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Pharmacy Service",
    description="Hospital Pharmacy — MongoDB + JSON",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

MONGO_URL = (
    f"mongodb://{os.environ['MONGO_USER']}:{os.environ['MONGO_PASSWORD']}"
    f"@{os.environ['MONGO_HOST']}:{os.environ['MONGO_PORT']}/{os.environ['MONGO_DB']}"
    f"?authSource=admin"
)
RABBITMQ_URL = os.environ["RABBITMQ_URL"]

mongo_client: AsyncIOMotorClient = None
db = None
rabbit_conn = None
rabbit_channel = None

# ── Models ─────────────────────────────────────────────────────────────────────
class Drug(BaseModel):
    name: str
    dosage: str
    quantity: int
    instructions: str = ""

class DispenseRequest(BaseModel):
    visit_id: str
    patient_id: str
    drugs: List[Drug]

# ── Startup ────────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    global mongo_client, db, rabbit_conn, rabbit_channel

    for attempt in range(10):
        try:
            mongo_client = AsyncIOMotorClient(MONGO_URL)
            db = mongo_client[os.environ["MONGO_DB"]]
            await db.command("ping")
            # Seed stock if empty
            count = await db.drug_inventory.count_documents({})
            if count == 0:
                await seed_inventory()
            logger.info("MongoDB connected")
            break
        except Exception as e:
            logger.warning(f"MongoDB retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

    for attempt in range(10):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            queue = await rabbit_channel.declare_queue("q.pharmacy.prescriptions", durable=True, passive=True)
            await queue.consume(on_prescription_received)
            logger.info("Listening on q.pharmacy.prescriptions")
            break
        except Exception as e:
            logger.warning(f"RabbitMQ retry {attempt+1}/10: {e}")
            await asyncio.sleep(3)

async def seed_inventory():
    drugs = [
        {"code": "AMX-500", "name": "Amoxicillin 500mg", "stock": 500, "unit": "tablet", "price": 3500},
        {"code": "PCT-500", "name": "Paracetamol 500mg",  "stock": 1000, "unit": "tablet", "price": 1200},
        {"code": "CTZ-10",  "name": "Cetirizine 10mg",   "stock": 300, "unit": "tablet", "price": 2000},
        {"code": "OBH-100", "name": "OBH Combi Batuk",   "stock": 200, "unit": "botol",  "price": 18000},
        {"code": "VIT-C",   "name": "Vitamin C 500mg",   "stock": 800, "unit": "tablet", "price": 1500},
        {"code": "ANT-250", "name": "Antasida 250mg",    "stock": 400, "unit": "tablet", "price": 2500},
    ]
    await db.drug_inventory.insert_many(drugs)
    logger.info("Drug inventory seeded")

async def on_prescription_received(message: aio_pika.IncomingMessage):
    """EIP: Message Consumer — process dispensed prescription from transformer."""
    async with message.process(requeue=True):
        try:
            payload = json.loads(message.body.decode())
            logger.info(f"Prescription received: {payload.get('event_type')}")

            if payload.get("event_type") == "PRESCRIPTION_ISSUED":
                data = payload.get("payload", {})
                visit_id = data.get("visit_id")
                patient_id = data.get("patient_id")
                drugs = data.get("drugs", [])

                # Check idempotency
                existing = await db.dispensing_records.find_one({"visit_id": visit_id})
                if existing:
                    logger.warning(f"Duplicate prescription for visit {visit_id}, skipping")
                    return

                # Process each drug
                failed_drugs = []
                dispensed_drugs = []
                for drug in drugs:
                    drug_name = drug.get("name", "")
                    qty = int(drug.get("quantity", 1))
                    # Find matching drug in inventory (case-insensitive)
                    inv_drug = await db.drug_inventory.find_one(
                        {"name": {"$regex": drug_name.split(" ")[0], "$options": "i"}}
                    )
                    if inv_drug and inv_drug["stock"] >= qty:
                        await db.drug_inventory.update_one(
                            {"_id": inv_drug["_id"]},
                            {"$inc": {"stock": -qty}}
                        )
                        dispensed_drugs.append({
                            "drug_code": inv_drug["code"],
                            "drug_name": inv_drug["name"],
                            "quantity": qty,
                            "unit": inv_drug["unit"],
                            "unit_price": inv_drug["price"],
                            "total_price": inv_drug["price"] * qty,
                            "instructions": drug.get("instructions", "")
                        })
                    else:
                        failed_drugs.append(drug_name)

                # Save dispensing record
                record_id = str(uuid.uuid4())
                await db.dispensing_records.insert_one({
                    "_id": record_id,
                    "visit_id": visit_id,
                    "patient_id": patient_id,
                    "dispensed_drugs": dispensed_drugs,
                    "failed_drugs": failed_drugs,
                    "total_drug_cost": sum(d["total_price"] for d in dispensed_drugs),
                    "status": "DISPENSED" if dispensed_drugs else "FAILED",
                    "created_at": datetime.utcnow().isoformat()
                })

                # Publish drug cost to billing
                billing_event = {
                    "message_id": str(uuid.uuid4()),
                    "event_type": "DRUGS_DISPENSED",
                    "source_system": "pharmacy",
                    "timestamp": datetime.utcnow().isoformat(),
                    "payload": {
                        "visit_id": visit_id,
                        "patient_id": patient_id,
                        "dispensing_id": record_id,
                        "drug_cost": sum(d["total_price"] for d in dispensed_drugs),
                        "items": dispensed_drugs
                    }
                }
                exchange = await rabbit_channel.get_exchange("hospital.events")
                await exchange.publish(
                    aio_pika.Message(
                        body=json.dumps(billing_event).encode(),
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key="pharmacy.drugs.dispensed"
                )
                logger.info(f"Dispensed drugs for visit {visit_id}, published to billing")

        except Exception as e:
            logger.error(f"Error processing prescription: {e}")
            raise

# ── Endpoints ──────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "service": "pharmacy"}

@app.get("/inventory")
async def get_inventory():
    cursor = db.drug_inventory.find({}, {"_id": 0})
    return await cursor.to_list(length=100)

@app.get("/dispensing/{visit_id}")
async def get_dispensing(visit_id: str):
    record = await db.dispensing_records.find_one({"visit_id": visit_id}, {"_id": 0})
    if not record:
        raise HTTPException(status_code=404, detail="No dispensing record found")
    return record

@app.get("/dispensing")
async def list_dispensing():
    cursor = db.dispensing_records.find({}, {"_id": 0}).sort("created_at", -1).limit(50)
    return await cursor.to_list(length=50)
