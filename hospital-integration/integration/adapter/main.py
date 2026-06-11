"""
Integration Adapter — EIP: Message Endpoint / Adapter Pattern
Menjadi jembatan antara sistem eksternal dan message broker.
Normalizes external calls into CDM messages.
"""
import os, json, uuid, asyncio
from datetime import datetime

import aio_pika
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Integration Adapter",
    description="EIP Message Endpoint/Adapter — bridges external systems to broker",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

RABBITMQ_URL     = os.environ["RABBITMQ_URL"]
REGISTRATION_URL = os.environ.get("REGISTRATION_URL", "http://svc-registration:8001")
MEDICAL_URL      = os.environ.get("MEDICAL_URL", "http://svc-medical-records:8002")
PHARMACY_URL     = os.environ.get("PHARMACY_URL", "http://svc-pharmacy:8003")
BILLING_URL      = os.environ.get("BILLING_URL", "http://svc-billing:8004")

rabbit_conn = None
rabbit_channel = None

@app.on_event("startup")
async def startup():
    global rabbit_conn, rabbit_channel
    for attempt in range(15):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            logger.info("Adapter RabbitMQ connected")
            break
        except Exception as e:
            logger.warning(f"Retry {attempt+1}/15: {e}")
            await asyncio.sleep(3)

async def publish_to_broker(routing_key: str, payload: dict):
    exchange = await rabbit_channel.get_exchange("hospital.events")
    await exchange.publish(
        aio_pika.Message(
            body=json.dumps(payload).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=payload.get("message_id", str(uuid.uuid4()))
        ),
        routing_key=routing_key
    )

@app.get("/health")
async def health():
    return {"status": "ok", "service": "adapter"}

@app.get("/systems/status")
async def systems_status():
    """Check health of all integrated systems."""
    systems = {
        "registration": f"{REGISTRATION_URL}/health",
        "medical-records": f"{MEDICAL_URL}/health",
        "pharmacy": f"{PHARMACY_URL}/health",
        "billing": f"{BILLING_URL}/health"
    }
    results = {}
    async with httpx.AsyncClient(timeout=5.0) as client:
        for name, url in systems.items():
            try:
                r = await client.get(url)
                results[name] = {"status": "up", "code": r.status_code}
            except Exception as e:
                results[name] = {"status": "down", "error": str(e)}
    return results

@app.post("/events/inject")
async def inject_event(body: dict):
    """Manually inject an event into the message broker (for testing/demo)."""
    routing_key = body.pop("_routing_key", "patient.generic")
    body["message_id"] = body.get("message_id", str(uuid.uuid4()))
    body["timestamp"] = body.get("timestamp", datetime.utcnow().isoformat())
    await publish_to_broker(routing_key, body)
    return {"message": f"Event injected with routing_key={routing_key}", "message_id": body["message_id"]}
