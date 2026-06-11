"""
Integration Router — EIP: Content-Based Router
Mengarahkan pesan ke sistem tujuan berdasarkan konten/tipe event.
"""
import os, json, asyncio
from datetime import datetime

import aio_pika
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Integration Router",
    description="EIP Content-Based Router — routes messages based on event type",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

RABBITMQ_URL = os.environ["RABBITMQ_URL"]
rabbit_conn = None
rabbit_channel = None
route_stats = {}

# ── Routing Rules (Content-Based Router EIP) ──────────────────────────────────
ROUTING_TABLE = {
    # event_type → list of target queues
    "PATIENT_REGISTERED":    ["q.medical.inbound", "q.billing.charges"],
    "VISIT_CREATED":         ["q.medical.inbound"],
    "PRESCRIPTION_ISSUED":   ["q.transformer.inbound"],   # needs transform first
    "DIAGNOSIS_COMPLETE":    ["q.billing.charges"],
    "DRUGS_DISPENSED":       ["q.billing.charges"],
    "ADMISSION_SAGA_START":  ["q.orchestrator.saga"],
    "SAGA_STEP_COMPLETE":    ["q.orchestrator.saga"],
}

def determine_routes(event_type: str, payload: dict) -> list:
    """
    EIP Content-Based Router logic.
    Evaluates message content to determine routing destination(s).
    """
    routes = ROUTING_TABLE.get(event_type, [])
    
    # Additional content-based routing logic
    if event_type == "PATIENT_REGISTERED":
        # Route to different queues based on patient age (example of content evaluation)
        dob = payload.get("payload", {}).get("patient", {}).get("dob", "")
        if dob:
            try:
                from datetime import date
                birth_year = int(dob.split("-")[0])
                age = datetime.now().year - birth_year
                if age > 60:
                    # Elderly patient — also flag for special care
                    routes = list(routes) + ["q.medical.inbound"]
                    logger.info(f"Elderly patient routing applied (age ~{age})")
            except:
                pass

    return routes

async def on_router_message(message: aio_pika.IncomingMessage):
    """EIP Content-Based Router consumer."""
    async with message.process(requeue=False):
        try:
            # Anti-loop: skip pesan yang sudah pernah di-route sebelumnya
            if message.headers and message.headers.get("routed_by") == "integration-router":
                logger.warning(f"Dropping already-routed message to prevent loop")
                return

            payload = json.loads(message.body.decode())
            event_type = payload.get("event_type", "UNKNOWN")
            routes = determine_routes(event_type, payload)

            if not routes:
                logger.warning(f"No route for event_type={event_type}, dropping")
                route_stats[event_type] = route_stats.get(event_type, 0) + 1
                return

            logger.info(f"Routing [{event_type}] → {routes}")

            for target_queue in routes:
                await rabbit_channel.default_exchange.publish(
                    aio_pika.Message(
                        body=message.body,
                        content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        headers={
                            "routed_by": "integration-router",
                            "original_event": event_type,
                            "routed_at": datetime.utcnow().isoformat()
                        }
                    ),
                    routing_key=target_queue
                )

            route_stats[event_type] = route_stats.get(event_type, 0) + 1

        except Exception as e:
            logger.error(f"Router error: {e}")

@app.on_event("startup")
async def startup():
    global rabbit_conn, rabbit_channel
    for attempt in range(15):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            await rabbit_channel.set_qos(prefetch_count=10)
            queue = await rabbit_channel.declare_queue("q.router.inbound", durable=True, passive=True)
            await queue.consume(on_router_message)
            logger.info("Router listening on q.router.inbound")
            break
        except Exception as e:
            logger.warning(f"Retry {attempt+1}/15: {e}")
            await asyncio.sleep(3)

@app.get("/health")
async def health():
    return {"status": "ok", "service": "router", "route_stats": route_stats}

@app.get("/routing-table")
async def get_routing_table():
    return {"routing_table": ROUTING_TABLE, "description": "EIP Content-Based Router rules"}
