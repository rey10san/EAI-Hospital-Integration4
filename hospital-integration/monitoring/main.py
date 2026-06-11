"""
Monitoring Dashboard Backend
Real-time observability untuk message flows dan system health.
Bonus point: Monitoring/observability alur pesan.
"""
import os, json, asyncio
from datetime import datetime

import aio_pika
import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Hospital Integration Monitoring", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

RABBITMQ_URL      = os.environ["RABBITMQ_URL"]
RABBITMQ_API_URL  = os.environ.get("RABBITMQ_API_URL", "http://rabbitmq:15672")
RABBITMQ_USER     = os.environ.get("RABBITMQ_USER", "hospital_admin")
RABBITMQ_PASSWORD = os.environ.get("RABBITMQ_PASSWORD", "rabbit_s3cur3_pass")
SYSTEMS = {
    "registration": os.environ.get("REGISTRATION_URL", "http://svc-registration:8001"),
    "medical-records": os.environ.get("MEDICAL_URL", "http://svc-medical-records:8002"),
    "pharmacy": os.environ.get("PHARMACY_URL", "http://svc-pharmacy:8003"),
    "billing": os.environ.get("BILLING_URL", "http://svc-billing:8004"),
}

rabbit_conn = None
event_log = []   # In-memory event log (circular buffer)
ws_clients = set()

@app.on_event("startup")
async def startup():
    global rabbit_conn
    for attempt in range(15):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await rabbit_conn.channel()
            # Listen to all events for monitoring
            exchange = await channel.declare_exchange("hospital.events", aio_pika.ExchangeType.TOPIC, durable=True, passive=True)
            monitor_queue = await channel.declare_queue("q.monitor", durable=False, auto_delete=True)
            await monitor_queue.bind(exchange, routing_key="#")
            await monitor_queue.consume(on_monitor_message)
            logger.info("Monitoring connected to all exchanges")
            break
        except Exception as e:
            logger.warning(f"Retry {attempt+1}/15: {e}")
            await asyncio.sleep(3)

async def on_monitor_message(message: aio_pika.IncomingMessage):
    async with message.process():
        try:
            payload = json.loads(message.body.decode())
            entry = {
                "timestamp": datetime.utcnow().isoformat(),
                "routing_key": message.routing_key,
                "event_type": payload.get("event_type"),
                "source_system": payload.get("source_system"),
                "message_id": payload.get("message_id"),
            }
            event_log.append(entry)
            if len(event_log) > 200:
                event_log.pop(0)

            # Broadcast to WebSocket clients
            dead = set()
            for ws in ws_clients:
                try:
                    await ws.send_json({"type": "new_event", "data": entry})
                except:
                    dead.add(ws)
            ws_clients.difference_update(dead)
        except Exception as e:
            logger.error(f"Monitor error: {e}")

@app.get("/health")
async def health():
    return {"status": "ok", "service": "monitoring"}

@app.get("/events")
async def get_events():
    return list(reversed(event_log))

@app.get("/systems/health")
async def systems_health():
    results = {}
    async with httpx.AsyncClient(timeout=5.0) as client:
        for name, url in SYSTEMS.items():
            try:
                r = await client.get(f"{url}/health")
                results[name] = {"status": "up", "response": r.json()}
            except Exception as e:
                results[name] = {"status": "down", "error": str(e)}
    return results

@app.get("/queues")
async def get_queues():
    """Fetch queue stats from RabbitMQ Management API."""
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get(
                f"{RABBITMQ_API_URL}/api/queues/%2Fhospital",
                auth=(RABBITMQ_USER, RABBITMQ_PASSWORD)
            )
            if r.status_code == 200:
                queues = r.json()
                return [{
                    "name": q["name"],
                    "messages": q.get("messages", 0),
                    "consumers": q.get("consumers", 0),
                    "message_rate": q.get("message_stats", {}).get("publish_details", {}).get("rate", 0)
                } for q in queues]
    except Exception as e:
        return {"error": str(e)}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    ws_clients.add(websocket)
    try:
        # Send existing events on connect
        await websocket.send_json({"type": "init", "events": list(reversed(event_log[-50:]))})
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_clients.discard(websocket)

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return HTMLResponse(content=open("/app/dashboard.html").read())
