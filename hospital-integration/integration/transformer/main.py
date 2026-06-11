"""
Integration Transformer — EIP: Message Translator
Konversi pesan antar format: XML → JSON (Canonical Data Model)
Ini adalah komponen inti yang membuktikan heterogenitas data.
"""
import os, json, uuid, asyncio
from datetime import datetime
import xml.etree.ElementTree as ET

import aio_pika
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Integration Transformer",
    description="EIP Message Translator — XML/JSON transformation layer",
    version="1.0.0"
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

RABBITMQ_URL = os.environ["RABBITMQ_URL"]

rabbit_conn = None
rabbit_channel = None
transform_count = {"xml_to_json": 0, "errors": 0}

# ── XML → JSON Transformer ─────────────────────────────────────────────────────
def parse_xml_prescription(xml_string: str) -> dict:
    """
    EIP Message Translator: Convert XML prescription to Canonical Data Model (JSON).
    
    Input XML (from Medical Records):
      <PrescriptionDocument xmlns="urn:hospital:prescription:v1" ...>
        <Metadata><VisitId>..</VisitId>...</Metadata>
        <DrugList><Drug><Name>..</Name><Dosage>..</Dosage>...</Drug></DrugList>
      </PrescriptionDocument>
    
    Output JSON (CDM for Pharmacy):
      { visit_id, patient_id, drugs: [{name, dosage, quantity, instructions}] }
    """
    try:
        # Handle namespace
        xml_clean = xml_string.strip()
        root = ET.fromstring(xml_clean)

        # Strip namespace from tags
        def strip_ns(tag):
            return tag.split("}")[-1] if "}" in tag else tag

        def elem_to_dict(elem):
            return {strip_ns(child.tag): child.text for child in elem}

        ns_map = {"ns": "urn:hospital:prescription:v1"}

        # Try with namespace first, then without
        meta_el = root.find("ns:Metadata", ns_map) or root.find("Metadata")
        drugs_el = root.find("ns:DrugList", ns_map) or root.find("DrugList")

        meta = elem_to_dict(meta_el) if meta_el is not None else {}
        drugs = []
        if drugs_el is not None:
            for drug_el in drugs_el:
                drug_data = elem_to_dict(drug_el)
                drugs.append({
                    "name": drug_data.get("Name", ""),
                    "dosage": drug_data.get("Dosage", ""),
                    "quantity": int(drug_data.get("Quantity", 1)),
                    "instructions": drug_data.get("Instructions", "")
                })

        return {
            "visit_id": meta.get("VisitId", ""),
            "patient_id": meta.get("PatientId", ""),
            "issued_by": meta.get("IssuedBy", ""),
            "drugs": drugs
        }
    except ET.ParseError as e:
        logger.error(f"XML parse error: {e}\nXML: {xml_string[:200]}")
        raise ValueError(f"Invalid XML: {e}")

def transform_to_cdm(source_format: str, event_type: str, raw_payload: dict) -> dict:
    """
    Master transformer: convert any source format to CDM.
    Supports: xml→json, field remapping, type coercion.
    """
    if source_format == "xml" and event_type == "PRESCRIPTION_ISSUED":
        xml_str = raw_payload.get("payload_xml", "")
        parsed = parse_xml_prescription(xml_str)
        return {
            "message_id": str(uuid.uuid4()),
            "event_type": "PRESCRIPTION_ISSUED",
            "source_system": raw_payload.get("source_system", "unknown"),
            "source_format": "xml",
            "target_format": "json",
            "transformed_at": datetime.utcnow().isoformat(),
            "transformation": "xml_prescription_to_cdm_json",
            "payload": {
                "visit_id": parsed["visit_id"],
                "patient_id": parsed["patient_id"],
                "drugs": parsed["drugs"],
                "metadata": raw_payload.get("metadata", {})
            }
        }
    # Default passthrough with CDM wrapping
    return {
        "message_id": str(uuid.uuid4()),
        "event_type": event_type,
        "source_system": raw_payload.get("source_system", "unknown"),
        "source_format": source_format,
        "target_format": "json",
        "transformed_at": datetime.utcnow().isoformat(),
        "transformation": "passthrough",
        "payload": raw_payload.get("payload", raw_payload)
    }

# ── Message Consumer ───────────────────────────────────────────────────────────
async def on_transform_message(message: aio_pika.IncomingMessage):
    """
    EIP: Message Translator consumer.
    Reads from q.transformer.inbound, transforms, routes to target queue.
    """
    async with message.process(requeue=False):
        try:
            raw = json.loads(message.body.decode())
            source_format = raw.get("source_format", "json")
            event_type = raw.get("event_type", "UNKNOWN")

            logger.info(f"Transforming [{source_format}→JSON] event={event_type}")

            cdm_message = transform_to_cdm(source_format, event_type, raw)
            transform_count["xml_to_json"] += 1

            # Route transformed message to pharmacy queue
            if event_type == "PRESCRIPTION_ISSUED":
                target_queue = "q.pharmacy.prescriptions"
            else:
                target_queue = "q.router.inbound"

            await rabbit_channel.default_exchange.publish(
                aio_pika.Message(
                    body=json.dumps(cdm_message).encode(),
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    headers={
                        "original_source": raw.get("source_system", ""),
                        "transformed": "true",
                        "transformation_type": cdm_message.get("transformation", "")
                    }
                ),
                routing_key=target_queue
            )
            logger.info(f"Transformed message routed to {target_queue}")

        except Exception as e:
            transform_count["errors"] += 1
            logger.error(f"Transformation error: {e}")
            # Send to DLQ
            await rabbit_channel.default_exchange.publish(
                aio_pika.Message(
                    body=message.body,
                    headers={"error": str(e), "original_routing_key": "q.transformer.inbound"}
                ),
                routing_key="dlq.transformer"
            )

# ── Startup ────────────────────────────────────────────────────────────────────
@app.on_event("startup")
async def startup():
    global rabbit_conn, rabbit_channel
    for attempt in range(15):
        try:
            rabbit_conn = await aio_pika.connect_robust(RABBITMQ_URL)
            rabbit_channel = await rabbit_conn.channel()
            await rabbit_channel.set_qos(prefetch_count=5)
            queue = await rabbit_channel.declare_queue("q.transformer.inbound", durable=True, passive=True)
            await queue.consume(on_transform_message)
            logger.info("Transformer listening on q.transformer.inbound")
            break
        except Exception as e:
            logger.warning(f"RabbitMQ retry {attempt+1}/15: {e}")
            await asyncio.sleep(3)

# ── Endpoints ──────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok", "service": "transformer", "stats": transform_count}

@app.post("/transform/xml-to-json")
async def transform_xml(body: dict):
    """REST endpoint to test XML→JSON transformation directly."""
    try:
        result = transform_to_cdm(
            body.get("source_format", "xml"),
            body.get("event_type", "PRESCRIPTION_ISSUED"),
            body
        )
        return {"success": True, "result": result}
    except Exception as e:
        return {"success": False, "error": str(e)}
