# Architecture Diagram
## Hospital Integration System

---

## System Overview (Mermaid)

```mermaid
graph TB
    subgraph Client
        UI[Browser / Client]
    end

    subgraph Gateway["API Gateway (Nginx :80)"]
        GW[Nginx Reverse Proxy]
    end

    subgraph Services["Application Services (Information Systems)"]
        REG["📋 Registration<br/>FastAPI :8001<br/>PostgreSQL<br/>Format: JSON"]
        MED["🩺 Medical Records<br/>FastAPI :8002<br/>PostgreSQL<br/>Format: XML"]
        PHA["💊 Pharmacy<br/>FastAPI :8003<br/>MongoDB<br/>Format: JSON"]
        BIL["💰 Billing<br/>FastAPI :8004<br/>PostgreSQL<br/>Format: JSON"]
    end

    subgraph Integration["Integration Layer (Microservices)"]
        ADP[Adapter<br/>:9001]
        RTR["Router :9002<br/>[EIP: Content-Based Router]"]
        TRF["Transformer :9003<br/>[EIP: Message Translator]<br/>XML → JSON"]
        ORC["Orchestrator :9004<br/>[EIP: Saga Pattern]"]
    end

    subgraph Broker["Message Broker (RabbitMQ)"]
        EX1["Exchange: hospital.events<br/>(Topic)"]
        EX2["Exchange: hospital.fanout<br/>(Fanout — Pub-Sub)"]
        EX3["Exchange: hospital.deadletter<br/>(DLQ)"]
        Q1[q.medical.inbound]
        Q2[q.pharmacy.prescriptions]
        Q3[q.billing.charges]
        Q4[q.transformer.inbound]
        Q5[q.router.inbound]
        Q6[q.orchestrator.saga]
        DLQ1[dlq.medical]
        DLQ2[dlq.pharmacy]
        DLQ3[dlq.billing]
    end

    subgraph Monitor["Monitoring"]
        MON["Dashboard :3000<br/>WebSocket Real-time"]
    end

    UI --> GW
    GW --> REG & MED & PHA & BIL & ORC

    REG -->|"PATIENT_REGISTERED<br/>registration.patient.registered"| EX1
    REG -->|"PATIENT_REGISTERED<br/>Pub-Sub"| EX2
    MED -->|"PRESCRIPTION_ISSUED (XML)<br/>medical.prescription.issued"| EX1
    MED -->|"DIAGNOSIS_COMPLETE<br/>medical.diagnosis.complete"| EX1
    PHA -->|"DRUGS_DISPENSED<br/>pharmacy.drugs.dispensed"| EX1

    EX2 --> Q1 & Q3
    EX1 -->|"medical.#"| Q4
    EX1 -->|"patient.#"| Q5
    EX1 -->|"saga.#"| Q6

    Q4 --> TRF
    TRF -->|"Transformed JSON"| Q2
    Q5 --> RTR
    RTR -->|"route by event_type"| Q1 & Q2 & Q3
    Q6 --> ORC
    Q1 --> MED
    Q2 --> PHA
    Q3 --> BIL

    EX3 --> DLQ1 & DLQ2 & DLQ3

    EX1 --> MON
```

---

## Integration Flow Diagram

```
PATIENT REGISTRATION FLOW
─────────────────────────────────────────────────────────────────
                                              ┌──────────────────┐
  Client ─POST──► Registration ──────────────►│  hospital.fanout │
                      │         PATIENT_REG   │  (Pub-Sub EIP)   │
                      │                       └────────┬─────────┘
                      │                                │ broadcast
                      │                      ┌─────────▼──────────────┐
                      │                      │                        │
                      │               q.medical.inbound    q.billing.charges
                      │                      │                        │
                      │               Medical Records       Billing Service
                      │               (auto-create          (auto-create
                      │                patient file)         account)
                      │
                      └──► Saga Event ──► q.orchestrator.saga ──► Orchestrator


PRESCRIPTION FLOW (demonstrates XML→JSON transformation)
─────────────────────────────────────────────────────────────────

  Doctor ─POST──► Medical Records
                      │
                      │  Builds XML Document:
                      │  <PrescriptionDocument xmlns="urn:...">
                      │    <DrugList><Drug>...</Drug></DrugList>
                      │  </PrescriptionDocument>
                      │
                      ▼
              hospital.events
              routing: medical.prescription.issued
              source_format: xml
                      │
                      ▼
              q.transformer.inbound
                      │
                      ▼
              ┌───────────────────┐
              │   TRANSFORMER     │  EIP: Message Translator
              │                   │
              │  XML → JSON CDM   │
              │  parse namespace  │
              │  extract DrugList │
              │  type coercion    │
              └───────────────────┘
                      │
                      ▼
              q.pharmacy.prescriptions
                      │
                      ▼
              Pharmacy Service
              ├── idempotency check
              ├── update MongoDB inventory
              ├── save dispensing record
              └── publish DRUGS_DISPENSED


BILLING AGGREGATION FLOW
─────────────────────────────────────────────────────────────────

  Medical ──► DIAGNOSIS_COMPLETE ──► q.billing.charges ──► Billing
  Pharmacy ─► DRUGS_DISPENSED ────► q.billing.charges ──► Billing

                                           Billing (Aggregator EIP):
                                           ├── Add CONSULTATION charge
                                           ├── Add PHARMACY charge
                                           └── When all charges present:
                                               finalize invoice
                                               status: READY_FOR_PAYMENT
```

---

## EIP Pattern Map

```
┌─────────────────────────────────────────────────────────────────┐
│                    EIP PATTERNS IMPLEMENTED                     │
├────────────────────────┬────────────────────────────────────────┤
│ Pattern                │ Location                               │
├────────────────────────┼────────────────────────────────────────┤
│ Message Channel        │ RabbitMQ queues & exchanges            │
│ Message Endpoint       │ All 4 services (producer + consumer)   │
│ Content-Based Router   │ integration/router/main.py             │
│ Message Translator     │ integration/transformer/main.py        │
│ Publish-Subscribe      │ hospital.fanout exchange               │
│ Aggregator             │ services/billing/main.py               │
│ Canonical Data Model   │ CDM envelope (all messages)            │
│ Dead Letter Queue      │ dlq.* queues + DLX configuration       │
│ Process Manager/Saga   │ integration/orchestrator/main.py       │
└────────────────────────┴────────────────────────────────────────┘
```
