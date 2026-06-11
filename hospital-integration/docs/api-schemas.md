# API Schemas & Message Payloads
## Hospital Integration System

---

## 1. Canonical Data Model (CDM) Envelope

Semua pesan yang beredar di RabbitMQ menggunakan envelope ini:

```json
{
  "message_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "PATIENT_REGISTERED",
  "source_system": "registration",
  "source_format": "json",
  "timestamp": "2024-01-15T10:30:00.123456",
  "version": "1.0",
  "payload": { ... }
}
```

---

## 2. Event Types & Payloads

### PATIENT_REGISTERED
**Routing Key:** `registration.patient.registered`  
**Producer:** Registration Service  
**Consumers:** Medical Records, Billing (via fanout)

```json
{
  "message_id": "uuid",
  "event_type": "PATIENT_REGISTERED",
  "source_system": "registration",
  "source_format": "json",
  "timestamp": "2024-01-15T10:30:00",
  "payload": {
    "patient": {
      "id": "11111111-1111-1111-1111-111111111111",
      "name": "Budi Santoso",
      "dob": "1985-03-15",
      "gender": "M",
      "nik": "3271011503850001",
      "phone": "081234567890",
      "address": "Jl. Merdeka No.1 Jakarta"
    }
  }
}
```

---

### PRESCRIPTION_ISSUED (XML — sebelum transformasi)
**Routing Key:** `medical.prescription.issued`  
**Producer:** Medical Records Service  
**Consumer:** Transformer Service

```json
{
  "message_id": "uuid",
  "event_type": "PRESCRIPTION_ISSUED",
  "source_system": "medical-records",
  "source_format": "xml",
  "timestamp": "2024-01-15T11:00:00",
  "payload_xml": "<?xml version='1.0' ?>\n<PrescriptionDocument xmlns='urn:hospital:prescription:v1' docId='uuid' issuedAt='2024-01-15T11:00:00'>\n  <Metadata>\n    <VisitId>visit-uuid</VisitId>\n    <PatientId>patient-uuid</PatientId>\n    <IssuedBy>medical-records-service</IssuedBy>\n  </Metadata>\n  <DrugList>\n    <Drug>\n      <Name>Amoxicillin 500mg</Name>\n      <Dosage>3x1</Dosage>\n      <Quantity>15</Quantity>\n      <Instructions>Habiskan antibiotik</Instructions>\n    </Drug>\n  </DrugList>\n</PrescriptionDocument>",
  "metadata": {
    "visit_id": "visit-uuid",
    "patient_id": "patient-uuid",
    "diagnosis_id": "diag-uuid"
  }
}
```

---

### PRESCRIPTION_ISSUED (JSON CDM — setelah transformasi)
**Queue:** `q.pharmacy.prescriptions`  
**Producer:** Transformer Service  
**Consumer:** Pharmacy Service

```json
{
  "message_id": "new-uuid",
  "event_type": "PRESCRIPTION_ISSUED",
  "source_system": "medical-records",
  "source_format": "xml",
  "target_format": "json",
  "transformed_at": "2024-01-15T11:00:01",
  "transformation": "xml_prescription_to_cdm_json",
  "payload": {
    "visit_id": "visit-uuid",
    "patient_id": "patient-uuid",
    "drugs": [
      {
        "name": "Amoxicillin 500mg",
        "dosage": "3x1",
        "quantity": 15,
        "instructions": "Habiskan antibiotik"
      },
      {
        "name": "Paracetamol 500mg",
        "dosage": "3x1",
        "quantity": 10,
        "instructions": "Minum jika demam"
      }
    ],
    "metadata": {
      "diagnosis_id": "diag-uuid"
    }
  }
}
```

---

### DIAGNOSIS_COMPLETE
**Routing Key:** `medical.diagnosis.complete`  
**Producer:** Medical Records Service  
**Consumer:** Billing Service

```json
{
  "message_id": "uuid",
  "event_type": "DIAGNOSIS_COMPLETE",
  "source_system": "medical-records",
  "source_format": "json",
  "timestamp": "2024-01-15T11:00:00",
  "payload": {
    "visit_id": "visit-uuid",
    "patient_id": "patient-uuid",
    "diagnosis_id": "diag-uuid",
    "diagnosis_code": "J06.9",
    "consultation_fee": 150000
  }
}
```

---

### DRUGS_DISPENSED
**Routing Key:** `pharmacy.drugs.dispensed`  
**Producer:** Pharmacy Service  
**Consumer:** Billing Service

```json
{
  "message_id": "uuid",
  "event_type": "DRUGS_DISPENSED",
  "source_system": "pharmacy",
  "timestamp": "2024-01-15T11:05:00",
  "payload": {
    "visit_id": "visit-uuid",
    "patient_id": "patient-uuid",
    "dispensing_id": "disp-uuid",
    "drug_cost": 75000,
    "items": [
      {
        "drug_code": "AMX-500",
        "drug_name": "Amoxicillin 500mg",
        "quantity": 15,
        "unit": "tablet",
        "unit_price": 3500,
        "total_price": 52500,
        "instructions": "Habiskan antibiotik"
      }
    ]
  }
}
```

---

### ADMISSION_SAGA_START
**Routing Key:** `saga.admission.start`  
**Producer:** Registration / Orchestrator  
**Consumer:** Orchestrator

```json
{
  "message_id": "uuid",
  "event_type": "ADMISSION_SAGA_START",
  "source_system": "orchestrator",
  "timestamp": "2024-01-15T10:35:00",
  "payload": {
    "saga_id": "saga-uuid",
    "visit_id": "visit-uuid",
    "patient_id": "patient-uuid",
    "patient_name": "Budi Santoso",
    "complaint": "Demam dan batuk",
    "polyclinic": "Poli Umum",
    "step": "REGISTRATION_COMPLETE"
  }
}
```

---

## 3. REST API Request/Response Examples

### POST /api/registration/patients
```json
// Request
{
  "name": "Ahmad Fauzi",
  "dob": "1988-06-15",
  "gender": "M",
  "address": "Jl. Gatot Subroto No.42",
  "phone": "081299887766",
  "nik": "3174011506880003"
}

// Response 201
{
  "patient_id": "generated-uuid",
  "message": "Patient registered successfully"
}
```

### POST /api/medical/diagnoses
```json
// Request
{
  "visit_id": "visit-uuid",
  "patient_id": "patient-uuid",
  "diagnosis_code": "J06.9",
  "diagnosis_name": "Infeksi Saluran Pernafasan Akut",
  "notes": "Pasien demam 38.5C, batuk berdahak",
  "doctor_id": "doctor-uuid",
  "prescriptions": [
    {"name": "Amoxicillin 500mg", "dosage": "3x1", "quantity": 15, "instructions": "Habiskan"},
    {"name": "Paracetamol 500mg", "dosage": "3x1", "quantity": 10, "instructions": "Jika demam"}
  ]
}

// Response 201
{
  "diagnosis_id": "diag-uuid",
  "visit_id": "visit-uuid"
}
```

### GET /api/billing/invoices/{visit_id}
```json
// Response 200
{
  "invoice": {
    "id": "inv-uuid",
    "visit_id": "visit-uuid",
    "patient_id": "patient-uuid",
    "status": "READY_FOR_PAYMENT",
    "total_amount": 225000,
    "created_at": "2024-01-15T10:35:00",
    "finalized_at": "2024-01-15T11:06:00",
    "paid_at": null
  },
  "charge_items": [
    {
      "charge_type": "CONSULTATION",
      "description": "Consultation fee - J06.9",
      "amount": 150000
    },
    {
      "charge_type": "PHARMACY",
      "description": "Drug/Medicine charges",
      "amount": 75000
    }
  ]
}
```

---

## 4. RabbitMQ Queue Reference

| Queue | Exchange | Routing Key | Consumer | DLQ |
|-------|----------|-------------|----------|-----|
| q.registration.events | hospital.events | registration.# | (monitoring) | dlq.registration |
| q.medical.inbound | hospital.fanout | - | medical-records | dlq.medical |
| q.pharmacy.prescriptions | - | direct | pharmacy | dlq.pharmacy |
| q.billing.charges | hospital.fanout | - | billing | dlq.billing |
| q.transformer.inbound | hospital.events | medical.# | transformer | dlq.transformer |
| q.router.inbound | hospital.events | patient.# | router | - |
| q.orchestrator.saga | hospital.events | saga.# | orchestrator | - |
| dlq.* | hospital.deadletter | dlq.* | (manual) | - |
