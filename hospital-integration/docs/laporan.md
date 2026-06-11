# LAPORAN PROYEK AKHIR
## Enterprise Application Integration — Hospital Integration System
**Mata Kuliah:** Enterprise Application Integration  
**Sifat:** Proyek Kelompok  
**Tema:** Integrasi Sistem Rumah Sakit

---

## BAB 1 — Deskripsi Proyek

### 1.1 Latar Belakang

Sebuah rumah sakit memiliki empat sistem informasi yang berdiri sendiri dan tidak saling terhubung: sistem Registrasi Pasien, Rekam Medis, Farmasi, dan Billing/Tagihan. Masing-masing sistem memiliki basis data sendiri dan bahkan menggunakan format data yang berbeda. Kondisi ini menyebabkan *information silos* — dokter harus memasukkan data pasien berulang kali ke setiap sistem, apoteker tidak tahu resep yang diterbitkan secara real-time, dan bagian keuangan tidak mendapatkan informasi tagihan secara otomatis.

Proyek ini membangun **lapisan integrasi enterprise** yang menghubungkan keempat sistem tersebut menggunakan pendekatan microservices, message broker (RabbitMQ), dan Enterprise Integration Patterns (EIP). Setelah integrasi, satu event pendaftaran pasien secara otomatis memicu pembuatan rekam medis dan akun billing; resep yang diterbitkan dokter dalam format XML otomatis dikonversi ke JSON dan diproses oleh farmasi; serta tagihan diakumulasi dari semua sumber secara otomatis.

### 1.2 Sistem yang Diintegrasikan

| Sistem | Teknologi | Database | Format |
|--------|-----------|----------|--------|
| Registration | Python FastAPI | PostgreSQL | **JSON/REST** |
| Medical Records | Python FastAPI | PostgreSQL | **XML/REST** (heterogen) |
| Pharmacy | Python FastAPI | **MongoDB** | JSON/REST |
| Billing | Python FastAPI | PostgreSQL | JSON/REST |

Heterogenitas dibuktikan melalui dua dimensi: (1) format data — Medical Records menggunakan XML sementara sistem lain JSON; (2) database — Pharmacy menggunakan MongoDB sementara tiga sistem lain PostgreSQL.

---

## BAB 2 — Gaya dan Pola Integrasi

### 2.1 Gaya Integrasi yang Dipilih

Proyek ini menggunakan **kombinasi dua gaya integrasi**:

**A. Messaging/Asynchronous Integration (RabbitMQ)**  
Dipilih sebagai mekanisme utama karena: (1) *loose coupling* — sistem pengirim tidak perlu tahu apakah penerima sedang online; (2) *resilience* — pesan tersimpan di broker jika consumer mati; (3) *scalability* — mudah menambah consumer baru tanpa mengubah producer. RabbitMQ dikonfigurasi dengan topic exchange `hospital.events` untuk routing berbasis pola, fanout exchange untuk Publish-Subscribe, dan direct exchange untuk Dead Letter Queue.

**B. API-Led Integration (REST via Nginx API Gateway)**  
Digunakan untuk komunikasi sinkron yang memerlukan respons langsung, terutama dalam Saga Orchestration di mana orchestrator perlu mengetahui hasil setiap langkah secara real-time. Nginx bertindak sebagai API Gateway tunggal yang merutekan `/api/registration/*`, `/api/medical/*`, dsb. ke masing-masing service.

### 2.2 Enterprise Integration Patterns yang Diterapkan

**1. Message Channel**  
Setiap domain memiliki channel sendiri dalam bentuk queue RabbitMQ dengan routing key terstruktur: `registration.patient.registered`, `medical.prescription.issued`, `pharmacy.drugs.dispensed`, dsb. Channel terpisah mencegah satu sistem membebani sistem lain.

**2. Message Endpoint**  
Setiap service berperan sebagai Message Endpoint — producer yang mempublikasikan event saat terjadi perubahan state, dan consumer yang memproses event yang relevan. Implementasi menggunakan library `aio-pika` dengan handler async.

**3. Content-Based Router**  
`integration/router/main.py` mengimplementasikan routing table yang mengarahkan pesan ke queue tujuan berdasarkan nilai `event_type` dalam payload. Contoh: `PRESCRIPTION_ISSUED` → `q.transformer.inbound`; `DIAGNOSIS_COMPLETE` → `q.billing.charges`. Router juga melakukan evaluasi konten tambahan seperti usia pasien untuk routing prioritas.

**4. Message Translator (XML→JSON)**  
Komponen paling krusial untuk membuktikan heterogenitas. `integration/transformer/main.py` membaca pesan dari `q.transformer.inbound`, mendeteksi `source_format: xml`, mem-parsing XML prescription (`<PrescriptionDocument>` dengan namespace `urn:hospital:prescription:v1`), mengekstrak elemen `<Metadata>` dan `<DrugList>`, lalu menghasilkan JSON CDM yang valid untuk dikonsumsi Pharmacy Service.

**5. Publish-Subscribe**  
Event `PATIENT_REGISTERED` dipublikasikan ke fanout exchange `hospital.fanout.patient_registered`. RabbitMQ secara otomatis mendistribusikan satu pesan ke dua queue sekaligus: `q.medical.inbound` (untuk Medical Records membuat file pasien) dan `q.billing.charges` (untuk Billing membuat akun). Producer tidak perlu tahu siapa saja subscribernya.

**6. Aggregator**  
Billing Service mengimplementasikan pola Aggregator: ia mengumpulkan charge items dari berbagai sumber (consultation fee dari Medical, drug cost dari Pharmacy) dalam satu invoice. Invoice hanya di-*finalize* ketika semua komponen terkumpul — implementasi mengecek keberadaan `CONSULTATION` dan `PHARMACY` charge sebelum mengubah status invoice ke `READY_FOR_PAYMENT`.

**7. Canonical Data Model (CDM)**  
Semua pesan yang beredar di message broker menggunakan envelope standar: `{ message_id, event_type, source_system, source_format, timestamp, version, payload }`. Ini memastikan konsistensi dan memudahkan monitoring, tracing, dan debugging.

**8. Dead Letter Queue (DLQ)**  
Setiap queue utama dikonfigurasi dengan `x-dead-letter-exchange` yang mengarahkan pesan gagal ke `dlq.*` queues. Pesan ke DLQ ketika: melebihi TTL (86.400.000 ms = 24 jam), atau gagal diproses setelah retry. DLQ memungkinkan operator menginspeksi dan me-requeue pesan yang gagal tanpa kehilangan data.

**9. Saga / Process Manager**  
`integration/orchestrator/main.py` mengimplementasikan Saga Pattern untuk alur admission pasien. Orchestrator memanggil setiap langkah secara berurutan (create visit → notify medical), memantau hasil, dan menjalankan *compensating transaction* jika ada langkah yang gagal. Ini memastikan konsistensi data lintas sistem tanpa distributed transaction.

---

## BAB 3 — Transformasi dan Heterogenitas Data

### 3.1 Arsitektur Transformasi

Medical Records Service secara nativ menggunakan XML karena merepresentasikan legacy system berbasis HL7/SOAP yang umum di industri kesehatan. Saat dokter menerbitkan resep, service ini membangun dokumen XML lengkap:

```xml
<PrescriptionDocument xmlns="urn:hospital:prescription:v1" docId="...">
  <Metadata><VisitId>...</VisitId><PatientId>...</PatientId></Metadata>
  <DrugList>
    <Drug><Name>Amoxicillin 500mg</Name><Dosage>3x1</Dosage>...</Drug>
  </DrugList>
</PrescriptionDocument>
```

XML ini dipublikasikan ke RabbitMQ dengan `source_format: xml`. Transformer Service kemudian: (1) mendeteksi format XML dari header pesan; (2) mem-parse dengan `xml.etree.ElementTree` sambil menangani namespace; (3) mengekstrak elemen dengan helper `strip_ns()`; (4) membangun JSON CDM; (5) mempublikasikan ke `q.pharmacy.prescriptions`.

### 3.2 Field Mapping

| XML Element | JSON Field | Transformasi |
|-------------|------------|-------------|
| `<VisitId>` | `payload.visit_id` | String passthrough |
| `<PatientId>` | `payload.patient_id` | String passthrough |
| `<Drug><Name>` | `payload.drugs[].name` | Array flattening |
| `<Drug><Quantity>` | `payload.drugs[].quantity` | String → Integer |

### 3.3 Idempotency

Pharmacy Service mengecek apakah resep untuk `visit_id` tertentu sudah pernah diproses sebelum melakukan dispensing. Ini mencegah obat dikurangi dua kali jika terjadi duplicate message.

---

## BAB 4 — Containerization dan Konfigurasi

### 4.1 Container per Komponen

| Container | Image Base | Exposed Port |
|-----------|-----------|-------------|
| db-registration | postgres:15-alpine | internal |
| db-medical | postgres:15-alpine | internal |
| db-billing | postgres:15-alpine | internal |
| db-pharmacy | mongo:6-jammy | internal |
| rabbitmq | rabbitmq:3.12-management-alpine | 15672 (mgmt) |
| svc-registration | python:3.12-slim | internal |
| svc-medical-records | python:3.12-slim | internal |
| svc-pharmacy | python:3.12-slim | internal |
| svc-billing | python:3.12-slim | internal |
| integration-adapter | python:3.12-slim | internal |
| integration-router | python:3.12-slim | internal |
| integration-transformer | python:3.12-slim | internal |
| integration-orchestrator | python:3.12-slim | internal |
| api-gateway | nginx:1.25-alpine | 80 |
| monitoring | python:3.12-slim | 3000 |

Semua service menggunakan `healthcheck` sehingga `depends_on: condition: service_healthy` memastikan urutan startup yang benar.

### 4.2 Konfigurasi via Environment Variable

Tidak ada nilai sensitif yang hardcode. Semua konfigurasi (host DB, password, nama queue, URL service) diambil dari `os.environ`. File `.env` menyediakan default untuk development, dan dapat di-override dengan ConfigMap/Secret saat deployment ke Kubernetes.

### 4.3 Persistensi Data

Setiap database menggunakan named Docker volume (`pg_registration`, `pg_medical`, `pg_billing`, `mongo_pharmacy`, `rabbitmq_data`). Data tetap ada saat container restart; hanya `docker compose down -v` yang menghapus data.

---

## BAB 5 — Pembagian Tugas, Kendala, dan Solusi

### 5.1 Pembagian Tugas

| Anggota | Tanggung Jawab |
|---------|---------------|
| [Nama 1] | Registration Service, RabbitMQ configuration, API Gateway (Nginx), README |
| [Nama 2] | Medical Records Service (XML), Transformer Service, Laporan BAB 2-3 |
| [Nama 3] | Pharmacy Service (MongoDB), Billing Service, Orchestrator, Monitoring Dashboard |

### 5.2 Kendala dan Solusi

**Kendala 1: Race condition saat startup**  
*Masalah:* Service FastAPI mencoba connect ke database/RabbitMQ sebelum siap.  
*Solusi:* Implementasi retry loop 10x dengan sleep 3 detik, dikombinasikan dengan `healthcheck` Docker dan `depends_on: condition: service_healthy`.

**Kendala 2: XML namespace handling**  
*Masalah:* `xml.etree.ElementTree` menambahkan namespace `{urn:hospital:prescription:v1}` ke tag, menyebabkan XPath gagal.  
*Solusi:* Fungsi `strip_ns()` yang memotong prefix namespace dari nama tag, ditambah fallback tanpa namespace.

**Kendala 3: Duplicate message processing**  
*Masalah:* Pharmacy bisa menerima resep yang sama dua kali jika ada network retry.  
*Solusi:* Idempotency check menggunakan `visit_id` sebagai unique key sebelum melakukan dispensing.

**Kendala 4: MongoDB berbeda schema dari PostgreSQL**  
*Masalah:* Motor (async MongoDB driver) tidak memiliki connection pool management seperti asyncpg.  
*Solusi:* Menggunakan `AsyncIOMotorClient` dengan retry connection dan `db.command("ping")` sebagai health check.

### 5.3 Fitur Bonus yang Diimplementasikan

| Bonus | Poin | Status |
|-------|------|--------|
| Dead Letter Queue + retry | +2 | ✅ Implementasi lengkap dengan DLX per queue |
| Canonical Data Model | +1 | ✅ CDM envelope konsisten di semua pesan |
| Saga/Orchestration | +2 | ✅ Admission saga dengan kompensasi |
| Monitoring/observability | +2 | ✅ Dashboard real-time + WebSocket event stream |
| **Total Bonus** | **+7** | |
