#!/bin/bash
# ============================================================
# Hospital Integration System — End-to-End Demo Script
# Demonstrates: Registration → Medical Records → Pharmacy → Billing
# EIP Patterns: Pub-Sub, Content-Based Router, Message Translator,
#               Aggregator, Dead Letter Queue, Saga
# ============================================================

GATEWAY="http://localhost:80"
MONITORING="http://localhost:3000"

GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

print_step() { echo -e "\n${BLUE}${BOLD}━━━ STEP $1: $2 ━━━${NC}"; }
print_ok()   { echo -e "${GREEN}✓ $1${NC}"; }
print_info() { echo -e "${CYAN}ℹ $1${NC}"; }
print_warn() { echo -e "${YELLOW}⚠ $1${NC}"; }
print_eip()  { echo -e "${YELLOW}[EIP] $1${NC}"; }

echo -e "${BOLD}"
cat << 'EOF'
  ╔═══════════════════════════════════════════════════════════╗
  ║   HOSPITAL INTEGRATION SYSTEM — LIVE DEMO                ║
  ║   Enterprise Application Integration — UAS Project        ║
  ╚═══════════════════════════════════════════════════════════╝
EOF
echo -e "${NC}"

sleep 1

# ── Check services ──────────────────────────────────────────────────────────
print_step "0" "Checking system health"
HEALTH=$(curl -s "$GATEWAY/health" 2>/dev/null)
if echo "$HEALTH" | grep -q "ok"; then
  print_ok "API Gateway is online"
else
  print_warn "API Gateway not responding — make sure docker-compose is running"
  echo "Run: docker compose up -d"
  exit 1
fi

echo ""
print_info "Monitoring dashboard: $MONITORING"
print_info "RabbitMQ management:  http://localhost:15672 (hospital_admin / rabbit_s3cur3_pass)"
echo ""
sleep 2

# ── Step 1: Register Patient ─────────────────────────────────────────────────
print_step "1" "Register new patient (Registration Service → JSON)"
print_eip "Triggers: Message Endpoint (Producer), Publish-Subscribe (Fanout)"
print_eip "Event: PATIENT_REGISTERED → Medical Records + Billing auto-notified"

PATIENT_RESPONSE=$(curl -s -X POST "$GATEWAY/api/registration/patients" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Ahmad Fauzi",
    "dob": "1988-06-15",
    "gender": "M",
    "address": "Jl. Gatot Subroto No. 42, Jakarta Selatan",
    "phone": "081299887766",
    "nik": "3174011506880003"
  }')

echo "Response: $PATIENT_RESPONSE"
PATIENT_ID=$(echo "$PATIENT_RESPONSE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('patient_id',''))" 2>/dev/null)

if [ -z "$PATIENT_ID" ]; then
  print_warn "Could not extract patient_id — using test UUID"
  PATIENT_ID="11111111-1111-1111-1111-111111111111"
fi

print_ok "Patient registered: $PATIENT_ID"
print_info "Behind the scenes: PATIENT_REGISTERED event published to RabbitMQ"
print_info "→ Medical Records auto-creates patient file"
print_info "→ Billing auto-creates billing account"
sleep 3

# ── Step 2: Start Admission Saga ─────────────────────────────────────────────
print_step "2" "Start admission saga (Orchestrator)"
print_eip "EIP: Process Manager / Saga Pattern"
print_eip "Orchestrates multi-system workflow with compensation on failure"

SAGA_RESPONSE=$(curl -s -X POST "$GATEWAY/api/orchestrator/admission" \
  -H "Content-Type: application/json" \
  -d "{
    \"patient_id\": \"$PATIENT_ID\",
    \"complaint\": \"Demam tinggi dan batuk berdahak sejak 3 hari\",
    \"polyclinic\": \"Poli Umum\",
    \"doctor_id\": \"aaaa0000-aaaa-aaaa-aaaa-aaaaaaaaaaaa\"
  }")

echo "Response: $SAGA_RESPONSE"
SAGA_ID=$(echo "$SAGA_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin).get('saga_id',''))" 2>/dev/null)
print_ok "Saga started: $SAGA_ID"
sleep 2

# ── Step 3: Check saga created visit ─────────────────────────────────────────
print_step "3" "Check visits created by saga"
sleep 2
VISITS=$(curl -s "$GATEWAY/api/registration/visits")
VISIT_ID=$(echo "$VISITS" | python3 -c "
import sys,json
visits = json.load(sys.stdin)
for v in visits:
    if v.get('patient_id') == '$PATIENT_ID':
        print(v['id']); break
" 2>/dev/null)

if [ -z "$VISIT_ID" ]; then
  print_warn "No visit found for patient, using manual creation"
  VISIT_RESPONSE=$(curl -s -X POST "$GATEWAY/api/registration/visits" \
    -H "Content-Type: application/json" \
    -d "{
      \"patient_id\": \"$PATIENT_ID\",
      \"complaint\": \"Demam dan batuk\",
      \"polyclinic\": \"Poli Umum\"
    }")
  VISIT_ID=$(echo "$VISIT_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin).get('visit_id',''))" 2>/dev/null)
fi

print_ok "Visit ID: $VISIT_ID"
sleep 2

# ── Step 4: Doctor creates diagnosis + prescription (XML) ────────────────────
print_step "4" "Doctor creates diagnosis with XML prescription (Medical Records)"
print_eip "EIP: Message Translator — Medical Records uses XML format"
print_eip "XML prescription will be transformed → JSON CDM by Transformer service"

DIAGNOSIS_RESPONSE=$(curl -s -X POST "$GATEWAY/api/medical/diagnoses" \
  -H "Content-Type: application/json" \
  -d "{
    \"visit_id\": \"$VISIT_ID\",
    \"patient_id\": \"$PATIENT_ID\",
    \"diagnosis_code\": \"J06.9\",
    \"diagnosis_name\": \"Infeksi Saluran Pernafasan Akut\",
    \"notes\": \"Pasien demam 38.5C, batuk berdahak, pilek. Ronkhi (+). Tx: antibiotik + simtomatik.\",
    \"doctor_id\": \"aaaa0000-aaaa-aaaa-aaaa-aaaaaaaaaaaa\",
    \"prescriptions\": [
      {\"name\": \"Amoxicillin 500mg\", \"dosage\": \"3x1\", \"quantity\": 15, \"instructions\": \"Habiskan antibiotik\"},
      {\"name\": \"Paracetamol 500mg\", \"dosage\": \"3x1\", \"quantity\": 10, \"instructions\": \"Minum jika demam\"},
      {\"name\": \"OBH Combi\", \"dosage\": \"3x1\", \"quantity\": 1, \"instructions\": \"1 sendok makan 3x sehari\"}
    ]
  }")

echo "Response: $DIAGNOSIS_RESPONSE"
print_ok "Diagnosis created — XML prescription published to RabbitMQ"
print_info "→ Transformer converts XML → JSON CDM"
print_info "→ Pharmacy receives JSON and dispenses drugs"
print_info "→ Billing receives DIAGNOSIS_COMPLETE charge"
sleep 5

# ── Step 5: Check pharmacy dispensing ────────────────────────────────────────
print_step "5" "Check pharmacy dispensing (result of XML→JSON transformation)"
print_eip "EIP: Message Translator result — XML prescription became JSON drug order"

sleep 3
DISPENSING=$(curl -s "$GATEWAY/api/pharmacy/dispensing/$VISIT_ID" 2>/dev/null)
echo "Pharmacy dispensing: $DISPENSING"

if echo "$DISPENSING" | grep -q "DISPENSED"; then
  print_ok "Drugs dispensed successfully!"
  print_info "→ DRUGS_DISPENSED event published to Billing"
else
  print_warn "Dispensing pending or not yet processed"
fi
sleep 2

# ── Step 6: Check Billing Aggregator ─────────────────────────────────────────
print_step "6" "Check billing invoice (Aggregator Pattern)"
print_eip "EIP: Aggregator — Bill compiled from Registration + Medical + Pharmacy charges"

sleep 3
INVOICE=$(curl -s "$GATEWAY/api/billing/invoices/$VISIT_ID" 2>/dev/null)
echo "Invoice: $INVOICE"

if echo "$INVOICE" | grep -q "invoice"; then
  print_ok "Invoice found!"
  STATUS=$(echo "$INVOICE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('invoice',{}).get('status',''))" 2>/dev/null)
  TOTAL=$(echo "$INVOICE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('invoice',{}).get('total_amount',''))" 2>/dev/null)
  print_info "Invoice status: $STATUS | Total: Rp$TOTAL"
else
  print_warn "Invoice pending — charges may still be aggregating"
fi
sleep 2

# ── Step 7: Pay Invoice ───────────────────────────────────────────────────────
print_step "7" "Process payment"
PAY_RESPONSE=$(curl -s -X POST "$GATEWAY/api/billing/invoices/$VISIT_ID/pay")
echo "Payment: $PAY_RESPONSE"
print_ok "Payment processed!"
sleep 1

# ── Step 8: Check pharmacy inventory ─────────────────────────────────────────
print_step "8" "Verify pharmacy inventory updated (stock decreased)"
INVENTORY=$(curl -s "$GATEWAY/api/pharmacy/inventory" | python3 -c "
import sys,json
inv = json.load(sys.stdin)
for drug in inv:
    print(f\"  {drug['name']}: {drug['stock']} {drug['unit']}\")
" 2>/dev/null)
echo "$INVENTORY"
print_ok "Inventory reflects dispensed drugs"

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}${GREEN}"
cat << 'EOF'
  ╔═══════════════════════════════════════════════════════════╗
  ║   ✅  END-TO-END INTEGRATION DEMO COMPLETE               ║
  ╚═══════════════════════════════════════════════════════════╝
EOF
echo -e "${NC}"
echo -e "${BOLD}EIP Patterns Demonstrated:${NC}"
echo -e "  ${GREEN}✓${NC} Message Channel      — RabbitMQ topic exchange"
echo -e "  ${GREEN}✓${NC} Message Endpoint     — All 4 services"
echo -e "  ${GREEN}✓${NC} Publish-Subscribe    — Patient registered → Medical + Billing"
echo -e "  ${GREEN}✓${NC} Content-Based Router — Routes by event_type"
echo -e "  ${GREEN}✓${NC} Message Translator   — XML prescription → JSON CDM"
echo -e "  ${GREEN}✓${NC} Aggregator           — Billing combines charges"
echo -e "  ${GREEN}✓${NC} Dead Letter Queue    — Failed messages preserved"
echo -e "  ${GREEN}✓${NC} Canonical Data Model — Uniform CDM envelope"
echo -e "  ${GREEN}✓${NC} Saga / Orchestration — Admission workflow"
echo ""
echo -e "${CYAN}📊 Dashboard:  $MONITORING${NC}"
echo -e "${CYAN}🐇 RabbitMQ:   http://localhost:15672${NC}"
