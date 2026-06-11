#!/bin/bash
# ============================================================
# Deploy Hospital Integration System ke Kubernetes
# Prerequisite: kubectl configured, Docker images built
# ============================================================

set -e

GREEN='\033[0;32m'
CYAN='\033[0;36m'
NC='\033[0m'

echo -e "${CYAN}Building Docker images...${NC}"
cd "$(dirname "$0")/.."

# Build semua images
docker build -t hospital/svc-registration:latest ./services/registration
docker build -t hospital/svc-medical-records:latest ./services/medical-records
docker build -t hospital/svc-pharmacy:latest ./services/pharmacy
docker build -t hospital/svc-billing:latest ./services/billing
docker build -t hospital/integration-adapter:latest ./integration/adapter
docker build -t hospital/integration-router:latest ./integration/router
docker build -t hospital/integration-transformer:latest ./integration/transformer
docker build -t hospital/integration-orchestrator:latest ./integration/orchestrator
docker build -t hospital/monitoring:latest ./monitoring

echo -e "${GREEN}✓ Images built${NC}"

echo -e "${CYAN}Deploying to Kubernetes...${NC}"
kubectl apply -f k8s/00-namespace-config.yaml
kubectl apply -f k8s/01-databases.yaml
kubectl apply -f k8s/02-rabbitmq.yaml

echo "Waiting for databases to be ready..."
kubectl wait --for=condition=ready pod -l app=rabbitmq -n hospital --timeout=120s

kubectl apply -f k8s/03-app-services.yaml
kubectl apply -f k8s/04-integration-layer.yaml

echo ""
echo -e "${GREEN}✓ Deployed to Kubernetes!${NC}"
echo ""
echo "Access:"
echo "  API Gateway:  http://localhost:30080"
echo "  Monitoring:   http://localhost:30300"
echo "  RabbitMQ:     http://localhost:31672"
echo ""
echo "Check status: kubectl get pods -n hospital"
echo "Scale transformer: kubectl scale deployment integration-transformer --replicas=4 -n hospital"
