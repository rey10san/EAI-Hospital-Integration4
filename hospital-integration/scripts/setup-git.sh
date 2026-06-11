#!/bin/bash
# Setup GitHub repository untuk Hospital Integration System
echo "Initializing git repository..."
git init
git add .
git commit -m "feat: initial hospital integration system

- 4 enterprise application services (Registration, Medical, Pharmacy, Billing)
- Integration layer: Adapter, Router (CBR), Transformer (XML→JSON), Orchestrator (Saga)
- RabbitMQ with 9 EIP patterns: Channel, Endpoint, Pub-Sub, CBR, Translator, Aggregator, CDM, DLQ, Saga
- Full Docker containerization with docker-compose
- Real-time monitoring dashboard
- Complete documentation and demo script"

echo ""
echo "Repository initialized!"
echo ""
echo "To push to GitHub:"
echo "  git remote add origin https://github.com/USERNAME/hospital-integration.git"
echo "  git push -u origin main"
