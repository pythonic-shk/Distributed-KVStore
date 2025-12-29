#!/bin/bash

echo "=== Cleaning up Distributed KV Store ==="

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

# Delete Kubernetes resources
echo "Deleting Kubernetes resources..."
kubectl delete -f k8s-dashboard.yaml
kubectl delete -f k8s-workers.yaml
kubectl delete -f k8s-leader.yaml

# Delete PVCs
echo "Deleting Persistent Volume Claims..."
kubectl delete pvc -l app=kvstore-worker

# Wait for resources to be deleted
echo "Waiting for pods to terminate..."
kubectl wait --for=delete pod -l 'app in (kvstore-leader,kvstore-worker)' --timeout=60s

echo -e "${GREEN}✓ Cleanup complete!${NC}"
echo ""
echo "Note: Docker images are still available. To remove them:"
echo "  docker rmi kvstore-leader:latest kvstore-worker:latest"