#!/bin/bash

echo "=== Distributed KV Store Setup ==="
echo ""

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Step 1: Generate gRPC code
echo -e "${BLUE}Step 1: Generating gRPC code from proto file...${NC}"
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. kvstore.proto

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ gRPC code generated successfully${NC}"
else
    echo -e "${RED}✗ Failed to generate gRPC code${NC}"
    exit 1
fi

# Step 2: Build Docker images
echo -e "\n${BLUE}Step 2: Building Docker images...${NC}"

echo "Building leader image..."
docker build -t kvstore-leader:latest -f Dockerfile.leader .
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Leader image built${NC}"
else
    echo -e "${RED}✗ Failed to build leader image${NC}"
    exit 1
fi

echo "Building worker image..."
docker build -t kvstore-worker:latest -f Dockerfile.worker .
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Worker image built${NC}"
else
    echo -e "${RED}✗ Failed to build worker image${NC}"
    exit 1
fi

echo "Building dashboard image..."
docker build -t kvstore-dashboard:latest -f Dockerfile.dashboard .
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Dashboard image built${NC}"
else
    echo -e "${RED}✗ Failed to build dashboard image${NC}"
    exit 1
fi

# Step 3: Deploy to Kubernetes
echo -e "\n${BLUE}Step 3: Deploying to Kubernetes...${NC}"

echo "Deploying leader nodes..."
kubectl apply -f k8s-leader.yaml
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Leader deployed${NC}"
else
    echo -e "${RED}✗ Failed to deploy leader${NC}"
    exit 1
fi

echo "Waiting for leader to be ready..."
kubectl wait --for=condition=ready pod -l app=kvstore-leader --timeout=60s

echo "Deploying worker nodes..."
kubectl apply -f k8s-workers.yaml
if [ $? -eq 0 ]; then
    echo -e "${GREEN}✓ Workers deployed${NC}"
else
    echo -e "${RED}✗ Failed to deploy workers${NC}"
    exit 1
fi

echo "Waiting for workers to be ready..."
kubectl wait --for=condition=ready pod -l app=kvstore-worker --timeout=120s

# Step 4: Verify deployment
echo -e "\n${BLUE}Step 4: Verifying deployment...${NC}"

echo "Pods:"
kubectl get pods -l 'app in (kvstore-leader,kvstore-worker)'

echo -e "\nServices:"
kubectl get services -l 'app in (kvstore-leader,kvstore-worker)'

echo -e "\nPersistent Volume Claims:"
kubectl get pvc

# Step 5: Display access information
echo -e "\n${GREEN}=== Deployment Complete! ===${NC}"
echo ""
echo "Access Information:"
echo "  Leader Service: leader-service:50051 (internal)"
echo "  Leader External: localhost:30051 (NodePort)"
echo ""
echo "Testing the system:"
echo "  1. Run client: python client.py"
echo "  2. Port forward for dashboard: kubectl port-forward svc/leader-service 50051:50051"
echo ""
echo "Monitoring:"
echo "  View logs: kubectl logs -f <pod-name>"
echo "  Get cluster status: kubectl exec -it kvstore-leader-0 -- python -c 'from client import *; ...'"
echo ""
echo "Scaling:"
echo "  Add workers: kubectl scale statefulset kvstore-worker --replicas=5"
echo ""
echo "Cleanup:"
echo "  ./cleanup.sh"