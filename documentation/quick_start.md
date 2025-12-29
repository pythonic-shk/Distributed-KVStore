# Quick Start Guide - 5 Minutes to Running Cluster

## Step 1: Download All Files (1 min)

Download these artifacts from Claude and save to a directory called `distributed-kvstore`:

**Required Files:**
1. `kvstore.proto` - gRPC definitions
2. `leader.py` - Leader implementation  
3. `worker.py` - Worker implementation
4. `client.py` - Client library
5. `test_client.py` - Test script
6. `Dockerfile.leader` - Leader Docker image
7. `Dockerfile.worker` - Worker Docker image
8. `k8s-leader.yaml` - Leader K8s deployment
9. `k8s-workers.yaml` - Worker K8s deployment
10. `setup.sh` - Automated setup
11. `cleanup.sh` - Cleanup script
12. `requirements.txt` - Python dependencies

## Step 2: Install & Generate (1 min)

```bash
cd distributed-kvstore

# Install Python dependencies
pip install grpcio grpcio-tools protobuf

# Generate gRPC code
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. kvstore.proto
```

## Step 3: Build & Deploy (2 min)

```bash
# Make scripts executable
chmod +x setup.sh cleanup.sh

# Run automated setup
./setup.sh
```

This will:
- Build Docker images
- Deploy to Kubernetes
- Wait for pods to be ready
- Show cluster status

## Step 4: Test (1 min)

```bash
# Run comprehensive tests
python test_client.py
```

Expected output:
```
✓ Connected to cluster
✓ PUT operations successful
✓ GET operations successful
✓ DELETE operations successful
✓ Partition distribution verified
✓ Cluster status retrieved
✓ Worker metrics retrieved
✓ All tests completed!
```

## Step 5: Verify Cluster

```bash
# Check pods
kubectl get pods

# Should show:
# kvstore-leader-0    1/1     Running
# kvstore-leader-1    1/1     Running
# kvstore-worker-0    1/1     Running
# kvstore-worker-1    1/1     Running
# kvstore-worker-2    1/1     Running
```

## Quick Commands

```bash
# View logs
kubectl logs -f kvstore-leader-0
kubectl logs -f kvstore-worker-0

# Test manually
python
>>> from client import DistributedKVStoreClient
>>> c = DistributedKVStoreClient('localhost:30051')
>>> c.put('test', 'hello')
>>> c.get('test')
'hello'

# Scale workers
kubectl scale statefulset kvstore-worker --replicas=5

# Simulate failure
kubectl delete pod kvstore-worker-1

# Cleanup
./cleanup.sh
```

## Troubleshooting

**Pods not starting?**
```bash
kubectl describe pod kvstore-worker-0
# Check Events section for errors
```

**Connection refused?**
```bash
# Port forward as alternative
kubectl port-forward svc/leader-service 50051:50051
# Then connect to localhost:50051
```

**Image pull errors (minikube/kind)?**
```bash
# Load images into cluster
minikube image load kvstore-leader:latest
minikube image load kvstore-worker:latest
# Or for kind:
kind load docker-image kvstore-leader:latest
kind load docker-image kvstore-worker:latest
```

## What You Built

✅ **Distributed System** with 2 leaders + 3 workers  
✅ **Consistent Hashing** for data distribution  
✅ **3x Replication** for fault tolerance  
✅ **Write-Ahead Logging** for durability  
✅ **Automatic Failover** when nodes crash  
✅ **Dynamic Rebalancing** when nodes join/leave  
✅ **gRPC Communication** between all components  
✅ **Kubernetes Deployment** with persistent storage  
✅ **Comprehensive Metrics** for monitoring  

## Next Steps

1. Read `CONCEPTS.md` to understand the implementation
2. Read `DEPLOYMENT.md` for detailed setup guide
3. Experiment with failures (delete pods, watch recovery)
4. Try scaling (add more workers)
5. Deploy the React dashboard for visual monitoring

## File Summary

| File | Purpose | Lines |
|------|---------|-------|
| kvstore.proto | gRPC API definitions | ~200 |
| leader.py | Leader node logic | ~600 |
| worker.py | Worker node logic | ~500 |
| client.py | Client library | ~300 |
| test_client.py | Test suite | ~400 |
| k8s-*.yaml | Kubernetes configs | ~150 |
| Dockerfile.* | Container images | ~30 |

**Total:** ~2,200 lines of production-ready code!

---

You now have a fully functional distributed key-value store running on Kubernetes! 🎉