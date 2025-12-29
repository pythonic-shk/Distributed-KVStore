# Deployment Guide - Distributed KV Store

Complete step-by-step guide to deploy the distributed key-value store on your local Kubernetes cluster.

## Prerequisites Checklist

Before starting, ensure you have:

- [ ] **Python 3.9+** installed
  ```bash
  python --version  # Should show 3.9 or higher
  ```

- [ ] **Docker** installed and running
  ```bash
  docker --version
  docker ps  # Should not error
  ```

- [ ] **Kubernetes** cluster (one of):
  - Docker Desktop with Kubernetes enabled
  - Minikube: `minikube start`
  - kind: `kind create cluster`

- [ ] **kubectl** installed and configured
  ```bash
  kubectl version --client
  kubectl cluster-info  # Should show cluster details
  ```

- [ ] **Git** (to clone/download files)

---

## Step 1: Project Setup

### 1.1 Create Project Directory

```bash
mkdir distributed-kvstore
cd distributed-kvstore
```

### 1.2 Create All Project Files

Create the following files in your project directory. Copy the content from the artifacts I've created:

**Protocol Definitions:**
- `kvstore.proto` - gRPC service definitions

**Application Code:**
- `leader.py` - Leader node implementation
- `worker.py` - Worker node implementation  
- `client.py` - Client library
- `test_client.py` - Test script

**Docker Configuration:**
- `Dockerfile.leader` - Leader container image
- `Dockerfile.worker` - Worker container image

**Kubernetes Manifests:**
- `k8s-leader.yaml` - Leader deployment
- `k8s-workers.yaml` - Worker deployment

**Scripts:**
- `setup.sh` - Automated setup script
- `cleanup.sh` - Cleanup script
- `requirements.txt` - Python dependencies

**Documentation:**
- `README.md` - Main documentation
- `CONCEPTS.md` - Concepts explanation
- `DEPLOYMENT.md` - This file

### 1.3 Verify File Structure

```bash
ls -la
# Should show all files listed above
```

---

## Step 2: Install Python Dependencies

### 2.1 Create Virtual Environment (Recommended)

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

### 2.2 Install Dependencies

```bash
pip install -r requirements.txt
```

Expected output:
```
Successfully installed grpcio-1.60.0 grpcio-tools-1.60.0 protobuf-4.25.1
```

### 2.3 Generate gRPC Code

```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. kvstore.proto
```

This creates:
- `kvstore_pb2.py` - Message classes
- `kvstore_pb2_grpc.py` - Service stubs

Verify:
```bash
ls -la kvstore_pb2*
# Should show both generated files
```

---

## Step 3: Build Docker Images

### 3.1 Build Leader Image

```bash
docker build -t kvstore-leader:latest -f Dockerfile.leader .
```

Expected output:
```
Successfully built <image-id>
Successfully tagged kvstore-leader:latest
```

### 3.2 Build Worker Image

```bash
docker build -t kvstore-worker:latest -f Dockerfile.worker .
```

### 3.3 Verify Images

```bash
docker images | grep kvstore
```

Should show:
```
kvstore-leader    latest    <image-id>    X minutes ago    XXX MB
kvstore-worker    latest    <image-id>    X minutes ago    XXX MB
```

### 3.4 Load Images into Kubernetes (if using minikube/kind)

**For Minikube:**
```bash
minikube image load kvstore-leader:latest
minikube image load kvstore-worker:latest
```

**For kind:**
```bash
kind load docker-image kvstore-leader:latest
kind load docker-image kvstore-worker:latest
```

**For Docker Desktop:** Images are automatically available.

---

## Step 4: Deploy to Kubernetes

### 4.1 Automated Deployment (Recommended)

```bash
chmod +x setup.sh
./setup.sh
```

The script will:
1. ✓ Generate gRPC code
2. ✓ Build Docker images  
3. ✓ Deploy leader nodes (2 replicas: primary + standby)
4. ✓ Deploy worker nodes (3 replicas for 3x replication)
5. ✓ Wait for pods to be ready
6. ✓ Display cluster status

### 4.2 Manual Deployment (Alternative)

If you prefer manual steps:

```bash
# Deploy leader
kubectl apply -f k8s-leader.yaml

# Wait for leader to be ready
kubectl wait --for=condition=ready pod -l app=kvstore-leader --timeout=60s

# Deploy workers
kubectl apply -f k8s-workers.yaml

# Wait for workers to be ready
kubectl wait --for=condition=ready pod -l app=kvstore-worker --timeout=120s
```

### 4.3 Verify Deployment

```bash
# Check pods
kubectl get pods -l 'app in (kvstore-leader,kvstore-worker)'
```

Expected output:
```
NAME                READY   STATUS    RESTARTS   AGE
kvstore-leader-0    1/1     Running   0          2m
kvstore-leader-1    1/1     Running   0          2m
kvstore-worker-0    1/1     Running   0          1m
kvstore-worker-1    1/1     Running   0          1m
kvstore-worker-2    1/1     Running   0          1m
```

All pods should be **Running** and **1/1 Ready**.

```bash
# Check services
kubectl get services -l 'app in (kvstore-leader,kvstore-worker)'
```

Expected output:
```
NAME               TYPE        CLUSTER-IP      PORT(S)
leader-service     ClusterIP   10.96.xxx.xxx   50051/TCP
leader-external    NodePort    10.96.xxx.xxx   50051:30051/TCP
worker-service     ClusterIP   None            50052/TCP
```

```bash
# Check persistent volumes
kubectl get pvc
```

Expected output:
```
NAME                           STATUS   VOLUME   CAPACITY
worker-storage-kvstore-worker-0   Bound    pvc-xxx   5Gi
worker-storage-kvstore-worker-1   Bound    pvc-xxx   5Gi
worker-storage-kvstore-worker-2   Bound    pvc-xxx   5Gi
```

---

## Step 5: Test the System

### 5.1 Run Automated Tests

```bash
python test_client.py
```

This will run comprehensive tests:
- ✓ Basic operations (PUT, GET, DELETE)
- ✓ Partition distribution
- ✓ Cluster status
- ✓ Worker metrics
- ✓ Data consistency
- ✓ Performance benchmarks

### 5.2 Manual Testing

```bash
python
```

```python
from client import DistributedKVStoreClient

# Connect to cluster
client = DistributedKVStoreClient('localhost:30051')

# Store data
client.put('user:alice', 'Alice Smith')
client.put('user:bob', 'Bob Jones')
client.put('order:1001', 'Order details')

# Retrieve data
print(client.get('user:alice'))  # Should print: Alice Smith

# Delete data
client.delete('user:alice')
print(client.get('user:alice'))  # Should print: None

# Check cluster status
status = client.get_cluster_status()
print(f"Leader: {status['leader_id']}")
print(f"Workers: {len(status['workers'])}")

# Get worker metrics
workers = status['workers']
if workers:
    metrics = client.get_worker_metrics(workers[0]['address'])
    print(f"Total keys: {metrics['total_keys']}")
    print(f"Avg latency: {metrics['avg_latency_ms']} ms")

client.close()
```

---

## Step 6: Access Logs and Monitoring

### 6.1 View Pod Logs

```bash
# Leader logs
kubectl logs -f kvstore-leader-0

# Worker logs
kubectl logs -f kvstore-worker-0

# All workers
kubectl logs -f -l app=kvstore-worker
```

### 6.2 Check Pod Details

```bash
# Describe pod (shows events, resource usage)
kubectl describe pod kvstore-worker-0

# Get pod metrics (requires metrics-server)
kubectl top pods
```

### 6.3 Port Forwarding (for direct access)

```bash
# Forward leader port
kubectl port-forward svc/leader-service 50051:50051

# Now you can connect to localhost:50051 directly
```

---

## Step 7: Test Fault Tolerance

### 7.1 Simulate Worker Failure

```bash
# Delete a worker pod
kubectl delete pod kvstore-worker-1

# Watch recovery
kubectl get pods -w

# Check leader logs to see rebalancing
kubectl logs -f kvstore-leader-0
```

Expected behavior:
1. Pod terminates
2. Kubernetes restarts it automatically (StatefulSet)
3. Worker re-registers with leader
4. Leader assigns partitions
5. Data is recovered from WAL

### 7.2 Simulate Leader Failure

```bash
# Delete primary leader
kubectl delete pod kvstore-leader-0

# Standby becomes primary
kubectl logs kvstore-leader-1
```

Expected behavior:
1. Primary leader terminates
2. Standby detects failure
3. Standby starts election
4. Standby becomes new primary
5. Workers reconnect to new leader

### 7.3 Test Data Durability

```bash
# Write some data
python -c "from client import *; c = DistributedKVStoreClient('localhost:30051'); c.put('durable', 'test'); print('Written')"

# Delete ALL worker pods
kubectl delete pods -l app=kvstore-worker

# Wait for restart
kubectl wait --for=condition=ready pod -l app=kvstore-worker --timeout=120s

# Verify data is still there
python -c "from client import *; c = DistributedKVStoreClient('localhost:30051'); print(c.get('durable'))"
# Should print: test
```

---

## Step 8: Scaling

### 8.1 Scale Up Workers

```bash
# Scale from 3 to 5 workers
kubectl scale statefulset kvstore-worker --replicas=5

# Watch new workers start
kubectl get pods -w -l app=kvstore-worker
```

Expected behavior:
1. New pods `kvstore-worker-3` and `kvstore-worker-4` created
2. New workers register with leader
3. Leader assigns partitions to new workers
4. System rebalances automatically

### 8.2 Verify Rebalancing

```bash
# Check leader logs
kubectl logs kvstore-leader-0 | grep -i "assign\|rebalanc"

# Get cluster status
python -c "from client import *; c = DistributedKVStoreClient('localhost:30051'); s = c.get_cluster_status(); print(f'Workers: {len(s[\"workers\"])}')"
```

### 8.3 Scale Down (Carefully!)

```bash
# Scale back to 3 workers
kubectl scale statefulset kvstore-worker --replicas=3
```

⚠️ **Warning**: Scaling down removes workers. The system will rebalance, but if you scale down below replication factor, you may lose data!

---

## Troubleshooting

### Problem: Pods Not Starting

```bash
# Check pod status
kubectl describe pod kvstore-worker-0

# Common issues:
# 1. Image pull error → Verify images are loaded
# 2. Resource limits → Check node resources
# 3. PVC pending → Check storage class
```

**Solutions:**
```bash
# Reload images (minikube/kind)
minikube image load kvstore-worker:latest

# Check storage classes
kubectl get storageclass

# Check node resources
kubectl top nodes
```

### Problem: Connection Refused

```bash
# Verify services
kubectl get svc

# Check if NodePort is accessible
curl http://localhost:30051

# Port forward as alternative
kubectl port-forward svc/leader-service 50051:50051
```

### Problem: Persistent Volume Issues

```bash
# Check PVC status
kubectl get pvc

# If pending, check storage class
kubectl get storageclass

# For minikube, enable storage
minikube addons enable storage-provisioner
```

### Problem: Worker Not Registering

```bash
# Check worker logs
kubectl logs kvstore-worker-0

# Check if leader service is reachable
kubectl exec -it kvstore-worker-0 -- nslookup leader-service

# Verify environment variables
kubectl exec -it kvstore-worker-0 -- env | grep LEADER
```

---

## Cleanup

### Complete Cleanup

```bash
chmod +x cleanup.sh
./cleanup.sh
```

Or manually:

```bash
# Delete all resources
kubectl delete -f k8s-workers.yaml
kubectl delete -f k8s-leader.yaml

# Delete PVCs (data will be lost!)
kubectl delete pvc -l app=kvstore-worker

# Optionally, remove Docker images
docker rmi kvstore-leader:latest kvstore-worker:latest

# Remove generated files
rm kvstore_pb2.py kvstore_pb2_grpc.py
```

---

## Next Steps

After successful deployment:

1. **Explore the Dashboard**: Set up the React dashboard to visualize metrics
2. **Performance Testing**: Run load tests to understand system limits
3. **Experiment with Failures**: Try different failure scenarios
4. **Customize Configuration**: Adjust partition count, replication factor
5. **Add Features**: Implement TTL, secondary indexes, etc.

---

## Quick Reference

### Common Commands

```bash
# View cluster status
kubectl get pods,svc,pvc

# Follow logs
kubectl logs -f kvstore-leader-0

# Execute command in pod
kubectl exec -it kvstore-worker-0 -- /bin/bash

# Scale workers
kubectl scale statefulset kvstore-worker --replicas=N

# Delete and restart a pod
kubectl delete pod kvstore-worker-0

# Access Python shell in pod
kubectl exec -it kvstore-worker-0 -- python
```

### Access Points

- **Leader Internal**: `leader-service:50051`
- **Leader External**: `localhost:30051`
- **Worker Internal**: `worker-service:50052`
- **Worker Pods**: `kvstore-worker-0.worker-service:50052`

### File Locations in Pods

- **WAL files**: `/data/partition_*.wal`
- **Snapshots**: `/data/partition_*.snapshot`
- **Application code**: `/app/*.py`

---

## Support

If you encounter issues:

1. Check logs: `kubectl logs <pod-name>`
2. Describe pod: `kubectl describe pod <pod-name>`
3. Check events: `kubectl get events --sort-by=.metadata.creationTimestamp`
4. Verify connectivity: `kubectl exec -it <pod> -- curl http://service:port`

---

Happy distributing! 🚀