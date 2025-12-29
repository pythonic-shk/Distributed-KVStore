# Dashboard Setup Guide

## Overview

The dashboard provides a web-based monitoring interface for your distributed key-value store. It displays:

- Cluster status (leader, workers, partitions)
- Performance metrics (operations, latency, storage)
- Individual worker health and statistics
- Real-time updates every 5 seconds

## Files Required

1. **dashboard.html** - The dashboard HTML/CSS/JavaScript
2. **Dockerfile.dashboard** - Container image definition
3. **k8s-dashboard.yaml** - Kubernetes deployment

## Quick Deployment

The dashboard is automatically deployed when you run `./setup.sh`.

### Manual Deployment

If you want to deploy it manually:

```bash
# Build the dashboard image
docker build -t kvstore-dashboard:latest -f Dockerfile.dashboard .

# For minikube/kind, load the image
minikube image load kvstore-dashboard:latest
# OR
kind load docker-image kvstore-dashboard:latest

# Deploy to Kubernetes
kubectl apply -f k8s-dashboard.yaml

# Wait for it to be ready
kubectl wait --for=condition=ready pod -l app=kvstore-dashboard --timeout=60s
```

## Accessing the Dashboard

### Option 1: NodePort (Default)

The dashboard is exposed on port 30080:

```bash
# Open in your browser
open http://localhost:30080

# Or on Linux
xdg-open http://localhost:30080

# Or manually visit: http://localhost:30080
```

### Option 2: Port Forwarding

If NodePort doesn't work (some environments):

```bash
# Forward port 8080 to dashboard
kubectl port-forward svc/dashboard-service 8080:80

# Access at: http://localhost:8080
```

### Option 3: LoadBalancer (Cloud environments)

Change the service type in `k8s-dashboard.yaml`:

```yaml
spec:
  type: LoadBalancer  # Change from NodePort
  ports:
    - port: 80
      targetPort: 80
```

Then get the external IP:

```bash
kubectl get svc dashboard-service
```

## Current State: Mock Data

**Important:** The dashboard currently displays **mock data** for demonstration purposes.

### Mock Data Shown

- Leader: kvstore-leader-0
- 3 Workers with sample metrics
- ~45K total keys
- ~136K total operations
- ~2.3ms average latency
- ~1.45 GB total storage

## Integrating with Real Data

To connect the dashboard to your actual cluster, you need to:

### Option 1: REST API Gatewa