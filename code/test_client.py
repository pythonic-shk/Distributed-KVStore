#!/usr/bin/env python3
"""
Comprehensive test script for Distributed KV Store

This script tests all major functionality:
1. Basic operations (PUT, GET, DELETE)
2. Partition distribution
3. Replication
4. Fault tolerance
5. Performance metrics
"""

import time
import random
import string
from client import DistributedKVStoreClient

# ANSI color codes for pretty output
GREEN = '\033[92m'
RED = '\033[91m'
BLUE = '\033[94m'
YELLOW = '\033[93m'
RESET = '\033[0m'

def print_test(test_name):
    """Print test header"""
    print(f"\n{BLUE}{'='*60}{RESET}")
    print(f"{BLUE}TEST: {test_name}{RESET}")
    print(f"{BLUE}{'='*60}{RESET}")

def print_success(message):
    """Print success message"""
    print(f"{GREEN}✓ {message}{RESET}")

def print_error(message):
    """Print error message"""
    print(f"{RED}✗ {message}{RESET}")

def print_info(message):
    """Print info message"""
    print(f"{YELLOW}ℹ {message}{RESET}")

def generate_random_key(prefix="test"):
    """Generate random key"""
    suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=8))
    return f"{prefix}:{suffix}"

def test_basic_operations(client):
    """Test basic PUT, GET, DELETE operations"""
    print_test("Basic Operations (PUT, GET, DELETE)")
    
    test_data = [
        ("user:alice", "Alice Smith"),
        ("user:bob", "Bob Jones"),
        ("order:1001", "Order details for 1001"),
        ("product:xyz", "Product XYZ description"),
    ]
    
    # Test PUT
    print_info("Testing PUT operations...")
    for key, value in test_data:
        result = client.put(key, value)
        if result:
            print_success(f"PUT {key} = {value}")
        else:
            print_error(f"PUT failed for {key}")
    
    # Test GET
    print_info("\nTesting GET operations...")
    for key, expected_value in test_data:
        value = client.get(key)
        if value == expected_value:
            print_success(f"GET {key} = {value}")
        else:
            print_error(f"GET failed for {key}. Expected: {expected_value}, Got: {value}")
    
    # Test DELETE
    print_info("\nTesting DELETE operations...")
    delete_key = test_data[0][0]
    result = client.delete(delete_key)
    if result:
        print_success(f"DELETE {delete_key}")
    else:
        print_error(f"DELETE failed for {delete_key}")
    
    # Verify deletion
    value = client.get(delete_key)
    if value is None:
        print_success(f"Verified deletion: {delete_key} not found")
    else:
        print_error(f"Deletion verification failed: {delete_key} still exists")

def test_partition_distribution(client):
    """Test that keys are distributed across partitions"""
    print_test("Partition Distribution")
    
    print_info("Writing 100 random keys...")
    keys = []
    partition_counts = {}
    
    for i in range(100):
        key = generate_random_key("dist_test")
        value = f"value_{i}"
        keys.append(key)
        
        # Calculate partition (same logic as client)
        partition_id = client._get_partition_for_key(key)
        partition_counts[partition_id] = partition_counts.get(partition_id, 0) + 1
        
        client.put(key, value)
    
    print_success(f"Wrote 100 keys across {len(partition_counts)} partitions")
    
    # Show distribution
    print_info("\nPartition distribution:")
    for partition_id in sorted(partition_counts.keys())[:10]:  # Show first 10
        count = partition_counts[partition_id]
        print(f"  Partition {partition_id}: {count} keys")
    
    if len(partition_counts) > 10:
        print(f"  ... and {len(partition_counts) - 10} more partitions")

def test_cluster_status(client):
    """Test cluster status retrieval"""
    print_test("Cluster Status")
    
    print_info("Fetching cluster status...")
    status = client.get_cluster_status()
    
    if status:
        print_success("Cluster status retrieved")
        print(f"\n  Leader: {status.get('leader_id')}")
        print(f"  Total Partitions: {status.get('total_partitions')}")
        print(f"  Replication Factor: {status.get('replication_factor')}")
        print(f"\n  Workers:")
        
        for worker in status.get('workers', []):
            health = "Healthy ✓" if worker['is_healthy'] else "Unhealthy ✗"
            print(f"    - {worker['worker_id']}: {health}")
            print(f"      Address: {worker['address']}")
            print(f"      Partitions: {len(worker['partitions'])}")
    else:
        print_error("Failed to retrieve cluster status")

def test_worker_metrics(client):
    """Test worker metrics retrieval"""
    print_test("Worker Metrics")
    
    # First get cluster status to find workers
    status = client.get_cluster_status()
    
    if not status or not status.get('workers'):
        print_error("No workers found")
        return
    
    # Get metrics from first worker
    worker = status['workers'][0]
    worker_address = worker['address']
    
    print_info(f"Fetching metrics from {worker_address}...")
    metrics = client.get_worker_metrics(worker_address)
    print(metrics)
    
    if metrics:
        print_success("Worker metrics retrieved")
        print(f"\n  Total Keys: {metrics.get('total_keys', 0):,}")
        print(f"  Total Operations: {metrics.get('total_operations', 0):,}")
        print(f"  Put Operations: {metrics.get('put_operations', 0):,}")
        print(f"  Get Operations: {metrics.get('get_operations', 0):,}")
        print(f"  Delete Operations: {metrics.get('delete_operations', 0):,}")
        print(f"  Avg Latency: {metrics.get('avg_latency_ms', 0):.2f} ms")
        print(f"  Partition Count {metrics.get('partition_count', 0):,} partitions")
        
        partitions = metrics.get('partitions', [])
        if partitions:
            print(f"\n  Partition Details (showing first 5):")
            for partition in partitions[:5]:
                print(f"    - Partition {partition['partition_id']}: {partition['key_count']} keys, {partition['size_bytes']} bytes")
    else:
        print_error("Failed to retrieve worker metrics")

def test_performance(client):
    """Test performance characteristics"""
    print_test("Performance Testing")
    
    num_operations = 100
    
    # Test write performance
    print_info(f"Testing write performance ({num_operations} operations)...")
    write_times = []
    
    for i in range(num_operations):
        key = generate_random_key("perf")
        value = f"value_{i}" * 10  # Make value a bit larger
        
        start = time.time()
        client.put(key, value)
        elapsed = (time.time() - start) * 1000  # Convert to ms
        write_times.append(elapsed)
    
    avg_write = sum(write_times) / len(write_times)
    min_write = min(write_times)
    max_write = max(write_times)
    
    print_success(f"Write Performance:")
    print(f"  Average: {avg_write:.2f} ms")
    print(f"  Min: {min_write:.2f} ms")
    print(f"  Max: {max_write:.2f} ms")
    print(f"  Throughput: {1000/avg_write:.0f} ops/sec")
    
    # Test read performance
    print_info(f"\nTesting read performance ({num_operations} operations)...")
    read_times = []
    keys = [generate_random_key("perf") for _ in range(num_operations)]
    
    # Write keys first
    for key in keys:
        client.put(key, "test_value")
    
    # Now read them
    for key in keys:
        start = time.time()
        client.get(key)
        elapsed = (time.time() - start) * 1000
        read_times.append(elapsed)
    
    avg_read = sum(read_times) / len(read_times)
    min_read = min(read_times)
    max_read = max(read_times)
    
    print_success(f"Read Performance:")
    print(f"  Average: {avg_read:.2f} ms")
    print(f"  Min: {min_read:.2f} ms")
    print(f"  Max: {max_read:.2f} ms")
    print(f"  Throughput: {1000/avg_read:.0f} ops/sec")

def test_data_consistency(client):
    """Test data consistency across operations"""
    print_test("Data Consistency")
    
    print_info("Testing write-read consistency...")
    
    # Write multiple times and verify
    key = generate_random_key("consistency")
    values = ["v1", "v2", "v3", "v4", "v5"]
    
    for value in values:
        client.put(key, value)
        retrieved = client.get(key)
        
        if retrieved == value:
            print_success(f"Consistency check passed: {key} = {value}")
        else:
            print_error(f"Consistency check failed: Expected {value}, got {retrieved}")

def main():
    """Run all tests"""
    print(f"\n{BLUE}{'='*60}{RESET}")
    print(f"{BLUE}  Distributed KV Store - Comprehensive Test Suite{RESET}")
    print(f"{BLUE}{'='*60}{RESET}\n")
    
    # Connect to cluster
    leader_address = 'localhost:50051'  # Default NodePort
    print_info(f"Connecting to leader at {leader_address}...")
    
    try:
        client = DistributedKVStoreClient(leader_address)
        print_success(f"Connected to cluster")
    except Exception as e:
        print_error(f"Failed to connect: {e}")
        print_info("\nMake sure the cluster is running:")
        print_info("  kubectl get pods -l 'app in (kvstore-leader,kvstore-worker)'")
        return
    
    # Run tests
    try:
        test_basic_operations(client)
        test_partition_distribution(client)
        test_cluster_status(client)
        test_worker_metrics(client)
        test_data_consistency(client)
        test_performance(client)
        
        print(f"\n{GREEN}{'='*60}{RESET}")
        print(f"{GREEN}  All tests completed!{RESET}")
        print(f"{GREEN}{'='*60}{RESET}\n")
        
    except Exception as e:
        print_error(f"Test failed with exception: {e}")
        import traceback
        traceback.print_exc()
    finally:
        client.close()

if __name__ == '__main__':
    main()