#!/usr/bin/env python3
"""
Worker Node Implementation for Distributed KV Store

FUNCTIONAL CONCEPTS IMPLEMENTED:
1. Data Storage - Persistent key-value storage with write-ahead logging
2. Partition Management - Handles multiple partitions with disk persistence
3. Replication - Accepts and stores replicated data from other workers
4. Health Monitoring - Regular heartbeat with leader

NON-FUNCTIONAL CONCEPTS IMPLEMENTED:
1. Durability - WAL ensures data survives crashes
2. Fault Tolerance - Can recover from crashes using WAL replay
3. Performance - Asynchronous operations, batched writes, in-memory caching
4. Observability - Detailed metrics tracking
"""

import socket
import grpc
from concurrent import futures
import json
import os
import time
import hashlib
import threading
from collections import defaultdict
import logging
import sys

import kvstore_pb2
import kvstore_pb2_grpc

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WorkerNode(kvstore_pb2_grpc.WorkerServiceServicer):
    """
    Worker Node Implementation
    
    Responsibilities:
    - Store partition data on disk with WAL
    - Handle PUT/GET/DELETE operations
    - Accept replication from other workers
    - Report health to leader
    - Provide metrics for monitoring
    """
    
    def __init__(self, worker_id, address, data_dir, leader_address):
        self.worker_id = worker_id
        self.address = address
        self.data_dir = data_dir
        self.leader_address = leader_address
        
        # Create data directory
        os.makedirs(data_dir, exist_ok=True)

        # gRPC connection to leader (initialized later in serve())
        self.leader_channel = None
        self.leader_stub = None
        
        # In-memory cache with disk backing
        # Structure: {partition_id: {key: value}}
        self.partitions = defaultdict(dict)
        
        # WAL file handles (kept open for performance)
        self.partition_wal = {}
        
        # Metrics tracking
        self.metrics = {
            'total_operations': 0,
            'put_operations': 0,
            'get_operations': 0,
            'delete_operations': 0,
            'replicate_operations': 0,
            'total_latency_ms': 0.0,
            'start_time': time.time()
        }
        
        # Lock for thread safety
        self.lock = threading.RLock()
        
        # Load existing partitions from disk
        self._load_partitions()
        
        # Start background threads - REMOVED heartbeat thread from here
        # Heartbeat will be started after successful registration
        self.running = True
        self.heartbeat_thread = None
        
        logger.info(f"Worker {worker_id} initialized at {address}")
        logger.info(f"Data directory: {data_dir}")
    
    def _load_partitions(self):
        """
        Load existing partition data from disk
        
        NON-FUNCTIONAL: Durability - Recover state after crash
        """
        for filename in os.listdir(self.data_dir):
            if filename.endswith('.wal'):
                partition_id = int(filename.split('.')[0].replace('partition_', ''))
                self._replay_wal(partition_id)
                logger.info(f"Loaded partition {partition_id} from disk")
    
    def _get_wal_path(self, partition_id):
        """Get WAL file path for partition"""
        return os.path.join(self.data_dir, f'partition_{partition_id}.wal')
    
    def _get_snapshot_path(self, partition_id):
        """Get snapshot file path for partition"""
        return os.path.join(self.data_dir, f'partition_{partition_id}.snapshot')
    
    def _replay_wal(self, partition_id):
        """
        Replay WAL to restore partition state
        
        FUNCTIONAL: Crash recovery
        NON-FUNCTIONAL: Fault tolerance through persistence
        
        Process:
        1. Load snapshot if exists (faster)
        2. Replay WAL entries on top of snapshot
        3. Restore complete state
        """
        wal_path = self._get_wal_path(partition_id)
        snapshot_path = self._get_snapshot_path(partition_id)
        
        # Load snapshot first if exists
        if os.path.exists(snapshot_path):
            try:
                with open(snapshot_path, 'r') as f:
                    self.partitions[partition_id] = json.load(f)
                logger.info(f"Loaded snapshot for partition {partition_id}")
            except Exception as e:
                logger.error(f"Error loading snapshot: {e}")
        
        # Replay WAL entries
        if os.path.exists(wal_path):
            try:
                with open(wal_path, 'r') as f:
                    for line in f:
                        try:
                            entry = json.loads(line.strip())
                            if entry['op'] == 'PUT':
                                self.partitions[partition_id][entry['key']] = entry['value']
                            elif entry['op'] == 'DELETE':
                                self.partitions[partition_id].pop(entry['key'], None)
                        except Exception as e:
                            logger.error(f"Error replaying WAL entry: {e}")
            except Exception as e:
                logger.error(f"Error opening WAL: {e}")
    
    def _write_wal(self, partition_id, operation, key, value=None):
        """
        Write operation to WAL for durability
        
        NON-FUNCTIONAL: Durability guarantee
        
        Critical implementation details:
        1. Write entry to file
        2. flush() - Write from buffer to kernel
        3. fsync() - Force kernel to write to physical disk
        
        This ensures data survives:
        - Application crash
        - OS crash
        - Power failure (on most systems)
        """
        wal_path = self._get_wal_path(partition_id)
        
        entry = {
            'op': operation,
            'key': key,
            'timestamp': time.time()
        }
        if value is not None:
            entry['value'] = value
        
        try:
            with open(wal_path, 'a') as f:
                f.write(json.dumps(entry) + '\n')
                f.flush()  # Flush to kernel buffer
                os.fsync(f.fileno())  # Force write to disk
        except Exception as e:
            logger.error(f"WAL write error: {e}")
            raise
    
    def _create_snapshot(self, partition_id):
        """
        Create snapshot of partition
        
        NON-FUNCTIONAL: Performance optimization
        
        Purpose:
        - Reduce WAL replay time on restart
        - Compact storage (remove deleted entries)
        
        Strategy:
        - Snapshot every 1000 operations
        - Clear WAL after successful snapshot
        """
        snapshot_path = self._get_snapshot_path(partition_id)
        
        try:
            with self.lock:
                # Write current state to snapshot
                with open(snapshot_path, 'w') as f:
                    json.dump(self.partitions[partition_id], f)
            
            # Clear WAL after successful snapshot
            wal_path = self._get_wal_path(partition_id)
            open(wal_path, 'w').close()
            
            logger.info(f"Created snapshot for partition {partition_id}")
        except Exception as e:
            logger.error(f"Snapshot creation error: {e}")
    
    def Put(self, request, context):
        """
        Handle PUT operation
        
        FUNCTIONAL: Store key-value pair in specified partition
        NON-FUNCTIONAL: 
        - Durability via WAL
        - Atomicity with locks
        """
        start_time = time.time()
        
        try:
            partition_id = request.partition_id
            key = request.key
            value = request.value
            
            with self.lock:
                # Write to WAL first (durability)
                self._write_wal(partition_id, 'PUT', key, value)
                
                # Then update in-memory cache
                self.partitions[partition_id][key] = value

                print(self.partitions)
            
            # Update metrics
            self.metrics['put_operations'] += 1
            self.metrics['total_operations'] += 1
            latency = (time.time() - start_time) * 1000
            self.metrics['total_latency_ms'] += latency
            
            logger.debug(f"PUT {key} in partition {partition_id} (latency: {latency:.2f}ms)")
            
            return kvstore_pb2.PutResponse(
                success=True, 
                message="Key stored successfully"
            )
            
        except Exception as e:
            logger.error(f"Error in PUT operation: {e}")
            return kvstore_pb2.PutResponse(
                success=False, 
                message=str(e)
            )
    
    def Get(self, request, context):
        """
        Handle GET operation
        
        FUNCTIONAL: Retrieve value for key from partition
        NON-FUNCTIONAL: Fast reads from in-memory cache
        """
        start_time = time.time()
        
        try:
            partition_id = request.partition_id
            key = request.key
            
            with self.lock:
                value = self.partitions[partition_id].get(key)
            
            # Update metrics
            self.metrics['get_operations'] += 1
            self.metrics['total_operations'] += 1
            latency = (time.time() - start_time) * 1000
            self.metrics['total_latency_ms'] += latency
            
            if value is not None:
                logger.debug(f"GET {key} from partition {partition_id} (latency: {latency:.2f}ms)")
                return kvstore_pb2.GetResponse(
                    success=True, 
                    value=value
                )
            else:
                print(self.partitions)
                return kvstore_pb2.GetResponse(
                    success=False, 
                    value="",
                    message="Key not found"
                )
                
        except Exception as e:
            logger.error(f"Error in GET operation: {e}")
            return kvstore_pb2.GetResponse(
                success=False, 
                value="",
                message=str(e)
            )
    
    def Delete(self, request, context):
        """
        Handle DELETE operation
        
        FUNCTIONAL: Remove key-value pair from partition
        NON-FUNCTIONAL: Durability via WAL
        """
        start_time = time.time()
        
        try:
            partition_id = request.partition_id
            key = request.key
            
            with self.lock:
                if key in self.partitions[partition_id]:
                    # Write to WAL first
                    self._write_wal(partition_id, 'DELETE', key)
                    
                    # Then delete from cache
                    del self.partitions[partition_id][key]
                    
                    # Update metrics
                    self.metrics['delete_operations'] += 1
                    self.metrics['total_operations'] += 1
                    latency = (time.time() - start_time) * 1000
                    self.metrics['total_latency_ms'] += latency
                    
                    logger.debug(f"DELETE {key} from partition {partition_id} (latency: {latency:.2f}ms)")
                    
                    return kvstore_pb2.DeleteResponse(
                        success=True,
                        message="Key deleted successfully"
                    )
                else:
                    print(self.partitions)
                    return kvstore_pb2.DeleteResponse(
                        success=False,
                        message="Key not found"
                    )
                    
        except Exception as e:
            logger.error(f"Error in DELETE operation: {e}")
            return kvstore_pb2.DeleteResponse(
                success=False,
                message=str(e)
            )
    
    def Replicate(self, request, context):
        """
        Handle replication from another worker
        
        FUNCTIONAL: Accept replicated data from primary
        NON-FUNCTIONAL: Fault tolerance through replication
        """
        start_time = time.time()
        
        try:
            partition_id = request.partition_id
            key = request.key
            value = request.value
            operation = request.operation
            
            with self.lock:
                if operation == 'PUT':
                    self._write_wal(partition_id, 'PUT', key, value)
                    self.partitions[partition_id][key] = value
                elif operation == 'DELETE':
                    self._write_wal(partition_id, 'DELETE', key)
                    self.partitions[partition_id].pop(key, None)
            
            # Update metrics
            self.metrics['replicate_operations'] += 1
            self.metrics['total_operations'] += 1
            latency = (time.time() - start_time) * 1000
            self.metrics['total_latency_ms'] += latency
            
            logger.debug(f"REPLICATE {operation} {key} in partition {partition_id}")
            
            return kvstore_pb2.ReplicateResponse(
                success=True,
                message="Replication successful"
            )
            
        except Exception as e:
            logger.error(f"Error in REPLICATE operation: {e}")
            return kvstore_pb2.ReplicateResponse(
                success=False,
                message=str(e)
            )
    
    def GetMetrics(self, request, context):
        """
        Return worker metrics
        
        FUNCTIONAL: Provide observability data
        """
        print("Inside GetMetrics")
        with self.lock:
            uptime = time.time() - self.metrics['start_time']
            avg_latency = (
                self.metrics['total_latency_ms'] / self.metrics['total_operations']
                if self.metrics['total_operations'] > 0 else 0
            )
            print(self.metrics)
            return kvstore_pb2.MetricsResponse(
                worker_id=self.worker_id,
                total_operations=self.metrics['total_operations'],
                put_operations=self.metrics['put_operations'],
                get_operations=self.metrics['get_operations'],
                delete_operations=self.metrics['delete_operations'],
                avg_latency_ms=avg_latency,
                uptime_seconds=int(uptime),
                partition_count=len(self.partitions)
            )
    
    def TransferPartition(self, request, context):
        """
        Transfer partition data to another worker
        
        FUNCTIONAL: Copy partition data for rebalancing
        NON-FUNCTIONAL: Data durability during rebalancing
        """
        try:
            partition_id = request.partition_id
            target_worker_address = request.target_worker_address
            
            logger.info(
                f"Transferring partition {partition_id} to {target_worker_address}"
            )
            
            with self.lock:
                if partition_id not in self.partitions:
                    return kvstore_pb2.TransferPartitionResponse(
                        success=False,
                        message=f"Partition {partition_id} not found"
                    )
                
                partition_data = self.partitions[partition_id].copy()
            
            # Connect to target worker
            channel = grpc.insecure_channel(target_worker_address)
            stub = kvstore_pb2_grpc.WorkerServiceStub(channel)
            
            # Send all key-value pairs
            transferred = 0
            for key, value in partition_data.items():
                try:
                    response = stub.Replicate(
                        kvstore_pb2.ReplicateRequest(
                            partition_id=partition_id,
                            key=key,
                            value=value,
                            operation='PUT'
                        )
                    )
                    if response.success:
                        transferred += 1
                except Exception as e:
                    logger.error(f"Error transferring key {key}: {e}")
            
            channel.close()
            
            logger.info(
                f"Transferred {transferred}/{len(partition_data)} keys "
                f"from partition {partition_id}"
            )
            
            return kvstore_pb2.TransferPartitionResponse(
                success=True,
                message=f"Transferred {transferred} keys"
            )
        
        except Exception as e:
            logger.error(f"Error in TransferPartition: {e}")
            return kvstore_pb2.TransferPartitionResponse(
                success=False, 
                message=str(e)
            )
    
    def _heartbeat_loop(self):
        """
        Send periodic heartbeat to leader
        
        NON-FUNCTIONAL: Fault tolerance through health reporting
        
        Purpose:
        - Let leader know this worker is alive
        - Leader uses this to detect failures
        - Triggers rebalancing if heartbeat stops
        """
        time.sleep(2)
        
        while self.running:
            try:
                if self.leader_stub is None:
                    logger.warning("Leader stub not initialized, skipping heartbeat")
                    time.sleep(10)
                    continue
                
                # Get current partition IDs
                with self.lock:
                    partition_ids = list(self.partitions.keys())
                
                # Create heartbeat request
                heartbeat_request = kvstore_pb2.HealthReportRequest(
                    worker_id=self.worker_id,
                    is_healthy=True,
                    partition_ids=partition_ids,
                    timestamp=int(time.time())
                )
                
                # Send heartbeat to leader
                try:
                    response = self.leader_stub.ReportHealth(
                        heartbeat_request,
                        timeout=5.0  # 5 second timeout
                    )
                    
                    if response.acknowledged:
                        logger.info(f"Heartbeat acknowledged by leader")

                    else:
                        logger.warning("Heartbeat not acknowledged by leader")
                
                except grpc.RpcError as e:
                    logger.error(f"Failed to send heartbeat to leader: {e.code()} - {e.details()}")
                    
                    # Try to reconnect to leader
                    if e.code() == grpc.StatusCode.UNAVAILABLE:
                        logger.info("Leader appears to be down, will retry...")
                        self._try_reconnect_to_leader()
                
                # Wait 100 seconds before next heartbeat (matching leader's check interval)
                time.sleep(100)
                
            except Exception as e:
                logger.error(f"Unexpected error in heartbeat loop: {e}", exc_info=True)
                time.sleep(5)
    
    def _try_reconnect_to_leader(self):
        """
        Attempt to reconnect to leader
        
        Handles scenarios where leader fails and restarts
        """
        try:
            logger.info(f"Attempting to reconnect to leader at {self.leader_address}")
            
            # Close old channel if exists
            if self.leader_channel:
                try:
                    self.leader_channel.close()
                except Exception as e:
                    logger.warning(f"Error closing old channel: {e}")
            
            # Create new channel and stub
            self.leader_channel = grpc.insecure_channel(self.leader_address)
            self.leader_stub = kvstore_pb2_grpc.LeaderServiceStub(self.leader_channel)
            
            # Test connection with a simple RPC
            try:
                response = self.leader_stub.GetClusterStatus(
                    kvstore_pb2.ClusterStatusRequest(requester_id=self.worker_id),
                    timeout=5.0
                )
                logger.info("Reconnected to leader successfully")
                return True
            except grpc.RpcError:
                logger.warning("Leader not ready yet, will retry in next heartbeat")
                return False
            
        except Exception as e:
            logger.error(f"Failed to reconnect to leader: {e}")
            # Set to None so we don't keep using a broken connection
            self.leader_channel = None
            self.leader_stub = None
            return False
    
    def shutdown(self):
        """
        Graceful shutdown
        
        NON-FUNCTIONAL: Data integrity during shutdown
        
        Process:
        1. Stop accepting new requests
        2. Create final snapshots of all partitions
        3. Close WAL files
        4. Log shutdown
        """
        logger.info(f"Worker {self.worker_id} shutting down...")
        self.running = False
        
        # Create final snapshots
        with self.lock:
            for partition_id in self.partitions.keys():
                try:
                    self._create_snapshot(partition_id)
                except Exception as e:
                    logger.error(f"Error creating final snapshot: {e}")
        
        logger.info(f"Worker {self.worker_id} shut down gracefully")


def serve(worker_id, port, data_dir, leader_address):
    """
    Start worker server
    
    Args:
        worker_id: Unique identifier for this worker
        port: gRPC port to listen on
        data_dir: Directory for persistent storage
        leader_address: Address of leader node
    """
    address = f'0.0.0.0:{port}'
    worker_ip = socket.gethostbyname(socket.gethostname())
    worker_port = f'{port}'
    worker_address = f"{worker_ip}:{worker_port}"
    
    # Create gRPC server with thread pool
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    
    # Create and register worker
    worker = WorkerNode(worker_id, address, data_dir, leader_address)
    kvstore_pb2_grpc.add_WorkerServiceServicer_to_server(worker, server)
    
    # Start listening
    server.add_insecure_port(address)
    server.start()

    logger.info(f"Worker server started on {address}")

    logger.info(f"Trying to contact leader at {leader_address}")

    # Register with leader and set up heartbeat
    try:
        # Create channel and stub - store in worker instance
        worker.leader_channel = grpc.insecure_channel(leader_address)
        worker.leader_stub = kvstore_pb2_grpc.LeaderServiceStub(worker.leader_channel)
        
        # Register worker
        response = worker.leader_stub.RegisterWorker(
            kvstore_pb2.RegisterWorkerRequest(
                worker_id=worker_id, 
                address=worker_address
            )
        )
        
        if response.success:
            logger.info(f"Registered with leader as {worker_id}")
            logger.info(f"Partitions assigned: {response.assigned_partitions}")
            
            # Start heartbeat thread AFTER successful registration
            # FIXED: Only start heartbeat thread once here
            worker.heartbeat_thread = threading.Thread(
                target=worker._heartbeat_loop, 
                daemon=True
            )
            worker.heartbeat_thread.start()
            logger.info(f"Heartbeat to leader started (every 100 seconds)")
        else:
            logger.error(f"Failed to register with leader: {response.message}")
            return
            
    except grpc.RpcError as e:
        logger.error(f"Failed to connect to leader: {e.code()} - {e.details()}")
        return
    except Exception as e:
        logger.error(f"Unexpected error during registration: {e}")
        return

    logger.info(f"Listening for requests...")
    
    try:
        # BLOCKS HERE waiting for termination signal
        # Meanwhile:
        # - gRPC server handles requests in thread pool
        # - Heartbeat thread sends updates every 100 seconds
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
        worker.shutdown()
        
        # Close leader channel
        if worker.leader_channel:
            worker.leader_channel.close()
        
        server.stop(0)



if __name__ == '__main__':
    if len(sys.argv) != 5:
        print("Usage: python worker.py <worker_id> <port> <data_dir> <leader_address>")
        print("Example: python worker.py worker-1 50052 /data/worker1 leader-service:50051")
        sys.exit(1)
    
    worker_id = sys.argv[1]
    port = int(sys.argv[2])
    data_dir = sys.argv[3]
    leader_address = sys.argv[4]
    
    serve(worker_id, port, data_dir, leader_address)
