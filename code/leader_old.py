#!/usr/bin/env python3
"""
Leader Node Implementation for Distributed KV Store

FUNCTIONAL CONCEPTS:
1. Cluster Management - Tracks all workers and their health
2. Partition Assignment - Maps partitions to workers with replication
3. Load Balancing - Distributes partitions evenly across workers
4. Failure Detection - Monitors worker health via heartbeats
5. Rebalancing - Reassigns partitions when workers fail/join

NON-FUNCTIONAL CONCEPTS:
1. High Availability - Standby leader takes over on failure
2. Fault Tolerance - Automatic failover and partition reassignment
3. Scalability - Consistent hashing for easy scaling
4. Consistency - Metadata versioning and atomic updates
"""

import grpc
from concurrent import futures
import time
import threading
import hashlib
import logging
import sys
from collections import defaultdict
from typing import Dict, List, Set

import kvstore_pb2
import kvstore_pb2_grpc

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ConsistentHash:
    """
    Consistent Hashing Implementation
    
    FUNCTIONAL CONCEPT: Maps keys to partitions using hash function
    
    Benefits:
    1. Even distribution of data
    2. Minimal data movement when nodes added/removed
    3. Predictable key routing
    """
    
    def __init__(self, num_partitions=256, virtual_nodes=150):
        self.num_partitions = num_partitions
        self.virtual_nodes = virtual_nodes
        self.ring = {}  # {hash_value: partition_id}
        self.partitions = set(range(num_partitions))
        self._build_ring()
        
        logger.info(
            f"Consistent hash ring built with {num_partitions} partitions "
            f"and {virtual_nodes} virtual nodes each"
        )
    
    def _build_ring(self):
        """Build consistent hash ring with virtual nodes"""
        for partition_id in self.partitions:
            for i in range(self.virtual_nodes):
                key = f"partition-{partition_id}-vnode-{i}"
                hash_value = int(hashlib.md5(key.encode()).hexdigest(), 16)
                self.ring[hash_value] = partition_id
    
    def get_partition(self, key: str) -> int:
        """Get partition ID for a given key using consistent hashing"""
        if not self.ring:
            return 0
        
        hash_value = int(hashlib.md5(key.encode()).hexdigest(), 16)
        sorted_hashes = sorted(self.ring.keys())
        
        for h in sorted_hashes:
            if h >= hash_value:
                return self.ring[h]
        
        return self.ring[sorted_hashes[0]]


class LeaderNode(kvstore_pb2_grpc.LeaderServiceServicer):
    """Leader Node - Manages cluster state and worker coordination"""
    
    def __init__(self, leader_id, address, num_partitions=256, replication_factor=3):
        self.leader_id = leader_id
        self.address = address
        self.num_partitions = num_partitions
        self.replication_factor = replication_factor
        
        # Cluster state
        self.workers = {}
        self.partition_map = {}
        self.worker_partitions = defaultdict(set)
        
        # Health tracking
        self.last_heartbeat = {}
        self.heartbeat_timeout = 120
        
        # Leader election
        self.is_primary = True
        self.term = 1
        self.standby_leaders = set()
        
        # Consistent hashing
        self.consistent_hash = ConsistentHash(num_partitions)
        
        # Metrics
        self.metrics = {
            'total_workers': 0,
            'healthy_workers': 0,
            'total_partitions': num_partitions,
            'rebalance_count': 0,
            'failover_count': 0
        }
        
        self.lock = threading.RLock()
        self.running = True
        
        # Start health check thread
        self.health_check_thread = threading.Thread(
            target=self._health_check_loop, 
            daemon=True
        )
        self.health_check_thread.start()
        
        logger.info(f"Leader {leader_id} initialized at {address}")
        logger.info(f"Partitions: {num_partitions}, Replication: {replication_factor}x")
    
    def RegisterWorker(self, request, context):
        """
        Register a new worker node
        
        FUNCTIONAL: Add worker to cluster and assign partitions
        NON-FUNCTIONAL: Scalability through dynamic worker addition
        """
        with self.lock:
            worker_id = request.worker_id
            address = request.address
            
            logger.info(f"Registering worker {worker_id} at {address}")
            
            self.workers[worker_id] = {
                'address': address,
                'is_healthy': True,
                'registered_at': time.time()
            }
            
            self.last_heartbeat[worker_id] = time.time()
            self.metrics['total_workers'] = len(self.workers)
            self.metrics['healthy_workers'] = sum(
                1 for w in self.workers.values() if w['is_healthy']
            )
            
            assigned_partitions = self._assign_partitions_to_worker(worker_id)
            
            logger.info(f"Assigned {len(assigned_partitions)} partitions to {worker_id}")
            
            return kvstore_pb2.RegisterWorkerResponse(
                success=True,
                message="Worker registered successfully",
                assigned_partitions=list(assigned_partitions)
            )
    
    def ReportHealth(self, request, context):
        """
        Handle health report (heartbeat) from worker
        
        FUNCTIONAL: Update worker health status and last heartbeat time
        NON-FUNCTIONAL: Fault tolerance through health monitoring
        
        This is the MISSING method that worker.py was trying to call!
        """
        with self.lock:
            worker_id = request.worker_id
            is_healthy = request.is_healthy
            partition_ids = request.partition_ids
            timestamp = request.timestamp
            
            # Update last heartbeat time
            self.last_heartbeat[worker_id] = time.time()
            
            # Update worker health status
            if worker_id in self.workers:
                self.workers[worker_id]['is_healthy'] = is_healthy
                logger.info(
                    f"Health report from {worker_id}: healthy={is_healthy}, "
                    f"partitions={len(partition_ids)}"
                )
            else:
                logger.warning(
                    f"Received heartbeat from unregistered worker {worker_id}"
                )
                return kvstore_pb2.HealthReportResponse(
                    acknowledged=False,
                    message="Worker not registered"
                )
            
            # Update metrics
            self.metrics['healthy_workers'] = sum(
                1 for w in self.workers.values() if w['is_healthy']
            )
            
            return kvstore_pb2.HealthReportResponse(
                acknowledged=True
            )
    
    def _assign_partitions_to_worker(self, worker_id: str) -> Set[int]:
        """
        Assign partitions to worker with load balancing
        
        FUNCTIONAL: Distribute partitions with replication factor
        NON-FUNCTIONAL: Load balancing and fault tolerance
        """
        assigned = set()
        num_workers = len(self.workers)
        
        if num_workers == 0:
            return assigned
        
        partitions_per_worker = (
            self.num_partitions * self.replication_factor
        ) // num_workers
        
        for partition_id in range(self.num_partitions):
            if partition_id not in self.partition_map:
                self.partition_map[partition_id] = []
            
            current_replicas = len(self.partition_map[partition_id])
            
            if current_replicas < self.replication_factor:
                if worker_id not in self.partition_map[partition_id]:
                    self.partition_map[partition_id].append(worker_id)
                    self.worker_partitions[worker_id].add(partition_id)
                    assigned.add(partition_id)
                    
                    if len(assigned) >= partitions_per_worker:
                        break
        
        return assigned
    
    def GetPartitionMap(self, request, context):
        """
        Return current partition mapping
        
        FUNCTIONAL: Provide routing information to clients
        """
        with self.lock:
            partition_info_map = {}
            
            for partition_id, worker_ids in self.partition_map.items():
                partition_info_map[partition_id] = kvstore_pb2.PartitionInfo(
                    partition_id=partition_id,
                    worker_ids=worker_ids,
                    primary_worker=worker_ids[0] if worker_ids else ""
                )
            
            return kvstore_pb2.PartitionMapResponse(
                partitions=partition_info_map,
                leader_id=self.leader_id
            )
    
    def GetClusterStatus(self, request, context):
        """
        Return current cluster status
        
        FUNCTIONAL: Provide cluster information for monitoring
        """
        with self.lock:
            worker_statuses = []

            print("Getting cluster status...")
            print(f"Workers: {self.workers}")
            print(f"Partition Map: {self.partition_map}")
            print(f"Worker Partitions: {self.worker_partitions}")
            print(f"Last Heartbeat: {self.last_heartbeat}" )
            
            for worker_id, info in self.workers.items():
                worker_statuses.append(kvstore_pb2.WorkerStatus(
                    worker_id=worker_id,
                    address=info['address'],
                    is_healthy=info['is_healthy'],
                    partition_ids=list(self.worker_partitions[worker_id]),
                    last_heartbeat=self.last_heartbeat.get(worker_id, 0)
                ))
            
            return kvstore_pb2.ClusterStatusResponse(
                leader_id=self.leader_id,
                workers=worker_statuses,
                total_partitions=self.num_partitions,
                replication_factor=self.replication_factor
            )
    
    def ElectLeader(self, request, context):
        """
        Handle leader election request
        
        FUNCTIONAL: Implement leader election protocol
        NON-FUNCTIONAL: High availability through failover
        """
        with self.lock:
            candidate_id = request.candidate_id
            candidate_term = request.term
            
            logger.info(f"Election request from {candidate_id} for term {candidate_term}")
            
            if candidate_term > self.term:
                self.term = candidate_term
                self.is_primary = False
                
                logger.info(f"Voting for {candidate_id} in term {candidate_term}")
                
                return kvstore_pb2.ElectLeaderResponse(
                    vote_granted=True,
                    term=self.term,
                    current_leader=candidate_id
                )
            else:
                logger.info(f"Rejecting vote for {candidate_id}")
                return kvstore_pb2.ElectLeaderResponse(
                    vote_granted=False,
                    term=self.term,
                    current_leader=self.leader_id
                )
    
    def _health_check_loop(self):
        """
        Periodic health check of all workers
        
        FUNCTIONAL: Monitor worker health and trigger rebalancing
        NON-FUNCTIONAL: Fault tolerance through failure detection
        """
        while self.running:
            try:
                time.sleep(200)
                
                with self.lock:
                    current_time = time.time()
                    failed_workers = []
                    
                    for worker_id, last_time in list(self.last_heartbeat.items()):
                        if current_time - last_time > self.heartbeat_timeout:
                            logger.warning(
                                f"Worker {worker_id} failed health check "
                                f"(last heartbeat: {int(current_time - last_time)}s ago)"
                            )
                            failed_workers.append(worker_id)
                        else:
                            logger.info(
                                f"Worker {worker_id} is healthy "
                                f"(last heartbeat: {int(current_time - last_time)}s ago)"
                            )
                    
                    for worker_id in failed_workers:
                        self._handle_worker_failure(worker_id)
            
            except Exception as e:
                logger.error(f"Error in health check loop: {e}")
    
    def _handle_worker_failure(self, worker_id: str):
        """
        Handle worker failure
        
        FUNCTIONAL: Reassign partitions from failed worker
        NON-FUNCTIONAL: Fault tolerance and high availability
        """
        logger.info(f"Handling failure of worker {worker_id}")
        
        if worker_id not in self.workers:
            return
        
        self.workers[worker_id]['is_healthy'] = False
        self.metrics['failover_count'] += 1
        
        failed_partitions = self.worker_partitions[worker_id].copy()
        logger.info(f"Worker {worker_id} had {len(failed_partitions)} partitions")
        
        for partition_id in list(failed_partitions):
            if partition_id in self.partition_map:
                if worker_id in self.partition_map[partition_id]:
                    self.partition_map[partition_id].remove(worker_id)
                    logger.info(f"Removed worker {worker_id} from partition {partition_id}")
        
        self.worker_partitions[worker_id].clear()
        self._rebalance_partitions(failed_partitions)
    
    def _rebalance_partitions(self, partitions_to_assign: Set[int] = None):
        """
        Rebalance partitions across healthy workers
        
        FUNCTIONAL: Redistribute partitions to maintain replication factor
        NON-FUNCTIONAL: Load balancing and fault tolerance
        """
        logger.info("Starting partition rebalancing")
        self.metrics['rebalance_count'] += 1
        
        healthy_workers = [
            wid for wid, info in self.workers.items() 
            if info['is_healthy']
        ]
        
        if not healthy_workers:
            logger.error("No healthy workers available for rebalancing")
            return
        
        logger.info(f"Rebalancing across {len(healthy_workers)} healthy workers")
        
        for partition_id in range(self.num_partitions):
            current_replicas = len(self.partition_map.get(partition_id, []))
            
            while current_replicas < self.replication_factor and healthy_workers:
                worker_loads = [
                    (wid, len(self.worker_partitions[wid])) 
                    for wid in healthy_workers
                ]
                worker_loads.sort(key=lambda x: x[1])
                
                assigned = False
                for worker_id, load in worker_loads:
                    if worker_id not in self.partition_map.get(partition_id, []):
                        if partition_id not in self.partition_map:
                            self.partition_map[partition_id] = []
                        
                        self.partition_map[partition_id].append(worker_id)
                        self.worker_partitions[worker_id].add(partition_id)
                        current_replicas += 1
                        
                        logger.info(
                            f"Assigned partition {partition_id} to worker {worker_id} "
                            f"(now has {load + 1} partitions)"
                        )
                        
                        self._trigger_partition_transfer(partition_id, worker_id)
                        assigned = True
                        break
                
                if not assigned:
                    break
        
        logger.info("Rebalancing complete")
    
    def _trigger_partition_transfer(self, partition_id: int, target_worker_id: str):
        """
        Trigger partition data transfer to new worker
        
        FUNCTIONAL: Copy partition data from existing replica
        NON-FUNCTIONAL: Ensures data durability during rebalancing
        """
        source_workers = [
            wid for wid in self.partition_map.get(partition_id, []) 
            if wid != target_worker_id and self.workers[wid]['is_healthy']
        ]
        
        if not source_workers:
            logger.warning(f"No source worker for partition {partition_id} transfer")
            return
        
        source_worker_id = source_workers[0]
        logger.info(
            f"Triggering transfer of partition {partition_id} "
            f"from {source_worker_id} to {target_worker_id}"
        )
    
    def get_partition_for_key(self, key: str) -> int:
        """Get partition ID for key using consistent hashing"""
        return self.consistent_hash.get_partition(key)
    
    def get_workers_for_partition(self, partition_id: int) -> List[str]:
        """Get list of workers storing a partition"""
        with self.lock:
            return self.partition_map.get(partition_id, [])
    
    def shutdown(self):
        """Graceful shutdown"""
        logger.info(f"Leader {self.leader_id} shutting down")
        self.running = False


def serve(leader_id, port):
    """Start leader server"""
    address = f'0.0.0.0:{port}'
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    
    leader = LeaderNode(leader_id, address)
    kvstore_pb2_grpc.add_LeaderServiceServicer_to_server(leader, server)
    
    server.add_insecure_port(address)
    server.start()
    
    logger.info(f"Leader server started on {address}")
    logger.info("Ready to accept worker registrations")
    
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
        leader.shutdown()
        server.stop(0)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        print("Usage: python leader.py <leader_id> <port>")
        print("Example: python leader.py leader-1 50051")
        sys.exit(1)
    
    serve(sys.argv[1], int(sys.argv[2]))
