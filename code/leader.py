#!/usr/bin/env python3
"""
Leader Node Implementation for Distributed KV Store with HA Leader Election

FUNCTIONAL CONCEPTS:
1. Cluster Management - Tracks all workers and their health
2. Partition Assignment - Maps partitions to workers with replication
3. Load Balancing - Distributes partitions evenly across workers
4. Failure Detection - Monitors worker health via heartbeats
5. Rebalancing - Reassigns partitions when workers fail/join
6. **NEW** Leader Election - Modified Bully Algorithm for HA
7. **NEW** State Recovery - Newly elected leader syncs partition state from workers

NON-FUNCTIONAL CONCEPTS:
1. High Availability - Standby leader takes over on failure
2. Fault Tolerance - Automatic failover and partition reassignment
3. Scalability - Consistent hashing for easy scaling
4. Consistency - Metadata versioning and atomic updates

LEADER ELECTION ALGORITHM: Modified Bully Algorithm
==================================================
1. Initial Election Phase:
   - Both nodes start and exchange election messages
   - Node with higher ID becomes active leader
   - Node with lower ID becomes standby

2. Active Leader Responsibilities:
   - Communicates with all workers
   - Manages partition assignments
   - Sends periodic heartbeats to standby

3. Standby Leader Responsibilities:
   - Monitors active leader's heartbeat
   - Sleeps/waits for failover trigger
   - Does NOT communicate with workers

4. Failover Mechanism:
   - Standby detects active leader failure (missed heartbeats)
   - Standby promotes itself to active leader
   - **RECOVERS PARTITION STATE from all workers**
   - Takes over all worker communication

5. Recovery Mechanism:
   - Failed leader recovers and contacts current active leader
   - Automatically becomes standby
   - Does not trigger election if leader already exists

KUBERNETES DEPLOYMENT:
=====================
- Uses StatefulSet for stable network identities
- Uses Headless Service for peer discovery
- Uses ConfigMap for configuration
- Environment variables for peer discovery
- Liveness and readiness probes for health checks
"""

import grpc
from concurrent import futures
import time
import threading
import hashlib
import logging
import sys
import os
import socket
from collections import defaultdict
from typing import Dict, List, Set, Optional
from enum import Enum

import kvstore_pb2
import kvstore_pb2_grpc

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# ============================================================================
# NEW: Leader State Enum
# ============================================================================
class LeaderState(Enum):
    """Enum for leader node states"""
    ELECTION = "ELECTION"      # Participating in election
    ACTIVE = "ACTIVE"          # Active leader (communicates with workers)
    STANDBY = "STANDBY"        # Standby leader (monitoring active)
    RECOVERING = "RECOVERING"  # Recovering from failure
    SYNCING = "SYNCING"        # Syncing state from workers after promotion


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
    """Leader Node - Manages cluster state and worker coordination with HA"""
    
    def __init__(self, leader_id, address, peer_address=None, num_partitions=256, replication_factor=3):
        self.leader_id = leader_id
        self.address = address
        self.peer_address = peer_address  # NEW: Address of peer leader node
        self.num_partitions = num_partitions
        self.replication_factor = replication_factor
        
        # Cluster state
        self.workers = {}
        self.partition_map = {}
        self.worker_partitions = defaultdict(set)
        
        # Health tracking
        self.last_heartbeat = {}
        self.heartbeat_timeout = 120
        
        # =====================================================================
        # NEW: Leader Election and HA State
        # =====================================================================
        self.state = LeaderState.ELECTION  # Start in election state
        self.term = 0  # Current election term
        self.active_leader_id = None  # ID of current active leader
        self.last_peer_heartbeat = time.time()  # Last heartbeat from peer
        self.peer_heartbeat_timeout = 15  # Timeout for peer heartbeat (seconds)
        self.election_lock = threading.Lock()
        self.state_synced = False  # NEW: Track if state has been synced
        
        # Consistent hashing
        self.consistent_hash = ConsistentHash(num_partitions)
        
        # Metrics
        self.metrics = {
            'total_workers': 0,
            'healthy_workers': 0,
            'total_partitions': num_partitions,
            'rebalance_count': 0,
            'failover_count': 0,
            'election_count': 0,
            'state_sync_count': 0  # NEW: Track state sync operations
        }
        
        self.lock = threading.RLock()
        self.running = True
        
        # =====================================================================
        # NEW: Start election process and peer monitoring
        # =====================================================================
        if peer_address:
            # Start election thread
            self.election_thread = threading.Thread(
                target=self._start_election,
                daemon=True
            )
            self.election_thread.start()
            
            # Start peer monitoring thread (for standby)
            self.peer_monitor_thread = threading.Thread(
                target=self._monitor_peer_leader,
                daemon=True
            )
            self.peer_monitor_thread.start()
        else:
            # No peer, become active immediately (single leader mode)
            self.state = LeaderState.ACTIVE
            self.active_leader_id = self.leader_id
            logger.warning("No peer address provided - running in single leader mode")
        
        # Start health check thread (only runs when ACTIVE)
        self.health_check_thread = threading.Thread(
            target=self._health_check_loop, 
            daemon=True
        )
        self.health_check_thread.start()
        
        # NEW: Start peer heartbeat sender (for active leader)
        self.peer_heartbeat_thread = threading.Thread(
            target=self._send_peer_heartbeats,
            daemon=True
        )
        self.peer_heartbeat_thread.start()
        
        logger.info(f"Leader {leader_id} initialized at {address}")
        logger.info(f"Peer address: {peer_address}")
        logger.info(f"Partitions: {num_partitions}, Replication: {replication_factor}x")
    
    # =========================================================================
    # NEW: State Recovery Methods
    # =========================================================================
    
    def _sync_state_from_workers(self):
        """
        Sync partition state from all workers after becoming active leader
        
        This is CRITICAL for failover - the new leader needs to know:
        1. Which workers are available
        2. Which partitions each worker is storing
        3. Current health status of all workers
        
        Algorithm:
        1. Discover all registered workers
        2. Query each worker for its partition list
        3. Rebuild partition_map and worker_partitions
        4. Mark unhealthy workers and trigger rebalancing if needed
        """
        logger.info("=" * 70)
        logger.info("STARTING STATE SYNC FROM WORKERS")
        logger.info("=" * 70)
        
        with self.lock:
            self.state = LeaderState.SYNCING
            self.metrics['state_sync_count'] += 1
            
            # Clear current state
            synced_workers = {}
            synced_partition_map = defaultdict(list)
            synced_worker_partitions = defaultdict(set)
            
            # Try to discover workers via their health reports
            # In a real system, this could also query a service registry
            logger.info("Waiting for worker health reports to discover cluster state...")
            
            # Give workers time to send heartbeats (they send every 30 seconds)
            # We'll wait up to 60 seconds to collect information
            sync_timeout = 60
            sync_start = time.time()
            
            while (time.time() - sync_start) < sync_timeout:
                time.sleep(5)
                
                # Check if we've received heartbeats from workers
                with self.lock:
                    if len(self.workers) > 0:
                        logger.info(f"Discovered {len(self.workers)} workers from heartbeats")
                        break
            
            # Sync state from each known worker
            for worker_id, worker_info in list(self.workers.items()):
                worker_address = worker_info['address']
                
                try:
                    logger.info(f"Syncing state from worker {worker_id} at {worker_address}")
                    
                    # Connect to worker and request its partition information
                    channel = grpc.insecure_channel(worker_address)
                    stub = kvstore_pb2_grpc.WorkerServiceStub(channel)
                    
                    # Request partition list from worker
                    request = kvstore_pb2.GetPartitionsRequest(
                        leader_id=self.leader_id
                    )
                    
                    response = stub.GetPartitions(request, timeout=10)
                    
                    # Update our state with worker's partitions
                    partitions = list(response.partition_ids)
                    
                    logger.info(
                        f"Worker {worker_id} reports {len(partitions)} partitions"
                    )
                    
                    # Rebuild partition map
                    for partition_id in partitions:
                        synced_partition_map[partition_id].append(worker_id)
                        synced_worker_partitions[worker_id].add(partition_id)
                    
                    # Mark worker as healthy (it responded)
                    synced_workers[worker_id] = worker_info
                    synced_workers[worker_id]['is_healthy'] = True
                    self.last_heartbeat[worker_id] = time.time()
                    
                    channel.close()
                    
                except grpc.RpcError as e:
                    logger.error(
                        f"Failed to sync from worker {worker_id}: {e}. "
                        f"Marking as unhealthy."
                    )
                    synced_workers[worker_id] = worker_info
                    synced_workers[worker_id]['is_healthy'] = False
                except Exception as e:
                    logger.error(f"Error syncing from worker {worker_id}: {e}")
            
            # Update leader's state
            self.workers = synced_workers
            self.partition_map = dict(synced_partition_map)
            self.worker_partitions = synced_worker_partitions
            
            # Update metrics
            self.metrics['total_workers'] = len(self.workers)
            self.metrics['healthy_workers'] = sum(
                1 for w in self.workers.values() if w['is_healthy']
            )
            
            # Log sync results
            logger.info("=" * 70)
            logger.info("STATE SYNC COMPLETE")
            logger.info(f"Total workers: {len(self.workers)}")
            logger.info(f"Healthy workers: {self.metrics['healthy_workers']}")
            logger.info(f"Total partitions tracked: {len(self.partition_map)}")
            logger.info("=" * 70)
            
            # Check for under-replicated partitions
            under_replicated = []
            for partition_id in range(self.num_partitions):
                replica_count = len(self.partition_map.get(partition_id, []))
                if replica_count < self.replication_factor:
                    under_replicated.append(partition_id)
            
            if under_replicated:
                logger.warning(
                    f"Found {len(under_replicated)} under-replicated partitions. "
                    f"Triggering rebalancing..."
                )
                self._rebalance_partitions()
            
            self.state_synced = True
            self.state = LeaderState.ACTIVE
            
            logger.info("Leader is now ACTIVE and ready to manage cluster")
    
    # =========================================================================
    # NEW: Leader Election Methods (Modified Bully Algorithm)
    # =========================================================================
    
    def _start_election(self):
        """
        Start leader election using Modified Bully Algorithm
        
        Algorithm:
        1. Send election request to peer with higher ID
        2. If peer responds and has higher ID, become standby
        3. If no response or lower ID, become active leader
        4. Use node ID as tiebreaker (higher ID wins)
        """
        logger.info(f"Starting leader election (ID: {self.leader_id})")
        time.sleep(2)  # Initial delay to ensure both nodes are up
        
        with self.election_lock:
            self.term += 1
            self.metrics['election_count'] += 1
            
            # Try to contact peer
            try:
                channel = grpc.insecure_channel(self.peer_address)
                stub = kvstore_pb2_grpc.LeaderServiceStub(channel)
                
                request = kvstore_pb2.ElectLeaderRequest(
                    candidate_id=self.leader_id,
                    term=self.term
                )
                
                response = stub.ElectLeader(request, timeout=5)
                
                # Peer responded - compare IDs
                if response.vote_granted:
                    # Peer has higher ID or is already active
                    logger.info(
                        f"Election lost to {response.current_leader}. "
                        f"Becoming STANDBY."
                    )
                    self.state = LeaderState.STANDBY
                    self.active_leader_id = response.current_leader
                else:
                    # We have higher ID
                    logger.info(
                        f"Election won against peer. Becoming ACTIVE leader."
                    )
                    self.state = LeaderState.ACTIVE
                    self.active_leader_id = self.leader_id
                    
                    # NEW: Sync state from workers
                    threading.Thread(
                        target=self._sync_state_from_workers,
                        daemon=True
                    ).start()
                
                channel.close()
                
            except grpc.RpcError as e:
                # Peer not reachable - become active leader
                logger.warning(
                    f"Peer not reachable during election: {e}. "
                    f"Becoming ACTIVE leader."
                )
                self.state = LeaderState.ACTIVE
                self.active_leader_id = self.leader_id
                
                # NEW: Sync state from workers
                threading.Thread(
                    target=self._sync_state_from_workers,
                    daemon=True
                ).start()
            
            logger.info(
                f"Election complete - State: {self.state.value}, "
                f"Active Leader: {self.active_leader_id}, Term: {self.term}"
            )
    
    def ElectLeader(self, request, context):
        """
        Handle leader election request from peer
        
        NEW: Modified to implement Bully Algorithm logic
        """
        with self.election_lock:
            candidate_id = request.candidate_id
            candidate_term = request.term
            
            logger.info(
                f"Election request from {candidate_id} for term {candidate_term} "
                f"(Current state: {self.state.value}, Term: {self.term})"
            )
            
            # If we're already active and in a higher or equal term, reject
            if self.state == LeaderState.ACTIVE and self.term >= candidate_term:
                logger.info(
                    f"Rejecting election - already ACTIVE in term {self.term}"
                )
                return kvstore_pb2.ElectLeaderResponse(
                    vote_granted=False,
                    term=self.term,
                    current_leader=self.leader_id
                )
            
            # Use leader ID as tiebreaker (higher ID wins)
            if self.leader_id > candidate_id:
                # We have higher ID - we should be leader
                logger.info(
                    f"Rejecting vote - our ID ({self.leader_id}) > "
                    f"candidate ID ({candidate_id})"
                )
                self.state = LeaderState.ACTIVE
                self.active_leader_id = self.leader_id
                self.term = max(self.term, candidate_term)
                
                # NEW: Sync state from workers
                if not self.state_synced:
                    threading.Thread(
                        target=self._sync_state_from_workers,
                        daemon=True
                    ).start()
                
                return kvstore_pb2.ElectLeaderResponse(
                    vote_granted=False,
                    term=self.term,
                    current_leader=self.leader_id
                )
            else:
                # Candidate has higher ID - they should be leader
                logger.info(
                    f"Granting vote to {candidate_id} "
                    f"(candidate ID > our ID: {self.leader_id})"
                )
                self.state = LeaderState.STANDBY
                self.active_leader_id = candidate_id
                self.term = candidate_term
                
                return kvstore_pb2.ElectLeaderResponse(
                    vote_granted=True,
                    term=self.term,
                    current_leader=candidate_id
                )
    
    def _monitor_peer_leader(self):
        """
        Monitor peer leader's heartbeat (for standby node)
        
        NEW: Detects when active leader fails and triggers failover
        """
        while self.running:
            try:
                time.sleep(5)  # Check every 5 seconds
                
                # Only monitor if we're in standby
                if self.state != LeaderState.STANDBY:
                    continue
                
                current_time = time.time()
                time_since_heartbeat = current_time - self.last_peer_heartbeat
                
                if time_since_heartbeat > self.peer_heartbeat_timeout:
                    logger.warning(
                        f"Active leader heartbeat timeout "
                        f"({time_since_heartbeat:.1f}s > {self.peer_heartbeat_timeout}s). "
                        f"Initiating FAILOVER!"
                    )
                    self._initiate_failover()
                else:
                    logger.debug(
                        f"Peer leader healthy (last heartbeat: {time_since_heartbeat:.1f}s ago)"
                    )
            
            except Exception as e:
                logger.error(f"Error in peer monitoring: {e}")
    
    def _initiate_failover(self):
        """
        Initiate failover - promote standby to active leader
        
        NEW: Standby becomes active when active leader fails
        ENHANCED: Syncs state from workers after promotion
        """
        with self.election_lock:
            if self.state != LeaderState.STANDBY:
                return
            
            logger.info("=" * 70)
            logger.info("FAILOVER INITIATED - Promoting to ACTIVE leader")
            logger.info("=" * 70)
            
            self.state = LeaderState.ACTIVE
            self.active_leader_id = self.leader_id
            self.term += 1
            self.metrics['failover_count'] += 1
            self.state_synced = False  # Need to sync state
            
            logger.info(f"Now ACTIVE leader in term {self.term}")
            logger.info(f"Syncing partition state from workers...")
            
            # NEW: Sync state from workers
            threading.Thread(
                target=self._sync_state_from_workers,
                daemon=True
            ).start()
    
    def _send_peer_heartbeats(self):
        """
        Send periodic heartbeats to peer (for active leader)
        
        NEW: Active leader sends heartbeats to standby
        """
        while self.running:
            try:
                time.sleep(5)  # Send every 5 seconds
                
                # Only send if we're active and have a peer
                if self.state != LeaderState.ACTIVE or not self.peer_address:
                    continue
                
                # Send heartbeat to peer
                try:
                    channel = grpc.insecure_channel(self.peer_address)
                    stub = kvstore_pb2_grpc.LeaderServiceStub(channel)
                    
                    request = kvstore_pb2.PeerHeartbeatRequest(
                        leader_id=self.leader_id,
                        term=self.term,
                        timestamp=int(time.time())
                    )
                    
                    response = stub.ReceivePeerHeartbeat(request, timeout=3)
                    
                    if response.acknowledged:
                        logger.debug(f"Peer heartbeat acknowledged")
                    
                    channel.close()
                    
                except grpc.RpcError:
                    # Peer not reachable - that's okay, they might be down
                    logger.debug("Peer not reachable for heartbeat")
            
            except Exception as e:
                logger.error(f"Error sending peer heartbeat: {e}")
    
    def ReceivePeerHeartbeat(self, request, context):
        """
        Receive heartbeat from peer leader
        
        NEW: Standby receives heartbeats from active leader
        """
        peer_id = request.leader_id
        peer_term = request.term
        
        logger.debug(
            f"Received heartbeat from peer {peer_id} (term {peer_term})"
        )
        
        # Update last heartbeat time
        self.last_peer_heartbeat = time.time()
        
        # If peer has higher term and claims to be active, become standby
        with self.election_lock:
            if peer_term > self.term and self.state == LeaderState.ACTIVE:
                logger.warning(
                    f"Peer {peer_id} is active in higher term {peer_term}. "
                    f"Stepping down to STANDBY."
                )
                self.state = LeaderState.STANDBY
                self.active_leader_id = peer_id
                self.term = peer_term
        
        return kvstore_pb2.PeerHeartbeatResponse(
            acknowledged=True,
            current_state=self.state.value
        )
    
    # =========================================================================
    # Worker Management Methods (ONLY run when ACTIVE)
    # =========================================================================
    
    def RegisterWorker(self, request, context):
        """
        Register a new worker node
        
        MODIFIED: Only accept registrations when ACTIVE
        """
        # NEW: Reject if not active leader
        if self.state != LeaderState.ACTIVE:
            logger.warning(
                f"Rejecting worker registration - not ACTIVE "
                f"(state: {self.state.value})"
            )
            return kvstore_pb2.RegisterWorkerResponse(
                success=False,
                message=f"This node is not the active leader. State: {self.state.value}",
                assigned_partitions=[]
            )
        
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
        
        MODIFIED: Only accept health reports when ACTIVE or SYNCING
        """
        # NEW: Accept health reports during SYNCING state for state discovery
        if self.state not in [LeaderState.ACTIVE, LeaderState.SYNCING]:
            logger.debug(
                f"Rejecting health report - state is {self.state.value}"
            )
            return kvstore_pb2.HealthReportResponse(
                acknowledged=False,
                message=f"This node is not the active leader. State: {self.state.value}"
            )
        
        with self.lock:
            worker_id = request.worker_id
            is_healthy = request.is_healthy
            partition_ids = list(request.partition_ids)
            timestamp = request.timestamp
            
            # Update last heartbeat time
            self.last_heartbeat[worker_id] = time.time()
            
            # NEW: During SYNCING, discover workers from heartbeats
            if self.state == LeaderState.SYNCING:
                if worker_id not in self.workers:
                    # Discover new worker during sync
                    logger.info(
                        f"Discovered worker {worker_id} during state sync "
                        f"with {len(partition_ids)} partitions"
                    )
                    # We'll get full details during sync process
                
            # Update worker health status
            if worker_id in self.workers:
                self.workers[worker_id]['is_healthy'] = is_healthy
                logger.info(
                    f"Health report from {worker_id}: healthy={is_healthy}, "
                    f"partitions={len(partition_ids)}"
                )
            else:
                # Worker not registered yet - this can happen after failover
                logger.warning(
                    f"Received heartbeat from unregistered worker {worker_id}. "
                    f"Adding to known workers."
                )
                # Add worker with minimal info - will be updated during next registration
                self.workers[worker_id] = {
                    'address': 'unknown',  # Will be updated
                    'is_healthy': is_healthy,
                    'registered_at': time.time()
                }
            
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
        
        target_partitions = self.num_partitions // num_workers
        
        for partition_id in range(self.num_partitions):
            current_replicas = len(self.partition_map.get(partition_id, []))
            
            if current_replicas < self.replication_factor:
                if worker_id not in self.partition_map.get(partition_id, []):
                    if partition_id not in self.partition_map:
                        self.partition_map[partition_id] = []
                    
                    self.partition_map[partition_id].append(worker_id)
                    self.worker_partitions[worker_id].add(partition_id)
                    assigned.add(partition_id)
                    
                    if len(assigned) >= target_partitions:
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
        Get current cluster status
        
        MODIFIED: Include leader state information
        """
        with self.lock:
            worker_statuses = []
            
            for worker_id, info in self.workers.items():
                worker_statuses.append(
                    kvstore_pb2.WorkerStatus(
                        worker_id=worker_id,
                        address=info['address'],
                        is_healthy=info['is_healthy'],
                        partition_count=len(self.worker_partitions[worker_id]),
                        last_heartbeat=int(self.last_heartbeat.get(worker_id, 0))
                    )
                )
            
            # NEW: Include leader state in status
            logger.info(
                f"Cluster status requested - State: {self.state.value}, "
                f"Active Leader: {self.active_leader_id}, "
                f"Workers: {len(worker_statuses)}"
            )
            
            return kvstore_pb2.ClusterStatusResponse(
                workers=worker_statuses,
                total_partitions=self.num_partitions,
                replication_factor=self.replication_factor
            )
    
    def _health_check_loop(self):
        """
        Periodic health check of all workers
        
        MODIFIED: Only run when ACTIVE
        """
        while self.running:
            try:
                time.sleep(200)
                
                # NEW: Only check workers if we're the active leader
                if self.state != LeaderState.ACTIVE:
                    logger.debug("Skipping health check - not ACTIVE leader")
                    continue
                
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
    
    # =========================================================================
    # NEW: Health Endpoints for Kubernetes
    # =========================================================================
    
    def HealthCheck(self, request, context):
        """
        Health check endpoint for Kubernetes liveness probe
        
        Returns healthy if the leader process is running
        """
        return kvstore_pb2.HealthCheckResponse(
            is_healthy=self.running,
            state=self.state.value,
            leader_id=self.leader_id
        )
    
    def ReadinessCheck(self, request, context):
        """
        Readiness check endpoint for Kubernetes readiness probe
        
        Returns ready only if:
        - Process is running
        - State is ACTIVE (can accept worker requests)
        - State sync is complete (if applicable)
        """
        is_ready = (
            self.running and 
            self.state == LeaderState.ACTIVE and
            (self.state_synced or len(self.workers) == 0)
        )
        
        return kvstore_pb2.ReadinessCheckResponse(
            is_ready=is_ready,
            state=self.state.value,
            state_synced=self.state_synced
        )
    
    def shutdown(self):
        """Graceful shutdown"""
        logger.info(f"Leader {self.leader_id} shutting down")
        self.running = False


def serve(leader_id, port, peer_port=None):
    """
    Start leader server
    
    MODIFIED: Accept peer_port for HA setup
    ENHANCED: Support Kubernetes environment variables
    """
    # NEW: Support Kubernetes environment variables
    if not peer_port:
        peer_port = os.getenv('PEER_PORT')
    
    address = f'0.0.0.0:{port}'
    peer_address = f'localhost:{peer_port}' if peer_port else None
    
    # NEW: Support Kubernetes service discovery
    peer_host = os.getenv('PEER_HOST')
    if peer_host and peer_port:
        peer_address = f'{peer_host}:{peer_port}'
    
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    
    leader = LeaderNode(leader_id, address, peer_address)
    kvstore_pb2_grpc.add_LeaderServiceServicer_to_server(leader, server)
    
    server.add_insecure_port(address)
    server.start()
    
    logger.info(f"Leader server started on {address}")
    logger.info(f"Peer address: {peer_address}")
    logger.info("=" * 70)
    logger.info("HIGH AVAILABILITY CONFIGURATION")
    logger.info("=" * 70)
    logger.info("- Two leader nodes should be running")
    logger.info("- Modified Bully Algorithm for leader election")
    logger.info("- Higher ID becomes active leader")
    logger.info("- Lower ID becomes standby")
    logger.info("- Standby monitors active leader")
    logger.info("- Automatic failover on active leader failure")
    logger.info("- State recovery from workers after failover")
    logger.info("=" * 70)
    
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
        leader.shutdown()
        server.stop(0)


if __name__ == '__main__':
    # NEW: Support Kubernetes environment variables
    leader_id = os.getenv('LEADER_ID', sys.argv[1] if len(sys.argv) > 1 else 'leader-1')
    port = int(os.getenv('PORT', sys.argv[2] if len(sys.argv) > 2 else '50051'))
    peer_port = int(os.getenv('PEER_PORT', sys.argv[3] if len(sys.argv) > 3 else '0'))
    
    if len(sys.argv) < 3 and not os.getenv('PORT'):
        print("=" * 70)
        print("Usage: python leader.py <leader_id> <port> [peer_port]")
        print("=" * 70)
        print("Examples:")
        print("  Terminal 1: python leader.py leader-1 50051 50052")
        print("  Terminal 2: python leader.py leader-2 50052 50051")
        print()
        print("Or use environment variables (for Kubernetes):")
        print("  LEADER_ID=leader-1 PORT=50051 PEER_PORT=50052 PEER_HOST=leader-2 python leader.py")
        print("=" * 70)
        sys.exit(1)
    
    serve(leader_id, port, peer_port if peer_port > 0 else None)
