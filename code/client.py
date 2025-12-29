import grpc
import logging
from typing import Optional, Dict, Any

import kvstore_pb2
import kvstore_pb2_grpc

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DistributedKVStoreClient:
    """
    Client for Distributed Key-Value Store
    
    FUNCTIONAL CONCEPTS:
    1. Leader Discovery: Connects to leader to get partition map
    2. Request Routing: Routes requests to correct workers based on partition
    3. Retry Logic: Handles failures and retries
    4. Read Preference: Can read from any replica
    
    NON-FUNCTIONAL CONCEPTS:
    1. High Availability: Automatically fails over to replicas
    2. Performance: Connection pooling and caching
    3. Consistency: Writes go to primary, reads from any replica
    """
    
    def __init__(self, leader_address: str):
        self.leader_address = leader_address
        self.partition_map = {}
        self.worker_connections = {}
        self.leader_channel = None
        self.leader_stub = None
        
        self._connect_to_leader()
        self._refresh_partition_map()
    
    def _connect_to_leader(self):
        """Establish connection to leader"""
        try:
            self.leader_channel = grpc.insecure_channel(self.leader_address)
            self.leader_stub = kvstore_pb2_grpc.LeaderServiceStub(self.leader_channel)
            logger.info(f"Connected to leader at {self.leader_address}")
        except Exception as e:
            logger.error(f"Failed to connect to leader: {e}")
            raise
    
    def _refresh_partition_map(self):
        """
        Fetch latest partition map from leader
        
        FUNCTIONAL: Get routing information for key distribution
        """
        try:
            request = kvstore_pb2.PartitionMapRequest(requester_id="client")
            response = self.leader_stub.GetPartitionMap(request)
            
            self.partition_map = {}
            for partition_id, partition_info in response.partitions.items():
                self.partition_map[partition_id] = {
                    'workers': list(partition_info.worker_ids),
                    'primary': partition_info.primary_worker
                }
            
            logger.info(f"Refreshed partition map: {len(self.partition_map)} partitions")
        except Exception as e:
            logger.error(f"Failed to refresh partition map: {e}")
    
    def _get_worker_stub(self, worker_address: str):
        """
        Get or create worker connection
        
        NON-FUNCTIONAL: Connection pooling for performance
        """
        if worker_address not in self.worker_connections:
            channel = grpc.insecure_channel('127.0.0.1:50052')  # Assuming default port
            self.worker_connections[worker_address] = kvstore_pb2_grpc.WorkerServiceStub(channel)
        
        return self.worker_connections[worker_address]
    
    def _get_partition_for_key(self, key: str) -> int:
        """Calculate partition ID for key using consistent hashing"""
        import hashlib
        hash_value = int(hashlib.md5(key.encode()).hexdigest(), 16)
        return hash_value % len(self.partition_map)
    
    def put(self, key: str, value: str) -> bool:
        """
        Store key-value pair
        
        FUNCTIONAL: Write data to distributed store
        NON-FUNCTIONAL: Ensures durability through replication
        """
        try:
            # Calculate partition
            self._refresh_partition_map()
            logger.info(self.partition_map)
            partition_id = self._get_partition_for_key(key)
            
            if partition_id not in self.partition_map:
                logger.error(f"Partition {partition_id} not found in map")
                self._refresh_partition_map()
                return False
            
            # Get primary worker for this partition
            primary_worker = self.partition_map[partition_id]['primary']
            
            # Create worker stub
            worker_stub = self._get_worker_stub(primary_worker)
            
            # Send PUT request
            request = kvstore_pb2.PutRequest(
                key=key,
                value=value,
                partition_id=partition_id,
                is_replication=False
            )
            
            response = worker_stub.Put(request)
            
            if response.success:
                logger.info(f"PUT {key} = {value} successful")
                return True
            else:
                logger.error(f"PUT failed: {response.message}")
                return False
        
        except Exception as e:
            logger.error(f"Error in PUT: {e}")
            # Retry with different replica
            return self._retry_put(key, value, partition_id)
    
    def _retry_put(self, key: str, value: str, partition_id: int) -> bool:
        """
        Retry PUT on replica workers
        
        NON-FUNCTIONAL: Fault tolerance through automatic failover
        """
        try:
            workers = self.partition_map[partition_id]['workers']
            
            for worker_address in workers[1:]:  # Skip primary, already tried
                try:
                    worker_stub = self._get_worker_stub(worker_address)
                    request = kvstore_pb2.PutRequest(
                        key=key, value=value, partition_id=partition_id, is_replication=False
                    )
                    response = worker_stub.Put(request)
                    
                    if response.success:
                        logger.info(f"PUT succeeded on replica {worker_address}")
                        return True
                except:
                    continue
            
            return False
        except Exception as e:
            logger.error(f"Retry PUT failed: {e}")
            return False
    
    def get(self, key: str) -> Optional[str]:
        """
        Retrieve value for key
        
        FUNCTIONAL: Read data from distributed store
        NON-FUNCTIONAL: High availability through read from any replica
        """
        try:
            # Calculate partition
            partition_id = self._get_partition_for_key(key)
            
            if partition_id not in self.partition_map:
                logger.error(f"Partition {partition_id} not found")
                self._refresh_partition_map()
                return None
            
            # Try reading from any replica (read preference)
            workers = self.partition_map[partition_id]['workers']
            
            for worker_address in workers:
                try:
                    worker_stub = self._get_worker_stub(worker_address)
                    request = kvstore_pb2.GetRequest(key=key, partition_id=partition_id)
                    response = worker_stub.Get(request)
                    
                    if response.success:
                        logger.info(f"GET {key} = {response.value}")
                        return response.value
                except Exception as e:
                    logger.warning(f"Failed to GET from {worker_address}: {e}")
                    continue
            
            logger.error(f"GET {key} failed on all replicas")
            return None
        
        except Exception as e:
            logger.error(f"Error in GET: {e}")
            return None
    
    def delete(self, key: str) -> bool:
        """Delete key-value pair"""
        try:
            partition_id = self._get_partition_for_key(key)
            
            if partition_id not in self.partition_map:
                logger.error(f"Partition {partition_id} not found")
                return False
            
            primary_worker = self.partition_map[partition_id]['primary']
            worker_stub = self._get_worker_stub(primary_worker)
            
            request = kvstore_pb2.DeleteRequest(key=key, partition_id=partition_id)
            response = worker_stub.Delete(request)
            
            if response.success:
                logger.info(f"DELETE {key} successful")
                return True
            else:
                logger.error(f"DELETE failed: {response.message}")
                return False
        
        except Exception as e:
            logger.error(f"Error in DELETE: {e}")
            return False
    
    def get_cluster_status(self) -> Dict[str, Any]:
        """
        Get cluster health and status
        
        NON-FUNCTIONAL: Observability for monitoring
        """
        try:
            request = kvstore_pb2.ClusterStatusRequest(requester_id="client")
            response = self.leader_stub.GetClusterStatus(request)
            
            status = {
                'leader_id': response.leader_id,
                'total_partitions': response.total_partitions,
                'replication_factor': response.replication_factor,
                'workers': []
            }
            
            for worker in response.workers:
                status['workers'].append({
                    'worker_id': worker.worker_id,
                    'address': worker.address,
                    'is_healthy': worker.is_healthy,
                    'partitions': list(worker.partition_ids),
                    'last_heartbeat': worker.last_heartbeat
                })
            
            return status
        
        except Exception as e:
            logger.error(f"Error getting cluster status: {e}")
            return {}
    
    def get_worker_metrics(self, worker_address: str) -> Dict[str, Any]:
        """Get metrics from a specific worker"""
        try:
            worker_stub = self._get_worker_stub(worker_address)
            request = kvstore_pb2.MetricsRequest(worker_id="kvstore-worker-0")
            response = worker_stub.GetMetrics(request)
            return {
                'total_operations': response.total_operations,
                'put_operations': response.put_operations,
                'get_operations': response.get_operations,
                'delete_operations': response.delete_operations,
                'avg_latency_ms': response.avg_latency_ms,
                'partition_count': response.partition_count
            }
        except Exception as e:
            logger.error(f"Error getting worker metrics: {e}")
            return {}
    
    def close(self):
        """Close all connections"""
        if self.leader_channel:
            self.leader_channel.close()
        
        for channel in self.worker_connections.values():
            # Channels don't have close, they're auto-managed
            pass


# Example usage
if __name__ == '__main__':
    # Connect to leader
    client = DistributedKVStoreClient('localhost:50051')
    
    # Store some data
    client.put('user:1', 'Alice')
    client.put('user:2', 'Bob')
    client.put('order:100', 'Order details...')
    
    # Retrieve data
    value = client.get('user:1')
    print(f"Retrieved: {value}")
    
    # Get cluster status
    status = client.get_cluster_status()
    print(f"Cluster status: {status}")
    
    # Close connection
    client.close()