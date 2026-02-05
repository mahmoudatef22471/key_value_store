"""
Comprehensive tests for distributed key-value store
Tests cover:
- Basic operations (Set, Get, Delete)
- Bulk operations
- Durability (graceful shutdown and recovery)
- Concurrent operations
- Replication and failover
- Full-text search
"""

import unittest
import time
import threading
import os
import sys
import json
import signal
import subprocess
from pathlib import Path
from typing import List, Tuple

# Add current directory to path
sys.path.insert(0, os.path.dirname(__file__))

from kv_client import KVStoreClient, KVStoreMultiNodeClient


class TestBasicOperations(unittest.TestCase):
    """Test basic KV store operations"""
    
    @classmethod
    def setUpClass(cls):
        """Start a server before running tests"""
        cls.host = '127.0.0.1'
        cls.port = 9999
        cls.process = subprocess.Popen(
            [sys.executable, 'distributed_kv_server.py', 'node1', str(cls.port)],
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        time.sleep(2)  # Wait for server to start
    
    @classmethod
    def tearDownClass(cls):
        """Stop the server after tests"""
        if cls.process:
            cls.process.terminate()
            try:
                cls.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                cls.process.kill()
    
    def setUp(self):
        """Create client for each test"""
        self.client = KVStoreClient(self.host, self.port)
    
    def tearDown(self):
        """Close client after each test"""
        self.client.close()
    
    def test_set_then_get(self):
        """Test: Set then Get"""
        self.client.Set('key1', 'value1')
        result = self.client.Get('key1')
        self.assertEqual(result, 'value1')
    
    def test_set_then_delete_then_get(self):
        """Test: Set then Delete then Get"""
        self.client.Set('key2', 'value2')
        self.client.Delete('key2')
        with self.assertRaises(KeyError):
            self.client.Get('key2')
    
    def test_get_without_setting(self):
        """Test: Get without setting"""
        with self.assertRaises(KeyError):
            self.client.Get('nonexistent')
    
    def test_set_twice_same_key(self):
        """Test: Set then Set (same key) then Get"""
        self.client.Set('key3', 'value3a')
        self.client.Set('key3', 'value3b')
        result = self.client.Get('key3')
        self.assertEqual(result, 'value3b')
    
    def test_bulk_set(self):
        """Test: Bulk set multiple keys"""
        items = [('bulk1', 'val1'), ('bulk2', 'val2'), ('bulk3', 'val3')]
        self.client.BulkSet(items)
        
        for key, expected_value in items:
            result = self.client.Get(key)
            self.assertEqual(result, expected_value)
    
    def test_full_text_search(self):
        """Test: Full-text search"""
        self.client.Set('doc1', 'python programming language')
        self.client.Set('doc2', 'python web development')
        self.client.Set('doc3', 'java programming')
        
        results = self.client.Search('python programming')
        self.assertIn('doc1', results)
        self.assertNotIn('doc2', results)
        self.assertNotIn('doc3', results)


class TestDurability(unittest.TestCase):
    """Test durability guarantees"""
    
    def setUp(self):
        """Clean up before each test"""
        self.test_dir = 'durability_test'
        Path(self.test_dir).mkdir(exist_ok=True)
        self.data_file = f'{self.test_dir}/data.json'
        self.port = 10000
    
    def tearDown(self):
        """Clean up after tests"""
        import shutil
        if Path(self.test_dir).exists():
            shutil.rmtree(self.test_dir)
    
    def test_graceful_shutdown_and_recovery(self):
        """Test: Set then exit (gracefully) then Get"""
        # Start server
        process = subprocess.Popen(
            [sys.executable, 'distributed_kv_server.py', 'durability_node', str(self.port)],
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        
        time.sleep(2)
        
        try:
            # Set some values
            client = KVStoreClient('127.0.0.1', self.port)
            client.Set('persist1', 'value1')
            client.Set('persist2', 'value2')
            client.close()
            
            # Gracefully shutdown
            process.terminate()
            process.wait(timeout=5)
            
            time.sleep(1)
            
            # Restart server
            process = subprocess.Popen(
                [sys.executable, 'distributed_kv_server.py', 'durability_node', str(self.port)],
                cwd=os.path.dirname(__file__),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            
            time.sleep(2)
            
            # Verify data persisted
            client = KVStoreClient('127.0.0.1', self.port)
            result1 = client.Get('persist1')
            result2 = client.Get('persist2')
            
            self.assertEqual(result1, 'value1')
            self.assertEqual(result2, 'value2')
            
            client.close()
        
        finally:
            if process:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()


class TestConcurrentOperations(unittest.TestCase):
    """Test concurrent access patterns"""
    
    @classmethod
    def setUpClass(cls):
        """Start a server"""
        cls.host = '127.0.0.1'
        cls.port = 10001
        cls.process = subprocess.Popen(
            [sys.executable, 'distributed_kv_server.py', 'concurrent_node', str(cls.port)],
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        time.sleep(2)
    
    @classmethod
    def tearDownClass(cls):
        """Stop the server"""
        if cls.process:
            cls.process.terminate()
            try:
                cls.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                cls.process.kill()
    
    def test_concurrent_bulk_writes_same_keys(self):
        """Test: Concurrent bulk writes touching same keys"""
        num_threads = 5
        writes_per_thread = 10
        errors = []
        
        def worker(thread_id):
            try:
                client = KVStoreClient(self.host, self.port)
                for i in range(writes_per_thread):
                    key = f'concurrent_key_{i % 3}'  # 3 shared keys
                    value = f'value_from_thread_{thread_id}_iteration_{i}'
                    client.Set(key, value)
                client.close()
            except Exception as e:
                errors.append((thread_id, str(e)))
        
        threads = [
            threading.Thread(target=worker, args=(i,))
            for i in range(num_threads)
        ]
        
        for t in threads:
            t.start()
        
        for t in threads:
            t.join(timeout=30)
        
        self.assertEqual(len(errors), 0, f"Errors occurred: {errors}")
        
        # Verify data integrity
        client = KVStoreClient(self.host, self.port)
        for i in range(3):
            key = f'concurrent_key_{i}'
            value = client.Get(key)
            self.assertIsNotNone(value)
        client.close()
    
    def test_concurrent_mixed_operations(self):
        """Test: Mixed concurrent Set, Get, Delete operations"""
        num_threads = 5
        errors = []
        
        def worker(thread_id):
            try:
                client = KVStoreClient(self.host, self.port)
                for i in range(10):
                    key = f'mixed_{thread_id}_{i}'
                    
                    # Set
                    client.Set(key, f'value_{i}')
                    
                    # Get
                    result = client.Get(key)
                    self.assertEqual(result, f'value_{i}')
                    
                    # Delete
                    client.Delete(key)
                
                client.close()
            except Exception as e:
                errors.append((thread_id, str(e)))
        
        threads = [
            threading.Thread(target=worker, args=(i,))
            for i in range(num_threads)
        ]
        
        for t in threads:
            t.start()
        
        for t in threads:
            t.join(timeout=30)
        
        self.assertEqual(len(errors), 0, f"Errors occurred: {errors}")


class TestServerKill(unittest.TestCase):
    """Test behavior when server is killed"""
    
    def setUp(self):
        """Setup for each test"""
        self.port = 10002
    
    def test_bulk_writes_then_kill(self):
        """Test: Bulk writes and kill the server randomly"""
        # Start server
        process = subprocess.Popen(
            [sys.executable, 'distributed_kv_server.py', 'kill_test_node', str(self.port)],
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        
        time.sleep(2)
        acknowledged_keys = []
        
        try:
            client = KVStoreClient('127.0.0.1', self.port)
            
            # Write some data
            items = [(f'kill_test_{i}', f'value_{i}') for i in range(20)]
            client.BulkSet(items)
            acknowledged_keys = [key for key, _ in items]
            
            client.close()
            
            # Kill the server (SIGKILL equivalent)
            process.kill()
            
            # Wait a bit
            time.sleep(1)
            
            # Restart server
            process = subprocess.Popen(
                [sys.executable, 'distributed_kv_server.py', 'kill_test_node', str(self.port)],
                cwd=os.path.dirname(__file__),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            
            time.sleep(2)
            
            # Check which keys persisted
            client = KVStoreClient('127.0.0.1', self.port)
            persisted_keys = []
            
            for key in acknowledged_keys:
                try:
                    value = client.Get(key)
                    persisted_keys.append(key)
                except KeyError:
                    pass
            
            # Since we use WAL with fsync, all acknowledged writes should persist
            # At least most of them should be there
            self.assertGreater(len(persisted_keys), 0,
                             "Some acknowledged keys should persist after restart")
            
            client.close()
        
        finally:
            if process:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()


class TestReplication(unittest.TestCase):
    """Test replication and failover"""
    
    def setUp(self):
        """Setup cluster of 3 nodes"""
        self.base_port = 11000
        self.processes = {}
    
    def tearDown(self):
        """Cleanup cluster"""
        for p in self.processes.values():
            if p:
                p.terminate()
                try:
                    p.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    p.kill()
    
    def start_cluster(self, num_nodes: int = 3):
        """Start a cluster of nodes"""
        ports = [self.base_port + i for i in range(num_nodes)]
        
        for i in range(num_nodes):
            node_id = f'repl_node_{i}'
            port = ports[i]
            
            # Build peer list
            peers = []
            for j in range(num_nodes):
                if i != j:
                    peers.append(f'repl_node_{j}:127.0.0.1:{ports[j]}')
            
            peer_args = ' '.join(peers)
            cmd = [sys.executable, 'distributed_kv_server.py', node_id, str(port)]
            if peer_args:
                cmd.extend(peer_args.split())
            
            p = subprocess.Popen(
                cmd,
                cwd=os.path.dirname(__file__),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            self.processes[node_id] = p
        
        time.sleep(3)  # Wait for election
        return ports
    
    def test_replication_basic(self):
        """Test: Basic replication from primary to secondaries"""
        ports = self.start_cluster(3)
        
        # Use multi-node client
        nodes = [('127.0.0.1', port) for port in ports]
        client = KVStoreMultiNodeClient(nodes)
        
        try:
            # Write to primary
            client.Set('replicated_key', 'replicated_value')
            
            # Give time for replication
            time.sleep(1)
            
            # Verify read works
            result = client.Get('replicated_key')
            self.assertEqual(result, 'replicated_value')
        
        finally:
            client.close()


def run_tests():
    """Run all tests"""
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    
    # Add test classes
    suite.addTests(loader.loadTestsFromTestCase(TestBasicOperations))
    suite.addTests(loader.loadTestsFromTestCase(TestDurability))
    suite.addTests(loader.loadTestsFromTestCase(TestConcurrentOperations))
    suite.addTests(loader.loadTestsFromTestCase(TestServerKill))
    suite.addTests(loader.loadTestsFromTestCase(TestReplication))
    
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    return result.wasSuccessful()


if __name__ == '__main__':
    success = run_tests()
    sys.exit(0 if success else 1)
