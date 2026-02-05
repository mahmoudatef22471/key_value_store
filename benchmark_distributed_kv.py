"""
Benchmarks for distributed key-value store
Measures:
1. Write throughput (writes per second)
2. Read throughput (reads per second)
3. Durability (data loss on crash)
4. ACID compliance
"""

import time
import threading
import subprocess
import sys
import os
import json
from pathlib import Path
from typing import List, Tuple, Dict

sys.path.insert(0, os.path.dirname(__file__))

from kv_client import KVStoreClient


class ThroughputBenchmark:
    """Benchmark write and read throughput"""
    
    def __init__(self, host: str = '127.0.0.1', port: int = 9999):
        self.host = host
        self.port = port
        self.results = {}
    
    def benchmark_write_throughput(self, num_writes: int = 1000,
                                   pre_populated: int = 0) -> Dict:
        """
        Measure write throughput
        
        Args:
            num_writes: Number of writes to perform
            pre_populated: Pre-populate DB with N keys
        
        Returns:
            Dict with throughput metrics
        """
        client = KVStoreClient(self.host, self.port)
        
        # Pre-populate if needed
        if pre_populated > 0:
            print(f"Pre-populating with {pre_populated} keys...")
            for i in range(0, pre_populated, 100):
                batch = [(f'prepop_{j}', f'value_{j}')
                        for j in range(i, min(i + 100, pre_populated))]
                client.BulkSet(batch)
        
        # Warm up
        client.Set('warmup', 'value')
        
        # Measure
        print(f"Writing {num_writes} keys...")
        start_time = time.time()
        
        for i in range(num_writes):
            key = f'write_test_{i}'
            value = f'value_{i}' * 10  # Larger value
            client.Set(key, value)
        
        elapsed_time = time.time() - start_time
        throughput = num_writes / elapsed_time
        
        client.close()
        
        result = {
            'operation': 'write',
            'num_writes': num_writes,
            'pre_populated': pre_populated,
            'elapsed_seconds': elapsed_time,
            'throughput_writes_per_sec': throughput,
            'avg_latency_ms': (elapsed_time * 1000) / num_writes
        }
        
        print(f"Write Throughput: {throughput:.2f} writes/sec")
        print(f"Average Latency: {result['avg_latency_ms']:.2f} ms")
        
        return result
    
    def benchmark_read_throughput(self, num_reads: int = 1000,
                                  dataset_size: int = 100) -> Dict:
        """
        Measure read throughput
        
        Args:
            num_reads: Number of reads to perform
            dataset_size: Size of dataset to read from
        
        Returns:
            Dict with throughput metrics
        """
        client = KVStoreClient(self.host, self.port)
        
        # Populate dataset
        print(f"Populating {dataset_size} keys for reading...")
        for i in range(0, dataset_size, 100):
            batch = [(f'read_test_{j}', f'value_{j}')
                    for j in range(i, min(i + 100, dataset_size))]
            client.BulkSet(batch)
        
        # Warm up
        _ = client.Get('read_test_0')
        
        # Measure
        print(f"Reading {num_reads} keys...")
        start_time = time.time()
        
        for i in range(num_reads):
            key = f'read_test_{i % dataset_size}'
            _ = client.Get(key)
        
        elapsed_time = time.time() - start_time
        throughput = num_reads / elapsed_time
        
        client.close()
        
        result = {
            'operation': 'read',
            'num_reads': num_reads,
            'dataset_size': dataset_size,
            'elapsed_seconds': elapsed_time,
            'throughput_reads_per_sec': throughput,
            'avg_latency_ms': (elapsed_time * 1000) / num_reads
        }
        
        print(f"Read Throughput: {throughput:.2f} reads/sec")
        print(f"Average Latency: {result['avg_latency_ms']:.2f} ms")
        
        return result
    
    def benchmark_bulk_operations(self, batch_sizes: List[int] = None) -> List[Dict]:
        """
        Benchmark bulk operations with different batch sizes
        
        Args:
            batch_sizes: List of batch sizes to test
        
        Returns:
            List of results for each batch size
        """
        if batch_sizes is None:
            batch_sizes = [10, 50, 100, 500]
        
        results = []
        client = KVStoreClient(self.host, self.port)
        
        for batch_size in batch_sizes:
            print(f"\nBenchmarking bulk set with batch size {batch_size}...")
            
            num_batches = 100
            start_time = time.time()
            
            for batch_num in range(num_batches):
                items = [
                    (f'bulk_{batch_num}_{i}', f'value_{i}')
                    for i in range(batch_size)
                ]
                client.BulkSet(items)
            
            elapsed_time = time.time() - start_time
            total_items = batch_size * num_batches
            throughput = total_items / elapsed_time
            
            result = {
                'batch_size': batch_size,
                'num_batches': num_batches,
                'total_items': total_items,
                'elapsed_seconds': elapsed_time,
                'throughput_items_per_sec': throughput,
                'avg_batch_latency_ms': (elapsed_time * 1000) / num_batches
            }
            
            print(f"Throughput: {throughput:.2f} items/sec")
            print(f"Avg batch latency: {result['avg_batch_latency_ms']:.2f} ms")
            
            results.append(result)
        
        client.close()
        return results


class DurabilityBenchmark:
    """Benchmark durability guarantees"""
    
    def __init__(self, port: int = 12000):
        self.port = port
    
    def benchmark_durability(self, num_writes: int = 100) -> Dict:
        """
        Test durability by:
        1. Writing data with acknowledgment
        2. Killing server randomly
        3. Restarting and checking what persisted
        
        Args:
            num_writes: Number of writes to perform
        
        Returns:
            Dict with durability metrics
        """
        # Start server
        process = subprocess.Popen(
            [sys.executable, 'distributed_kv_server.py', 'durability_bench', str(self.port)],
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        
        time.sleep(2)
        acknowledged_keys = []
        
        try:
            client = KVStoreClient('127.0.0.1', self.port)
            
            # Write data with acknowledgment
            print(f"Writing {num_writes} keys with acknowledgment...")
            for i in range(num_writes):
                key = f'durable_{i}'
                value = f'value_{i}'
                try:
                    client.Set(key, value)
                    acknowledged_keys.append(key)
                except Exception as e:
                    print(f"Write failed for key {key}: {e}")
            
            client.close()
            
            # Kill the server
            print("Killing server (SIGKILL)...")
            process.kill()
            
            time.sleep(1)
            
            # Restart server
            process = subprocess.Popen(
                [sys.executable, 'distributed_kv_server.py', 'durability_bench', str(self.port)],
                cwd=os.path.dirname(__file__),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            
            time.sleep(2)
            
            # Check which keys persisted
            print("Checking persisted keys...")
            client = KVStoreClient('127.0.0.1', self.port)
            persisted_keys = []
            lost_keys = []
            
            for key in acknowledged_keys:
                try:
                    value = client.Get(key)
                    persisted_keys.append(key)
                except KeyError:
                    lost_keys.append(key)
            
            client.close()
            
            durability_rate = len(persisted_keys) / len(acknowledged_keys) \
                if acknowledged_keys else 0
            
            result = {
                'test': 'durability',
                'num_writes': num_writes,
                'acknowledged_writes': len(acknowledged_keys),
                'persisted_writes': len(persisted_keys),
                'lost_writes': len(lost_keys),
                'durability_rate': durability_rate,
                'durability_percentage': durability_rate * 100
            }
            
            print(f"Durability: {durability_rate * 100:.1f}% " +
                  f"({len(persisted_keys)}/{len(acknowledged_keys)})")
            
            return result
        
        finally:
            if process:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
    
    def benchmark_concurrent_writes_with_kills(self,
                                               num_threads: int = 5,
                                               writes_per_thread: int = 50) -> Dict:
        """
        Benchmark concurrent writes while randomly killing server
        
        Args:
            num_threads: Number of concurrent writer threads
            writes_per_thread: Writes per thread
        
        Returns:
            Dict with results
        """
        # Start server
        process = subprocess.Popen(
            [sys.executable, 'distributed_kv_server.py', 'concurrent_durability', str(self.port)],
            cwd=os.path.dirname(__file__),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        
        time.sleep(2)
        acknowledged_keys = []
        lock = threading.Lock()
        
        def writer_thread(thread_id):
            """Writer thread"""
            try:
                client = KVStoreClient('127.0.0.1', self.port)
                for i in range(writes_per_thread):
                    key = f'concurrent_{thread_id}_{i}'
                    value = f'value_{i}'
                    try:
                        client.Set(key, value)
                        with lock:
                            acknowledged_keys.append(key)
                    except Exception:
                        pass
                client.close()
            except Exception as e:
                print(f"Writer {thread_id} error: {e}")
        
        try:
            print(f"Running {num_threads} concurrent writers...")
            
            # Start writers
            threads = [
                threading.Thread(target=writer_thread, args=(i,))
                for i in range(num_threads)
            ]
            
            for t in threads:
                t.start()
            
            # Kill server after random time
            time.sleep(1)
            print("Killing server during writes...")
            process.kill()
            
            # Wait for writers to finish or timeout
            for t in threads:
                t.join(timeout=5)
            
            time.sleep(1)
            
            # Restart server
            process = subprocess.Popen(
                [sys.executable, 'distributed_kv_server.py', 'concurrent_durability',
                 str(self.port)],
                cwd=os.path.dirname(__file__),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            
            time.sleep(2)
            
            # Check persistence
            client = KVStoreClient('127.0.0.1', self.port)
            persisted = 0
            lost = 0
            
            for key in acknowledged_keys:
                try:
                    _ = client.Get(key)
                    persisted += 1
                except KeyError:
                    lost += 1
            
            client.close()
            
            total = persisted + lost
            durability_rate = persisted / total if total > 0 else 0
            
            result = {
                'test': 'concurrent_durability',
                'num_threads': num_threads,
                'writes_per_thread': writes_per_thread,
                'total_acknowledged': len(acknowledged_keys),
                'persisted': persisted,
                'lost': lost,
                'durability_percentage': durability_rate * 100
            }
            
            print(f"Concurrent Durability: {durability_rate * 100:.1f}%")
            
            return result
        
        finally:
            if process:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()


def run_benchmarks():
    """Run all benchmarks"""
    print("=" * 70)
    print("DISTRIBUTED KEY-VALUE STORE BENCHMARKS")
    print("=" * 70)
    
    results = {}
    
    # Start benchmark server
    print("\nStarting benchmark server on port 9999...")
    process = subprocess.Popen(
        [sys.executable, 'distributed_kv_server.py', 'benchmark_node', '9999'],
        cwd=os.path.dirname(__file__),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )
    
    time.sleep(2)
    
    try:
        # Throughput benchmarks
        print("\n" + "=" * 70)
        print("THROUGHPUT BENCHMARKS")
        print("=" * 70)
        
        throughput = ThroughputBenchmark()
        
        # Write throughput with different dataset sizes
        print("\nWrite Throughput (empty DB):")
        results['write_empty'] = throughput.benchmark_write_throughput(1000, 0)
        
        print("\nWrite Throughput (10K pre-populated):")
        results['write_10k'] = throughput.benchmark_write_throughput(500, 10000)
        
        print("\nWrite Throughput (100K pre-populated):")
        results['write_100k'] = throughput.benchmark_write_throughput(500, 100000)
        
        # Read throughput
        print("\nRead Throughput:")
        results['read'] = throughput.benchmark_read_throughput(1000, 1000)
        
        # Bulk operations
        print("\nBulk Operation Throughput:")
        results['bulk'] = throughput.benchmark_bulk_operations()
        
        # Durability benchmarks
        print("\n" + "=" * 70)
        print("DURABILITY BENCHMARKS")
        print("=" * 70)
        
        durability = DurabilityBenchmark(port=12000)
        
        print("\nDurability Test (Write + Kill + Restart):")
        results['durability'] = durability.benchmark_durability(100)
        
        print("\nConcurrent Durability Test:")
        results['concurrent_durability'] = \
            durability.benchmark_concurrent_writes_with_kills(5, 50)
        
        # Print summary
        print("\n" + "=" * 70)
        print("BENCHMARK SUMMARY")
        print("=" * 70)
        
        print("\nWrite Performance:")
        print(f"  Empty DB:        {results['write_empty']['throughput_writes_per_sec']:.2f} writes/sec")
        print(f"  10K pre-pop:     {results['write_10k']['throughput_writes_per_sec']:.2f} writes/sec")
        print(f"  100K pre-pop:    {results['write_100k']['throughput_writes_per_sec']:.2f} writes/sec")
        
        print(f"\nRead Performance:  {results['read']['throughput_reads_per_sec']:.2f} reads/sec")
        
        print(f"\nDurability: {results['durability']['durability_percentage']:.1f}%")
        print(f"Concurrent Durability: {results['concurrent_durability']['durability_percentage']:.1f}%")
        
        # Save results to file
        output_file = 'benchmark_results.json'
        with open(output_file, 'w') as f:
            json.dump(results, f, indent=2)
        print(f"\nResults saved to {output_file}")
    
    finally:
        if process:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()


if __name__ == '__main__':
    run_benchmarks()
