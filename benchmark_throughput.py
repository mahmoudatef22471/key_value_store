"""
Throughput Benchmarks for Key-Value Store
Measures write throughput with varying data sizes
"""

import subprocess
import time
import os
import sys
from pathlib import Path
import threading

sys.path.insert(0, str(Path(__file__).parent))

from kv_client import KVClient

class ThroughputBenchmark:
    """Benchmark write throughput with varying data sizes"""
    
    def __init__(self):
        self.start_server()
    
    def start_server(self):
        """Start the server"""
        # Kill any existing process
        os.system("taskkill /f /im python.exe 2>nul")
        time.sleep(1)
        
        # Clean up old data file
        if os.path.exists('kv_store.json'):
            os.remove('kv_store.json')
        
        # Start server
        self.server_process = subprocess.Popen(
            [sys.executable, 'kv_server.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(Path(__file__).parent)
        )
        time.sleep(2)
    
    def stop_server(self):
        """Stop the server"""
        if self.server_process:
            self.server_process.terminate()
            self.server_process.wait()
    
    def benchmark_write_throughput(self, num_writes=1000, value_size=100):
        """
        Benchmark write throughput
        
        Args:
            num_writes: Number of writes to perform
            value_size: Size of value in bytes
        
        Returns:
            writes_per_second: Throughput in writes per second
        """
        client = KVClient()
        value = "x" * value_size
        
        # Warm up
        for i in range(10):
            client.Set(f"warmup_{i}", value)
        
        # Benchmark
        start_time = time.time()
        for i in range(num_writes):
            client.Set(f"key_{i}", value)
        end_time = time.time()
        
        elapsed = end_time - start_time
        throughput = num_writes / elapsed
        
        return throughput, elapsed
    
    def run_benchmarks(self):
        """Run all throughput benchmarks"""
        print("=" * 70)
        print("KEY-VALUE STORE THROUGHPUT BENCHMARK")
        print("=" * 70)
        
        # Test with different pre-populated data sizes
        data_sizes = [0, 1000, 10000, 100000]
        value_size = 100  # 100 bytes
        num_writes = 1000  # Number of writes to measure
        
        results = []
        
        for data_size in data_sizes:
            print(f"\n{'='*70}")
            print(f"Testing with pre-populated data: {data_size} keys")
            print(f"{'='*70}")
            
            # Pre-populate database
            if data_size > 0:
                print(f"Pre-populating with {data_size} keys...", end='', flush=True)
                client = KVClient()
                value = "x" * value_size
                
                # Use bulk set for faster pre-population
                batch_size = 1000
                for batch_start in range(0, data_size, batch_size):
                    batch_end = min(batch_start + batch_size, data_size)
                    items = [(f"prepop_{i}", value) for i in range(batch_start, batch_end)]
                    client.BulkSet(items)
                
                print(" Done")
            
            # Run benchmark
            print(f"Measuring {num_writes} write operations...", end='', flush=True)
            throughput, elapsed = self.benchmark_write_throughput(
                num_writes=num_writes,
                value_size=value_size
            )
            print(" Done")
            
            results.append({
                'data_size': data_size,
                'throughput': throughput,
                'elapsed': elapsed,
                'value_size': value_size
            })
            
            print(f"Results:")
            print(f"  - Throughput: {throughput:,.0f} writes/sec")
            print(f"  - Time: {elapsed:.2f}s")
            print(f"  - Avg latency: {(elapsed/num_writes)*1000:.2f}ms per write")
        
        # Print summary
        print(f"\n{'='*70}")
        print("THROUGHPUT SUMMARY")
        print(f"{'='*70}")
        print(f"{'Pre-populated Keys':<25} {'Throughput (writes/sec)':<25} {'Time (sec)':<15}")
        print("-" * 70)
        
        for result in results:
            print(f"{result['data_size']:<25} {result['throughput']:>20,.0f}     {result['elapsed']:>10.2f}")
        
        # Calculate trend
        if len(results) > 1:
            initial_throughput = results[0]['throughput']
            final_throughput = results[-1]['throughput']
            degradation = ((initial_throughput - final_throughput) / initial_throughput) * 100
            
            print(f"\nPerformance degradation from empty to {data_sizes[-1]} keys: {degradation:.1f}%")
        
        self.stop_server()
        
        return results


if __name__ == '__main__':
    benchmark = ThroughputBenchmark()
    try:
        benchmark.run_benchmarks()
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        benchmark.stop_server()
