"""
Durability Benchmark for Key-Value Store
Tests data loss scenarios when server crashes
"""

import subprocess
import time
import os
import sys
import threading
import random
from pathlib import Path
import json

sys.path.insert(0, str(Path(__file__).parent))

from kv_client import KVClient

class DurabilityBenchmark:
    """Benchmark durability with random server crashes"""
    
    def __init__(self):
        self.server_process = None
        self.acknowledged_keys = set()  # Keys that got ACK
        self.lost_keys = set()  # Keys that were lost
        self.stop_writing = False
    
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
        """Stop the server forcefully"""
        if self.server_process:
            os.system("taskkill /f /im python.exe 2>nul")
            time.sleep(1)
    
    def writer_thread(self, num_writes=100):
        """Thread that writes data and tracks acknowledged writes"""
        client = KVClient()
        
        for i in range(num_writes):
            if self.stop_writing:
                break
            
            key = f"durability_test_{i}"
            try:
                # Try to write
                result = client.Set(key, f"value_{i}")
                if result:
                    self.acknowledged_keys.add(key)
            except Exception as e:
                # Connection failed, server might be down
                pass
            
            time.sleep(0.01)  # Small delay between writes
    
    def killer_thread(self, duration=10, kill_interval=2):
        """Thread that kills the server at random intervals"""
        start_time = time.time()
        
        while time.time() - start_time < duration:
            time.sleep(random.uniform(kill_interval * 0.5, kill_interval * 1.5))
            
            # Kill server
            print(f"\n[KILLER] Killing server at {time.time()-start_time:.1f}s")
            self.stop_server()
            time.sleep(1)
            
            # Restart server
            print(f"[KILLER] Restarting server")
            self.start_server()
    
    def run_durability_test(self, duration=15, num_writes=500):
        """
        Run durability test with concurrent writes and random crashes
        
        Returns:
            dict: Results of the durability test
        """
        print("=" * 70)
        print("KEY-VALUE STORE DURABILITY BENCHMARK")
        print("=" * 70)
        
        self.acknowledged_keys.clear()
        self.lost_keys.clear()
        self.stop_writing = False
        
        # Start server
        print("\nStarting server...")
        self.start_server()
        
        # Start writer thread
        print(f"Starting writer thread (will attempt {num_writes} writes)...")
        writer = threading.Thread(
            target=self.writer_thread,
            args=(num_writes,),
            daemon=True
        )
        writer.start()
        
        # Start killer thread
        print(f"Starting killer thread (will crash server every 2-3 seconds for {duration}s)...")
        killer = threading.Thread(
            target=self.killer_thread,
            args=(duration, 2),
            daemon=True
        )
        killer.start()
        
        # Wait for test to complete
        killer.join()
        self.stop_writing = True
        writer.join()
        
        time.sleep(2)
        
        # Restart server one final time to check data
        print("\nRestarting server for final check...")
        self.start_server()
        time.sleep(2)
        
        # Verify which acknowledged keys survived
        client = KVClient()
        survived_keys = set()
        
        print(f"\nVerifying data persistence...")
        for key in self.acknowledged_keys:
            try:
                value = client.Get(key)
                if value is not None:
                    survived_keys.add(key)
                else:
                    self.lost_keys.add(key)
            except Exception as e:
                self.lost_keys.add(key)
        
        # Calculate statistics
        acknowledged_count = len(self.acknowledged_keys)
        survived_count = len(survived_keys)
        lost_count = len(self.lost_keys)
        durability_rate = (survived_count / acknowledged_count * 100) if acknowledged_count > 0 else 0
        
        results = {
            'acknowledged_keys': acknowledged_count,
            'survived_keys': survived_count,
            'lost_keys': lost_count,
            'durability_rate': durability_rate,
        }
        
        # Print results
        print(f"\n{'='*70}")
        print("DURABILITY TEST RESULTS")
        print(f"{'='*70}")
        print(f"Acknowledged writes: {acknowledged_count}")
        print(f"Survived after crashes: {survived_count}")
        print(f"Lost keys: {lost_count}")
        print(f"Durability rate: {durability_rate:.1f}%")
        
        if lost_count > 0:
            print(f"\n⚠️  WARNING: {lost_count} keys were lost!")
            print("Sample lost keys:", list(self.lost_keys)[:5])
        else:
            print(f"\n✓ PERFECT DURABILITY: All acknowledged writes survived!")
        
        self.stop_server()
        
        return results


def run_multiple_durability_tests(num_tests=3):
    """Run durability test multiple times"""
    print("\n" + "=" * 70)
    print("RUNNING MULTIPLE DURABILITY TESTS")
    print("=" * 70 + "\n")
    
    all_results = []
    
    for test_num in range(num_tests):
        print(f"\n{'#'*70}")
        print(f"# DURABILITY TEST #{test_num + 1}/{num_tests}")
        print(f"{'#'*70}")
        
        benchmark = DurabilityBenchmark()
        results = benchmark.run_durability_test(duration=15, num_writes=500)
        all_results.append(results)
    
    # Print summary
    print(f"\n{'='*70}")
    print("DURABILITY TESTS SUMMARY")
    print(f"{'='*70}")
    print(f"{'Test #':<10} {'Acknowledged':<15} {'Survived':<15} {'Lost':<10} {'Rate':<10}")
    print("-" * 70)
    
    total_acknowledged = 0
    total_survived = 0
    total_lost = 0
    
    for i, result in enumerate(all_results):
        print(f"{i+1:<10} {result['acknowledged_keys']:<15} "
              f"{result['survived_keys']:<15} {result['lost_keys']:<10} "
              f"{result['durability_rate']:>6.1f}%")
        
        total_acknowledged += result['acknowledged_keys']
        total_survived += result['survived_keys']
        total_lost += result['lost_keys']
    
    print("-" * 70)
    
    overall_rate = (total_survived / total_acknowledged * 100) if total_acknowledged > 0 else 0
    
    print(f"{'TOTAL':<10} {total_acknowledged:<15} {total_survived:<15} "
          f"{total_lost:<10} {overall_rate:>6.1f}%")
    
    if overall_rate == 100:
        print("\n✓ EXCELLENT: Achieved 100% durability across all tests!")
    else:
        print(f"\n⚠️  Note: Durability rate is {overall_rate:.1f}%")


if __name__ == '__main__':
    try:
        run_multiple_durability_tests(num_tests=3)
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()
