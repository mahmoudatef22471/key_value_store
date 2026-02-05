"""
Unit Tests for Key-Value Store
Tests all required scenarios
"""

import unittest
import subprocess
import time
import os
import sys
from pathlib import Path

# Add current directory to path
sys.path.insert(0, str(Path(__file__).parent))

from kv_client import KVClient

class KeyValueStoreTests(unittest.TestCase):
    """Test cases for key-value store"""
    
    @classmethod
    def setUpClass(cls):
        """Start the server once for all tests"""
        # Kill any existing server process on the port
        os.system("taskkill /f /im python.exe 2>nul")
        time.sleep(1)
        
        # Clean up old data file
        if os.path.exists('kv_store.json'):
            os.remove('kv_store.json')
        
        # Start server
        cls.server_process = subprocess.Popen(
            [sys.executable, 'kv_server.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(Path(__file__).parent)
        )
        time.sleep(2)  # Give server time to start
    
    @classmethod
    def tearDownClass(cls):
        """Stop the server"""
        if hasattr(cls, 'server_process'):
            cls.server_process.terminate()
            cls.server_process.wait()
    
    def setUp(self):
        """Setup test client"""
        self.client = KVClient()
    
    def test_1_set_then_get(self):
        """Test: Set then Get"""
        print("\n[TEST] Set then Get")
        key, value = "test_key_1", "test_value_1"
        
        # Set
        result = self.client.Set(key, value)
        self.assertTrue(result, "Set should return True")
        
        # Get
        retrieved = self.client.Get(key)
        self.assertEqual(retrieved, value, f"Expected {value}, got {retrieved}")
        print(f"[PASS] Set '{key}': '{value}' and retrieved it successfully")
    
    def test_2_set_delete_get(self):
        """Test: Set then Delete then Get"""
        print("\n[TEST] Set then Delete then Get")
        key, value = "test_key_2", "test_value_2"
        
        # Set
        self.client.Set(key, value)
        
        # Delete
        delete_result = self.client.Delete(key)
        self.assertTrue(delete_result, "Delete should return True")
        
        # Get (should be None)
        retrieved = self.client.Get(key)
        self.assertIsNone(retrieved, f"Expected None after delete, got {retrieved}")
        print(f"[PASS] Set '{key}', deleted it, and verified it's gone")
    
    def test_3_get_without_setting(self):
        """Test: Get without setting"""
        print("\n[TEST] Get without setting")
        key = "nonexistent_key_3"
        
        # Try to get without setting
        retrieved = self.client.Get(key)
        self.assertIsNone(retrieved, f"Expected None for non-existent key, got {retrieved}")
        print(f"[PASS] Get on non-existent key returned None")
    
    def test_4_set_overwrite_get(self):
        """Test: Set then Set (same key) then Get"""
        print("\n[TEST] Set then Set (same key) then Get")
        key = "test_key_4"
        value1 = "initial_value"
        value2 = "updated_value"
        
        # First set
        self.client.Set(key, value1)
        retrieved1 = self.client.Get(key)
        self.assertEqual(retrieved1, value1, f"Expected {value1}")
        
        # Second set (overwrite)
        self.client.Set(key, value2)
        retrieved2 = self.client.Get(key)
        self.assertEqual(retrieved2, value2, f"Expected {value2} after overwrite")
        print(f"[PASS] Set '{key}' to '{value1}', then overwrote with '{value2}'")
    
    def test_5_set_exit_get(self):
        """Test: Set then exit (gracefully) then Get"""
        print("\n[TEST] Set then exit (gracefully) then Get")
        key, value = "persistent_key", "persistent_value"
        
        # Set
        self.client.Set(key, value)
        
        # Stop and restart server
        print("  Stopping server...")
        if hasattr(self.__class__, 'server_process'):
            self.__class__.server_process.terminate()
            self.__class__.server_process.wait()
        
        time.sleep(1)
        
        # Restart server
        print("  Restarting server...")
        self.__class__.server_process = subprocess.Popen(
            [sys.executable, 'kv_server.py'],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(Path(__file__).parent)
        )
        time.sleep(2)
        
        # Create new client after restart
        new_client = KVClient()
        
        # Get after restart
        retrieved = new_client.Get(key)
        self.assertEqual(retrieved, value, f"Expected {value} after restart, got {retrieved}")
        print(f"[PASS] Data persisted across server restart")
    
    def test_6_bulk_set(self):
        """Test: Bulk set multiple keys"""
        print("\n[TEST] Bulk Set")
        items = [
            ("bulk_key_1", "bulk_value_1"),
            ("bulk_key_2", "bulk_value_2"),
            ("bulk_key_3", "bulk_value_3"),
        ]
        
        # Bulk set
        result = self.client.BulkSet(items)
        self.assertTrue(result, "BulkSet should return True")
        
        # Verify all keys were set
        for key, expected_value in items:
            retrieved = self.client.Get(key)
            self.assertEqual(retrieved, expected_value, 
                           f"Expected {expected_value} for {key}")
        
        print(f"[PASS] Bulk set {len(items)} keys successfully")
    
    def test_7_bulk_set_with_existing_keys(self):
        """Test: Bulk set overwrites existing keys"""
        print("\n[TEST] Bulk Set with existing keys")
        
        # Set initial key
        self.client.Set("overwrite_key", "old_value")
        
        # Bulk set with same key
        items = [
            ("overwrite_key", "new_value"),
            ("new_key", "new_value"),
        ]
        self.client.BulkSet(items)
        
        # Verify overwrite
        retrieved = self.client.Get("overwrite_key")
        self.assertEqual(retrieved, "new_value", "Key should be overwritten")
        print(f"[PASS] Bulk set properly overwrites existing keys")
    
    def test_8_multiple_types(self):
        """Test: Different value types"""
        print("\n[TEST] Multiple value types")
        
        test_cases = [
            ("str_key", "string_value"),
            ("int_key", 42),
            ("float_key", 3.14),
            ("bool_key", True),
            ("list_key", [1, 2, 3]),
            ("dict_key", {"nested": "value"}),
            ("null_key", None),
        ]
        
        for key, value in test_cases:
            self.client.Set(key, value)
            retrieved = self.client.Get(key)
            self.assertEqual(retrieved, value, f"Failed for {key}: {value}")
        
        print(f"[PASS] All value types handled correctly")


if __name__ == '__main__':
    # Run tests with verbose output
    unittest.main(verbosity=2)
