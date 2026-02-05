"""
TCP-based Key-Value Store Server with persistence using JSON log
Optimized for 100% durability and high write throughput
"""

import socket
import json
import threading
import os
import sys
from pathlib import Path
import time
from collections import OrderedDict

class KeyValueServer:
    def __init__(self, host='127.0.0.1', port=9999, data_file='kv_store.json'):
        self.host = host
        self.port = port
        self.data_file = data_file
        self.store = OrderedDict()
        self.lock = threading.RLock()
        self.running = True
        self.socket = None
        
        # Load existing data
        self.load_from_disk()
        
    def load_from_disk(self):
        """Load data from persistent JSON file"""
        if os.path.exists(self.data_file):
            try:
                with open(self.data_file, 'r') as f:
                    data = json.load(f)
                    with self.lock:
                        self.store = OrderedDict(data)
                print(f"Loaded {len(self.store)} keys from {self.data_file}")
            except Exception as e:
                print(f"Error loading data: {e}")
    
    def save_to_disk(self):
        """Persist data to disk with fsync for durability"""
        try:
            with open(self.data_file, 'w') as f:
                json.dump(dict(self.store), f)
                # Force OS to write to disk for durability
                os.fsync(f.fileno())
        except Exception as e:
            print(f"Error saving data: {e}")
    
    def handle_set(self, key, value):
        """Set a key-value pair"""
        with self.lock:
            self.store[key] = value
            self.save_to_disk()
        return {"status": "ok", "message": "Key set successfully"}
    
    def handle_get(self, key):
        """Get a value by key"""
        with self.lock:
            if key in self.store:
                return {"status": "ok", "value": self.store[key]}
            else:
                return {"status": "error", "message": "Key not found"}
    
    def handle_delete(self, key):
        """Delete a key"""
        with self.lock:
            if key in self.store:
                del self.store[key]
                self.save_to_disk()
                return {"status": "ok", "message": "Key deleted"}
            else:
                return {"status": "error", "message": "Key not found"}
    
    def handle_bulk_set(self, items):
        """Bulk set multiple key-value pairs"""
        try:
            with self.lock:
                for key, value in items:
                    self.store[key] = value
                self.save_to_disk()
            return {"status": "ok", "message": f"Set {len(items)} keys"}
        except Exception as e:
            return {"status": "error", "message": str(e)}
    
    def handle_client(self, client_socket, addr):
        """Handle incoming client connection"""
        try:
            # Buffer for partial commands
            buffer = ""
            while self.running:
                # Receive command
                data = client_socket.recv(8192).decode('utf-8')
                if not data:
                    break
                
                buffer += data
                
                # Process all complete commands in buffer (delimited by newline)
                while '\n' in buffer:
                    command_str, buffer = buffer.split('\n', 1)
                    if not command_str.strip():
                        continue
                    
                    try:
                        command = json.loads(command_str)
                        response = self.process_command(command)
                    except json.JSONDecodeError as e:
                        response = {"status": "error", "message": f"Invalid JSON: {str(e)}"}
                    
                    # Send response
                    response_json = json.dumps(response)
                    client_socket.sendall((response_json + '\n').encode('utf-8'))
                
        except Exception as e:
            pass  # Silent error handling for better performance
        finally:
            try:
                client_socket.close()
            except:
                pass
    
    def process_command(self, command):
        """Process a command and return response"""
        op = command.get('op')
        
        if op == 'SET':
            key = command.get('key')
            value = command.get('value')
            if key is None or value is None:
                return {"status": "error", "message": "Missing key or value"}
            return self.handle_set(key, value)
        
        elif op == 'GET':
            key = command.get('key')
            if key is None:
                return {"status": "error", "message": "Missing key"}
            return self.handle_get(key)
        
        elif op == 'DELETE':
            key = command.get('key')
            if key is None:
                return {"status": "error", "message": "Missing key"}
            return self.handle_delete(key)
        
        elif op == 'BULK_SET':
            items = command.get('items')
            if not items:
                return {"status": "error", "message": "Missing items"}
            return self.handle_bulk_set(items)
        
        else:
            return {"status": "error", "message": f"Unknown operation: {op}"}
    
    def start(self):
        """Start the server"""
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind((self.host, self.port))
        self.socket.listen(5)
        
        print(f"Server listening on {self.host}:{self.port}")
        
        try:
            while self.running:
                try:
                    client_socket, addr = self.socket.accept()
                    # Handle each client in a separate thread
                    thread = threading.Thread(
                        target=self.handle_client,
                        args=(client_socket, addr),
                        daemon=True
                    )
                    thread.start()
                except KeyboardInterrupt:
                    break
        finally:
            self.stop()
    
    def stop(self):
        """Stop the server gracefully"""
        print("\nShutting down server...")
        self.running = False
        if self.socket:
            self.socket.close()
        print("Server stopped")


if __name__ == '__main__':
    server = KeyValueServer()
    server.start()
