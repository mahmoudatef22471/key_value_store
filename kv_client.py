"""
Key-Value Store Client
Simple client interface for distributed KV store
"""

import socket
import json
import time
from typing import List, Dict, Optional, Tuple


class KVStoreClient:
    """
    Client for interacting with distributed key-value store
    
    Methods:
    - Set(key, value): Set a key-value pair
    - Get(key): Get value by key
    - Delete(key): Delete a key
    - BulkSet(items): Bulk set multiple key-value pairs
    - Search(query): Full-text search
    """
    
    def __init__(self, host: str = '127.0.0.1', port: int = 9999, 
                 timeout: float = 5.0, auto_reconnect: bool = True):
        """
        Initialize client
        
        Args:
            host: Server host
            port: Server port
            timeout: Socket timeout
            auto_reconnect: Automatically reconnect on failure
        """
        self.host = host
        self.port = port
        self.timeout = timeout
        self.auto_reconnect = auto_reconnect
        self.socket = None
        self._connect()
    
    def _connect(self):
        """Establish connection to server"""
        try:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket.settimeout(self.timeout)
            self.socket.connect((self.host, self.port))
        except Exception as e:
            self.socket = None
            raise ConnectionError(f"Failed to connect to {self.host}:{self.port}: {e}")
    
    def _ensure_connected(self):
        """Ensure connection is active"""
        if self.socket is None or not self._is_connected():
            if self.auto_reconnect:
                self._connect()
            else:
                raise ConnectionError("Not connected to server")
    
    def _is_connected(self) -> bool:
        """Check if connection is active"""
        if self.socket is None:
            return False
        try:
            self.socket.setblocking(False)
            try:
                data = self.socket.recv(0)
                self.socket.setblocking(True)
                return True
            except (BlockingIOError, OSError):
                self.socket.setblocking(True)
                return True
        except:
            return False
    
    def _send_command(self, command: Dict) -> Dict:
        """Send command and receive response"""
        max_retries = 3
        retry_count = 0
        
        while retry_count < max_retries:
            try:
                self._ensure_connected()
                
                # Send command
                command_json = json.dumps(command)
                self.socket.sendall((command_json + '\n').encode('utf-8'))
                
                # Receive response
                buffer = ""
                while '\n' not in buffer:
                    data = self.socket.recv(4096).decode('utf-8')
                    if not data:
                        raise ConnectionError("Connection closed by server")
                    buffer += data
                
                response_str = buffer.split('\n')[0]
                return json.loads(response_str)
            
            except (ConnectionError, BrokenPipeError) as e:
                retry_count += 1
                if retry_count < max_retries and self.auto_reconnect:
                    self.socket = None
                    time.sleep(0.1 * retry_count)
                else:
                    raise
            except json.JSONDecodeError as e:
                raise RuntimeError(f"Invalid response from server: {e}")
            except Exception as e:
                raise RuntimeError(f"Error communicating with server: {e}")
        
        raise ConnectionError("Max retries exceeded")
    
    def Set(self, key: str, value: str, debug: bool = False) -> bool:
        """Set a key-value pair"""
        command = {
            "op": "SET",
            "key": key,
            "value": value,
            "debug": debug
        }
        response = self._send_command(command)
        
        if response.get('status') == 'ok':
            return True
        else:
            raise RuntimeError(response.get('message', 'Unknown error'))
    
    def Get(self, key: str) -> str:
        """Get value by key"""
        command = {
            "op": "GET",
            "key": key
        }
        response = self._send_command(command)
        
        if response.get('status') == 'ok':
            return response.get('value')
        elif response.get('message') == 'Key not found':
            raise KeyError(f"Key '\''{key}'\'' not found")
        else:
            raise RuntimeError(response.get('message', 'Unknown error'))
    
    def Delete(self, key: str) -> bool:
        """Delete a key"""
        command = {
            "op": "DELETE",
            "key": key
        }
        response = self._send_command(command)
        
        if response.get('status') == 'ok':
            return True
        else:
            raise RuntimeError(response.get('message', 'Unknown error'))
    
    def BulkSet(self, items: List[Tuple[str, str]]) -> bool:
        """Bulk set multiple key-value pairs"""
        command = {
            "op": "BULK_SET",
            "items": items
        }
        response = self._send_command(command)
        
        if response.get('status') == 'ok':
            return True
        else:
            raise RuntimeError(response.get('message', 'Unknown error'))
    
    def Search(self, query: str) -> List[str]:
        """Full-text search"""
        command = {
            "op": "SEARCH",
            "query": query
        }
        response = self._send_command(command)
        
        if response.get('status') == 'ok':
            return response.get('results', [])
        else:
            raise RuntimeError(response.get('message', 'Unknown error'))
    
    def Ping(self) -> Dict:
        """Ping server to check status"""
        command = {"op": "PING"}
        return self._send_command(command)
    
    def close(self):
        """Close connection"""
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
            self.socket = None
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, *args):
        """Context manager exit"""
        self.close()


class KVStoreMultiNodeClient:
    """Multi-node aware client that can handle leader failover"""
    
    def __init__(self, nodes: List[Tuple[str, int]], timeout: float = 5.0):
        """Initialize multi-node client"""
        self.nodes = nodes
        self.timeout = timeout
        self.current_node_idx = 0
        self.client = None
        self._connect_to_leader()
    
    def _connect_to_leader(self):
        """Connect to the leader node"""
        for i, (host, port) in enumerate(self.nodes):
            try:
                self.current_node_idx = i
                self.client = KVStoreClient(host, port, self.timeout, auto_reconnect=False)
                status = self.client.Ping()
                if status.get('role') == 'primary':
                    return
                self.client.close()
            except Exception:
                pass
        
        raise ConnectionError("Could not connect to any leader node")
    
    def _ensure_leader(self):
        """Ensure we'\''re connected to the leader"""
        if self.client is None:
            self._connect_to_leader()
            return
        
        try:
            status = self.client.Ping()
            if status.get('role') == 'primary':
                return
        except Exception:
            pass
        
        self._connect_to_leader()
    
    def Set(self, key: str, value: str, debug: bool = False) -> bool:
        """Set a key-value pair"""
        self._ensure_leader()
        return self.client.Set(key, value, debug)
    
    def Get(self, key: str) -> str:
        """Get value by key"""
        self._ensure_leader()
        return self.client.Get(key)
    
    def Delete(self, key: str) -> bool:
        """Delete a key"""
        self._ensure_leader()
        return self.client.Delete(key)
    
    def BulkSet(self, items: List[Tuple[str, str]]) -> bool:
        """Bulk set multiple key-value pairs"""
        self._ensure_leader()
        return self.client.BulkSet(items)
    
    def Search(self, query: str) -> List[str]:
        """Full-text search"""
        self._ensure_leader()
        return self.client.Search(query)
    
    def close(self):
        """Close connection"""
        if self.client:
            self.client.close()
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, *args):
        """Context manager exit"""
        self.close()
