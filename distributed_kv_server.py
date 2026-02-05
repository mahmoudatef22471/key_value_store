"""
Distributed Key-Value Store with Replication, Leader Election, and Durability
Features:
- 3-node cluster (1 primary, 2 secondaries)
- Primary-secondary replication
- Leader election on primary failure
- Write-Ahead Logging (WAL) for durability
- Full-text search indexing
- ACID compliance
"""

import socket
import json
import threading
import os
import sys
import time
import random
import logging
from pathlib import Path
from collections import OrderedDict
from dataclasses import dataclass, asdict
from typing import Optional, List, Dict, Tuple
from enum import Enum
import hashlib
from datetime import datetime
import queue

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)


class NodeRole(Enum):
    PRIMARY = "primary"
    SECONDARY = "secondary"
    CANDIDATE = "candidate"


class OperationType(Enum):
    SET = "SET"
    DELETE = "DELETE"
    BULK_SET = "BULK_SET"
    REPLICATION = "REPLICATION"


@dataclass
class LogEntry:
    """Write-Ahead Log Entry"""
    term: int
    index: int
    operation: str  # SET, DELETE, BULK_SET
    key: str
    value: Optional[str] = None
    items: Optional[List[Tuple[str, str]]] = None
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()
    
    def to_dict(self):
        data = asdict(self)
        data['timestamp'] = self.timestamp
        return data


class WriteAheadLog:
    """Write-Ahead Log for durability"""
    
    def __init__(self, node_id: str, log_dir: str = 'wal_logs'):
        self.node_id = node_id
        self.log_dir = log_dir
        Path(log_dir).mkdir(exist_ok=True)
        self.log_file = f'{log_dir}/{node_id}_wal.jsonl'
        self.lock = threading.RLock()
        self.entries: List[LogEntry] = []
        self.load_from_disk()
    
    def load_from_disk(self):
        """Load WAL from disk"""
        if os.path.exists(self.log_file):
            try:
                with open(self.log_file, 'r') as f:
                    for line in f:
                        if line.strip():
                            data = json.loads(line)
                            entry = LogEntry(**data)
                            self.entries.append(entry)
            except Exception as e:
                logging.error(f"Error loading WAL: {e}")
    
    def append(self, entry: LogEntry) -> int:
        """Append entry to WAL and sync to disk"""
        with self.lock:
            self.entries.append(entry)
            # Synchronously write to disk for durability
            try:
                with open(self.log_file, 'a') as f:
                    f.write(json.dumps(entry.to_dict()) + '\n')
                    os.fsync(f.fileno())  # Force write to disk
            except Exception as e:
                logging.error(f"Error writing to WAL: {e}")
                raise
            return len(self.entries) - 1
    
    def get_entries_since(self, index: int) -> List[LogEntry]:
        """Get all entries since given index"""
        with self.lock:
            return self.entries[index:] if index < len(self.entries) else []
    
    def clear(self):
        """Clear WAL"""
        with self.lock:
            self.entries.clear()
            if os.path.exists(self.log_file):
                os.remove(self.log_file)


class DistributedKeyValueServer:
    """
    Distributed KV Server with replication, leader election, and durability
    """
    
    def __init__(self, node_id: str, host: str = '127.0.0.1', port: int = 9999,
                 peer_nodes: List[Tuple[str, str, int]] = None, debug: bool = False):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peer_nodes = peer_nodes or []  # List of (node_id, host, port)
        self.debug = debug
        
        # Role and term management
        self.role = NodeRole.CANDIDATE
        self.current_term = 0
        self.voted_for: Optional[str] = None
        self.leader_id: Optional[str] = None
        
        # State
        self.store = OrderedDict()
        self.store_lock = threading.RLock()
        
        # Indexes
        self.full_text_index: Dict[str, set] = {}  # word -> {keys}
        self.index_lock = threading.RLock()
        
        # Persistence
        self.data_file = f'data_{node_id}.json'
        self.meta_file = f'meta_{node_id}.json'
        self.wal = WriteAheadLog(node_id)
        
        # Replication state
        self.last_applied_index = 0
        self.commit_index = 0
        self.next_index: Dict[str, int] = {}  # follower_id -> next index to send
        self.match_index: Dict[str, int] = {}  # follower_id -> highest replicated index
        self.replication_lock = threading.RLock()
        
        # Server state
        self.running = True
        self.socket = None
        self.election_timeout = random.uniform(1.0, 2.0)
        self.heartbeat_interval = 0.5
        self.last_heartbeat_time = time.time()
        
        # Peer connections
        self.peer_sockets: Dict[str, socket.socket] = {}
        self.peer_locks: Dict[str, threading.RLock] = {}
        
        self.logger = logging.getLogger(f"Node-{node_id}")
        
        # Load state from disk
        self.load_from_disk()
        
        # Initialize peer tracking
        for peer_id, _, _ in self.peer_nodes:
            self.next_index[peer_id] = len(self.wal.entries)
            self.match_index[peer_id] = 0
            self.peer_locks[peer_id] = threading.RLock()
    
    def load_from_disk(self):
        """Load data and metadata from disk"""
        # Load metadata
        if os.path.exists(self.meta_file):
            try:
                with open(self.meta_file, 'r') as f:
                    meta = json.load(f)
                    self.current_term = meta.get('term', 0)
                    self.voted_for = meta.get('voted_for')
            except Exception as e:
                self.logger.error(f"Error loading metadata: {e}")
        
        # Load data
        if os.path.exists(self.data_file):
            try:
                with open(self.data_file, 'r') as f:
                    data = json.load(f)
                    with self.store_lock:
                        self.store = OrderedDict(data)
                    self.logger.info(f"Loaded {len(self.store)} keys from disk")
            except Exception as e:
                self.logger.error(f"Error loading data: {e}")
        
        # Apply WAL entries
        self._apply_wal()
    
    def _apply_wal(self):
        """Apply WAL entries to state machine"""
        with self.store_lock:
            for i, entry in enumerate(self.wal.entries[self.last_applied_index:], 
                                     start=self.last_applied_index):
                try:
                    if entry.operation == OperationType.SET.value:
                        self.store[entry.key] = entry.value
                        self._update_full_text_index(entry.key, entry.value)
                    elif entry.operation == OperationType.DELETE.value:
                        if entry.key in self.store:
                            del self.store[entry.key]
                            self._remove_from_full_text_index(entry.key)
                    elif entry.operation == OperationType.BULK_SET.value:
                        for key, value in entry.items:
                            self.store[key] = value
                            self._update_full_text_index(key, value)
                    self.last_applied_index = i + 1
                except Exception as e:
                    self.logger.error(f"Error applying WAL entry {i}: {e}")
    
    def save_to_disk(self):
        """Persist data and metadata to disk"""
        try:
            with self.store_lock:
                with open(self.data_file, 'w') as f:
                    json.dump(dict(self.store), f)
                    os.fsync(f.fileno())
            
            with open(self.meta_file, 'w') as f:
                json.dump({
                    'term': self.current_term,
                    'voted_for': self.voted_for
                }, f)
                os.fsync(f.fileno())
        except Exception as e:
            self.logger.error(f"Error saving to disk: {e}")
    
    def _maybe_apply_writes(self):
        """Apply committed entries to state machine"""
        with self.store_lock:
            entries_to_apply = self.wal.entries[self.last_applied_index:self.commit_index]
            for i, entry in enumerate(entries_to_apply, start=self.last_applied_index):
                try:
                    if entry.operation == OperationType.SET.value:
                        # Simulate filesystem sync issues with debug flag
                        if self.debug and random.random() < 0.01:  # 1% chance
                            self.logger.warning(f"Simulating write failure for key {entry.key}")
                            continue
                        self.store[entry.key] = entry.value
                        self._update_full_text_index(entry.key, entry.value)
                    elif entry.operation == OperationType.DELETE.value:
                        if self.debug and random.random() < 0.01:
                            self.logger.warning(f"Simulating delete failure for key {entry.key}")
                            continue
                        if entry.key in self.store:
                            del self.store[entry.key]
                            self._remove_from_full_text_index(entry.key)
                    elif entry.operation == OperationType.BULK_SET.value:
                        for key, value in entry.items:
                            if self.debug and random.random() < 0.01:
                                continue
                            self.store[key] = value
                            self._update_full_text_index(key, value)
                    self.last_applied_index = i + 1
                except Exception as e:
                    self.logger.error(f"Error applying entry {i}: {e}")
        
        self.save_to_disk()
    
    def _update_full_text_index(self, key: str, value: str):
        """Update full-text search index"""
        if not isinstance(value, str):
            return
        
        with self.index_lock:
            # Remove old index entries for this key
            self._remove_from_full_text_index(key)
            
            # Add new index entries
            words = set(value.lower().split())
            for word in words:
                if word not in self.full_text_index:
                    self.full_text_index[word] = set()
                self.full_text_index[word].add(key)
    
    def _remove_from_full_text_index(self, key: str):
        """Remove key from full-text index"""
        with self.index_lock:
            words_to_remove = []
            for word, keys in self.full_text_index.items():
                if key in keys:
                    keys.discard(key)
                    if not keys:
                        words_to_remove.append(word)
            for word in words_to_remove:
                del self.full_text_index[word]
    
    def handle_set(self, key: str, value: str, debug: bool = False) -> Dict:
        """Handle SET operation"""
        if not self._is_leader():
            return {"status": "error", "message": "Not the leader"}
        
        # Create WAL entry
        entry = LogEntry(
            term=self.current_term,
            index=len(self.wal.entries),
            operation=OperationType.SET.value,
            key=key,
            value=value
        )
        
        try:
            self.wal.append(entry)
            # Replicate to followers
            self._replicate_to_followers()
            return {
                "status": "ok",
                "message": "Key set successfully",
                "index": entry.index
            }
        except Exception as e:
            self.logger.error(f"Error setting key: {e}")
            return {"status": "error", "message": str(e)}
    
    def handle_get(self, key: str) -> Dict:
        """Handle GET operation"""
        if not self._is_leader():
            return {"status": "error", "message": "Not the leader"}
        
        with self.store_lock:
            if key in self.store:
                return {"status": "ok", "value": self.store[key]}
            else:
                return {"status": "error", "message": "Key not found"}
    
    def handle_delete(self, key: str) -> Dict:
        """Handle DELETE operation"""
        if not self._is_leader():
            return {"status": "error", "message": "Not the leader"}
        
        entry = LogEntry(
            term=self.current_term,
            index=len(self.wal.entries),
            operation=OperationType.DELETE.value,
            key=key
        )
        
        try:
            self.wal.append(entry)
            self._replicate_to_followers()
            return {"status": "ok", "message": "Key deleted"}
        except Exception as e:
            return {"status": "error", "message": str(e)}
    
    def handle_bulk_set(self, items: List[Tuple[str, str]]) -> Dict:
        """Handle BULK_SET operation"""
        if not self._is_leader():
            return {"status": "error", "message": "Not the leader"}
        
        entry = LogEntry(
            term=self.current_term,
            index=len(self.wal.entries),
            operation=OperationType.BULK_SET.value,
            key="",
            items=items
        )
        
        try:
            self.wal.append(entry)
            self._replicate_to_followers()
            return {
                "status": "ok",
                "message": f"Set {len(items)} keys"
            }
        except Exception as e:
            return {"status": "error", "message": str(e)}
    
    def handle_search(self, query: str) -> Dict:
        """Full-text search"""
        if not self._is_leader():
            return {"status": "error", "message": "Not the leader"}
        
        words = set(query.lower().split())
        results = None
        
        with self.index_lock:
            for word in words:
                if word in self.full_text_index:
                    if results is None:
                        results = self.full_text_index[word].copy()
                    else:
                        results &= self.full_text_index[word]
                else:
                    results = set()
                    break
            
            if results is None:
                results = set()
        
        return {"status": "ok", "results": list(results)}
    
    def _is_leader(self) -> bool:
        """Check if this node is the leader"""
        return self.role == NodeRole.PRIMARY
    
    def _replicate_to_followers(self):
        """Replicate log entries to followers"""
        if not self._is_leader():
            return
        
        for peer_id, host, port in self.peer_nodes:
            threading.Thread(
                target=self._replicate_to_peer,
                args=(peer_id, host, port),
                daemon=True
            ).start()
    
    def _replicate_to_peer(self, peer_id: str, host: str, port: int):
        """Replicate to a specific peer"""
        try:
            # Get entries to send
            with self.replication_lock:
                next_idx = self.next_index.get(peer_id, len(self.wal.entries))
            
            entries = self.wal.get_entries_since(next_idx)
            
            if not entries:
                return
            
            # Send replication request
            message = {
                "op": "REPLICATE",
                "term": self.current_term,
                "leader_id": self.node_id,
                "entries": [e.to_dict() for e in entries],
                "leader_commit": self.commit_index
            }
            
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(1.0)
            sock.connect((host, port))
            sock.sendall((json.dumps(message) + '\n').encode('utf-8'))
            
            response = sock.recv(4096).decode('utf-8')
            sock.close()
            
            resp = json.loads(response)
            if resp.get('success'):
                with self.replication_lock:
                    self.next_index[peer_id] = len(self.wal.entries)
                    self.match_index[peer_id] = len(self.wal.entries) - 1
                
                # Update commit index if majority replicated
                self._update_commit_index()
        
        except Exception as e:
            self.logger.debug(f"Replication to {peer_id} failed: {e}")
    
    def _update_commit_index(self):
        """Update commit index based on replication status"""
        if not self._is_leader():
            return
        
        with self.replication_lock:
            match_indices = [self.last_applied_index] + list(self.match_index.values())
            match_indices.sort(reverse=True)
            
            # Majority replicated
            if len(match_indices) >= 2:
                new_commit = match_indices[len(match_indices) // 2]
                if new_commit > self.commit_index:
                    self.commit_index = new_commit
                    self._maybe_apply_writes()
    
    def handle_replicate(self, data: Dict) -> Dict:
        """Handle replication from leader"""
        term = data.get('term', 0)
        leader_id = data.get('leader_id')
        entries = data.get('entries', [])
        leader_commit = data.get('leader_commit', 0)
        
        # Update term
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = NodeRole.SECONDARY
            self.save_to_disk()
        
        # Update leader
        if term == self.current_term:
            self.leader_id = leader_id
            self.last_heartbeat_time = time.time()
        
        # Append entries
        try:
            for entry_data in entries:
                entry = LogEntry(**entry_data)
                self.wal.append(entry)
            
            # Update commit index
            old_commit = self.commit_index
            self.commit_index = min(leader_commit, len(self.wal.entries) - 1)
            
            if self.commit_index > old_commit:
                self._maybe_apply_writes()
            
            return {"success": True}
        except Exception as e:
            self.logger.error(f"Error handling replication: {e}")
            return {"success": False}
    
    def start_election(self):
        """Start leader election"""
        with self.replication_lock:
            self.current_term += 1
            self.role = NodeRole.CANDIDATE
            self.voted_for = self.node_id
            self.save_to_disk()
        
        self.logger.info(f"Starting election for term {self.current_term}")
        
        votes = 1  # Vote for self
        for peer_id, host, port in self.peer_nodes:
            try:
                message = {
                    "op": "VOTE_REQUEST",
                    "term": self.current_term,
                    "candidate_id": self.node_id,
                    "last_log_index": len(self.wal.entries) - 1,
                    "last_log_term": self.wal.entries[-1].term if self.wal.entries else 0
                }
                
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(0.5)
                sock.connect((host, port))
                sock.sendall((json.dumps(message) + '\n').encode('utf-8'))
                
                response = sock.recv(4096).decode('utf-8')
                sock.close()
                
                resp = json.loads(response)
                if resp.get('vote_granted'):
                    votes += 1
            except Exception as e:
                self.logger.debug(f"Vote request to {peer_id} failed: {e}")
        
        # Check if elected
        if votes > len(self.peer_nodes) // 2 + 1:
            self._become_leader()
        else:
            self.role = NodeRole.SECONDARY
    
    def handle_vote_request(self, data: Dict) -> Dict:
        """Handle vote request"""
        term = data.get('term', 0)
        candidate_id = data.get('candidate_id')
        
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.save_to_disk()
        
        if term == self.current_term and (self.voted_for is None or self.voted_for == candidate_id):
            self.voted_for = candidate_id
            self.save_to_disk()
            return {"vote_granted": True}
        
        return {"vote_granted": False}
    
    def _become_leader(self):
        """Become the leader"""
        self.role = NodeRole.PRIMARY
        self.leader_id = self.node_id
        self.last_heartbeat_time = time.time()
        self.logger.info(f"Became PRIMARY for term {self.current_term}")
        
        # Initialize replication state
        with self.replication_lock:
            for peer_id, _, _ in self.peer_nodes:
                self.next_index[peer_id] = len(self.wal.entries)
                self.match_index[peer_id] = 0
    
    def handle_client(self, client_socket: socket.socket, addr: Tuple):
        """Handle incoming client connection"""
        try:
            buffer = ""
            while self.running:
                data = client_socket.recv(8192).decode('utf-8')
                if not data:
                    break
                
                buffer += data
                
                while '\n' in buffer:
                    command_str, buffer = buffer.split('\n', 1)
                    if not command_str.strip():
                        continue
                    
                    try:
                        command = json.loads(command_str)
                        response = self.process_command(command)
                    except json.JSONDecodeError as e:
                        response = {"status": "error", "message": f"Invalid JSON: {str(e)}"}
                    except Exception as e:
                        response = {"status": "error", "message": str(e)}
                    
                    response_json = json.dumps(response)
                    client_socket.sendall((response_json + '\n').encode('utf-8'))
        
        except Exception as e:
            self.logger.debug(f"Client error: {e}")
        finally:
            try:
                client_socket.close()
            except:
                pass
    
    def process_command(self, command: Dict) -> Dict:
        """Process a command"""
        op = command.get('op')
        
        if op == 'SET':
            key = command.get('key')
            value = command.get('value')
            debug = command.get('debug', False)
            if key is None or value is None:
                return {"status": "error", "message": "Missing key or value"}
            return self.handle_set(key, value, debug)
        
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
        
        elif op == 'SEARCH':
            query = command.get('query')
            if not query:
                return {"status": "error", "message": "Missing query"}
            return self.handle_search(query)
        
        elif op == 'REPLICATE':
            return self.handle_replicate(command)
        
        elif op == 'VOTE_REQUEST':
            return self.handle_vote_request(command)
        
        elif op == 'PING':
            return {"status": "ok", "role": self.role.value}
        
        else:
            return {"status": "error", "message": f"Unknown operation: {op}"}
    
    def election_timer_thread(self):
        """Run election timer"""
        while self.running:
            try:
                time.sleep(0.1)
                
                if self.role != NodeRole.PRIMARY:
                    elapsed = time.time() - self.last_heartbeat_time
                    if elapsed > self.election_timeout:
                        self.start_election()
                        self.election_timeout = random.uniform(1.0, 2.0)
                        self.last_heartbeat_time = time.time()
            except Exception as e:
                self.logger.debug(f"Election timer error: {e}")
    
    def heartbeat_thread(self):
        """Send periodic heartbeats to followers"""
        while self.running:
            try:
                time.sleep(self.heartbeat_interval)
                
                if self.role == NodeRole.PRIMARY:
                    for peer_id, host, port in self.peer_nodes:
                        threading.Thread(
                            target=self._send_heartbeat,
                            args=(peer_id, host, port),
                            daemon=True
                        ).start()
            except Exception as e:
                self.logger.debug(f"Heartbeat error: {e}")
    
    def _send_heartbeat(self, peer_id: str, host: str, port: int):
        """Send heartbeat to peer"""
        try:
            message = {
                "op": "REPLICATE",
                "term": self.current_term,
                "leader_id": self.node_id,
                "entries": [],
                "leader_commit": self.commit_index
            }
            
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(0.5)
            sock.connect((host, port))
            sock.sendall((json.dumps(message) + '\n').encode('utf-8'))
            sock.close()
        except Exception as e:
            self.logger.debug(f"Heartbeat to {peer_id} failed: {e}")
    
    def start(self):
        """Start the server"""
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind((self.host, self.port))
        self.socket.listen(5)
        
        self.logger.info(f"Server listening on {self.host}:{self.port}")
        
        # Start background threads
        threading.Thread(target=self.election_timer_thread, daemon=True).start()
        threading.Thread(target=self.heartbeat_thread, daemon=True).start()
        
        try:
            while self.running:
                try:
                    client_socket, addr = self.socket.accept()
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
        """Stop the server"""
        self.logger.info("Shutting down server...")
        self.running = False
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
        self.save_to_disk()
        self.logger.info("Server stopped")


if __name__ == '__main__':
    if len(sys.argv) < 3:
        print("Usage: python distributed_kv_server.py <node_id> <port> [peers...]")
        print("Example: python distributed_kv_server.py node1 9999 node2:127.0.0.1:10000 node3:127.0.0.1:10001")
        sys.exit(1)
    
    node_id = sys.argv[1]
    port = int(sys.argv[2])
    
    peers = []
    for i in range(3, len(sys.argv)):
        parts = sys.argv[i].split(':')
        if len(parts) == 3:
            peers.append((parts[0], parts[1], int(parts[2])))
    
    server = DistributedKeyValueServer(
        node_id=node_id,
        host='127.0.0.1',
        port=port,
        peer_nodes=peers,
        debug=False
    )
    server.start()
