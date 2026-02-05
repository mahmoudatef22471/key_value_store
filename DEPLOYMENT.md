# Deployment Guide

## Quick Start

### Prerequisites
- Python 3.8+
- 3 machines/containers (for 3-node cluster)
- TCP connectivity between nodes
- 500MB+ disk space per node

### Single Node (Development)

```bash
# Start server
python distributed_kv_server.py node1 9999

# In another terminal, test with client
python -c "
from kv_client import KVStoreClient
client = KVStoreClient()
client.Set('test', 'value')
print(client.Get('test'))
client.close()
"
```

### 3-Node Cluster (Production)

#### Node 1 (Primary)
```bash
python distributed_kv_server.py node1 9999
```

#### Node 2 (Secondary)
```bash
python distributed_kv_server.py node2 10000 node1:localhost:9999
```

#### Node 3 (Secondary)
```bash
python distributed_kv_server.py node3 10001 \
  node1:localhost:9999 \
  node2:localhost:10000
```

### Verify Cluster

```bash
python -c "
from kv_client import KVStoreMultiNodeClient

nodes = [
    ('localhost', 9999),
    ('localhost', 10000),
    ('localhost', 10001)
]

client = KVStoreMultiNodeClient(nodes)
print('Connected to cluster:', client.client.Ping())
client.close()
"
```

## Docker Deployment

### Dockerfile

```dockerfile
FROM python:3.11-slim

WORKDIR /app

COPY distributed_kv_server.py .
COPY kv_client.py .

EXPOSE 9999

ENV NODE_ID=node1
ENV NODE_PORT=9999
ENV PEERS=""

CMD python distributed_kv_server.py $NODE_ID $NODE_PORT $PEERS
```

### Docker Compose

```yaml
version: '3.8'

services:
  node1:
    build: .
    ports:
      - "9999:9999"
    environment:
      NODE_ID: node1
      NODE_PORT: 9999
      PEERS: ""
    volumes:
      - node1_data:/app/data
      - node1_wal:/app/wal_logs

  node2:
    build: .
    ports:
      - "10000:10000"
    environment:
      NODE_ID: node2
      NODE_PORT: 10000
      PEERS: "node1:node1:9999"
    volumes:
      - node2_data:/app/data
      - node2_wal:/app/wal_logs
    depends_on:
      - node1

  node3:
    build: .
    ports:
      - "10001:10001"
    environment:
      NODE_ID: node3
      NODE_PORT: 10001
      PEERS: "node1:node1:9999 node2:node2:10000"
    volumes:
      - node3_data:/app/data
      - node3_wal:/app/wal_logs
    depends_on:
      - node1
      - node2

volumes:
  node1_data:
  node1_wal:
  node2_data:
  node2_wal:
  node3_data:
  node3_wal:
```

Start with:
```bash
docker-compose up -d
```

## Kubernetes Deployment

### StatefulSet

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kvstore
spec:
  serviceName: kvstore
  replicas: 3
  selector:
    matchLabels:
      app: kvstore
  template:
    metadata:
      labels:
        app: kvstore
    spec:
      containers:
      - name: kvstore
        image: kvstore:latest
        ports:
        - containerPort: 9999
          name: peer
        env:
        - name: NODE_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: NODE_PORT
          value: "9999"
        volumeMounts:
        - name: data
          mountPath: /data
        - name: wal
          mountPath: /wal_logs
  volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      accessModes: [ "ReadWriteOnce" ]
      resources:
        requests:
          storage: 10Gi
  - metadata:
      name: wal
    spec:
      accessModes: [ "ReadWriteOnce" ]
      resources:
        requests:
          storage: 5Gi

---
apiVersion: v1
kind: Service
metadata:
  name: kvstore
spec:
  clusterIP: None
  selector:
    app: kvstore
  ports:
  - port: 9999
    targetPort: 9999
```

## Systemd Service

### File: `/etc/systemd/system/kvstore.service`

```ini
[Unit]
Description=Distributed Key-Value Store
After=network.target

[Service]
Type=simple
User=kvstore
WorkingDirectory=/opt/kvstore
Environment="PYTHONUNBUFFERED=1"
ExecStart=/usr/bin/python3 /opt/kvstore/distributed_kv_server.py node1 9999
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

### Management

```bash
# Start service
sudo systemctl start kvstore

# Enable on boot
sudo systemctl enable kvstore

# Check status
sudo systemctl status kvstore

# View logs
journalctl -u kvstore -f

# Stop service
sudo systemctl stop kvstore
```

## Monitoring

### Health Check Script

```python
#!/usr/bin/env python3
"""Health check for KV store cluster"""

import sys
from kv_client import KVStoreMultiNodeClient

def check_health(nodes):
    try:
        client = KVStoreMultiNodeClient(nodes)
        
        # Test basic operations
        client.Set('health_check', 'ok')
        result = client.Get('health_check')
        
        client.close()
        
        return result == 'ok'
    except Exception as e:
        print(f"Health check failed: {e}", file=sys.stderr)
        return False

if __name__ == '__main__':
    nodes = [
        ('localhost', 9999),
        ('localhost', 10000),
        ('localhost', 10001)
    ]
    
    if check_health(nodes):
        print("HEALTHY")
        sys.exit(0)
    else:
        print("UNHEALTHY")
        sys.exit(1)
```

### Prometheus Exporter

```python
#!/usr/bin/env python3
"""Prometheus metrics exporter for KV store"""

import time
from http.server import HTTPServer, BaseHTTPRequestHandler
from kv_client import KVStoreClient

class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == '/metrics':
            client = KVStoreClient()
            
            # Measure write latency
            start = time.time()
            client.Set('metric_test', 'value')
            write_latency = (time.time() - start) * 1000
            
            # Measure read latency
            start = time.time()
            client.Get('metric_test')
            read_latency = (time.time() - start) * 1000
            
            client.close()
            
            metrics = f"""# HELP kvstore_write_latency_ms Write latency in milliseconds
# TYPE kvstore_write_latency_ms gauge
kvstore_write_latency_ms {write_latency}

# HELP kvstore_read_latency_ms Read latency in milliseconds
# TYPE kvstore_read_latency_ms gauge
kvstore_read_latency_ms {read_latency}
"""
            
            self.send_response(200)
            self.send_header('Content-type', 'text/plain')
            self.end_headers()
            self.wfile.write(metrics.encode())
        else:
            self.send_response(404)
            self.end_headers()

if __name__ == '__main__':
    server = HTTPServer(('0.0.0.0', 8000), MetricsHandler)
    print("Metrics server running on :8000")
    server.serve_forever()
```

## Backup and Recovery

### Backup Strategy

```bash
#!/bin/bash
# Backup all node data and WAL files

BACKUP_DIR="/backups/kvstore"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

mkdir -p "$BACKUP_DIR/$TIMESTAMP"

for node in node1 node2 node3; do
    # Backup data file
    cp "data_${node}.json" "$BACKUP_DIR/$TIMESTAMP/"
    
    # Backup metadata
    cp "meta_${node}.json" "$BACKUP_DIR/$TIMESTAMP/"
    
    # Backup WAL
    cp -r "wal_logs/" "$BACKUP_DIR/$TIMESTAMP/${node}_wal"
done

# Keep only last 30 days
find "$BACKUP_DIR" -type d -mtime +30 -exec rm -rf {} +

echo "Backup completed: $BACKUP_DIR/$TIMESTAMP"
```

### Point-in-Time Recovery

```bash
#!/bin/bash
# Restore from specific backup

BACKUP_DIR=$1
TIMESTAMP=$2

if [ -z "$TIMESTAMP" ]; then
    echo "Usage: $0 <backup_dir> <timestamp>"
    exit 1
fi

RESTORE_PATH="$BACKUP_DIR/$TIMESTAMP"

# Stop all nodes first
systemctl stop kvstore

# Restore data
for node in node1 node2 node3; do
    cp "$RESTORE_PATH/data_${node}.json" ./
    cp "$RESTORE_PATH/meta_${node}.json" ./
    rm -rf "wal_logs/"
    cp -r "$RESTORE_PATH/${node}_wal" "wal_logs/"
done

# Start nodes
systemctl start kvstore

echo "Restore completed from $TIMESTAMP"
```

## Performance Tuning

### Network Optimization

```python
# Use larger socket buffers
import socket

s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)  # 64KB
s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)   # Disable Nagle
```

### Disk Optimization

1. **Use SSD** for WAL storage
2. **Separate partitions** for data and WAL
3. **Mount with `noatime`** to reduce disk I/O

```bash
# Mount options
mount -o defaults,noatime /dev/sda1 /var/kvstore
```

### Memory Optimization

1. Use smaller dataset per node (shard if needed)
2. Monitor memory usage with `top` or `free`
3. Pre-allocate connections if possible

## Troubleshooting Deployments

### Node Won't Start

```bash
# Check if port is in use
lsof -i :9999

# Check Python version
python3 --version

# Run with verbose logging
python3 -u distributed_kv_server.py node1 9999
```

### Replication Lag

```bash
# Monitor WAL size
du -h wal_logs/*/

# Check last log index
tail -1 wal_logs/node1_wal.jsonl | jq '.index'
```

### High Memory Usage

```bash
# Check data file size
ls -lh data_*.json

# Monitor with free
watch -n 1 free -h
```

### Network Issues

```bash
# Test connectivity
telnet localhost 9999

# Check network stats
netstat -tulnp | grep 999

# Monitor with tcpdump
tcpdump -i lo port 9999
```

## Load Testing

```bash
#!/usr/bin/env python3
"""Load testing for KV store"""

import threading
import time
from kv_client import KVStoreMultiNodeClient

def load_test(nodes, duration=60, num_threads=10):
    """Run load test"""
    
    total_ops = 0
    lock = threading.Lock()
    
    def worker(thread_id):
        nonlocal total_ops
        client = KVStoreMultiNodeClient(nodes)
        local_ops = 0
        
        start = time.time()
        while time.time() - start < duration:
            try:
                key = f"load_{thread_id}_{local_ops}"
                client.Set(key, f"value_{local_ops}")
                local_ops += 1
            except Exception as e:
                print(f"Error in thread {thread_id}: {e}")
        
        client.close()
        
        with lock:
            total_ops += local_ops
    
    threads = []
    test_start = time.time()
    
    for i in range(num_threads):
        t = threading.Thread(target=worker, args=(i,))
        threads.append(t)
        t.start()
    
    for t in threads:
        t.join()
    
    total_time = time.time() - test_start
    throughput = total_ops / total_time
    
    print(f"Load test results:")
    print(f"  Total operations: {total_ops}")
    print(f"  Total time: {total_time:.2f}s")
    print(f"  Throughput: {throughput:.2f} ops/sec")
    print(f"  Threads: {num_threads}")

if __name__ == '__main__':
    nodes = [
        ('localhost', 9999),
        ('localhost', 10000),
        ('localhost', 10001)
    ]
    
    load_test(nodes, duration=60, num_threads=10)
```

## Scaling Strategies

### Vertical Scaling
- More CPU cores
- More RAM
- Faster SSD

### Horizontal Scaling (Future)
- Consistent hashing for sharding
- Multiple independent clusters
- Partition by key range

## Support

For deployment issues:
1. Check logs: `journalctl -u kvstore -f`
2. Verify connectivity: `telnet localhost 9999`
3. Test client: `python -c "from kv_client import KVStoreClient; KVStoreClient()"`
4. Review README.md for troubleshooting

---

Last Updated: February 5, 2026
