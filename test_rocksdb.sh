#!/bin/bash
set -e

IMAGE="rocksdb-node:go1.22"
INSTANCE_COUNT=5

# Base ports
BASE_PORT=4001
DATA_DIR="./rocksdb_data"

# Clean up old containers
echo "▶ Cleaning up old containers..."
for i in $(seq 1 $INSTANCE_COUNT); do
    docker rm -f rocksdb_node_$i >/dev/null 2>&1 || true
done

# Create data directories
echo "▶ Creating data directories..."
for i in $(seq 1 $INSTANCE_COUNT); do
    mkdir -p "$DATA_DIR/node_$i"
done

# Run instances
echo "▶ Starting $INSTANCE_COUNT RocksDB node instances..."
for i in $(seq 1 $INSTANCE_COUNT); do
    PORT=$((BASE_PORT + i - 1))
    sudo docker run -d \
        --name rocksdbnode_$i \
        -p $PORT:$PORT \
        -v "$PWD/$DATA_DIR/node_$i:/data/rocksdb" \
        -e PORT=$PORT \
        $IMAGE
    echo "   - Instance $i running on port $PORT"
done

echo "✅ All $INSTANCE_COUNT instances started!"
