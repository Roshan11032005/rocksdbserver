# ═══════════════════════════════════════════════════════════════════════
# Stage 1: Builder - Build RocksDB and compile Go application
# ═══════════════════════════════════════════════════════════════════════
FROM golang:1.22-bookworm AS builder

# Install build dependencies
RUN apt-get update && apt-get install -y \
    build-essential \
    libsnappy-dev \
    zlib1g-dev \
    libbz2-dev \
    liblz4-dev \
    libzstd-dev \
    git \
    cmake \
    && rm -rf /var/lib/apt/lists/*

# Build RocksDB
WORKDIR /tmp
RUN git clone --depth=1 --branch v5.18.4 https://github.com/facebook/rocksdb.git

WORKDIR /tmp/rocksdb
RUN EXTRA_CXXFLAGS="-Wno-error=deprecated-copy -Wno-deprecated-copy -Wno-error=range-loop-construct -Wno-range-loop-construct -Wno-error=pessimizing-move -Wno-pessimizing-move" \
    make static_lib -j$(nproc)

# Install RocksDB
RUN mkdir -p /usr/local/include && \
    cp -r include/* /usr/local/include/ && \
    cp librocksdb.a /usr/local/lib/

# Build Go service
WORKDIR /app

# Copy go.mod/go.sum first for caching
COPY go.mod go.sum ./
RUN go mod download

# Copy all source code including already generated proto Go files
COPY . .

# Build Go binary
RUN CGO_ENABLED=1 \
    CGO_CFLAGS="-I/usr/local/include" \
    CGO_LDFLAGS="-L/usr/local/lib -lrocksdb -lstdc++ -lm -lz -lsnappy -llz4 -lzstd -lbz2 -lpthread" \
    go build -o rocksdb-node ./cmd/server

# ═══════════════════════════════════════════════════════════════════════
# Stage 2: Runtime - Minimal image
# ═══════════════════════════════════════════════════════════════════════
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    libsnappy1v5 \
    zlib1g \
    libbz2-1.0 \
    liblz4-1 \
    libzstd1 \
    ca-certificates \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Data directory
RUN mkdir -p /data/rocksdb

WORKDIR /app

# Copy compiled binary from builder
COPY --from=builder /app/rocksdb-node .

# Expose ports
EXPOSE 9001 9002

ENV HTTP_PORT=9001
ENV GRPC_PORT=9002
ENV DEFAULT_INSERT_TTL_SECONDS=15552000

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
CMD wget --quiet --tries=1 --spider http://localhost:${HTTP_PORT}/health || exit 1

CMD ["./rocksdb-node"]