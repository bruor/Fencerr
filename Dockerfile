# Stage 1: Build static Go binary
FROM golang:1.24-alpine AS builder

WORKDIR /build

# Install git and ca-certificates for dependencies
RUN apk add --no-cache git ca-certificates

# Copy go module files and download dependencies
COPY go.mod go.sum ./
RUN go mod download

# Copy application source code
COPY cmd/ ./cmd/
COPY pkg/ ./pkg/

# Build statically linked binary (0 CGO, pure Go modernc.org/sqlite)
RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-w -s" \
    -o /build/fencerr \
    ./cmd/fencerr

# Stage 2: Final lightweight runtime container
FROM alpine:3.21 AS final

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

# Copy binary from builder
COPY --from=builder /build/fencerr /app/fencerr

# Create default output data directory
RUN mkdir -p /data/strm

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD wget -qO- "http://127.0.0.1:${PORT:-8080}/healthz" >/dev/null || exit 1

# Run fencerr daemon
ENTRYPOINT ["/app/fencerr"]
