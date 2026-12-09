# =========================================================
# Stage 1: Build static Go binary
# =========================================================
FROM golang:1.23-alpine AS builder

WORKDIR /build

# Install git and SSL certificates for module downloads
RUN apk add --no-cache git ca-certificates tzdata

# Cache Go modules layer
COPY go.mod go.sum* ./
RUN go mod download

# Copy source code
COPY . .

# Compile optimized static binary (CGO disabled, stripped symbols)
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -trimpath \
    -ldflags="-s -w -X main.version=1.0.0" \
    -o /build/bin/server \
    ./cmd/server

# =========================================================
# Stage 2: Minimal, secure production runtime
# =========================================================
FROM alpine:3.20

# Install CA certificates for secure TLS connections to Supabase
RUN apk --no-cache add ca-certificates tzdata \
    && addgroup -g 10001 appgroup \
    && adduser -u 10001 -G appgroup -s /bin/sh -D appuser

WORKDIR /app

# Copy binary from builder
COPY --from=builder --chown=appuser:appgroup /build/bin/server /app/server

# Run as unprivileged non-root user
USER appuser:appgroup

# Render default port
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD wget -q --spider "http://127.0.0.1:${PORT:-8080}/health" || exit 1

ENTRYPOINT ["/app/server"]
