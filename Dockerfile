
# Stage 1: Build Go binary
FROM golang:1.27-alpine AS builder

WORKDIR /app

# Copy Go dependency files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy Go source code
COPY . .

# Compile Go application
RUN CGO_ENABLED=0 GOOS=linux go build -o rtmp-server .

# Stage 2: Run binary using Alpine
FROM alpine:3.22

WORKDIR /app

# Copy binary from builder stage
COPY --from=builder /app/rtmp-server .

# Expose RTMP and metrics ports
EXPOSE 1935 8080

# Start Go application
CMD ["./rtmp-server"]

