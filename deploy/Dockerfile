# raidkv-server for the chaos cluster in deploy/.
# Build from the repo root: docker build -f deploy/Dockerfile .

FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/raidkv-server ./cmd/raidkv-server

# iptables and iproute2 (tc) are how the chaos scripts cut and slow the
# network from inside a node.
FROM alpine:3.20
RUN apk add --no-cache iptables iproute2
COPY --from=build /out/raidkv-server /usr/local/bin/raidkv-server
VOLUME /data
ENTRYPOINT ["raidkv-server", "-engine", "wal", "-data-dir", "/data"]
