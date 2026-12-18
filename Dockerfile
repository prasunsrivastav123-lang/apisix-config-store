# syntax=docker/dockerfile:1
ARG GO_VERSION=1.27

FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Kine's SQLite driver needs cgo, so build with it enabled.
RUN CGO_ENABLED=1 go build -trimpath -ldflags="-s -w" -o /out/apisix-config-store ./cmd/apisix-config-store

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/apisix-config-store /usr/local/bin/apisix-config-store
EXPOSE 2379
ENTRYPOINT ["apisix-config-store"]
