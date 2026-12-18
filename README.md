# APISIX Config Store

A prototype service that lets [Apache APISIX](https://apisix.apache.org) store its configuration in a relational database instead of etcd, without changing the APISIX client.

It serves the subset of the **etcd v3 HTTP/JSON API** that APISIX uses and stores data through [Kine](https://github.com/k3s-io/kine). PostgreSQL is the first backend.

Discussion: [apache/apisix#14406](https://github.com/apache/apisix/issues/14406)

> **Status: early prototype.** Not for production. It is not a general-purpose etcd replacement.

## How it works

```
APISIX (lua-resty-etcd, unchanged)
   │  etcd v3 HTTP/JSON (/v3/kv/range, /v3/watch, ...)
   ▼
apisix-config-store
   ├─ internal/gateway   HTTP/JSON → gRPC (etcd's own grpc-gateway handlers), /version
   ├─ internal/compat    adapts requests where Kine differs from etcd
   └─ Kine (library)     revisions, watch, compaction, SQL drivers
   ▼
PostgreSQL
```

The compatibility layer keeps all APISIX-specific fixes outside Kine. What it adapts today:

| APISIX call | Kine on its own | What `internal/compat` does |
|---|---|---|
| `atomic_set` (PATCH): txn compare `mod_revision` + put, no failure branch | rejected | adds the failure Range Kine expects |
| `delete`: DeleteRange on one key | unsupported (and v0.17's bare delete never deletes) | reads the revision, then compare-and-delete, with retry |
| `rmdir`: DeleteRange on a prefix | unsupported | lists keys, then deletes each one (**not atomic**, open question) |
| Range with `serializable` | rejected | ignored (every read hits the database) |
| Lease keepalive | error | explicit `Unimplemented` error (out of scope for v1) |
| Watch, when the client half-closes | Kine ends the stream | keeps the stream open, like etcd |

See [docs/compatibility.md](docs/compatibility.md) for the full matrix.

## Run it

```sh
go mod tidy
go build -o bin/apisix-config-store ./cmd/apisix-config-store
./bin/apisix-config-store \
  --listen-address 0.0.0.0:2379 \
  --endpoint 'postgres://apisix:apisix@localhost:5432/apisix?sslmode=disable'
```

Then point APISIX at it in `config.yaml`:

```yaml
deployment:
  etcd:
    host:
      - "http://127.0.0.1:2379"
```

## Tests

Unit tests:

```sh
make test
```

End-to-end tests need Docker. The **same suite** runs against native etcd and against this service, each time with two APISIX instances:

```sh
make e2e-etcd       # reference run: must pass first
make e2e-postgres   # this service on PostgreSQL
make e2e-down
```

The suite covers route create/update/delete on both instances, concurrent PATCH (no lost updates), TTL expiry, deletes surviving a store restart, watch reconnect, full resync after compaction, changes during instance startup, keepalive returning an explicit error, and database errors not looking like empty results.

On Windows, run everything inside WSL2 with Docker Desktop.

## License

Apache License 2.0
