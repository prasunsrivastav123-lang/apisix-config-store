# Compatibility matrix

What APISIX relies on (from `apisix/core/etcd.lua` and `apisix/core/config_etcd.lua`), what Kine provides, and what this service does or still has to verify. "Kine" means k3s-io/kine v0.17.9.

| APISIX uses | Where | Kine | Status here | Verified by |
|---|---|---|---|---|
| Exact-key Range | `get` | ✅ | passthrough | `TestRouteLifecycle` |
| Prefix Range `[key, key+1)` | full load, `readdir` | ✅ byte-order range (`COLLATE "C"` on Postgres) | passthrough | `TestRouteLifecycle`; prefix-edge test TODO |
| Put with `prev_kv`, optional lease | `set` | ⚠️ create → get → update, not one atomic step | passthrough | concurrent PUT test TODO |
| Txn compare `mod_revision` + put, no failure branch | `atomic_set` (PATCH) | ❌ rejected | rewritten (`compat.RewriteTxn`) | `TestConcurrentPatchNoLostUpdates` |
| DeleteRange, single key | `delete` | ❌ (v0.17 bare delete targets revision 0 and deletes nothing) | read revision, then compare-and-delete txn, retry on conflict | `TestRouteLifecycle`, `TestDeleteSurvivesStoreRestart` |
| DeleteRange, prefix | `rmdir` (consumer credentials, service graphql decorations) | ❌ (no multi-key delete in v0.17) | list, then delete each key, **not atomic** | open question; test TODO |
| Watch by prefix from a revision | config sync | ✅ | proxied; stream kept open on client half-close | `TestWatchReconnectNoMissedUpdates`, `TestChangesDuringInstanceStartup` |
| Compaction → `compact_revision` → full resync | config sync | ✅ | passthrough | `TestResyncAfterCompaction` |
| Lease grant + put with lease | Admin API `ttl` | ⚠️ grant returns TTL as ID; expires at original TTL | passthrough | `TestRouteTTLExpires` |
| Lease keepalive | `server-info` only | ❌ | explicit `Unimplemented` error; `server-info` disabled in tests | `TestKeepAliveUnsupported` |
| HTTP/JSON gateway | lua-resty-etcd | ❌ gRPC only | etcd's grpc-gateway handlers | whole suite |
| `/version` | lua-resty-etcd | ❌ | static, reports 3.5.0 | `internal/gateway` unit test |
| user/password auth | `etcd.user` / `password` | ❌ | not supported yet | open question (mTLS only for v1?) |
| DB read error ≠ empty result | everywhere | ✅ errors returned | passthrough | `TestDatabaseErrorIsNotEmptyResult` |
