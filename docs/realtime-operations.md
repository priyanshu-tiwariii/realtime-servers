# Realtime operation and scaling

## Modes

With no REDIS_URL the service uses its existing single-instance memory broker and table leases. Do not scale that mode to several replicas: HTTP broadcasts and locks would be isolated.

With REDIS_URL configured, HTTP broadcasts, table-lock events and database notifications are appended to a Redis Stream. Each replica reads independently and fans out to its own SSE clients. No competing consumer group is used. Numeric SSE IDs are assigned atomically by Redis. One PostgreSQL listener holds a session advisory lock; the other listeners wait and compete when that database session disappears. Use a direct or session-pooled PostgreSQL connection, never transaction pooling. All replicas must use the same database, Redis database, namespace and election key.

## Guarantees and limits

- An HTTP broadcast succeeds after Redis accepts the append. `delivered: 0` in shared mode means delivery is asynchronous, not that the event was rejected. It is not a browser acknowledgement. Callers must not use this count to retry shared broadcasts.
- An ambiguous network timeout can mean Redis accepted an event even though the request returned 503. Retries can duplicate business events. Business operations need idempotency keys in the application; this adapter does not provide exactly-once delivery.
- EVENT_RETENTION defaults to approximately 10,000 events globally. Reconnect replay examines at most 256 events after the supplied cursor, then sends `resync`. The application must refresh authoritative state on `connected` and `resync`. The frontend repository is outside this change, so confirm these handlers before rollout. A cursor or instance switch does not guarantee complete historical replay.
- Redis history, table leases and distribution survive a Go process restart, subject to Redis persistence/failover settings. Redis itself is a shared dependency: configure persistence, replication, automatic failover and suitable memory limits. Never evict stream keys to make space. Redis data loss or namespace changes invalidate cursor history; snapshots recover current state.
- LISTEN/NOTIFY is not durable. Changes during a database listener outage or leader handover can be missed. Leader reconnection broadcasts `resync` to every replica. Guaranteed event processing requires a transactional outbox in the application's order transaction, plus an outbox publisher. This repository does not own those transactions or migrations.
- Table leases are shared, owner-checked and renewed atomically using Redis time. TTL is capped at 300 seconds in shared mode. They are UI coordination aids; database constraints/transactions must enforce business correctness. Redis failures reject lease operations instead of granting local locks.
- Staff connection records renew every 10 seconds and expire after 30 seconds. Crash detection is eventual. `/api/v1/branches/{branch}/presence` reads shared presence; `/api/v1/metrics` connection counts are per replica. Temporary Redis failures can make presence unknown/false; do not use online status as authorization.
- Presence updates use a bounded background queue and batch connection renewal per topic. Renewal and per-branch broadcasts are serial; at high branch counts verify that a full sweep stays below the 30-second lease window. Partition deployments or batch further when measurements approach that bound.
- Metrics include per-replica processed `published_events` and `failed_enqueues` counters. Failed enqueues identify slow or closed client queues, not browser acknowledgement failures. Export request latency, Redis latency and reader lag through deployment instrumentation before choosing production capacity.
- The stream is one ordered partition per namespace. Every replica reads all its events. This scales connections horizontally but does not provide unlimited event throughput. At measured saturation, partition by tenant/region and route tenants consistently. Do not add independent namespaces to existing tenants without migration and snapshot refresh.
- Push jobs remain bounded, in-memory and best effort. Shutdown drains for up to five seconds, then cancels remaining work. The existing generic HTTP push adapter is not a complete standards-compliant Web Push implementation; reliable encrypted push requires a separate durable queue/provider integration.

## Rollout

1. Run `go test ./...` and `go vet ./...`. With CGO and a C compiler, also run `go test -race ./...`.
2. Configure a staging Redis 7+ service and two Go replicas. Verify client snapshot handlers, HTTP broadcasts between replicas, PostgreSQL events, conflicting leases, restarts and Redis outage recovery. The automated Redis adapter tests use miniredis, not a real Redis failover topology; PostgreSQL election needs this staging exercise.
3. Load-test representative clients, event sizes, branch fanout, churn, slow devices and reconnect bursts. Measure commit-to-render p95/p99, event rate, memory, CPU, rejected sends, Redis latency and reader lag. A microbenchmark alone is not a capacity guarantee.
4. Deploy shared mode as a coordinated cutover. Mixed memory/shared fleets are unsafe: their locks and HTTP broadcast paths are isolated. Drain the old fleet and reconnect clients into the new fleet. Preserve the API secret and existing ticket flow.
5. Route traffic through a load balancer with SSE buffering disabled, appropriate idle timeouts and `/readyz` checks. Use always-awake replicas near the database and intended users. `/health` is liveness; `/readyz` reports observed local dependency health, not a fresh cluster-wide quorum check. A standby database listener is expected to be disconnected.
6. Roll back by draining the entire shared fleet, reverting the release/configuration as one operation and forcing clients to refetch. Never run isolated in-memory table leases alongside shared leases for the same branch.

## Validation and benchmarking

`go test ./internal/infrastructure/broker -run '^$' -bench BenchmarkPublish -benchmem` measures local publication with no subscribers. Use it to compare code changes, not to estimate browser delivery capacity. Automated tests exercise independent stream readers, replay cursors, shared lease conflicts/expiry, unavailable Redis, unrelated broker partitions and concurrent push shutdown.

Do not infer a millisecond SLA, global redundancy or a requests-per-second limit from this implementation. Those require deployment and end-to-end measurements. Redis API usage follows the official go-redis client documentation: https://github.com/redis/go-redis.
