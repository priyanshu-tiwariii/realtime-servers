# Realtime Scaling Implementation Plan

**Goal:** Preserve HTTP contracts while adding optional shared event delivery, shared table leases, bounded resource use and measurable performance.

**Architecture:** PostgreSQL is authoritative. With REDIS_URL configured, a bounded Redis Stream distributes events to every Go instance (independent readers, not competing consumer groups). PostgreSQL advisory locking elects one notification ingester; connection loss releases leadership. Redis failure fails shared writes rather than silently reverting to isolated memory. Without Redis the existing single-instance deployment remains supported.

**Tech stack:** Go 1.23, pgx v5, go-redis v9, Redis 7+.

## Constraints and review focus

- Preserve API routes, stream tickets and numeric SSE cursor format.
- Redis persistence and managed failover are deployment requirements; a bounded stream is not a permanent business event log.
- Existing clients must refetch authoritative state on connected/resync; replay is best effort.
- Application transactions and realtime publication are not atomic. A transactional outbox in the application database is a follow-up requiring the owning application repository.
- Test duplicate replay, parallel publishers, blocked readers, Redis unavailability, independent replicas, shared lock conflicts, restart, and shutdown.

## Tasks

- [x] Add optional shared broker with atomic IDs, bounded stream retention, independent readers, explicit publication failures and health.
- [x] Elect a PostgreSQL listener using a session advisory lock in shared mode; retry with cancellable waits.
- [x] Add Redis table leases with atomic owner checks and explicit unavailable responses.
- [x] Improve local broker contention, stream write deadlines and replay deduplication; fix push shutdown races.
- [x] Add regression/integration tests and a local publication benchmark. Go tests and vet pass; race detection requires unavailable CGO support.
- [x] Document configuration, limits, rollout, rollback and remaining application/deployment work.

## Review and validation record

Separate code review identified retention loss without resync, shared last-error state racing HTTP lease responses, and idle SSE deadlines. Fixed these by checking retention after reads before advancing cursors, returning per-operation lease errors, and clearing write deadlines after flushing. Added regression tests. Redis adapter tests use miniredis; real PostgreSQL election/failover and Redis durability remain staging checks. The benchmark is no-subscriber local publication, not end-to-end capacity.
