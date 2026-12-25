# Graph Report - realtime-server  (2026-12-25)

## Corpus Check
- 60 files · ~20,792 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 4 file(s) not represented in the graph (top: (none) 2, .example 1, .exe 1)

## Summary
- 519 nodes · 1731 edges · 20 communities (13 shown, 7 thin omitted)
- Extraction: 87% EXTRACTED · 13% INFERRED · 0% AMBIGUOUS · INFERRED: 227 edges (avg confidence: 0.79)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `0bb3c218`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- main.go
- PostgresListener
- config.go
- TableLock
- main
- SSEClient
- context.Context
- testing.T
- .read
- services
- MemoryBroker
- Broker
- Client
- BrokerStats
- github.com/havren/serva-realtime
- .ServeHTTP
- pg_listener_test.go

## God Nodes (most connected - your core abstractions)
1. `StreamEvent` - 38 edges
2. `Broker` - 28 edges
3. `PostgresListener` - 26 edges
4. `main()` - 24 edges
5. `Client` - 24 edges
6. `MemoryBroker` - 22 edges
7. `EventBroker` - 21 edges
8. `PickupRelay` - 20 edges
9. `NewRouter()` - 19 edges
10. `NewMemoryBroker()` - 19 edges

## Surprising Connections (you probably didn't know these)
- `main()` --calls--> `NewBroadcastUseCase()`  [EXTRACTED]
  cmd/server/main.go → internal/application/usecase/broadcast_usecase.go
- `main()` --calls--> `NewHealthUseCase()`  [EXTRACTED]
  cmd/server/main.go → internal/application/usecase/health_usecase.go
- `main()` --calls--> `NewPresenceUseCase()`  [EXTRACTED]
  cmd/server/main.go → internal/application/usecase/presence_usecase.go
- `main()` --calls--> `NewStreamUseCase()`  [EXTRACTED]
  cmd/server/main.go → internal/application/usecase/stream_usecase.go
- `main()` --calls--> `NewRouter()`  [EXTRACTED]
  cmd/server/main.go → internal/delivery/http/router.go

## Import Cycles
- None detected.

## Communities (20 total, 7 thin omitted)

### Community 0 - "main.go"
Cohesion: 0.12
Nodes (7): claimsKey, BroadcastPayload, ClaimedClient, ticketClaims, notificationMessage, orderPushResult, Response

### Community 1 - "PostgresListener"
Cohesion: 0.06
Nodes (10): testListener, testListener, DatabaseEventListener, KeepAlivePinger, NewHealthUseCase(), NewHTTPPinger(), HTTPPinger, idSet (+2 more)

### Community 2 - "config.go"
Cohesion: 0.21
Nodes (7): Server, NewServer(), getEnv(), getEnvInt(), Config, Load(), TestLoadValidation()

### Community 3 - "TableLock"
Cohesion: 0.10
Nodes (8): TableLock, NewMemoryPresenceManager(), TestSharedLeasesConflictAndExpire(), TestSharedLeaseUnavailableReturnsOperationErrors(), NewPresence(), CheckedPresenceManager, MemoryPresenceManager, Presence

### Community 4 - "main"
Cohesion: 0.05
Nodes (35): BroadcastHandler, HealthHandler, LockPayload, PickupAccess, PickupGrant, PresenceHandler, UnlockPayload, RouterDeps (+27 more)

### Community 6 - "context.Context"
Cohesion: 0.07
Nodes (22): main(), PriorityLevel, handshake, testStore, EventStore, ReplayStatus, StreamEvent, collectEvents() (+14 more)

### Community 7 - "testing.T"
Cohesion: 0.09
Nodes (47): StreamHandler, StreamLimiter, streamReader, NewStreamUseCase(), TestReplayStatus(), TestStreamUseCaseReadinessAcrossSingleAndSharedModes(), flowServer(), flowTicket() (+39 more)

### Community 9 - "services"
Cohesion: 0.12
Nodes (16): generateValue, key, sync, value, services, autoDeploy, dockerContext, dockerfilePath (+8 more)

### Community 10 - "MemoryBroker"
Cohesion: 0.23
Nodes (5): RevocationFromPayload(), NewCriticalEvent(), NextEventID(), MemoryBroker, newShard()

### Community 11 - "Broker"
Cohesion: 0.22
Nodes (6): NewStreamEvent(), BenchmarkPublish(), NewBroker(), testBroker(), TestSharedPublicationFailsClosed(), Broker

### Community 13 - "BrokerStats"
Cohesion: 0.24
Nodes (3): BrokerStats, stubLocalBroker, stubSharedBroker

### Community 15 - ".ServeHTTP"
Cohesion: 0.12
Nodes (12): Revocation, frameID(), ClaimsFromContext(), StreamClaims, WithClaims(), TestSlowConsumerReconnectsInsteadOfDroppingUpdates(), generateClientID(), NewClaimedSSEClient() (+4 more)

### Community 16 - "pg_listener_test.go"
Cohesion: 0.30
Nodes (10): newIDSet(), NewPostgresListener(), events(), newTestListener(), TestCatchUpReplaysOrResyncs(), TestIDSetEvictsOldest(), TestMalformedNotificationsAreIgnored(), TestNotificationsPublishOnceInOrder() (+2 more)

## Knowledge Gaps
- **1 isolated node(s):** `github.com/havren/serva-realtime`
  These have ≤1 connection - possible missing edges. (Counts symbols only; 61 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **7 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `PostgresListener` connect `PostgresListener` to `main.go`, `TableLock`, `main`, `SSEClient`, `context.Context`, `pg_listener_test.go`?**
  _High betweenness centrality (0.070) - this node is a cross-community bridge._
- **What connects `github.com/havren/serva-realtime` to the rest of the system?**
  _1 weakly-connected nodes found - possible missing edges._
- **Should `main.go` be split into smaller, more focused modules?**
  _Cohesion score 0.12407614781634939 - nodes in this community are weakly interconnected._
- **Why does `Broker` connect `Broker` to `main.go`, `PostgresListener`, `SSEClient`, `context.Context`, `testing.T`, `.read`, `MemoryBroker`, `Client`, `BrokerStats`, `.Close`?**
  _High betweenness centrality (0.064) - this node is a cross-community bridge._
- **Should `PostgresListener` be split into smaller, more focused modules?**
  _Cohesion score 0.06015037593984962 - nodes in this community are weakly interconnected._
- **Why does `Client` connect `Client` to `main.go`, `SSEClient`, `MemoryBroker`, `Broker`, `BrokerStats`, `.ServeHTTP`?**
  _High betweenness centrality (0.048) - this node is a cross-community bridge._
- **Should `TableLock` be split into smaller, more focused modules?**
  _Cohesion score 0.10084033613445378 - nodes in this community are weakly interconnected._