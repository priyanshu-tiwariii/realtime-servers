# Graph Report - realtime-server  (2026-11-15)

## Corpus Check
- cluster-only mode — file stats not available

## Summary
- 390 nodes · 1217 edges · 15 communities (11 shown, 4 thin omitted)
- Extraction: 87% EXTRACTED · 13% INFERRED · 0% AMBIGUOUS · INFERRED: 155 edges (avg confidence: 0.81)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `e3d313e2`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- Community 0
- Community 1
- Community 2
- Community 3
- Community 4
- Community 5
- Community 6
- Community 7
- Community 8
- Community 9
- Community 10
- Community 11
- Community 12
- Community 13
- Community 14

## God Nodes (most connected - your core abstractions)
1. `Broker` - 29 edges
2. `MemoryBroker` - 23 edges
3. `StreamEvent` - 22 edges
4. `Client` - 21 edges
5. `main()` - 19 edges
6. `EventBroker` - 18 edges
7. `PostgresListener` - 18 edges
8. `NewRouter()` - 17 edges
9. `WorkerPool` - 16 edges
10. `NewStreamEvent()` - 16 edges

## Surprising Connections (you probably didn't know these)
- `main()` --calls--> `NewPushUseCase()`  [EXTRACTED]
  cmd/server/main.go → internal/application/usecase/push_usecase.go
- `main()` --calls--> `NewRouter()`  [EXTRACTED]
  cmd/server/main.go → internal/delivery/http/router.go
- `main()` --calls--> `NewServer()`  [EXTRACTED]
  cmd/server/main.go → internal/delivery/http/server.go
- `main()` --calls--> `NewMemoryBroker()`  [EXTRACTED]
  cmd/server/main.go → internal/infrastructure/broker/memory_broker.go
- `main()` --calls--> `NewRingBuffer()`  [EXTRACTED]
  cmd/server/main.go → internal/infrastructure/buffer/ring_buffer.go

## Import Cycles
- None detected.

## Communities (15 total, 4 thin omitted)

### Community 0 - "Community 0"
Cohesion: 0.13
Nodes (4): BroadcastPayload, LockPayload, UnlockPayload, Response

### Community 1 - "Community 1"
Cohesion: 0.06
Nodes (19): main(), HealthHandler, streamListener, testListener, EventBroker, DatabaseEventListener, KeepAlivePinger, NewBroadcastUseCase() (+11 more)

### Community 2 - "Community 2"
Cohesion: 0.08
Nodes (25): BroadcastHandler, StreamHandler, RouterDeps, Server, BroadcastUseCase, StreamUseCase, NewRouter(), NewServer() (+17 more)

### Community 3 - "Community 3"
Cohesion: 0.11
Nodes (9): PresenceManager, TableLock, NewMemoryPresenceManager(), TestSharedLeasesConflictAndExpire(), TestSharedLeaseUnavailableReturnsOperationErrors(), NewPresence(), CheckedPresenceManager, MemoryPresenceManager (+1 more)

### Community 4 - "Community 4"
Cohesion: 0.12
Nodes (10): PresenceHandler, PushHandler, PresenceUseCase, NewPresenceHandler(), statusResponseWriter, Error(), JSON(), Success() (+2 more)

### Community 5 - "Community 5"
Cohesion: 0.11
Nodes (3): blockingClient, SSEClient, deadlineWriter

### Community 6 - "Community 6"
Cohesion: 0.13
Nodes (10): PushDispatchPayload, PushDispatcher, PushJob, PushStats, PushUseCase, NewPushUseCase(), NewPushHandler(), NewWorkerPool() (+2 more)

### Community 7 - "Community 7"
Cohesion: 0.20
Nodes (17): TestReplayDoesNotDuplicateQueuedLiveEvent(), TestResponseControllerTraversesLogger(), NewStreamEvent(), NewMemoryBroker(), TestConcurrentEventIDsAndReplay(), TestSlowConsumerReconnectsInsteadOfDroppingUpdates(), BenchmarkPublish(), TestUnrelatedChannelDoesNotWaitForFanout() (+9 more)

### Community 8 - "Community 8"
Cohesion: 0.18
Nodes (6): RingBuffer, topicBuffer, PriorityLevel, StreamEvent, decode(), ReliablePublisher

### Community 9 - "Community 9"
Cohesion: 0.12
Nodes (15): generateValue, key, sync, value, services, autoDeploy, dockerContext, dockerfilePath (+7 more)

### Community 10 - "Community 10"
Cohesion: 0.21
Nodes (6): replayBroker, EventBuffer, NewCriticalEvent(), NextEventID(), MemoryBroker, newShard()

## Knowledge Gaps
- **1 isolated node(s):** `github.com/havren/serva-realtime`
  These have ≤1 connection - possible missing edges. (Counts symbols only; 49 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **4 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Broker` connect `Community 11` to `Community 0`, `Community 1`, `Community 3`, `Community 5`, `Community 6`, `Community 7`, `Community 8`, `Community 10`, `Community 12`, `Community 13`?**
  _High betweenness centrality (0.087) - this node is a cross-community bridge._
- **What connects `github.com/havren/serva-realtime` to the rest of the system?**
  _1 weakly-connected nodes found - possible missing edges._
- **Should `Community 0` be split into smaller, more focused modules?**
  _Cohesion score 0.13309244203553147 - nodes in this community are weakly interconnected._
- **Why does `PostgresListener` connect `Community 1` to `Community 0`, `Community 3`, `Community 5`, `Community 6`, `Community 8`?**
  _High betweenness centrality (0.062) - this node is a cross-community bridge._
- **Should `Community 1` be split into smaller, more focused modules?**
  _Cohesion score 0.06110102843315184 - nodes in this community are weakly interconnected._
- **Why does `MemoryBroker` connect `Community 10` to `Community 0`, `Community 1`, `Community 5`, `Community 7`, `Community 8`, `Community 11`, `Community 12`, `Community 13`?**
  _High betweenness centrality (0.059) - this node is a cross-community bridge._
- **Should `Community 2` be split into smaller, more focused modules?**
  _Cohesion score 0.07560975609756097 - nodes in this community are weakly interconnected._