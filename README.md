# Serva Realtime Engine (Go Microservice)

Enterprise-grade, high-concurrency real-time event bus built in Go (Golang) designed to deploy seamlessly on **Render (Free Tier)**.

Provides SSE event fan-out for kitchen screens, waiter tablets, cashier boards, and customer order tracking screens. Delivery latency and capacity depend on the deployment and must be measured under representative load.

### Shared delivery and multiple instances

Set `REDIS_URL` to enable Redis Streams distribution, shared table leases and expiring staff presence across instances. PostgreSQL advisory locking elects one database notification listener. Without Redis this remains a single-instance service. See [operations, guarantees, rollout and rollback](docs/realtime-operations.md) before enabling shared mode; clients must refresh authoritative state on `connected` and `resync`.

### Current application integration

Deploy the ticket-issuing Next.js app before deploying this service version. `/stream` requires a channel-scoped HMAC ticket from the app's `/api/realtime/access` endpoint; app cookies cannot authorize a separate hosting domain. Set `API_SECRET` to the app's `REALTIME_SECRET` and configure a session-pool `DATABASE_URL` on port 5432 (Render has no IPv6, so use the Supabase session pooler, never the transaction pooler on 6543). Apply the Serva migration `20261225090000_durable_realtime_events.sql` first: every realtime event is written to `public.realtime_events` in the business transaction and announced on the `serva_rt` channel.

The public `/health` endpoint returns liveness only. `/api/v1/metrics` and branch presence require the API secret. Reconnects resume from the durable database event log (24 hours). A client only reloads state when replay reports a gap. Active preparation continues after payment. Use an awake hosting instance for consistently low latency; a sleeping free instance cannot provide instant delivery.

Verify changes with `go test ./...` and `go vet ./...`. Race detection additionally needs CGO and a C compiler.

---

## Architectural Principles (SOLID, Clean / Hexagonal)

The microservice strictly enforces **Clean Architecture** (Ports & Adapters) and **SOLID / DRY** design principles:

- **Single Responsibility Principle (SRP):** Every package, file, and struct has a single dedicated purpose. Handlers only handle HTTP serialization, use cases orchestrate domain actions, brokers handle pub/sub concurrency, and adapters manage external I/O.
- **Open / Closed Principle (OCP):** The system is open to extension but closed to modification. For example, to swap the in-memory broker with Redis or Kafka, simply implement the `ports.EventBroker` interface without modifying use cases or HTTP handlers.
- **Liskov Substitution Principle (LSP):** Infrastructure adapters (e.g. `MemoryBroker`, `SSEClient`) strictly adhere to the contracts defined in `domain.Client` and `ports.EventBroker`.
- **Interface Segregation Principle (ISP):** Small, cohesive interfaces (`domain.Client`, `ports.EventBroker`, `ports.DatabaseEventListener`, `ports.KeepAlivePinger`) avoid bloated monolithic interfaces.
- **Dependency Inversion Principle (DIP):** Core domain and application use cases depend on port interfaces, never on concrete PostgreSQL or HTTP transport structs. Dependency injection is wired at the composition root (`cmd/server/main.go`).
- **DRY (Don't Repeat Yourself):** Standardized SSE byte serialization (`pkg/sse`), unified JSON HTTP responses (`pkg/response`), centralized channel validation regexes (`pkg/validator`), and strongly-typed environment config (`pkg/config`).

---

## Clean Architecture Directory Layout

```
realtime-server/
├── cmd/
│   └── server/
│       └── main.go                         # Composition root: wires DI & handles graceful shutdown
├── internal/
│   ├── domain/                             # Core Business Domain (Zero external dependencies)
│   │   ├── client.go                       # Client interface & connection contract
│   │   ├── errors.go                       # Domain sentinel errors
│   │   └── event.go                        # StreamEvent entity & constructor
│   ├── application/                        # Use Cases & Port Interfaces (Orchestration)
│   │   ├── ports/
│   │   │   ├── broker.go                   # EventBroker port interface & BrokerStats
│   │   │   ├── listener.go                 # DatabaseEventListener port interface
│   │   │   └── pinger.go                   # KeepAlivePinger port interface
│   │   └── usecase/
│   │       ├── broadcast_usecase.go        # BroadcastEventUseCase: sub-ms event dispatch
│   │       ├── health_usecase.go           # HealthCheckUseCase: aggregates diagnostics
│   │       └── stream_usecase.go           # StreamSubscriptionUseCase: attaches subscriptions
│   ├── infrastructure/                     # Adapters (Implementations of ports)
│   │   ├── broker/
│   │   │   ├── memory_broker.go            # Thread-safe in-memory pub/sub broker
│   │   │   └── sse_client.go               # Thread-safe SSE client with bounded send buffers
│   │   ├── pinger/
│   │   │   └── http_pinger.go              # Render 9-minute sleep bypass keepalive adapter
│   │   └── postgres/
│   │       └── pg_listener.go              # Resilient pgconn LISTEN/NOTIFY with exponential backoff
│   └── delivery/
│       └── http/                           # Transport Layer (HTTP / Web / SSE)
│           ├── v1/
│           │   ├── handlers/
│           │   │   ├── broadcast_handler.go# POST /api/v1/broadcast handler
│           │   │   ├── health_handler.go   # GET /health handler
│           │   │   └── stream_handler.go   # GET /stream (SSE) handler
│           │   └── middleware/
│           │       ├── auth.go             # API Secret authorization middleware
│           │       ├── cors.go             # CORS & OPTIONS preflight middleware
│           │       ├── logger.go           # HTTP request latency logging middleware
│           │       └── recover.go          # Panic recovery middleware
│           ├── router.go                   # Clean route registration & middleware pipeline
│           └── server.go                   # HTTP server lifecycle wrapper
├── pkg/                                    # Reusable Shared Utilities (DRY)
│   ├── config/
│   │   └── config.go                       # Typed environment configuration loader & validator
│   ├── response/
│   │   └── json.go                         # Standardized JSON response envelope
│   ├── sse/
│   │   └── encoder.go                      # W3C SSE byte encoder
│   └── validator/
│       └── channel.go                      # Channel naming regexes & routing validation
├── Dockerfile                              # Multi-stage optimized static build (Alpine non-root)
├── render.yaml                             # Render Blueprint for automated deployment
└── .env.example                            # Configuration environment template
```

---

## Deploying to Render (Free Tier) in 3 Steps

### Step 1: Push Code to GitHub
Ensure the `realtime-server/` directory is committed to your repository.

### Step 2: Create a Web Service on Render
1. Go to [dashboard.render.com](https://dashboard.render.com) and click **New +** -> **Web Service**.
2. Connect your GitHub repository.
3. Configure settings:
   - **Name:** `serva-realtime`
   - **Region:** Singapore (or the closest region to your Supabase PostgreSQL)
   - **Root Directory:** `realtime-server`
   - **Runtime:** `Docker`
   - **Instance Type:** `Free` (512 MB RAM, 0.1 CPU)

### Step 3: Add Environment Variables
Under the **Environment** tab on Render, add:
| Key | Value | Description |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgres://postgres.[ref]:[pass]@aws-0-[region].pooler.supabase.com:5432/postgres?sslmode=require` | Supabase direct or session pooling connection string (Port 5432) |
| `API_SECRET` | *(Generate a 32-character hex secret)* | Secures the `POST /api/v1/broadcast` endpoint |
| `ALLOWED_ORIGINS` | `https://your-vercel-domain.vercel.app,http://localhost:3000` | Allowed CORS origins for Next.js |
| `SELF_PING_URL` | `https://serva-realtime.onrender.com` | Set this to your Render service URL once assigned |
| `SELF_PING_INTERVAL_SECS` | `540` | Optional self-ping interval; use an always-awake instance for consistent service |

Click **Deploy Web Service**.

---

## Connecting Next.js to this Go Service

In your Next.js project (`.env.local` and Vercel Environment Variables):

```bash
# Point to your deployed Render URL
NEXT_PUBLIC_REALTIME_URL=https://serva-realtime.onrender.com

# Server-side API secret matching the Go server
REALTIME_SERVER_URL=https://serva-realtime.onrender.com
REALTIME_SECRET=serva-super-secret-key-2026
```

---

## API Endpoints

### 1. Health and metrics
`GET /health` and `/healthz` return public liveness only. `/readyz` returns 503 when observed dependency health is degraded. The following diagnostics are available from `GET /api/v1/metrics` with `Authorization: Bearer <API_SECRET>`:
```json
{
  "database": {
    "connected": true,
    "last_error": ""
  },
  "metrics": {
    "active_channels": 4,
    "channel_breakdown": {
      "branch:97b5d197-2a6d-4952-ba6d-4f11bfae9dfa:kitchen": 2,
      "branch:97b5d197-2a6d-4952-ba6d-4f11bfae9dfa:waiter": 3
    },
    "goroutines": 14,
    "memory_alloc_mb": 6.84,
    "total_connections": 5,
    "uptime_seconds": 18240
  },
  "status": "ok",
  "timestamp": 1727830000000
}
```

### 2. `GET /staff/stream` and `GET /stream` (SSE)
`/staff/stream?channel=branch:<id>:kitchen|waiter|cashier|bookings` or `restaurant:<id>:orders|configuration|bookings` needs a `staff-realtime:` ticket. `/stream?channel=session:<id>` or `menu:<restaurantId>` needs a `realtime:` ticket. Tickets are channel-bound HMAC grants valid for at most 5 minutes; a scope never opens the other route.
- First frame: `event: connected` with `{generation, renewInMs, replay}`. `replay` is `none` (no cursor), `complete` (every missed event follows) or `gap` (reload state).
- Durable events carry `id:` (the database event id). Send it back as `Last-Event-ID` or `last_event_id` to resume. Ephemeral frames (presence, `resync`) have no id.
- `heartbeat` every 15 seconds. The stream ends at the ticket expiry, when the database listener is down, or immediately when access is revoked.
- Limits: `MAX_STREAMS` (4000) per instance and `MAX_STREAMS_PER_SUBJECT` (16) per staff member or owner; excess gets HTTP 429.

### 3. `POST /api/v1/broadcast` (Fast-Path Dispatch)
Called by Next.js Server Actions for event fan-out after the business transaction commits:
```http
POST /api/v1/broadcast
Authorization: Bearer <API_SECRET>
Content-Type: application/json

{
  "topic": "branch:97b5d197-2a6d-4952-ba6d-4f11bfae9dfa:kitchen",
  "event": "order.created",
  "payload": {
    "orderId": "3490fd38-...",
    "branchId": "97b5d197-..."
  }
}
```
In memory mode the response counts successful local enqueues. In shared mode success acknowledges the Redis append and `delivered` is zero because fan-out is asynchronous. This is not proof of browser receipt.
# realtime-servers
