# Kazex

A centralized exchange (CEX) built as two independent services — a **Go** API gateway and a **Rust** matching engine — communicating over **Redis** using **Protocol Buffers**.

---

### **1. Introduction**

A centralized exchange is a platform that facilitates the trading of assets, such as stocks and cryptocurrencies, by providing a secure and efficient way for users to swap one asset for another. The exchange aggregates buy and sell orders in real-time, creating a marketplace where users can trade assets like INR for TATA stocks, or cryptocurrencies like ETH for BTC.

Kazex splits that responsibility across two processes:

- **API service (Go)** — accepts HTTP requests, validates them against the shared protobuf schema, and forwards them to the engine.
- **Matching engine (Rust)** — owns the in-memory orderbooks and user balances, matches orders, and emits fills.

Keeping the engine in a single-threaded, in-memory Rust process means order matching is deterministic and fast, while the stateless Go API can be scaled horizontally in front of it.

---

### **2. Objective**

- Maintain a dynamic orderbook per market, so users can buy and sell at competitive prices.
- Match incoming orders against resting orders with the best possible execution.
- Lock and settle user balances safely as part of order placement.
- Expose a Binance-style HTTP API for order placement, depth, and open orders.
- Keep the request/response contract strongly typed and language-agnostic via protobuf.

---

### **3. Architecture**

```
        HTTP :3000
            │
            ▼
  ┌───────────────────┐        LPUSH "message"        ┌────────────────────┐
  │   API service     │ ───────────────────────────▶  │  Matching engine   │
  │   (Go + Fiber)    │                               │  (Rust + tokio)    │
  │                   │  ◀─── PUBLISH <clientId> ───   │                    │
  └───────────────────┘                               └────────────────────┘
            │                                                   │
            │                  ┌──────────┐                     │
            └─────────────────▶│  Redis   │◀────────────────────┘
                               │  :6379   │   LPUSH "db_processor"
                               └──────────┘   PUBLISH <market channels>
```

**Request flow**

1. A client sends JSON to the Go API. The body is parsed as a `MessageToEngine` protobuf message using `protojson`.
2. The API generates a random 16-byte hex `clientId`, subscribes to a Redis pub/sub channel of that name, then `LPUSH`es `{clientId, message}` onto the Redis list `message` (the protobuf payload is base64-encoded by Go's JSON marshaller).
3. The engine `RPOP`s from `message` (FIFO with the API's `LPUSH`), base64-decodes the payload, and decodes it as a `MessageToEngine`.
4. The engine processes the message against its in-memory orderbooks and publishes a `MessageFromOrderBook` back on the `clientId` channel.
5. The API, still blocked on its subscription (60s timeout), returns the response to the caller.

Two side channels are defined for downstream consumers:

- `db_processor` — a Redis list the engine pushes `DBMessage` records onto (`TRADE_ADDED`, `ORDER_UPDATE`) for persistence.
- Per-market pub/sub channels for streaming updates.

Neither consumer lives in this repository yet.

---

### **4. Repository Layout**

```
.
├── cmd/api/                        # Go API service (module: github.com/raghav1030/kazex/cmd/api)
│   ├── main.go                     # Fiber app, listens on :3000
│   ├── routes/                     # /api/v1/orders, /api/v1/depth
│   ├── controllers/                # order + depth handlers
│   ├── redis/redis_manager.go      # singleton Redis client, SendAndAwait()
│   ├── config/protojson_config/    # shared protojson marshal options
│   ├── utils/type_checking.go      # validates payload matches declared message type
│   ├── types/                      # Go enums + orderbook message shapes
│   ├── protobuf_generated_types/   # checked-in *.pb.go (protoc-gen-go v1.34.2)
│   └── docker-compose.yml          # Redis
│
├── engine/                         # Rust matching engine (crate: engine)
│   ├── build.rs                    # compiles ../protobuf/*.proto via prost-build
│   └── src/
│       ├── main.rs                 # poll loop over the Redis "message" list
│       ├── lib.rs                  # module tree + generated protobuf includes
│       ├── process/
│       │   ├── trade.rs            # Engine: dispatch, create_order, balance locking
│       │   ├── orderbook.rs        # Orderbook: add_order, match_bids, match_asks
│       │   └── events.rs           # (empty)
│       ├── redis_manager/          # singleton Redis client, publish helpers
│       └── types/                  # Order, Fill, UserBalance, DBMessage, ...
│
└── protobuf/                       # shared schema, single source of truth
    ├── common.proto                # Side, OrderType, Kind
    ├── message_to_engine.proto     # API → engine
    └── message_from_orderbook.proto# engine → API
```

---

### **5. Technology Used**

**API service**
- **Go 1.22.2**
- **Fiber v2.52.5** — HTTP framework
- **go-redis v9.6.1** — Redis client (list push + pub/sub subscribe)
- **google.golang.org/protobuf v1.33.0** — binary marshalling and `protojson`

**Matching engine**
- **Rust 2021 edition**
- **tokio 1.39** — async runtime
- **redis 0.26** — synchronous Redis connection
- **prost 0.13 / prost-wkt 0.6** — protobuf codegen and runtime
- **serde / serde_json** — envelope and `DBMessage` serialization
- **once_cell** — singleton `RedisManager`
- **rand** — order ID generation

**Shared infrastructure**
- **Protocol Buffers (proto3)** — the wire contract between the two services
- **Redis** (`bitnami/redis` image) — message queue and pub/sub transport
- **Docker Compose** — local Redis

---

### **6. Message Types**

Defined in `protobuf/`. Both services generate their types from these files.

**API → engine** (`MessageToEngine`, oneof payload)

| Type | Payload | Fields |
|---|---|---|
| `CREATE_ORDER` | `CreateOrderPayload` | `market`, `price`, `qty`, `side`, `userId` |
| `CANCEL_ORDER` | `CancelOrderPayload` | `orderId`, `market` |
| `ON_RAMP` | `OnRampPayload` | `amount`, `userId`, `txnId` |
| `GET_DEPTH` | `GetDepthPayload` | `market` |
| `GET_OPEN_ORDERS` | `GetOpenOrdersPayload` | `userId`, `market` |

**Engine → API** (`MessageFromOrderBook`, oneof payload)

| Type | Payload | Fields |
|---|---|---|
| `DEPTH` | `DepthPayload` | `market`, `bids[]`, `asks[]` |
| `ORDER_PLACED` | `OrderCompletedPayload` | `orderId`, `executedQty`, `fills[]` |
| `ORDER_CANCELLED` | `OrderCancelledPayload` | `orderId`, `executedQty`, `remainingQty` |
| `OPEN_ORDERS` | `OpenOrdersPayload` | `orderId`, `executedQty`, `price`, `qty`, `side`, `userId` |

Shared enums (`common.proto`): `Side { buy, sell }`, `OrderType { market, limit }`, `Kind { ioc }`.

Markets are identified as `BASE_QUOTE` (e.g. `TATA_INR`); the engine splits on `_` to resolve the two assets.

---

### **7. API Reference**

Base path: `http://localhost:3000/api/v1`

#### `POST /orders`

Accepts a full `MessageToEngine` in protojson form. The handler validates that the payload matches the declared `type`.

```bash
curl -X POST http://localhost:3000/api/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{
        "type": "CREATE_ORDER",
        "createOrderPayload": {
          "market": "TATA_INR",
          "price": 1000,
          "qty": 5,
          "side": "buy",
          "userId": "1"
        }
      }'
```

#### `GET /orders?userId=&market=`

Builds a `GET_OPEN_ORDERS` message from the query string.

```bash
curl 'http://localhost:3000/api/v1/orders?userId=1&market=TATA_INR'
```

#### `GET /depth?market=`

Builds a `GET_DEPTH` message from `market`. If `market` is absent, the handler falls back to parsing a `GET_DEPTH` message from the request body.

```bash
curl 'http://localhost:3000/api/v1/depth?market=TATA_INR'
```

---

### **8. Getting Started**

**Prerequisites**

- Go 1.22+
- Rust (stable, 2021 edition)
- `protoc` — required by `prost-build` at engine build time, and to regenerate the Go types
- Docker (or a local Redis on `localhost:6379`)

**1. Start Redis**

```bash
docker compose -f cmd/api/docker-compose.yml up -d
```

**2. Run the matching engine**

```bash
cd engine
cargo run
```

`build.rs` compiles the schemas in `../protobuf/` into `OUT_DIR` on every build, so the Rust types are always in sync with the `.proto` files.

**3. Run the API**

```bash
cd cmd/api
go mod download
go run .
```

The API listens on `:3000`.

**Regenerating the Go protobuf types**

Unlike the Rust side, the `.pb.go` files are checked in and must be regenerated by hand after editing any `.proto`:

```bash
protoc -I protobuf --go_out=cmd/api protobuf/*.proto
```

The `go_package` option resolves output to `cmd/api/protobuf_generated_types/`.

**Configuration**

Both services currently hard-code `localhost:6379` for Redis and `:3000` for the HTTP listener. The engine reads one optional environment variable, `WITH_SNAPSHOT`, intended to restore orderbook state from `../utils/snapshot.json`.

---

### **9. Current Status**

This is a work in progress. The schema, transport, and orderbook matching logic are in place; the request/response round trip is not yet closed. Known gaps:

- **The engine does not compile as committed.** `engine/src/main.rs:25` calls `trade::Engine::process(&message)` as an associated function, but `process` is declared as `&mut self` in `engine/src/process/trade.rs:53`. No `Engine` instance is ever constructed, and `Engine::new` itself takes `&self`.
- **The API never reads the engine's reply.** In `cmd/api/redis/redis_manager.go:91-102` the branch that decodes the pub/sub message is commented out, so `SendAndAwait` blocks until its 60-second timeout and the handler returns a 500.
- **The engine never publishes a reply.** `RedisManager::send_message_to_api` exists but has no callers.
- **Only `CREATE_ORDER` has an implementation path.** `CANCEL_ORDER`, `GET_DEPTH`, `GET_OPEN_ORDERS`, and `ON_RAMP` are decoded and logged but not handled.
- **No orderbooks are seeded.** `Engine.orderbooks` starts empty and nothing populates it, so `create_order` panics when a market is not found (`trade.rs:189`).
- **No persistence.** Nothing consumes the `db_processor` list, and the `WITH_SNAPSHOT` branch parses the snapshot file without applying it.
- **Balances are never credited.** `check_and_lock_funds` silently succeeds for users absent from the balance map, and fills do not settle balances afterwards.
- **`match_asks` looks incorrect.** It computes `remaining_qty` from the resting bid's quantity rather than the incoming order's (`orderbook.rs:133`), unlike the mirrored logic in `match_bids`.

---

### **10. Roadmap**

- Close the request/response loop between the API and the engine.
- Seed and persist orderbooks; add a snapshot/restore cycle.
- A `db_processor` service consuming the `db_processor` list into TimescaleDB/PostgreSQL for trade history and time-series price data.
- A WebSocket gateway fanning out per-market depth and trade streams from the engine's pub/sub channels.
- Market-maker bots to provide liquidity.
- A frontend for order placement, live depth, and price charts.
- Authentication and per-user API keys.
